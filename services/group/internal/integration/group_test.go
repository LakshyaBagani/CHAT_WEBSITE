//go:build integration

package integration

import (
	"context"
	"fmt"
	"io"
	"net"
	"net/http"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/redis/go-redis/v9"
	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kgo"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"

	commonv1 "github.com/LakshyaBagani/CHAT_WEBSITE/proto/common/v1"
	groupv1 "github.com/LakshyaBagani/CHAT_WEBSITE/proto/group/v1"
	userv1 "github.com/LakshyaBagani/CHAT_WEBSITE/proto/user/v1"
	"github.com/LakshyaBagani/CHAT_WEBSITE/services/group/internal/events"
	"github.com/LakshyaBagani/CHAT_WEBSITE/services/group/internal/group"
	"github.com/LakshyaBagani/CHAT_WEBSITE/services/group/internal/postgres"
	"github.com/LakshyaBagani/CHAT_WEBSITE/services/group/internal/redisstore"
	"github.com/LakshyaBagani/CHAT_WEBSITE/services/group/internal/storetest"
	"github.com/LakshyaBagani/CHAT_WEBSITE/shared/testkit"
)

func TestGroup(t *testing.T) {
	s := startServers(t)
	for name, test := range map[string]func(*testing.T, *env){
		"the store keeps its contract":        func(t *testing.T, e *env) { storetest.Run(t, e.db) },
		"a group from start to end":           testLife,
		"the same request at once":            testSameRequest,
		"permissions":                         testPermissions,
		"1,024 members":                       testLimit,
		"two add at once at 1,023":            testTwoAdd,
		"two admins leave at once":            testTwoAdminsLeave,
		"many changes at once":                testManyChanges,
		"removals reach Redis first":          testConfirmed,
		"a removal while lists are loaded":    testRemoveWhileLoading,
		"an old list comes late":              testOldList,
		"a standby must have the list":        testStandby,
		"member lists are corrected":          testCompare,
		"join times":                          testJoinTimes,
		"unknown and deleted accounts":        testAccounts,
		"list of groups":                      testList,
		"internal API":                        testRPC,
		"events reach Kafka in order":         testRelay,
		"deleted accounts leave their groups": testUserDeleted,
		"bad requests":                        testBadRequests,
		"only one server does a job":          testLock,
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			test(t, s.newEnv(t))
		})
	}
}

func testLife(t *testing.T, e *env) {
	a, b, c := newUser(), newUser(), newUser()
	r := e.create(a, uuid.NewString(), b, a, b).want(t, 201, "") // the creator and doubles do not count
	id, path := r.text("group_id"), "/v1/groups/"+r.text("group_id")
	same(t, "name", r.text("name"), e.name)
	same(t, "description", r.text("description"), e.about)
	same(t, "policies", r.text("send_policy")+r.text("edit_info_policy")+r.text("add_members_policy"), "allalladmins")
	same(t, "version", r.number("version"), 1)
	same(t, "member_count", r.number("member_count"), 2)
	same(t, "created_at_ms", int64(r.Body["created_at_ms"].(float64)), e.clock.Now().UnixMilli())
	same(t, "what a member reads", fmt.Sprint(e.send(b, "GET", path, nil).want(t, 200, "").Body), fmt.Sprint(r.Body))
	same(t, "members", e.roles(t, b, path), a+":admin "+b+":member")
	e.wantCopy(t, id)

	e.clock.Advance(time.Hour)
	same(t, "member_count", e.send(a, "POST", path+"/members", dict{"user_ids": []string{c, b}}).want(t, 200, "").number("member_count"), 3)
	same(t, "version", e.send(a, "POST", path+"/members", dict{"user_ids": []string{c}}).want(t, 200, "").number("version"), 2) // no change
	r = e.send(b, "PATCH", path, dict{"description": ""}).want(t, 200, "")
	same(t, "description", r.text("description"), "")
	same(t, "name", r.text("name"), e.name)
	r = e.send(a, "PATCH", path+"/policies", dict{"send_policy": "admins"}).want(t, 200, "")
	same(t, "policies", r.text("send_policy")+r.text("edit_info_policy")+r.text("add_members_policy"), "adminsalladmins")
	same(t, "_send in Redis", e.aclField(t, id, "_send"), "admins")
	e.send(a, "PUT", path+"/members/"+c+"/role", dict{"role": "admin"}).want(t, 204, "")
	same(t, "role in Redis", e.aclField(t, id, c), "a")
	e.wantCopy(t, id)
	same(t, "events", describe(e.events(t)), "1 created, 2 members_added, 3 info_changed, 4 policy_changed, 5 role_changed")

	// The admins leave; b joined first and takes over.
	e.send(c, "DELETE", path+"/members/"+c, nil).want(t, 204, "")
	e.send(a, "DELETE", path+"/members/"+a, nil).want(t, 204, "")
	same(t, "members", e.roles(t, b, path), b+":admin")
	e.send(a, "GET", path, nil).want(t, 404, "not_found")
	e.send(b, "PUT", path+"/members/"+b+"/role", dict{"role": "member"}).want(t, 409, "last_admin")
	e.events(t)
	for range 2 { // also the repeat succeeds
		e.send(b, "DELETE", path+"/members/"+b, nil).want(t, 204, "")
	}
	same(t, "events", describe(e.events(t)), "8 members_removed, 8 deleted")
	same(t, "deleted", query[bool](t, e, `SELECT deleted_at IS NOT NULL AND member_count = 0 FROM groups WHERE id = $1`, id), true)
	e.wantCopy(t, id) // no members
	e.send(b, "GET", path, nil).want(t, 404, "not_found")
}

func testSameRequest(t *testing.T, e *env) {
	a, b, key := newUser(), newUser(), uuid.NewString()
	ids := make([]string, 8)
	var wg sync.WaitGroup
	for i := range ids {
		wg.Go(func() { ids[i] = e.create(a, key, b).text("group_id") })
	}
	wg.Wait()
	slices.Sort(ids)
	same(t, "different groups", len(slices.Compact(ids)), 1)
	same(t, "events", describe(e.events(t)), "1 created")

	// A repeat works without the User service, and after b is gone.
	e.users.set(t, b, group.AccountDeleted)
	e.users.down = true
	same(t, "group", e.create(a, key, b).want(t, 201, "").text("group_id"), ids[0])
	e.create(a, uuid.NewString(), b).want(t, 503, "unavailable")
	e.users.down = false
	// The same key of someone else is another request.
	if other := e.create(newUser(), key, a).want(t, 201, "").text("group_id"); other == ids[0] {
		t.Error("two people got the same group")
	}
	// Someone who left learns nothing with an old key.
	e.send(a, "DELETE", "/v1/groups/"+ids[0]+"/members/"+a, nil).want(t, 204, "")
	e.create(a, key, b).want(t, 404, "not_found")
}

// The rules have their own tests. This one checks that each path asks them.
func testPermissions(t *testing.T, e *env) {
	admin, member, outsider := newUser(), newUser(), newUser()
	id, path := e.newGroup(t, admin, member)
	e.events(t)
	for _, tt := range []struct {
		method, path string
		body         any
		member       int // status for a member
	}{
		{"GET", "", nil, 200},
		{"GET", "/members", nil, 200},
		{"PATCH", "", dict{"name": e.name}, 200},
		{"PATCH", "/policies", dict{"send_policy": "admins"}, 403},
		{"POST", "/members", dict{"user_ids": []string{outsider}}, 403},
		{"DELETE", "/members/" + admin, nil, 403},
		{"PUT", "/members/" + member + "/role", dict{"role": "admin"}, 403},
	} {
		same(t, tt.method+" "+tt.path+" by a member", e.send(member, tt.method, path+tt.path, tt.body).Status, tt.member)
		e.send(outsider, tt.method, path+tt.path, tt.body).want(t, 404, "not_found")
		e.send(outsider, tt.method, "/v1/groups/"+uuid.NewString()+tt.path, tt.body).want(t, 404, "not_found")
	}
	same(t, "events", len(e.events(t)), 0)
	e.send(admin, "PATCH", path+"/policies", dict{"edit_info_policy": "admins", "add_members_policy": "all"}).want(t, 200, "")
	e.send(member, "PATCH", path, dict{"name": e.name}).want(t, 403, "forbidden")
	e.send(member, "POST", path+"/members", dict{"user_ids": []string{outsider}}).want(t, 200, "")
	e.wantCopy(t, id)
}

func testLimit(t *testing.T, e *env) {
	a := newUser()
	e.create(a, uuid.NewString(), newUsers(1024)...).want(t, 400, "invalid")
	id, path := e.newGroup(t, a, newUsers(1023)...)
	same(t, "members", e.send(a, "GET", path, nil).number("member_count"), 1024)
	e.wantCopy(t, id)
	e.send(a, "POST", path+"/members", dict{"user_ids": newUsers(1)}).want(t, 409, "group_full")
	e.send(a, "POST", path+"/members", dict{"user_ids": []string{a}}).want(t, 200, "")
	acl, err := e.rpc.LoadGroupAcl(t.Context(), &groupv1.LoadGroupAclRequest{GroupId: id})
	if err != nil {
		t.Fatal(err)
	}
	same(t, "members of the internal API", len(acl.Members), 1024)
}

func testTwoAdd(t *testing.T, e *env) {
	a := newUser()
	id, path := e.newGroup(t, a, newUsers(1022)...)
	statuses := make([]int, 8)
	var wg sync.WaitGroup
	for i := range statuses {
		wg.Go(func() {
			statuses[i] = e.send(a, "POST", path+"/members", dict{"user_ids": newUsers(1)}).Status
		})
	}
	wg.Wait()
	slices.Sort(statuses)
	same(t, "answers", fmt.Sprint(statuses), "[200 409 409 409 409 409 409 409]")
	same(t, "rows", query[int](t, e, `SELECT count(*) FROM members WHERE group_id = $1`, id), 1024)
	e.wantCopy(t, id)
}

func testTwoAdminsLeave(t *testing.T, e *env) {
	for range 5 {
		a, b, c := newUser(), newUser(), newUser()
		id, path := e.newGroup(t, a, b, c)
		e.send(a, "PUT", path+"/members/"+b+"/role", dict{"role": "admin"}).want(t, 204, "")
		var wg sync.WaitGroup
		for _, u := range []string{a, b} {
			wg.Go(func() {
				if r := e.send(u, "DELETE", path+"/members/"+u, nil); r.Status != 204 {
					t.Errorf("leave: %v", r)
				}
			})
		}
		wg.Wait()
		same(t, "members", e.roles(t, c, path), c+":admin")
		e.wantCopy(t, id)
	}
}

func testManyChanges(t *testing.T, e *env) {
	a := newUser()
	id, path := e.newGroup(t, a, newUser())
	e.events(t)
	var wg sync.WaitGroup
	for range 30 {
		wg.Go(func() {
			u := newUser()
			if r := e.send(a, "POST", path+"/members", dict{"user_ids": []string{u}}); r.Status != 200 {
				t.Errorf("add: %v", r)
			}
			if r := e.send(a, "DELETE", path+"/members/"+u, nil); r.Status != 204 {
				t.Errorf("remove: %v", r)
			}
			if e.raw.HExists(t.Context(), "acl:group:"+id, u).Val() {
				t.Error("a confirmed removal is not in Redis")
			}
		})
	}
	wg.Wait()
	e.wantCopy(t, id)
	for i, event := range e.events(t) { // the order of the outbox is the order of the versions
		same(t, "version", event.Meta.Version, int64(i+2))
	}
}

func testConfirmed(t *testing.T, e *env) {
	a, b := newUser(), newUser()
	id, path := e.newGroup(t, a, b, newUser())
	e.redis.down.Store(true)
	for range 2 { // the repeat finds nothing to change, and is not confirmed either
		e.send(a, "DELETE", path+"/members/"+b, nil).want(t, 503, "unavailable")
	}
	same(t, "still in Redis", e.aclField(t, id, b), "m")
	same(t, "rows", query[int](t, e, `SELECT count(*) FROM members WHERE group_id = $1`, id), 2)
	if e.acl.Repair(t.Context()) == nil {
		t.Error("the job says that it wrote to a Redis that is down")
	}
	e.redis.down.Store(false)
	if err := e.acl.Repair(t.Context()); err != nil {
		t.Fatal(err)
	}
	e.wantCopy(t, id)
	e.send(a, "DELETE", path+"/members/"+b, nil).want(t, 204, "")
	same(t, "events", describe(e.events(t)), "1 created, 2 members_removed")

	// A repeat writes Redis even when the row says that it is there already.
	e.raw.Del(t.Context(), "acl:group:"+id)
	e.send(a, "DELETE", path+"/members/"+b, nil).want(t, 204, "")
	e.wantCopy(t, id)
}

func testRemoveWhileLoading(t *testing.T, e *env) {
	a, users := newUser(), newUsers(20)
	id, path := e.newGroup(t, a, users...)
	key := "acl:group:" + id
	ctx, cancel := context.WithCancel(t.Context())
	var loaders sync.WaitGroup
	for range 8 {
		loaders.Go(func() {
			for ctx.Err() == nil {
				// Only the confirmations below are exact; a flush in between is
				// covered by the unit tests, which control the order.
				if _, err := e.rpc.LoadGroupAcl(ctx, &groupv1.LoadGroupAclRequest{GroupId: id}); err != nil && ctx.Err() == nil {
					t.Errorf("load: %v", err)
				}
			}
		})
	}
	for _, u := range users {
		e.send(a, "DELETE", path+"/members/"+u, nil).want(t, 204, "")
		if e.raw.HExists(ctx, key, u).Val() {
			t.Error("the removed member is in Redis")
		}
		acl, err := e.rpc.LoadGroupAcl(ctx, &groupv1.LoadGroupAclRequest{GroupId: id})
		if err != nil {
			t.Fatal(err)
		}
		if slices.ContainsFunc(acl.Members, func(m *groupv1.Member) bool { return m.UserId == u }) {
			t.Error("a load after the confirmation returned the removed member")
		}
	}
	cancel()
	loaders.Wait()
	e.wantCopy(t, id)
}

func testOldList(t *testing.T, e *env) {
	a, b := newUser(), newUser()
	id, path := e.newGroup(t, a, b, newUser())
	old, err := e.db.Snapshot(t.Context(), mustID[group.ID](t, id))
	if err != nil {
		t.Fatal(err)
	}
	e.send(a, "DELETE", path+"/members/"+b, nil).want(t, 204, "")
	filled, err := e.redis.PutAcl(t.Context(), old.Acl())
	if err != nil {
		t.Fatal(err)
	}
	same(t, "filled a gap", filled, false)
	e.wantCopy(t, id)

	// The old list comes after Redis lost its data: it is corrected at once.
	e.raw.Del(t.Context(), "acl:group:"+id)
	if err := e.acl.Confirm(t.Context(), old); err != nil {
		t.Fatal(err)
	}
	e.wantCopy(t, id)
}

func testStandby(t *testing.T, e *env) {
	store := redisstore.Open(redisstore.Options{Addr: e.servers.redis, WaitReplicas: 1}, e.telemetry)
	t.Cleanup(func() { _ = store.Close() })
	acl := group.Acl{Group: group.ID{UUID: uuid.New()}, Version: 1, SendPolicy: group.PolicyAll,
		Members: map[group.UserID]group.Role{storetest.NewUser(): group.RoleAdmin}}
	// Without a standby nothing can be confirmed, also not a repeat that finds
	// the list in place.
	for range 2 {
		if _, err := store.PutAcl(t.Context(), acl); err == nil {
			t.Error("confirmed without a standby")
		}
	}
	same(t, "written", e.aclField(t, acl.Group.String(), "_v"), "1")

	// With one, the repeat is confirmed, and the standby has the list.
	standby := redis.NewClient(&redis.Options{Addr: e.servers.standby})
	t.Cleanup(func() { _ = standby.Close() })
	link := newLink(t, e.servers.redis)
	if err := e.raw.ConfigSet(t.Context(), "repl-diskless-sync-delay", "0").Err(); err != nil {
		t.Fatal(err)
	}
	// One container reaches the other through the host.
	if err := standby.Do(t.Context(), "REPLICAOF", "host.docker.internal", link.port).Err(); err != nil {
		t.Fatal(err)
	}
	linked := func() bool {
		return strings.Contains(standby.Info(t.Context(), "replication").Val(), "master_link_status:up")
	}
	for deadline := time.Now().Add(20 * time.Second); !linked(); time.Sleep(50 * time.Millisecond) {
		if time.Now().After(deadline) {
			t.Skip("containers cannot reach each other through the host here")
		}
	}
	testkit.Eventually(t, 10*time.Second, "the standby to confirm", func() bool {
		_, err := store.PutAcl(t.Context(), acl)
		return err == nil
	})
	same(t, "members of the standby", standby.HLen(t.Context(), "acl:group:"+acl.Group.String()).Val(), int64(3))

	// The standby is connected but gets nothing. A new list is written and not
	// confirmed, also not when another server, whose connection has written
	// nothing yet, repeats it.
	link.gate.Lock()
	goOn := sync.OnceFunc(link.gate.Unlock)
	defer goOn() // also when the test fails
	acl.Version = 2
	other := redisstore.Open(redisstore.Options{Addr: e.servers.redis, WaitReplicas: 1}, e.telemetry)
	t.Cleanup(func() { _ = other.Close() })
	for i, server := range []*redisstore.Store{store, other} {
		if _, err := server.PutAcl(t.Context(), acl); err == nil {
			t.Errorf("server %d: confirmed, but the standby does not have it", i+1)
		}
	}
	same(t, "version of the master", e.aclField(t, acl.Group.String(), "_v"), "2")
	version := func() string { return standby.HGet(t.Context(), "acl:group:"+acl.Group.String(), "_v").Val() }
	same(t, "version of the standby", version(), "1")
	goOn()
	testkit.Eventually(t, 10*time.Second, "the standby to confirm again", func() bool {
		_, err := other.PutAcl(t.Context(), acl)
		return err == nil
	})
	same(t, "version of the standby", version(), "2")
}

// link is a connection to a server that a test can hold up: while gate is
// locked, nothing comes from the server.
type link struct {
	port string
	gate sync.Mutex
}

func newLink(t *testing.T, server string) *link {
	t.Helper()
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	_, port, _ := net.SplitHostPort(listener.Addr().String())
	l := &link{port: port}
	ctx, cancel := context.WithCancel(context.Background())
	var running sync.WaitGroup
	t.Cleanup(func() { cancel(); _ = listener.Close(); running.Wait() })
	running.Go(func() {
		for {
			from, err := listener.Accept()
			if err != nil {
				return
			}
			to, err := net.Dial("tcp", server)
			if err != nil {
				_ = from.Close()
				continue
			}
			closeBoth := func() { _ = from.Close(); _ = to.Close() }
			context.AfterFunc(ctx, closeBoth)
			running.Go(func() { defer closeBoth(); _, _ = io.Copy(to, from) })
			running.Go(func() {
				defer closeBoth()
				buffer := make([]byte, 32<<10)
				for {
					n, err := to.Read(buffer)
					if err != nil {
						return
					}
					l.gate.Lock()
					_, err = from.Write(buffer[:n])
					l.gate.Unlock()
					if err != nil {
						return
					}
				}
			})
		}
	})
	return l
}

func testCompare(t *testing.T, e *env) {
	a, b := newUser(), newUser()
	ids := make([]string, 25) // more than one page
	for i := range ids {
		ids[i], _ = e.newGroup(t, a, b)
	}
	key := "acl:group:"
	ctx := t.Context()
	e.raw.HSet(ctx, key+ids[0], newUser(), "m")             // same version, wrong list
	e.raw.HSet(ctx, key+ids[1], "_v", 1000, newUser(), "a") // a version that PostgreSQL never gave
	e.raw.Del(ctx, key+ids[2])
	e.raw.HSet(ctx, key+ids[24], "_send", "admins")
	if err := e.acl.Compare(ctx); err != nil {
		t.Fatal(err)
	}
	for _, id := range ids {
		e.wantCopy(t, id)
	}
	same(t, "version of a right copy", e.aclField(t, ids[3], "_v"), "1")
	same(t, "version above the wrong one", e.aclField(t, ids[1], "_v"), "1001")
}

// The time when somebody joined comes and goes together with the role.
func testJoinTimes(t *testing.T, e *env) {
	a, b, c := newUser(), newUser(), newUser()
	id, path := e.newGroup(t, a, b)
	old, _ := e.newGroup(t, a, b)
	first := e.clock.Now().UnixMilli()
	e.acl.JoinTimes = true
	want := func(id string, joined map[string]int64) {
		t.Helper()
		have := e.raw.HGetAll(t.Context(), "acl:group:"+id).Val()
		same(t, "fields in Redis", len(have), 2+3*len(joined)) // role, time and version
		for u, ms := range joined {
			same(t, "join time in Redis", have["_j:"+u], fmt.Sprint(ms))
		}
		acl, err := e.rpc.LoadGroupAcl(t.Context(), &groupv1.LoadGroupAclRequest{GroupId: id})
		if err != nil {
			t.Fatal(err)
		}
		same(t, "members of LoadGroupAcl", len(acl.Members), len(joined))
		for _, m := range acl.Members {
			same(t, "joined_at_ms", m.JoinedAtMs, joined[m.UserId])
			if v := have["_n:"+m.UserId]; v != fmt.Sprint(m.JoinedVersion) || m.JoinedVersion < 1 {
				t.Errorf("joined with version %d, in Redis %q", m.JoinedVersion, v)
			}
		}
	}
	e.clock.Advance(time.Hour)
	second := e.clock.Now().UnixMilli()
	e.send(a, "POST", path+"/members", dict{"user_ids": []string{c}}).want(t, 200, "")
	want(id, map[string]int64{a: first, b: first, c: second})
	e.send(a, "DELETE", path+"/members/"+b, nil).want(t, 204, "")
	want(id, map[string]int64{a: first, c: second})
	e.clock.Advance(time.Hour)
	e.send(a, "POST", path+"/members", dict{"user_ids": []string{b}}).want(t, 200, "")
	want(id, map[string]int64{a: first, b: e.clock.Now().UnixMilli(), c: second}) // he was not there in between
	if err := e.acl.Compare(t.Context()); err != nil {
		t.Fatal(err)
	}
	want(old, map[string]int64{a: first, b: first})
	same(t, "version of a right copy", e.aclField(t, id, "_v"), "4")
}

func testAccounts(t *testing.T, e *env) {
	a, b, unknown, deleted := newUser(), newUser(), newUser(), newUser()
	e.users.set(t, unknown, group.AccountUnknown)
	e.users.set(t, deleted, group.AccountDeleted)
	id, path := e.newGroup(t, a, b)
	for _, u := range []string{unknown, deleted} {
		e.create(a, uuid.NewString(), b, u).want(t, 400, "unknown_user")
		e.send(a, "POST", path+"/members", dict{"user_ids": []string{newUser(), u}}).want(t, 400, "unknown_user")
	}
	e.create(deleted, uuid.NewString(), a).want(t, 401, "unauthenticated")
	same(t, "groups", query[int](t, e, `SELECT count(*) FROM groups`), 1)
	same(t, "members", query[int](t, e, `SELECT count(*) FROM members`), 2)

	e.users.set(t, a, group.AccountDeleted) // the event was missed
	if err := e.groups.RemoveDeleted(t.Context()); err != nil {
		t.Fatal(err)
	}
	same(t, "members", e.roles(t, b, path), b+":admin")
	e.wantCopy(t, id)
}

func testList(t *testing.T, e *env) {
	a, b := newUser(), newUser()
	same(t, "groups of nobody", len(e.send(a, "GET", "/v1/groups", nil).want(t, 200, "").Body["groups"].([]any)), 0)
	for range 5 {
		e.newGroup(t, a, b)
	}
	e.newGroup(t, b, newUser())
	seen, pages, next := map[string]bool{}, 0, ""
	for {
		r := e.send(a, "GET", "/v1/groups?limit=2&after="+next, nil).want(t, 200, "")
		for _, g := range r.Body["groups"].([]any) {
			g := g.(dict)
			seen[g["group_id"].(string)] = true
			same(t, "entry", fmt.Sprint(g["name"], g["version"], g["member_count"], g["role"]), e.name+"1 2admin")
		}
		pages++
		if next = r.text("next"); next == "" {
			break
		}
	}
	same(t, "groups", len(seen), 5)
	same(t, "pages", pages, 3)
}

func testRPC(t *testing.T, e *env) {
	a, b := newUser(), newUser()
	id, path := e.newGroup(t, a, b)
	ctx := t.Context()
	load := func(id string) (*groupv1.LoadGroupAclResponse, error) {
		return e.rpc.LoadGroupAcl(ctx, &groupv1.LoadGroupAclRequest{GroupId: id})
	}
	e.raw.Del(ctx, "acl:group:"+id)
	acl, err := load(id)
	if err != nil {
		t.Fatal(err)
	}
	same(t, "acl", fmt.Sprint(acl.Version, acl.SendPolicy, acl.Members[0].UserId, acl.Members[0].Role, len(acl.Members)),
		fmt.Sprint(1, groupv1.Policy_POLICY_ALL_MEMBERS, a, groupv1.Role_ROLE_ADMIN, 2))
	e.wantCopy(t, id)
	_, err = load(uuid.NewString())
	same(t, "unknown group", status.Code(err), codes.NotFound)
	_, err = load("x")
	same(t, "bad id", status.Code(err), codes.InvalidArgument)
	e.redis.down.Store(true)
	_, err = load(id)
	same(t, "Redis down", status.Code(err), codes.Unavailable)
	e.redis.down.Store(false)

	names := func(ids ...string) (map[string]string, error) {
		r, err := e.rpc.GetGroupNames(ctx, &groupv1.GetGroupNamesRequest{GroupIds: ids})
		return r.GetNames(), err
	}
	got, err := names(id, uuid.NewString())
	if err != nil {
		t.Fatal(err)
	}
	same(t, "names", fmt.Sprint(got), fmt.Sprint(map[string]string{id: e.name}))
	_, err = names(newUsers(101)...)
	same(t, "too many", status.Code(err), codes.InvalidArgument)

	for _, u := range []string{a, b} {
		e.send(u, "DELETE", path+"/members/"+u, nil).want(t, 204, "")
	}
	e.raw.Del(ctx, "acl:group:"+id)
	if acl, err = load(id); err != nil {
		t.Fatal(err)
	}
	same(t, "members of a deleted group", len(acl.Members), 0)
	e.wantCopy(t, id)
}

func (s *servers) kafkaClient(t *testing.T, options ...kgo.Opt) *kgo.Client {
	t.Helper()
	client, err := kgo.NewClient(append(options, kgo.SeedBrokers(s.kafka), kgo.RecordDeliveryTimeout(5*time.Second))...)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(client.Close)
	return client
}

func (s *servers) createTopics(t *testing.T, topics ...string) {
	t.Helper()
	if _, err := kadm.NewClient(s.kafkaClient(t)).CreateTopics(t.Context(), 3, 1, nil, topics...); err != nil {
		t.Fatal(err)
	}
}

// start runs a component until the test ends, and waits for it.
func start(t *testing.T, run func(context.Context)) (stop func()) {
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() { defer close(done); run(ctx) }()
	stop = func() { cancel(); <-done }
	t.Cleanup(stop)
	return stop
}

func testRelay(t *testing.T, e *env) {
	e.createTopics(t, postgres.TopicGroupEvents)
	relay := events.NewRelay(e.db, e.kafkaClient(t), e.telemetry, e.log)
	e.onEvent = relay.Wake
	a, b := newUser(), newUser()
	id, path := e.newGroup(t, a, b)
	start(t, relay.Run)
	for _, role := range []string{"admin", "member", "admin"} {
		e.send(a, "PUT", path+"/members/"+b+"/role", dict{"role": role}).want(t, 204, "")
	}
	e.send(a, "DELETE", path+"/members/"+b, nil).want(t, 204, "")
	e.send(a, "DELETE", path+"/members/"+a, nil).want(t, 204, "")

	reader := e.kafkaClient(t, kgo.ConsumeTopics(postgres.TopicGroupEvents), kgo.ConsumeResetOffset(kgo.NewOffset().AtStart()))
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
	defer cancel()
	var got []*group.Event
	seen := map[string]bool{}
	for len(got) < 7 {
		fetches := reader.PollFetches(ctx)
		if ctx.Err() != nil {
			t.Fatalf("only %d of 7 events arrived", len(got))
		}
		for _, r := range fetches.Records() {
			if string(r.Key) != id {
				continue
			}
			event := &group.Event{}
			if err := proto.Unmarshal(r.Value, event); err != nil {
				t.Fatal(err)
			}
			if seen[event.Meta.EventId] {
				t.Error("an event was sent twice")
			}
			seen[event.Meta.EventId] = true
			if len(r.Headers) == 0 || r.Headers[0].Key != "traceparent" {
				t.Error("an event has no trace")
			}
			got = append(got, event)
		}
	}
	same(t, "events", describe(got),
		"1 created, 2 role_changed, 3 role_changed, 4 role_changed, 5 members_removed, 6 members_removed, 6 deleted")
	same(t, "actor", got[0].ActorId, a)
	same(t, "name", got[0].GetCreated().Name, e.name)
	testkit.Eventually(t, 5*time.Second, "an empty outbox", func() bool {
		return query[int](t, e, `SELECT count(*) FROM outbox`) == 0
	})
}

func testUserDeleted(t *testing.T, e *env) {
	const failed = "failed.group"
	e.createTopics(t, events.TopicUserEvents, failed)
	a, b := newUser(), newUser()
	first, firstPath := e.newGroup(t, a, b)
	second, secondPath := e.newGroup(t, b, a)
	c := newUser()
	alone, alonePath := e.newGroup(t, a, c)
	e.send(c, "DELETE", alonePath+"/members/"+c, nil).want(t, 204, "")
	e.events(t)

	send := func(value []byte) {
		t.Helper()
		err := e.kafkaClient(t).ProduceSync(t.Context(), &kgo.Record{Topic: events.TopicUserEvents, Key: []byte(a), Value: value}).FirstErr()
		if err != nil {
			t.Fatal(err)
		}
	}
	event := func(user string, e *userv1.UserEvent) []byte {
		t.Helper()
		e.UserId = user
		value, err := proto.Marshal(e)
		if err != nil {
			t.Fatal(err)
		}
		return value
	}
	deleted := func(user string) []byte {
		return event(user, &userv1.UserEvent{Change: &userv1.UserEvent_UserDeleted{UserDeleted: &userv1.UserDeleted{}}})
	}
	// These three must not stop the ones behind them.
	send([]byte("not protobuf"))
	send(deleted("x"))
	send(event(b, &userv1.UserEvent{Change: &userv1.UserEvent_BlocksChanged{BlocksChanged: &userv1.BlocksChanged{}}}))
	send(deleted(a))
	send(deleted(a))

	client := e.kafkaClient(t, kgo.ConsumerGroup(events.ConsumerGroup), kgo.ConsumeTopics(events.TopicUserEvents),
		kgo.DisableAutoCommit(), kgo.ConsumeResetOffset(kgo.NewOffset().AtStart()))
	stop := start(t, events.NewConsumer(client, e.groups, e.telemetry, e.log).Run)
	admin := kadm.NewClient(e.kafkaClient(t))
	testkit.Eventually(t, 20*time.Second, "all offsets to be committed", func() bool {
		offsets, err := admin.FetchOffsets(t.Context(), events.ConsumerGroup)
		var sum int64
		offsets.Each(func(o kadm.OffsetResponse) { sum += max(o.At, 0) })
		return err == nil && sum == 5
	})
	stop()
	same(t, "members of the first group", e.roles(t, b, firstPath), b+":admin")
	same(t, "members of the second group", e.roles(t, b, secondPath), b+":admin")
	for _, id := range []string{first, second, alone} {
		e.wantCopy(t, id)
	}
	list := e.events(t)
	same(t, "events", describe(list), "2 members_removed, 2 role_changed, 2 members_removed, 3 members_removed, 3 deleted")
	for _, event := range list {
		same(t, "actor", event.ActorId, "")
	}

	reader := e.kafkaClient(t, kgo.ConsumeTopics(failed), kgo.ConsumeResetOffset(kgo.NewOffset().AtStart()))
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
	defer cancel()
	for given := 0; given < 2; {
		fetches := reader.PollFetches(ctx)
		if ctx.Err() != nil {
			t.Fatalf("only %d of 2 records are in %s", given, failed)
		}
		for _, r := range fetches.Records() {
			var record commonv1.FailedRecord
			if err := proto.Unmarshal(r.Value, &record); err != nil {
				t.Fatal(err)
			}
			same(t, "topic", record.Topic, events.TopicUserEvents)
			given++
		}
	}
}

func testBadRequests(t *testing.T, e *env) {
	a := newUser()
	_, path := e.newGroup(t, a, newUser())
	long := strings.Repeat("é", 101)
	key := func(value string) http.Header {
		h := headers(a)
		h.Set("Idempotency-Key", value)
		return h
	}
	good := []string{newUser()}
	for name, tt := range map[string]struct {
		header       http.Header
		method, path string
		body         any
		status       int
		code         string
	}{
		"no key":           {headers(a), "POST", "/v1/groups", dict{"name": "x", "member_ids": good}, 400, "invalid"},
		"no name":          {key(uuid.NewString()), "POST", "/v1/groups", dict{"name": "  ", "member_ids": good}, 400, "invalid"},
		"long name":        {key(uuid.NewString()), "POST", "/v1/groups", dict{"name": long, "member_ids": good}, 400, "invalid"},
		"zero byte":        {key(uuid.NewString()), "POST", "/v1/groups", dict{"name": "a\x00b", "member_ids": good}, 400, "invalid"},
		"long description": {key(uuid.NewString()), "POST", "/v1/groups", dict{"name": "x", "description": strings.Repeat("é", 513), "member_ids": good}, 400, "invalid"},
		"nobody else":      {key(uuid.NewString()), "POST", "/v1/groups", dict{"name": "x", "member_ids": []string{a}}, 400, "invalid"},
		"no members":       {key(uuid.NewString()), "POST", "/v1/groups", dict{"name": "x"}, 400, "invalid"},
		"bad member":       {key(uuid.NewString()), "POST", "/v1/groups", dict{"name": "x", "member_ids": []string{"x"}}, 400, "invalid"},
		"not JSON":         {headers(a), "PATCH", path, "{", 400, "invalid"},
		"large body":       {headers(a), "PATCH", path, `{"name":"` + strings.Repeat("x", 70_000) + `"}`, 400, "invalid"},
		"bad policy":       {headers(a), "PATCH", path + "/policies", dict{"send_policy": "nobody"}, 400, "invalid"},
		"bad role":         {headers(a), "PUT", path + "/members/" + a + "/role", dict{"role": "owner"}, 400, "invalid"},
		"add 257":          {headers(a), "POST", path + "/members", dict{"user_ids": newUsers(257)}, 400, "invalid"},
		"add nobody":       {headers(a), "POST", path + "/members", dict{}, 400, "invalid"},
		"bad group":        {headers(a), "GET", "/v1/groups/x", nil, 400, "invalid"},
		"bad user":         {headers(a), "DELETE", path + "/members/x", nil, 400, "invalid"},
		"bad limit":        {headers(a), "GET", "/v1/groups?limit=101", nil, 400, "invalid"},
		"bad after":        {headers(a), "GET", "/v1/groups?after=x", nil, 400, "invalid"},
		"no identity":      {http.Header{}, "GET", path, nil, 401, "unauthenticated"},
		"two identities":   {http.Header{"X-User-Id": {a, a}, "X-Device-Id": {a}}, "GET", path, nil, 401, "unauthenticated"},
		"unknown path":     {headers(a), "GET", path + "/x", nil, 404, "not_found"},
	} {
		if r := e.sendWith(tt.header, tt.method, tt.path, tt.body); r.Status != tt.status || r.code() != tt.code {
			t.Errorf("%s: %v, want %d %s", name, r, tt.status, tt.code)
		}
	}
	same(t, "groups", query[int](t, e, `SELECT count(*) FROM groups`), 1)
}

func testLock(t *testing.T, e *env) {
	other, err := postgres.Open(e.dsn, e.telemetry, nil)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(other.Close)
	try := func(db *postgres.DB, fn func()) bool {
		t.Helper()
		held, err := db.WithLock(t.Context(), postgres.LockAclCompare, func(context.Context, *postgres.Conn) error { fn(); return nil })
		if err != nil {
			t.Fatal(err)
		}
		return held
	}
	same(t, "first server", try(e.db, func() {
		same(t, "second server at the same time", try(other, func() { t.Error("both ran") }), false)
	}), true)
	same(t, "second server afterwards", try(other, func() {}), true)
}
