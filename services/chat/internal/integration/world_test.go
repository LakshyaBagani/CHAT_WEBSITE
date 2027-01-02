//go:build integration

package integration

import (
	"context"
	"errors"
	"fmt"
	"hash/fnv"
	"maps"
	"net"
	"os"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/redis/go-redis/v9"
	"github.com/twmb/franz-go/pkg/kgo"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"

	chatv1 "github.com/LakshyaBagani/CHAT_WEBSITE/proto/chat/v1"
	commonv1 "github.com/LakshyaBagani/CHAT_WEBSITE/proto/common/v1"
	connectionv1 "github.com/LakshyaBagani/CHAT_WEBSITE/proto/connection/v1"
	groupv1 "github.com/LakshyaBagani/CHAT_WEBSITE/proto/group/v1"
	userv1 "github.com/LakshyaBagani/CHAT_WEBSITE/proto/user/v1"
	"github.com/LakshyaBagani/CHAT_WEBSITE/shared/lane"
)

const (
	phone = commonv1.DeviceKind_DEVICE_KIND_PHONE
	web   = commonv1.DeviceKind_DEVICE_KIND_WEB
)

func serve(t *testing.T, register func(*grpc.Server)) (addr string) {
	l := must[net.Listener](t)(net.Listen("tcp", "127.0.0.1:0"))
	s := grpc.NewServer()
	register(s)
	done := make(chan struct{})
	go func() { defer close(done); _ = s.Serve(l) }()
	t.Cleanup(func() { s.Stop(); <-done })
	return l.Addr().String()
}

// directory stands in for User and Group. Like them it writes the lists to
// Redis, and only a newer version replaces an older one.
type directory struct {
	userv1.UnimplementedUserServiceServer
	groupv1.UnimplementedGroupServiceServer
	redis *redis.Client
	addr  string

	mu     sync.Mutex
	users  map[string]*person
	groups map[string]*group
}

type person struct {
	version int64
	deleted bool
	blocked map[string]bool
	devices map[string]commonv1.DeviceKind
}

type group struct {
	version    int64
	adminsOnly bool
	roles      map[string]groupv1.Role
	stays      map[string][]*groupv1.Stay // when somebody was a member
}

// note writes down who came and who left with this version.
func (g *group) note() {
	now := time.Now().UnixMilli()
	for user := range g.roles {
		if list := g.stays[user]; len(list) == 0 || list[len(list)-1].LeftVersion > 0 {
			g.stays[user] = append(list, &groupv1.Stay{JoinedVersion: g.version, JoinedAtMs: now})
		}
	}
	for user, list := range g.stays {
		if last := list[len(list)-1]; g.roles[user] == 0 && last.LeftVersion == 0 {
			last.LeftVersion, last.LeftAtMs = g.version, now
		}
	}
}

// member is what the lists say about somebody who is in the group now.
func (g *group) member(user string) *groupv1.Member {
	list := g.stays[user]
	last := list[len(list)-1]
	return &groupv1.Member{UserId: user, Role: g.roles[user], JoinedAtMs: last.JoinedAtMs, JoinedVersion: last.JoinedVersion}
}

func newDirectory(t *testing.T, r *redis.Client) *directory {
	d := &directory{redis: r, users: map[string]*person{}, groups: map[string]*group{}}
	d.addr = serve(t, func(s *grpc.Server) {
		userv1.RegisterUserServiceServer(s, d)
		groupv1.RegisterGroupServiceServer(s, d)
	})
	return d
}

// write replaces a list in Redis if it is older.
var write = redis.NewScript(`
	local have = tonumber(redis.call('HGET', KEYS[1], '_v') or '0')
	if have >= tonumber(ARGV[1]) then return 0 end
	redis.call('DEL', KEYS[1])
	redis.call('HSET', KEYS[1], '_v', ARGV[1], unpack(ARGV, 2))
	return 1`)

func (d *directory) saveUserLocked(id string) error {
	u := d.users[id]
	state := "active"
	if u.deleted {
		state = "deleted"
	}
	args := []any{u.version, "_s", state}
	for other := range u.blocked {
		args = append(args, other, "1")
	}
	return write.Run(context.Background(), d.redis, []string{"acl:user:" + id}, args...).Err()
}

func (d *directory) saveGroupLocked(id string) error {
	g := d.groups[id]
	policy := "all"
	if g.adminsOnly {
		policy = "admins"
	}
	args := []any{g.version, "_send", policy}
	for user, role := range g.roles {
		letter := "m"
		if role == groupv1.Role_ROLE_ADMIN {
			letter = "a"
		}
		m := g.member(user)
		args = append(args, user, letter, "_j:"+user, m.JoinedAtMs, "_n:"+user, m.JoinedVersion)
	}
	return write.Run(context.Background(), d.redis, []string{"acl:group:" + id}, args...).Err()
}

func (d *directory) changeUser(t testing.TB, id string, change func(*person)) {
	t.Helper()
	d.mu.Lock()
	defer d.mu.Unlock()
	if d.users[id] == nil {
		d.users[id] = &person{blocked: map[string]bool{}, devices: map[string]commonv1.DeviceKind{}}
	}
	change(d.users[id])
	d.users[id].version++
	check(t, d.saveUserLocked(id))
}

func (d *directory) changeGroup(t testing.TB, id string, change func(*group)) (version int64) {
	t.Helper()
	d.mu.Lock()
	defer d.mu.Unlock()
	if d.groups[id] == nil {
		d.groups[id] = &group{roles: map[string]groupv1.Role{}, stays: map[string][]*groupv1.Stay{}}
	}
	change(d.groups[id])
	d.groups[id].version++
	d.groups[id].note()
	check(t, d.saveGroupLocked(id))
	return d.groups[id].version
}

func (d *directory) LoadUserAcl(_ context.Context, r *userv1.LoadUserAclRequest) (*userv1.LoadUserAclResponse, error) {
	d.mu.Lock()
	defer d.mu.Unlock()
	u := d.users[r.UserId]
	if u == nil {
		return nil, status.Error(codes.NotFound, "no such user")
	}
	if err := d.saveUserLocked(r.UserId); err != nil {
		return nil, status.Error(codes.Unavailable, "redis")
	}
	state := userv1.UserState_USER_STATE_ACTIVE
	if u.deleted {
		state = userv1.UserState_USER_STATE_DELETED
	}
	return &userv1.LoadUserAclResponse{State: state, BlockedUserIds: slices.Collect(maps.Keys(u.blocked)), Version: u.version}, nil
}

func (d *directory) ListDevices(_ context.Context, r *userv1.ListDevicesRequest) (*userv1.ListDevicesResponse, error) {
	d.mu.Lock()
	defer d.mu.Unlock()
	resp := &userv1.ListDevicesResponse{}
	if u := d.users[r.UserId]; u != nil {
		for id, kind := range u.devices {
			resp.Devices = append(resp.Devices, &userv1.Device{DeviceId: id, Kind: kind, State: userv1.DeviceState_DEVICE_STATE_ACTIVE})
		}
	}
	return resp, nil
}

func (d *directory) LoadGroupAcl(_ context.Context, r *groupv1.LoadGroupAclRequest) (*groupv1.LoadGroupAclResponse, error) {
	d.mu.Lock()
	defer d.mu.Unlock()
	g := d.groups[r.GroupId]
	if g == nil {
		return nil, status.Error(codes.NotFound, "no such group")
	}
	if err := d.saveGroupLocked(r.GroupId); err != nil {
		return nil, status.Error(codes.Unavailable, "redis")
	}
	resp := &groupv1.LoadGroupAclResponse{Version: g.version, SendPolicy: groupv1.Policy_POLICY_ALL_MEMBERS}
	if g.adminsOnly {
		resp.SendPolicy = groupv1.Policy_POLICY_ADMINS
	}
	for user := range g.roles {
		resp.Members = append(resp.Members, g.member(user))
	}
	return resp, nil
}

func (d *directory) GetStays(_ context.Context, r *groupv1.GetStaysRequest) (*groupv1.GetStaysResponse, error) {
	d.mu.Lock()
	defer d.mu.Unlock()
	g := d.groups[r.GroupId]
	if g == nil {
		return nil, status.Error(codes.NotFound, "no such group")
	}
	resp := &groupv1.GetStaysResponse{Version: g.version}
	for _, s := range g.stays[r.UserId] {
		resp.Stays = append(resp.Stays, proto.CloneOf(s))
	}
	return resp, nil
}

// devices stands in for the Connection service.
type devices struct {
	connectionv1.UnimplementedConnectionServiceServer
	c      *cluster
	addrs  []string // one for each server; they share the connections
	stops  []func() // ends a server at once, as a crash does
	pushes atomic.Int64

	mu     sync.Mutex
	byConn map[string]*device
	lost   int    // the server that is down, or -1
	old    string // a connection that nobody has any more
	late   int    // entries that came for it
}

func newDevices(t *testing.T, c *cluster) *devices {
	d := &devices{c: c, byConn: map[string]*device{}, lost: -1}
	servers := 2 // the fewest with which one can get lost
	if n, err := strconv.Atoi(os.Getenv("TEST_CONNECTION_SERVERS")); err == nil {
		servers = max(1, n)
	}
	for range servers {
		addr, stop := d.start(t, "127.0.0.1:0")
		d.addrs, d.stops = append(d.addrs, addr), append(d.stops, stop)
	}
	t.Cleanup(func() {
		for _, stop := range d.stops {
			stop()
		}
	})
	return d
}

func (d *devices) start(t *testing.T, at string) (addr string, stop func()) {
	l := must[net.Listener](t)(net.Listen("tcp", at))
	s := grpc.NewServer()
	lanes := lane.NewServer(s)
	connectionv1.RegisterConnectionServiceServer(lanes, d)
	done := make(chan struct{})
	go func() { defer close(done); _ = s.Serve(l) }()
	return l.Addr().String(), sync.OnceFunc(func() { lanes.Stop(); s.Stop(); <-done })
}

// of returns the server that has the connections of a user.
func (d *devices) of(user string) string {
	h := fnv.New32a()
	_, _ = h.Write([]byte(user))
	home := int(h.Sum32() % uint32(len(d.addrs)))
	d.mu.Lock()
	defer d.mu.Unlock()
	if home == d.lost {
		home = (home + 1) % len(d.addrs)
	}
	return d.addrs[home]
}

func (d *devices) Push(_ context.Context, r *connectionv1.PushRequest) (*connectionv1.PushResponse, error) {
	d.pushes.Add(1)
	d.mu.Lock()
	to := d.byConn[r.ConnId]
	if r.ConnId == d.old {
		d.late += len(r.Event.GetLogBatch().GetEntries())
	}
	d.mu.Unlock()
	if to == nil || to.id != r.DeviceId {
		return &connectionv1.PushResponse{Result: connectionv1.PushResult_PUSH_RESULT_NOT_CONNECTED}, nil
	}
	to.receive(r.Event.GetLogBatch().GetEntries())
	return &connectionv1.PushResponse{Result: connectionv1.PushResult_PUSH_RESULT_QUEUED}, nil
}

// watch counts from now on what comes for a connection, and returns how much that was.
func (d *devices) watch(conn string) (late func() int) {
	d.mu.Lock()
	defer d.mu.Unlock()
	d.old, d.late = conn, 0
	return func() int {
		d.mu.Lock()
		defer d.mu.Unlock()
		return d.late
	}
}

func (d *devices) CloseDevice(_ context.Context, r *connectionv1.CloseDeviceRequest) (*connectionv1.CloseDeviceResponse, error) {
	d.mu.Lock()
	defer d.mu.Unlock()
	if to := d.byConn[r.ConnId]; to != nil {
		delete(d.byConn, r.ConnId)
		to.closed.Store(true)
	}
	return &connectionv1.CloseDeviceResponse{}, nil
}

// device is an app on a phone or in a browser.
type device struct {
	c        *cluster
	t        *testing.T
	user, id string
	kind     commonv1.DeviceKind
	closed   atomicBool

	mu       sync.Mutex
	conn     string
	stop     func()
	saved    int64 // the highest seq that it has
	log      []*chatv1.LogEntry
	seqs     map[string]int64
	early    int // ticks for messages that had not arrived
	problems []string
	silent   bool
	wakeAck  chan struct{}
	ackAfter time.Duration
	seen     func(*chatv1.LogEntry) // called for each new entry
	forget   bool                   // keeps no entries, for long tests

	chains map[string]*chain
}

// chain is what this device sent in one chat, in order.
type chain struct {
	mu    sync.Mutex // held while sending: one message after the other
	chat  *commonv1.ChatRef
	ids   []string
	sent  []*chatv1.Content
	acked int
}

type atomicBool struct {
	mu sync.Mutex
	v  bool
}

func (a *atomicBool) Store(v bool) { a.mu.Lock(); defer a.mu.Unlock(); a.v = v }
func (a *atomicBool) Load() bool   { a.mu.Lock(); defer a.mu.Unlock(); return a.v }

// user makes an account with one phone that is connected.
func (c *cluster) user(t *testing.T) *device {
	t.Helper()
	d := c.device(t, uuid.NewString(), phone)
	d.connect()
	return d
}

// device adds a device to an account, without connecting it.
func (c *cluster) device(t *testing.T, user string, kind commonv1.DeviceKind) *device {
	t.Helper()
	d := &device{c: c, t: t, user: user, id: uuid.NewString(), kind: kind, seqs: map[string]int64{}, chains: map[string]*chain{}, wakeAck: make(chan struct{}, 1)}
	c.people.changeUser(t, user, func(p *person) { p.devices[d.id] = kind })
	_, err := call(c, user, func(chat chatv1.ChatServiceClient, ctx context.Context) (*chatv1.RegisterDeviceResponse, error) {
		return chat.RegisterDevice(ctx, &chatv1.RegisterDeviceRequest{UserId: user, DeviceId: d.id, Kind: kind})
	})
	check(t, err)
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() { defer close(done); d.acks(ctx) }()
	t.Cleanup(func() { d.disconnect(); cancel(); <-done })
	return d
}

// receive is what the app does with entries.
func (d *device) receive(entries []*chatv1.LogEntry) {
	d.mu.Lock()
	defer d.mu.Unlock()
	for _, e := range entries {
		if e.Seq <= d.saved {
			continue // it has this one
		}
		first, twice := d.seqs[e.EntryId]
		if twice && e.GetReceipts() == nil {
			d.problems = append(d.problems, fmt.Sprintf("entry %s has the seqs %d and %d", e.EntryId, first, e.Seq))
		}
		d.saved = max(d.saved, e.Seq)
		if !d.forget {
			d.seqs[e.EntryId] = e.Seq
			d.log = append(d.log, e)
			if e.GetMessage() != nil {
				d.c.arrived.Store(d.user+e.EntryId, true)
			}
			for _, r := range e.GetReceipts().GetReceipts() {
				if _, ok := d.c.arrived.Load(r.FromUserId + r.UpTo.GetMessageId()); !ok {
					d.early++ // a tick for a message that no device of that person has
				}
			}
		}
		if d.seen != nil {
			d.seen(e)
		}
	}
	if !d.silent {
		select {
		case d.wakeAck <- struct{}{}:
		default:
		}
	}
}

func (d *device) acks(ctx context.Context) {
	for {
		select {
		case <-d.wakeAck:
		case <-ctx.Done():
			return
		}
		time.Sleep(d.ackAfter)
		d.mu.Lock()
		seq, conn := d.saved, d.conn
		d.mu.Unlock()
		_, err := call(d.c, d.user, func(chat chatv1.ChatServiceClient, ctx context.Context) (*chatv1.AckLogResponse, error) {
			return chat.AckLog(ctx, &chatv1.AckLogRequest{UserId: d.user, DeviceId: d.id, Seq: seq, ConnId: conn})
		})
		if err != nil && ctx.Err() == nil {
			d.problem(fmt.Sprintf("ack: %v", err))
		}
	}
}

func (d *device) problem(text string) {
	d.mu.Lock()
	defer d.mu.Unlock()
	d.problems = append(d.problems, text)
}

func (d *device) saveRoute(conn string) error {
	value := fmt.Sprintf("%s|%s|phone|%d", d.c.devices.of(d.user), conn, time.Now().Add(90*time.Second).UnixMilli())
	return d.c.redis.HSet(context.Background(), "conn:user:"+d.user, d.id, value).Err()
}

// connect opens a connection. Like the Connection service it writes the route to
// Redis, repeats that, and attaches again whenever the user has another master.
func (d *device) connect() {
	conn := uuid.NewString()
	d.c.devices.mu.Lock()
	d.c.devices.byConn[conn] = d
	d.c.devices.mu.Unlock()
	ctx, cancel := context.WithCancel(context.Background())
	var wg sync.WaitGroup
	d.mu.Lock()
	d.conn, d.silent = conn, false
	d.stop = func() { cancel(); wg.Wait() }
	d.mu.Unlock()
	check(d.t, d.saveRoute(conn))
	wg.Go(func() {
		var attached int64 = -1
		for n := 0; ctx.Err() == nil; n++ {
			if n%100 == 99 {
				_ = d.saveRoute(conn) // the next one comes soon
			}
			if _, epoch := d.c.masterOf(d.user); epoch != attached && d.attach(conn) {
				attached = epoch
			}
			select {
			case <-time.After(100 * time.Millisecond):
			case <-ctx.Done():
			}
		}
	})
}

func (d *device) attach(conn string) bool {
	d.mu.Lock()
	saved := d.saved
	d.mu.Unlock()
	_, err := call(d.c, d.user, func(chat chatv1.ChatServiceClient, ctx context.Context) (*chatv1.AttachResponse, error) {
		return chat.Attach(ctx, &chatv1.AttachRequest{UserId: d.user, DeviceId: d.id, SavedSeq: saved, Route: &chatv1.Route{Server: d.c.devices.of(d.user), ConnId: conn}})
	})
	return err == nil || status.Code(err) == codes.PermissionDenied
}

// disconnect closes the connection.
func (d *device) disconnect() {
	d.mu.Lock()
	conn, stop := d.conn, d.stop
	d.conn, d.stop = "", nil
	d.mu.Unlock()
	if conn == "" {
		return
	}
	stop()
	d.c.devices.mu.Lock()
	delete(d.c.devices.byConn, conn)
	d.c.devices.mu.Unlock()
	_ = d.c.redis.HDel(context.Background(), "conn:user:"+d.user, d.id).Err()
	_, _ = call(d.c, d.user, func(chat chatv1.ChatServiceClient, ctx context.Context) (*chatv1.DetachResponse, error) {
		return chat.Detach(ctx, &chatv1.DetachRequest{UserId: d.user, DeviceId: d.id, ConnId: conn})
	})
}

func (d *device) chain(chat *commonv1.ChatRef) *chain {
	d.mu.Lock()
	defer d.mu.Unlock()
	if d.chains[chat.Id] == nil {
		d.chains[chat.Id] = &chain{chat: chat}
	}
	return d.chains[chat.Id]
}

const secret = "very private words"

func text() *chatv1.Content {
	return &chatv1.Content{Kind: &chatv1.Content_Text{Text: &chatv1.Text{Text: secret}}}
}

func direct(to *device) *commonv1.ChatRef {
	return &commonv1.ChatRef{Kind: commonv1.ChatKind_CHAT_KIND_DIRECT, Id: to.user}
}

func (d *device) try(chat *commonv1.ChatRef, id, prev string, content *chatv1.Content) (*chatv1.SendResponse, error) {
	return call(d.c, d.masterFor(chat), func(client chatv1.ChatServiceClient, ctx context.Context) (*chatv1.SendResponse, error) {
		return client.Send(ctx, &chatv1.SendRequest{Sender: &chatv1.Sender{UserId: d.user, DeviceId: d.id},
			MessageId: id, PrevId: prev, Chat: chat, Content: content})
	})
}

func (d *device) masterFor(chat *commonv1.ChatRef) string {
	if chat.Kind == commonv1.ChatKind_CHAT_KIND_DIRECT {
		return chat.Id
	}
	return d.user
}

// send saves a message and repeats it as the app does, until it has an answer.
func (d *device) send(chat *commonv1.ChatRef, content *chatv1.Content) (id string, result chatv1.SendResult) {
	c := d.chain(chat)
	c.mu.Lock()
	defer c.mu.Unlock()
	id = uuid.Must(uuid.NewV7()).String()
	c.ids, c.sent = append(c.ids, id), append(c.sent, content)
	for i := len(c.ids) - 1; i < len(c.ids); i++ {
		prev := ""
		if i > 0 {
			prev = c.ids[i-1]
		}
		resp, err := d.try(chat, c.ids[i], prev, c.sent[i])
		if err != nil {
			d.problem(fmt.Sprintf("send: %v", err))
			return id, 0
		}
		result = resp.Result
		switch result {
		case chatv1.SendResult_SEND_RESULT_SAVED, chatv1.SendResult_SEND_RESULT_DUPLICATE:
			result = chatv1.SendResult_SEND_RESULT_SAVED
		case chatv1.SendResult_SEND_RESULT_PREV_MISSING:
			i = slices.Index(c.ids, resp.LastId) // send everything after it again
		default:
			c.ids, c.sent = c.ids[:len(c.ids)-1], c.sent[:len(c.sent)-1]
			return id, result
		}
	}
	return id, result
}

func (d *device) mustSend(chat *commonv1.ChatRef, content *chatv1.Content) string {
	d.t.Helper()
	id, result := d.send(chat, content)
	if result != chatv1.SendResult_SEND_RESULT_SAVED {
		d.t.Fatalf("result %v", result)
	}
	return id
}

// messagesFrom returns the ids that this device got from another one in a chat,
// in the order in which they came.
func (d *device) messagesFrom(sender *device, chat string) (ids []string) {
	d.mu.Lock()
	defer d.mu.Unlock()
	for _, e := range d.log {
		if m := e.GetMessage(); m != nil && m.SenderDeviceId == sender.id && m.Chat.Id == chat {
			ids = append(ids, m.MessageId)
		}
	}
	return ids
}

// ticked returns the last message that a person has, as this device knows it.
func (d *device) ticked(from, chat string, kind chatv1.ReceiptKind) (id string) {
	d.mu.Lock()
	defer d.mu.Unlock()
	var at int64
	for _, e := range d.log {
		for _, r := range e.GetReceipts().GetReceipts() {
			if r.FromUserId == from && r.Chat.Id == chat && r.Kind == kind && r.UpTo.SavedAtMs >= at {
				id, at = r.UpTo.MessageId, r.UpTo.SavedAtMs
			}
		}
	}
	return id
}

// find returns the first entry for which f is true.
func (d *device) find(f func(*chatv1.LogEntry) bool) *chatv1.LogEntry {
	d.mu.Lock()
	defer d.mu.Unlock()
	if i := slices.IndexFunc(d.log, f); i >= 0 {
		return d.log[i]
	}
	return nil
}

func (d *device) healthy() error {
	d.mu.Lock()
	defer d.mu.Unlock()
	if len(d.problems) > 0 {
		return errors.New(strings.Join(d.problems[:min(3, len(d.problems))], "\n"))
	}
	return nil
}

// publish writes an event to Kafka as User and Group do.
func (c *cluster) publish(t testing.TB, topic, key string, event proto.Message) {
	t.Helper()
	value := must[[]byte](t)(proto.Marshal(event))
	check(t, c.kafka.ProduceSync(t.Context(), &kgo.Record{Topic: topic, Key: []byte(key), Value: value}).FirstErr())
}
