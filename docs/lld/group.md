# Group service

Groups, members, roles and permissions. It is the only writer of the member list in Redis.

**APIs:** the [Group part of the HTTP contract](../contracts/http-api.md#group-service); `GroupService` (`proto/group/v1/group.proto`).
**Data:** PostgreSQL [`group_db`](../contracts/storage.md#4-group_db); Redis `acl:group:*`.
**Kafka:** sends `group.events` (outbox), `failed.group`. Reads `user.events`.

## Types

```go
type Service struct { store Store; acl ACLWriter; users UserChecker; now func() time.Time }

// Change runs inside the transaction, after the group row is locked.
type Store interface {
	Create(ctx context.Context, g NewGroup) (Group, error)            // same Idempotency-Key: the first group
	Change(ctx context.Context, id GroupID, fn func(*Snapshot) (Event, error)) (Snapshot, error)
	Snapshot(ctx context.Context, id GroupID) (Snapshot, error)       // group and members in one read transaction
	ListFor(ctx context.Context, u UserID, after GroupID, limit int) ([]Summary, error)
}
```

The rules are methods on `Snapshot` (`Remove(actor, target)`, `Add`, `SetRole` ...), so they are tested without a database.

## Rules

| Action | Who | Special cases |
|---|---|---|
| Add members | By `add_members_policy` | At most 1,024 in total. People already in the group are skipped. Unknown or deleted users: 400 |
| Remove a member | Admin | Not there: nothing changes, 204, but Redis is still written |
| Leave | The member | Last admin: the member who joined first becomes admin. Last member: the group is deleted |
| Change a role | Admin | The last admin cannot be made a member |
| Name, description | By `edit_info_policy` | |
| Policies | Admin | |

## Flows

**Every change**

1. Transaction: lock the group row, check the caller's role, apply the rule, raise `version`, write the outbox row, commit.
2. Write the whole member list to Redis with this version (`acl_put`), and `WAIT` in production.
3. Set `acl_synced_version`.
4. Answer. If step 2 fails: 503. The change is saved but not confirmed; the job or a repeat completes it.

A removal that changes nothing still runs steps 2 to 4, so a repeated request really confirms.

**`LoadGroupAcl`** (after a Redis miss): read the snapshot, `acl_put`, read the version again, and repeat if it has changed. `singleflight` per group, so many misses cause one load. A deleted group is written with no members.

**Create:** ask `UserService.CheckUsers` for the creator and all members, outside the transaction. Then create with the creator as admin.

**An account is deleted** (`user.events`): for each group of the user, run "leave" with an empty actor.

**Jobs:** outbox relay; write Redis for `acl_synced_version < version` every 5 seconds; compare all groups with Redis once a day; ask `CheckUsers` for all members once a day, and take out deleted ones.

## Failures

| What | Effect |
|---|---|
| PostgreSQL down | 503. Messages go on, because Chat reads Redis |
| Redis down | Changes are saved but answered with 503. Chat refuses group messages in this time, so nobody who was removed gets one |
| User down | No new groups or members; removing works |
| Kafka down | Events wait; the removal itself does not depend on them |

## Configuration

`MAX_GROUP_MEMBERS` `1024`, `REDIS_WAIT_REPLICAS`.

## Metrics

`group_changes_total{action,result}`, `group_acl_write_seconds`, `acl_unsynced_oldest_seconds`, `group_acl_loads_total`.

## Tests

- A table for each rule and role; 1,024 and 1,025 members; two people adding at once at 1,023.
- Last admin leaves, last member leaves.
- Remove while a reload with the old list is running: the member stays out.
- Stop after the commit: the job writes Redis.
- The same `Idempotency-Key` twice, also at the same time: one group.

## Build steps

1. Migrations, rules on `Snapshot`, store.
2. HTTP: create, read, list.
3. Members, roles, policies, with Redis.
4. `LoadGroupAcl`, `GetGroupNames`.
5. Outbox, `user.events`, jobs.
