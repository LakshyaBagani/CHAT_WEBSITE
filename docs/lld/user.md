# User service

Accounts, login, tokens, devices, profiles, blocks and contact matching.

**APIs:** the [User part of the HTTP contract](../contracts/http-api.md#user-service); `UserService` (`proto/user/v1/user.proto`).
**Data:** PostgreSQL [`user_db`](../contracts/storage.md#3-user_db); Redis `acl:user:*`, `profile:*`, `link:*`, `dev:otp:*`.
**Kafka:** sends `user.events` (outbox), `failed.user`. Reads `media.events`.

## Packages

`internal/login` (OTP, sessions, tokens), `internal/device` (devices, linking), `internal/account` (profile, blocks, contacts, deletion), `internal/postgres`, `internal/redisstore`, `internal/sms`, `internal/events`, `internal/httpapi`, `internal/grpcapi`.

```go
type SMSSender interface { Send(ctx context.Context, to Phone, text string) error }
// sms.Twilio: a real HTTP sender, tested against httptest.
// sms.Verify: Twilio Verify. It is a CodeProvider: it makes, sends and checks the code itself.
type CodeProvider interface { Start(ctx, to) error; Check(ctx, to, code) (bool, error) }
// sms.DevOutbox: writes dev:otp:{phone}; the admin port serves GET /dev/otp?phone= . Only with APP_ENV=dev.

type ChatDevices interface {
	RegisterDevice(ctx context.Context, u UserID, d DeviceID, k DeviceKind, inheritFrom *DeviceID) error
}
```

## Flows

**Ask for an OTP**

1. Parse the number (`phonenumbers`, E.164). Refuse if this install must wait.
2. In one transaction, with an advisory lock on the number: count the codes of the last hour; refuse at 3; store the challenge with a hashed code. Old unused codes of the same number and install end.
3. Send the SMS after the commit, once. If that fails, answer 503. The code still counts, so a broken provider cannot be used to send without a limit.

With a `CodeProvider`, the stored challenge has no hash yet, and step 3 asks the provider to send its own code. With `DEMO_LOGIN`, a fictional number (+1 xxx 555 01xx) gets a code made here, in the answer as `demo_code`, and no SMS.

**Check an OTP**

0. Only if the challenge has no hash: ask the provider, before the transaction. A right code stores its hash, because the provider accepts a code once and the app may repeat the request. A wrong one is counted in step 2. If the provider is down, answer 503 and count nothing. Twilio keeps one code for a number for 10 minutes and allows 5 guesses for it on all devices together; after that the answer is `expired`, also for the owner, until the 10 minutes are over.
1. Lock the challenge row. It must belong to this `install_id` and be younger than 5 minutes.
2. Wrong code: count it. At the third, end the challenge and set the wait for this install: 5 minutes, 1 hour, 12 hours, then 24 hours each time. A correct code resets the count.
3. Right code, in one transaction: mark it used; find the user by number, or create the user and the number; create the device as `pending` with `challenge_id`. A deleted account's number is free, so it gives a new user.
4. `Chat.RegisterDevice`, with the previous phone to inherit from.
5. In one transaction: device `active`; create the session; event `device_linked`. Without `keep_old_phone`, the old phone first becomes `removed` (also if it was `logged_out`), with event `device_removed`. With it, the new phone is `incoming`.
6. Answer with the tokens.

A repeat with the same challenge, install and right code within 5 minutes finds the device by `challenge_id` and goes on where it stopped, with new tokens.

Writing the new user also writes `acl:user:{id}`.

**Refresh:** check the token's HMAC, then lock the session row and compare generations.

| Token's generation | Do |
|---|---|
| Current | Raise `generation`, set `rotated_at` and `last_active_at`; a website gets 7 more days. Answer with the new token |
| One lower, `rotated_at` less than 60 s ago | Change nothing. Answer with the current token and a new access token |
| Lower, otherwise | Remove the device, reason `TOKEN_REUSED`; 401 |
| HMAC wrong, no session, or expired | 401 |

The 401 `session_ended` has `reason`: `logged_out`, `removed`, `account_deleted` or `expired`.

**Link a website**

1. The website creates a session: random `secret`, 8-character code from 32 letters, 3 minutes, in Redis.
2. The phone approves with the QR text or the code. More than 5 wrong codes in 10 minutes: refused.
3. In one transaction, with the user row locked: fewer than 3 active websites, else `too_many_devices`; device `pending` with `link_id`.
4. `Chat.RegisterDevice`; device `active` with the event; Redis session `approved`.
5. The website's waiting request (it checks every 500 ms) sees this, and gets a session and cookies. Only someone with `secret` can get them.
6. The phone starts the history transfer with Media.

**Remove a device:** state `removed`, session deleted, event. A phone's logout gives `logged_out` and `device_logged_out` instead.

**New phone finished copying** (`media.events`, `transfer_closed`, `to_kind` phone): in one transaction the old phone becomes `removed`, the new one is no longer `incoming`, event. Nothing happens if that is already so.

**Block and unblock:** in one transaction change the row, raise `acl_version`, event `blocks_changed`. Then write Redis and set `acl_synced_version` (never lower than it is). Answer 204 only after that, otherwise 503. `LoadUserAcl` writes, reads the version again and repeats if it has changed.

**Contacts:** count the numbers of the request for today in one `INSERT ... ON CONFLICT DO UPDATE ... WHERE` statement, refuse above 5,000, then look the numbers up. Nothing else is stored.

**Change the profile:** a new photo is first checked with `Media.CheckFile`: finished, a profile photo, and this user's. If not, 400 and nothing is saved.

**Delete the account:** check the OTP; in one transaction set `deleted`, clear the profile, delete number, devices, sessions, blocks and contact counts, raise `acl_version`, event `user_deleted`. Then write Redis (`_s` = `deleted`) and answer. Each service deletes its own part.

**Background jobs** (each under an advisory lock, so one server runs it)

| Job | Every |
|---|---|
| Outbox relay | when woken, at least every second |
| Write Redis for rows with `acl_synced_version < acl_version` | 5 seconds |
| Remove devices that are still `pending`, and websites that never got a session, after 10 minutes | 1 minute |
| Remove websites not used for 7 days, and all websites of a phone not used for 14 days | 1 hour |
| Delete old codes, waits and contact counts | 1 hour |
| Compare all active users with Redis, 500 at a time | 1 day |

## Failures

| What | Effect |
|---|---|
| PostgreSQL down | 503 for login and changes. `LoadUserAcl` fails, so Chat works as long as Redis has the entry |
| Redis down | Blocks answer 503 "not confirmed"; login works; linking does not |
| Chat down | A login stays `pending`; the app tries again |
| Media down | A new profile photo answers 503; the rest of the profile can change |
| Kafka down | Events wait in the outbox |

## Configuration

`JWT_KEYS_DIR`, `ACCESS_TOKEN_TTL` `10m`, `OTP_PEPPER` and `REFRESH_KEY` (secrets), `SMS_SENDER` `dev`, `twilio` or `twilio_verify`, `TWILIO_VERIFY_URL`, `TWILIO_VERIFY_SERVICE`, `TWILIO_API_KEY`, `TWILIO_API_SECRET` (secret), `DEMO_LOGIN` `false`, `TWILIO_BASE_URL`, `TWILIO_ACCOUNT_SID`, `TWILIO_AUTH_TOKEN`, `TWILIO_FROM`, `COOKIE_SECURE` (`true`; Chrome and Firefox accept it on localhost), `CONTACT_CHECKS_PER_DAY` `5000`.

## Metrics

`user_otp_sent_total{result}`, `user_login_total{result}`, `user_refresh_total{result}`, `user_devices_removed_total{reason}`, `user_contact_checks_total`, `acl_unsynced_oldest_seconds`.

## Tests

- OTP: 3 and 4 an hour, 5:00 and 5:01, third wrong try, all waits, another install with the right code is refused, two correct checks at once give one device.
- Two sign-ups with one number at once: one account.
- Refresh: lost answer, two at once give the same token, copied token.
- Linking: 3 and 4 websites, also at the same time; stop after each step and repeat.
- Block: Redis fails after the commit, no 204; the job repairs it; an older reload changes nothing.
- No log line contains a number, code or token.

## Build steps

1. Migrations, store, keys, token signing, JWKS.
2. OTP with the dev outbox; verify with a fake Chat; refresh; logout.
3. Envoy in front: login works from outside.
4. Outbox relay and events.
5. Profiles, blocks, `LoadUserAcl`, `CheckUsers`, `GetProfiles`, `ListDevices`.
6. Linking, device list, removal, jobs.
7. Contacts, account deletion, Twilio sender.
