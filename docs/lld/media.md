# Media service

Gives out temporary passes for uploading and downloading, decides how long files live, and passes the chat history to a new device. The files themselves never go through it.

**APIs:** the [Media part of the HTTP contract](../contracts/http-api.md#media-service); `MediaService` (`proto/media/v1/media.proto`).
**Data:** PostgreSQL [`media_db`](../contracts/storage.md#5-media_db); buckets `media` and `transfer`.
**Kafka:** reads `chat.media-links`, `user.events`. Sends `media.events` (outbox), `failed.media`.

```go
type ObjectStore interface {     // plain S3 calls through minio-go
	StartUpload(ctx context.Context, key string) (uploadID string, err error)
	PartURL(ctx context.Context, key, uploadID string, part int, size int64, ttl time.Duration) (string, error)
	Parts(ctx context.Context, key, uploadID string) ([]Part, error)
	Complete(ctx context.Context, key, uploadID string, parts []Part) error
	PutURL(ctx context.Context, key string, size int64, ttl time.Duration) (string, error)
	GetURL(ctx context.Context, key string, ttl time.Duration) (string, error)
	Size(ctx context.Context, key string) (int64, error)   // ErrNoObject
	Delete(ctx context.Context, key string) error          // no error if it is gone
}
```

## Flows

**Upload**

1. Check kind and size. Create the `files` row (`uploading`), then start the multipart upload and store its id. A repeat with the same key starts it if it is missing.
2. Sign the address of each part. `Content-Length` is part of the signature, so storage refuses any other size.
3. After an interruption, the app asks which parts arrived.
4. `complete`: list the parts in storage, check every number and size, complete, check the total size, set `ready`. If the object already exists with the right size, a repeat only sets `ready`.

**Links** (`chat.media-links`)

- `ADD`: insert the link; if the message id is already there with `removed_at`, leave it removed, and otherwise do nothing. For a new link set `last_sent_at` to the later of its value and `at_ms`, and clear `unlinked_at`.
- `REMOVE`: set `removed_at`; if there is no row, insert one that is already removed. If the file has no link left, set `unlinked_at`.

An admin's delete can arrive before the original's `ADD`; the removed row makes both orders end the same way.

**Deleting files:** every minute, up to 500 files that are not pinned and either were last sent more than 30 days ago, or lost their last link more than 1 hour ago. Set `deleted` first, then delete the object, then its links. Files in state `deleted` whose object may still exist are tried again. Uploads not completed after 7 days are aborted.

A file that was uploaded but never sent counts from its upload, so it also goes after 30 days.

**Download:** `ready` files only; an address for 15 minutes. `410 gone` otherwise.

**Asking the phone for a file:** store the request, find the user's phone with `UserService.ListDevices`, send `media.requested` with `Connection.Send`. If the phone was not reached, answer 409. When the phone calls `done`, send `media.ready`.

**History transfer**

| State | Next |
|---|---|
| `waiting` | The old phone scans the QR code of the new phone (`claim`): `running`. For a website it starts as `running` |
| `running` | Parts go from `uploading` to `ready` to `saved`. The object is deleted at `saved` |
| `uploaded` | The old phone has sent all. When all are `saved`, the new device calls `finish` |
| `closed` | Outcome `finished`, `skipped` or `expired`; event `transfer_closed` |

- Both devices must be active and belong to the same user, checked with `ListDevices`. A claim must come from the user's other phone.
- `complete` checks the object's size before `ready`.
- Each change sends `transfer.update` to the other device. A lost frame does no harm, because both can ask for the state.
- 10 parts at most wait in `uploading` or `ready`. This limits storage and slows a fast phone down.
- Every hour, transfers without any request for 7 days are closed as `expired` and their objects deleted. `device_removed` for either device closes them as `skipped`.

## Failures

| What | Effect |
|---|---|
| Storage down | Uploads and downloads fail; text messages work |
| PostgreSQL down | 503 |
| Media down | Text messages work; files wait on the phone |
| Kafka down | Links come later. No file is deleted too early, because 30 days count from the upload |

## Configuration

`S3_ENDPOINT` `minio:9000`, `S3_PUBLIC_ENDPOINT` `http://localhost:19000`, `S3_REGION` `us-east-1`, `S3_ACCESS_KEY`, `S3_SECRET_KEY`, `S3_USE_TLS`, `URL_TTL` `15m`, `FILE_TTL` `720h`, `UNLINKED_WAIT` `1h`.

Two clients are used: one for calls inside the network, and one that only signs addresses for the public name.

## Metrics

`media_uploads_total{kind,result}`, `media_upload_bytes_total`, `media_files_deleted_total{reason}`, `media_transfers_total{outcome}`, `media_transfer_parts_waiting`.

## Tests

- Sizes at and over each limit. Missing and wrong parts. `complete` twice and at the same time.
- Links: add twice; remove before add; two messages with one file, remove one, then the other.
- Deleting: 30 days with a fake clock; pinned; forwarded within the hour.
- Transfer: stop after each step, for both devices; another user's device is refused.
- Real storage in a container: upload in parts, wrong size refused, range download.

## Build steps

1. Migrations, `ObjectStore` with a container test.
2. Upload and download.
3. Links, deleting, `CheckFile`, pinning.
4. Transfer to a website.
5. Transfer to a new phone with the event.
6. Asking the phone for a file.
