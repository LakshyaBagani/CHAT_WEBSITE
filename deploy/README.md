# Local setup

`make up` starts everything and waits until it is healthy. `make help` lists the rest. Ports, images and memory limits are in the [low-level design, section 11](../docs/LLD.md#11-ports-and-local-setup).

| Path | What |
|---|---|
| `compose.yaml` | The ready-made parts, and the profile `observability` |
| `service-base.yaml`, `services/*.yaml` | Our own services: what they share, and one file for each |
| `image/` | One Dockerfile for all services, and the health check inside the image |
| `envoy/envoy.yaml` | The gateway. All routes are there already |
| `postgres/`, `bookkeeper/`, `kafka/`, `minio/` | Databases, logins, settings of the bookies, topics and buckets, checked at each `make up` |
| `.env`, `keys/` | Random secrets and the signing key. Made by `make up`, ignored by git |

If `.env` is lost while the data is still there, the passwords no longer fit: run `make reset`, which deletes all local data. Do not delete the volumes of ZooKeeper or of the bookies alone: ZooKeeper says which logs belong to which shard.

## Login codes and pushes

Nothing is really sent locally:

- The last login code of a number: `http://localhost:19106/dev/otp?phone=%2B14155550123`
- The last 100 pushes: `http://localhost:19110/dev/pushes`

## Finding out what went wrong

Every part writes what failed and what was slow to its log: `make logs`, or `make logs s=gateway` for one. With `make obs-up` the lines of our own services are in Grafana too.

| Container | Lines about |
|---|---|
| `gateway` | Answers with status 400 or more, answers that broke off, and requests of 1 second or more. A WebSocket only if it was refused |
| Our services | [Failed and slow requests](../docs/LLD.md#8-observability), and calls to other systems. `LOG_SLOW_MS=200 make up` changes what counts as slow |
| `postgres` | Statements of 500 ms or more, and waits of 1 second or more for a lock |
| `bookie-1` to `bookie-4`, `bridge-1` to `bridge-3` | Lost connections, bookies that were replaced, and logs that were closed for a new master. Chat itself writes a line when it opens the log of a shard, and when it had to stop it |

No line has the values: ids in a path become `*`, and those in a statement `$1` or `?`. The lines of the gateway are JSON:

- **`flags`** says why the gateway gave up: `UpstreamRequestTimeout` (the service was too slow), `UpstreamConnectionFailure` and `NoHealthyUpstream` (it is not there), `UpstreamOverflow` (too many connections or requests for the gateway's own limit), `RateLimited`. With `-` and the `reason` `via_upstream`, the service answered this itself.
- **`status` 0:** the client left before there was an answer.
- **`time`** is when the request began. Envoy writes the lines up to 10 seconds late.
- **`traceparent`** is there if the client sent this header. The trace id in it is the `trace_id` in the lines of the services.

## Adding a service

**1. The module.** `services/<name>/` with `cmd/<name>/main.go`, added to `go.work`. Images are built without the workspace, so `go.mod` names the two local modules:

```
require (
	github.com/LakshyaBagani/CHAT_WEBSITE/proto v0.0.0
	github.com/LakshyaBagani/CHAT_WEBSITE/shared v0.0.0
)

replace (
	github.com/LakshyaBagani/CHAT_WEBSITE/proto => ../../proto
	github.com/LakshyaBagani/CHAT_WEBSITE/shared => ../../shared
)
```

**2. The containers.** `deploy/services/<name>.yaml`; the Makefile finds it by itself. Paths are relative to `deploy/`.

```yaml
services:
  group:
    extends: { file: service-base.yaml, service: base }
    image: chatapp/group
    build: { args: { SERVICE: group } }
    environment: &env
      SERVICE_NAME: group
      INSTANCE_ID: group-1
      POSTGRES_DSN: postgres://group_service:${GROUP_DB_PASSWORD}@postgres:5432/group_db
      REDIS_ADDR: redis:6379
      REDIS_PASSWORD: ${REDIS_PASSWORD}
      GOMEMLIMIT: 80MiB
    ports: [127.0.0.1:19107:9100]
    mem_limit: 96m
    depends_on:
      group-migrate: { condition: service_completed_successfully }
      kafka-init: { condition: service_completed_successfully }
      redis: { condition: service_healthy }

  group-migrate:
    extends: { file: service-base.yaml, service: base }
    image: chatapp/group
    build: { args: { SERVICE: group } }
    command: [migrate]
    environment: *env
    restart: "no"
    healthcheck: { disable: true }
    mem_limit: 64m
    depends_on:
      postgres-init: { condition: service_completed_successfully }
```

- **Migrations** are files inside the program (`embed`). `/service migrate` runs them and exits. The container's name must end in `-migrate`, because `make up` accepts only those and `-init` as finished.
- **Health:** the image asks `/readyz` on port 9100, which `telemetry.Admin` serves.
- **Several servers** (Chat, Connection): one entry for each, named `chat-1`, `chat-2` and so on, with `networks: { default: { aliases: [chat] } }`. The gateway, gRPC (`dns:///chat:9090`) and Prometheus find all of them by the alias.
- **The signing key:** `volumes: [./keys:/keys:ro]`.

| Admin port on the host | Service |
|---|---|
| 19101 to 19103 | chat-1 to chat-3 |
| 19104, 19105 | connection-1, connection-2 |
| 19106 to 19111 | user, group, presence, media, notification, call |

**3. Secrets.** Add the name to `.env.example` without a value. The next `make up` fills it.

**4. Tests.** Unit tests run with `make test`. Tests with containers start with `//go:build integration`, use `shared/testkit` and run with `make test-integration`. With all services running, `make e2e` tries them together through the gateway, and `make e2e-chaos` does so while containers are killed, stopped and paused.

**5. Metrics.** Prometheus and the dashboard "Services" find the service by its name. Add its own alerts to `observability/alerts.yaml`.
