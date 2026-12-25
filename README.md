# Chat App

The backend of a real-time chat and calling app: one-to-one and group messages, files, presence, push notifications, and audio and video calls. It is written in Go as eight microservices.

![Architecture](docs/architecture.png)

## The services

| Service | Job | Data |
|---|---|---|
| [Connection](services/connection) | Holds the WebSocket of every online device | Redis |
| [Chat](services/chat) | Sends, stores and delivers messages; ticks, edits, deletes, reactions | Cassandra |
| [User](services/user) | Login with a code, tokens, devices, profiles, blocks | PostgreSQL |
| [Group](services/group) | Groups, members and roles | PostgreSQL |
| [Presence](services/presence) | Online, last seen, typing | Redis |
| [Media](services/media) | Resumable uploads, downloads, copying chats to a new device | PostgreSQL, MinIO |
| [Call](services/call) | Ringing, answering, missed calls, passes for audio and video | Redis |
| [Notification](services/notification) | Push notifications and muted chats | PostgreSQL |

Services call each other with gRPC and share events through Kafka. Envoy is the gateway, ZooKeeper chooses the masters of Chat, and LiveKit and coturn carry the media of calls.

## How a message is kept safe

- Every user belongs to one shard, and each shard has one master Chat server at a time.
- A message is confirmed to the sender only after it is saved in Cassandra, together with the copies that still have to go to the other people in the chat.
- Each master has a number. Cassandra refuses writes with an old number, so a server that was paused and comes back cannot overwrite anything.
- The app may send a message again at any time: its id makes sure it is stored once.

The [low-level design](docs/LLD.md) explains each case.

## Run it

You need Docker with about 6 GB of memory, Go and Make.

```
make up          # build and start everything, and wait until it is healthy
make help        # everything else
```

The API is then at `http://localhost:18080`. No SMS or push is really sent: login codes and pushes can be read on local pages, see [deploy/README.md](deploy/README.md).

## Test it

```
make test               # unit tests with the race detector
make test-integration   # also tests with real databases, in containers
make e2e                # all services together, through the gateway
make e2e-chaos          # the same while servers are killed, paused and restarted
```

## Documents

- [High-level design](docs/HLD.md): requirements, scale and decisions
- [Low-level design](docs/LLD.md), and one page for [each service](docs/lld)
- Contracts: [HTTP](docs/contracts/http-api.md), [WebSocket](docs/contracts/websocket.md), [events](docs/contracts/events.md), [Redis](docs/contracts/redis.md), [storage](docs/contracts/storage.md)

## Status

1. **Design**: done.
2. **Backend**: done and tested on one machine.
3. **Load test on one server**: next.
4. **Deployment on AWS**: planned.
5. **Website and mobile app**: planned.
