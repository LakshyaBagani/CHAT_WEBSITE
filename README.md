# Chat App

A real-time chat and calling app: one-to-one and group messages, files, presence, and audio and video calls. The backend is eight microservices in Go. The clients are a website in React and an iOS and Android app in React Native.

![Architecture](docs/architecture.png)

## The services

| Service | Job | Data |
|---|---|---|
| [Connection](services/connection) | Holds the WebSocket of every online device | Redis |
| [Chat](services/chat) | Sends, stores and delivers messages; ticks, edits, deletes, reactions | Apache BookKeeper |
| [User](services/user) | Login with a code, tokens, devices, profiles, blocks | PostgreSQL |
| [Group](services/group) | Groups, members and roles | PostgreSQL |
| [Presence](services/presence) | Online, last seen, typing | Redis |
| [Media](services/media) | Resumable uploads, downloads, copying chats to a new device | PostgreSQL, MinIO |
| [Call](services/call) | Ringing, answering, missed calls, passes for audio and video | Redis |
| [Notification](services/notification) | Push notifications and muted chats | PostgreSQL |

Services call each other with gRPC and share events through Kafka. Envoy is the gateway, ZooKeeper chooses the masters of Chat and names their logs, and LiveKit and coturn carry the media of calls.

The clients are in [apps](apps): the [website](apps/web), the [phone app](apps/mobile), and the [core](apps/core) that both share.

## How a message is kept safe

- Every user belongs to one shard, and each shard has one master Chat server at a time.
- A message is confirmed to the sender only after two servers of BookKeeper have it on their disks, together with the copies that still have to go to the other people in the chat.
- Each master has a number. A new master first closes the log of the old one, and BookKeeper then refuses everything that the old one still writes. So a server that was paused and comes back cannot overwrite anything.
- The app may send a message again at any time: its id makes sure it is stored once.

**Storage.** BookKeeper keeps logs that are only added to. Chat sends many changes in one entry, keeps the state of each user in memory or on its own disk, and builds it again from the log. [How Chat saves](docs/lld/journal.md) explains the rules. An earlier version used Cassandra; the [old report](CASSANDRA_WRITE_OPTIMIZATION_REPORT.md) is kept as history.

The [low-level design](docs/LLD.md) explains each case.

## Run it

You need Docker with about 9 GB of memory, Go, Make, and Java 17 with Maven for the bridge to BookKeeper.

```
make up          # build and start everything, and wait until it is healthy
make help        # everything else
```

The API is then at `http://localhost:18080`. No SMS or push is really sent: login codes and pushes can be read on local pages, see [deploy/README.md](deploy/README.md).

Then start the clients: see [apps/README.md](apps/README.md).

## Test it

```
make test               # unit tests with the race detector
make test-integration   # also tests with real databases, in containers
make e2e                # all services together, through the gateway
make e2e-chaos          # the same while servers are killed, paused and restarted
make load               # 2 users for 5 minutes, with every message checked
```

The [load test](test/load/README.md) plays from 2 to more than 100,000 users, finds out where the backend becomes too slow, and proves that no message is lost. It runs on one computer for a try, and [on AWS](deploy/aws/README.md) for real numbers.

## Documents

- [Clients](apps/README.md): the website and the phone app
- [High-level design](docs/HLD.md): requirements, scale and decisions
- [Low-level design](docs/LLD.md), one page for [each service](docs/lld), and [how Chat saves](docs/lld/journal.md)
- Contracts: [HTTP](docs/contracts/http-api.md), [WebSocket](docs/contracts/websocket.md), [events](docs/contracts/events.md), [Redis](docs/contracts/redis.md), [storage](docs/contracts/storage.md)

## Status

1. **Design**: done.
2. **Backend**: done and tested on one machine.
3. **Website and phone app**: done and tested on one machine. Push notifications on the phone are not connected yet.
4. **Load test**: the tool and the setup for AWS are ready. The run on AWS is next.
