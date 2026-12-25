# Apps

The clients of Chat App, in TypeScript.

| Folder | What it is |
|---|---|
| [core](core) | Everything but the views: login, the live connection, sending and receiving, encrypted files, calls and copying chats to a new device. The website and the phone app share it |
| [web](web) | The website, in React. It is linked from the phone app |

The core follows the [WebSocket](../docs/contracts/websocket.md) and [HTTP](../docs/contracts/http-api.md) contracts. Each platform gives it a database, a place for files, encryption and a WebSocket (`core/src/platform.ts`).

- A message is saved on the device before it is sent, and it keeps its id on every retry, so it is stored once.
- The app confirms a message to the server only after its own database has it.
- Files are encrypted on the device in chunks of 1 MiB (AES-256-GCM, a new key for each file).

```
npm install
npm run typecheck
npm test             # unit tests
npm run test:live    # against the local backend: run "make up" first. The website's tests use Chrome
```

## Website

```
npm run dev -w @chat/web    # http://localhost:3000
```

The page passes `/v1` on to the local gateway (`CHAT_GATEWAY`, by default `http://localhost:18080`), so the login cookies belong to the page's own address. Use port 3000, because the backend accepts only that origin, and Chrome, Edge or Firefox: Safari does not keep secure cookies on localhost.

- Tokens are in cookies that scripts cannot read. Chats are in IndexedDB and are deleted at logout.
- Search runs in the browser, in an index in memory.
- One tab works at a time. A second tab takes over.
