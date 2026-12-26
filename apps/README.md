# Apps

The clients of Chat App, in TypeScript.

| Folder | What it is |
|---|---|
| [core](core) | Everything but the views: login, the live connection, sending and receiving, encrypted files, calls and copying chats to a new device. The website and the phone app share it |
| [web](web) | The website, in React. It is linked from the phone app |
| [mobile](mobile) | The phone app for iOS and Android, in React Native with Expo. It has its own lockfile |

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

## Phone app

It has native code, so it does not run in Expo Go. You need Node 22.13 or newer, and Xcode with CocoaPods for iOS, or JDK 17 and the Android SDK for Android.

```
cd apps/mobile
npm install
npm run typecheck && npm test
npm run ios                        # iPhone simulator
npm run ports && npm run android   # Android emulator that is already running
```

`EXPO_PUBLIC_GATEWAY` sets the address of the gateway. In a development build it is `http://localhost:18080`. A release build must be given one, and on Android it uses plain `http` only if that address does.

`EXPO_PUBLIC_DEMO=1` shows "Try the demo without a phone number" on the login page. The backend needs `DEMO_LOGIN=true` for it.

- Log in with any number, such as +1 415 555 0123. The code is on `http://localhost:19106/dev/otp?phone=%2B14155550123`.
- To link the website, open Settings, Linked devices, Link a device. A simulator has no camera, so type the code.
- Tokens are in the key chain. Chats are in SQLite, with full text search.
- Not connected yet: push notifications (they need Apple and Google accounts) and GIF search (it needs a GIPHY key).
