# Chat App: High-Level Design

This document describes the design of Chat App, a real-time messaging and calling app for phones and the web. It covers what the system does, how well it must do it, how big it is designed to be, and how the parts work together.

"Chat App" is a working name. The final name and logo are not decided.

**Contents**

1. [Design statement](#1-design-statement)
2. [Functional requirements](#2-functional-requirements)
3. [Non-functional requirements](#3-non-functional-requirements)
4. [Scale estimation](#4-scale-estimation)
5. [System design](#5-system-design)

---

## 1. Design statement

Design a real-time messaging app with the same core features as WhatsApp for chat and calls, and its own name, logo and user interface. Users can message and call each other one-to-one or in groups, and messages are delivered reliably even when the receiver is offline.

| Part | Choice |
|---|---|
| Mobile app | React Native |
| Website | Linked to the phone app, same backend (framework not decided) |
| Backend | Go |
| Scope | Personal and group chat, audio and video calls |

The backend is the main focus of the project.

---

## 2. Functional requirements

### Features in version 1

| Area | Features |
|---|---|
| Account | Sign-up and login with phone number and OTP, logout, profile, linking devices, blocking a user, deleting the account |
| Contacts | Load contacts from the phone, see which of them have an account, start a chat from a contact |
| Conversations | Create, delete, mute, list with the most recent first |
| Messaging | Send, receive, view history (most recent first), reply, edit, delete, forward, search, @mentions |
| Rich messages | Emoji reactions, images, videos, GIFs, voice notes, documents |
| Groups | Create, add and remove members, leave, permissions, description |
| Message status | Sent, delivered, read |
| Presence | Online, last seen, typing |
| Calls | Audio and video, one-to-one and group, ringing, accept and decline, missed calls, call history |
| Delivery | Offline delivery, sync across devices, in-app and push notifications |

Users can see only the conversations they are part of.

### Agreed limits and behaviour

| Rule | Value |
|---|---|
| Sent | Single tick: the server has saved the message |
| Delivered | Double tick: the first of the receiver's devices has the message |
| Read | Blue double tick: the receiver has read the message |
| Ticks in a group | Change when every member has received or read the message |
| Group size | Up to 1,024 members |
| Group calls | Up to 32 people. Groups of up to 32 members ring; larger groups see a "Join call" option |
| Blocking a user | Applies to one-to-one chats and calls, not inside groups you share |
| Edit a message | Within 15 minutes of sending |
| Delete for everyone | Within 3 hours of sending, for senders and group admins |
| Delete a conversation | Removes only your own copy |
| Linked devices | Up to 3, plus the phone |
| Mute a chat | 8 hours, 1 week or always |

### Not in version 1

- End-to-end encryption
- Unread message count in the conversation list
- Cloud backup of chats
- Notifications on the website
- Choosing who can see your last seen
- An extra PIN to protect against a stolen SIM
- Banning accounts

---

## 3. Non-functional requirements

| Requirement | What it means here |
|---|---|
| Message order | Each person's messages appear in the order they sent them. Messages sent at the same time by different people can appear in any position. |
| Idempotency | A retry never creates a second message, edit, delete, reaction or notification. |
| Durability | A message with a single tick is never lost. |
| High availability and low latency | The app stays up and feels instant, even if some data is briefly out of date behind the scenes. |
| Consistency where it matters | Removing a group member and blocking a user take effect at once. Ticks, last seen and profile photos may be a few seconds late. |
| Scalability | The system grows by adding servers. |
| Fault tolerance | One failing part does not stop the rest. Chat works when calls are down. |
| Security | Data is encrypted in transit and in storage. Only members can read a conversation. OTP requests and messages are limited. |

### Targets

| Measure | Target |
|---|---|
| Availability | 99.99%, about 53 minutes of downtime a year |
| Message delivery, both users online | Under 500 ms |
| Opening a chat | Under 200 ms |
| Call audio and video delay, one way | Under 150 ms |
| Messages lost after a single tick | Zero |

---

## 4. Scale estimation

These are numbers to **design for**. The project itself will be built and tested at a much smaller scale. A day is rounded to 100,000 seconds to keep the arithmetic simple.

### Assumptions

| Assumption | Value |
|---|---|
| Daily active users | 2 billion |
| Messages sent per user per day | 20 |
| Average text message size | 500 bytes |
| Peak traffic | 5 times the average |
| Receivers per message, on average (because of groups) | 5 |
| Reads per message, on average | 2 |
| Messages that carry media | 10%, 1 MB on average |
| Users online at the same time | 20% of daily users |
| Calls | 1 per user per day, 5 minutes long |
| Copies of stored data | 3 |

### Traffic

| Measure | Calculation | Average | Peak |
|---|---|---|---|
| Messages sent | 2 billion × 20 = 40 billion a day | 400,000/s | 2 million/s |
| Message reads | 2 × messages sent | 800,000/s | 4 million/s |
| Deliveries | 5 × messages sent | 2 million/s | 10 million/s |
| Message copies written | 6 × messages sent (5 receivers + the sender) | 2.4 million/s | 12 million/s |
| Delivered and read updates | Up to 2 per delivery, before batching | 4 million/s | 20 million/s |
| Media uploaded | 4 billion files × 1 MB = 4 PB a day | 40 GB/s | 200 GB/s |
| Open connections | 20% of 2 billion | – | 400 million |
| Calls in progress | 2 billion × 300 s ÷ 100,000 s | 6 million | 30 million |

The system is heavy on both reads and writes, with about two reads for every message sent. Old chats are read from the user's own device, not the server (see [topic 7](#57-read-and-write-optimisation)). The servers mainly handle writes and deliveries.

### Storage

A message copy is deleted from the server once all of that user's devices have it, or after 30 days if they do not. Media files are kept for 30 days after they were last sent. Storage therefore levels off instead of growing every year.

**Messages**

```
One day of message copies   40 billion × 6 copies × 500 bytes  = 120 TB

Expected amount held        120 TB × 1 day                     = 120 TB
  with 3 stored copies                                         = 360 TB

Upper limit                 120 TB × 30 days                   = 3.6 PB
  with 3 stored copies                                         = 10.8 PB
```

The expected amount uses a further assumption: a copy waits **1 day on average** before all of that user's devices have confirmed it. The upper limit is the case where nothing is delivered for 30 days.

For comparison, keeping every copy forever would add 120 TB × 365 × 3 = about 131 PB a year.

**Message records.** After a message is deleted, the server keeps a small record with its ID, sender and time, used to stop duplicates and to check the edit and delete limits. Records are kept for 30 days after the message is deleted. Assuming 50 bytes per record:

```
One day of records          40 billion × 50 bytes              = 2 TB
Held for 30 days            2 TB × 30                          = 60 TB
  with 3 stored copies                                         = 180 TB
```

**Media**

```
One day of media            4 billion files × 1 MB             = 4 PB
Held for 30 days            4 PB × 30                          = 120 PB
  with 3 stored copies                                         = 360 PB
```

A file is stored once, however many people receive it. This is an approximate figure: files deleted for everyone go sooner, and files that are sent again stay longer.

Media is by far the largest part of the storage, which is why it has its own path through the system.

---

## 5. System design

### Architecture

```mermaid
flowchart TB
    subgraph clients["Clients"]
        web["<b>Website</b><br/>local database<br/>in the browser"]
        phone["<b>Mobile app</b><br/>local database<br/>with full history"]
    end

    subgraph public["Internet-facing"]
        lb["<b>Load balancer</b>"]
        gw["<b>API gateway</b>"]
        media["<b>File storage + CDN</b><br/>photos, videos,<br/>documents"]
        rtc["<b>Call media</b><br/>LiveKit for groups,<br/>TURN relay for 1:1"]
    end

    subgraph private["Private"]
        zk["<b>ZooKeeper</b><br/>shard list, masters"]
        conn["<b>Connection servers</b><br/>hold the WebSockets"]
        shard["<b>Chat shard</b>, one of many<br/>chosen by user_id<br/>1 master + 2 slaves,<br/>each with a local cache"]
        logic["<b>Other backend logic</b><br/>accounts, contacts,<br/>groups, files, calls"]
        pg[("<b>PostgreSQL</b><br/>users, groups,<br/>permissions, blocks")]
        redis[("<b>Redis</b><br/>device locations,<br/>presence, shared data,<br/>copy of members<br/>and blocks")]
        cass[("<b>Cassandra</b><br/>messages waiting<br/>for a device")]
        queue["<b>Notification<br/>queue</b>"]
    end

    sms["<b>SMS provider</b><br/>login codes"]
    push["<b>Google and<br/>Apple push</b>"]

    clients <-->|"WebSocket: messages,<br/>ticks, ringing"| lb
    clients -->|"HTTPS: login, profile,<br/>groups, contacts"| gw
    clients <-->|"encrypted<br/>files"| media
    clients <-->|"WebRTC audio<br/>and video"| rtc

    lb <--> conn
    gw --> logic
    zk -.->|"who is<br/>master"| shard
    conn <--> shard

    shard --> queue
    shard --> cass
    shard --> redis
    conn --> redis
    logic --> redis
    logic ---> pg
    logic --> sms
    queue --> push

    classDef client fill:#dbeafe,stroke:#1d4ed8,color:#111827
    classDef edge fill:#fef3c7,stroke:#b45309,color:#111827
    classDef server fill:#dcfce7,stroke:#15803d,color:#111827
    classDef store fill:#ede9fe,stroke:#6d28d9,color:#111827
    classDef ext fill:#f3f4f6,stroke:#4b5563,color:#111827
    classDef group fill:#f8fafc,stroke:#94a3b8,color:#111827
    class phone,web client
    class lb,gw,media,rtc edge
    class conn,logic,shard,zk,queue server
    class cass,redis,pg store
    class push,sms ext
    class clients,public,private group
```

The same diagram is available as an image: [architecture.png](architecture.png).

Clients use four separate paths, because each kind of traffic behaves differently:

| Path | Carries | Why it is separate |
|---|---|---|
| WebSocket, through the load balancer | Messages, ticks, typing, call ringing | Needs a connection that stays open so the server can send at any time |
| HTTPS, through the API gateway | Login, profile, groups, contacts, device linking | Ordinary requests with an answer |
| File storage and CDN | Encrypted photos, videos and documents | Far more data than text, and must not slow down chat |
| WebRTC | Live audio and video | Needs the lowest delay. One-to-one calls go directly between the two devices when possible |

| Component | Job |
|---|---|
| Connection servers | Hold the open connections, check logins, pass messages between devices and chat shards |
| Chat shards | Check, save, copy and deliver messages. Each user belongs to one shard |
| ZooKeeper | Keeps the list of shards and decides which server is the master of each |
| Cassandra | Messages that at least one device is still waiting for, and the small records kept for 30 days after deletion |
| PostgreSQL | The source of truth for users, groups, members, permissions and blocks |
| Redis | Which connection server each device is on, presence, the copy of members and blocks that chat shards check, and other data that many servers share |
| Notification queue | Sends pushes without making chat wait |

"Other backend logic" is drawn as one box on purpose. Splitting the backend into microservices is the next step of the project and is not decided in this document.

---

### 5.1 Message ordering

**Decision.** Every message carries its own unique ID (UUIDv7) and the ID of the previous message that device sent in the same chat.

- The server does not accept a message until the previous one has arrived. It asks the sender's phone to resend the missing one.
- If the earlier message was cancelled, the phone links the later one to the message before it.
- On the receiving side, a message that arrives early waits until the one before it arrives. If the earlier message is not available to that user, for example because they joined the group later or had blocked the sender, the new message is shown immediately.
- When the receiver has blocked the sender, the receiver's shard keeps only the message's ID. The check on the previous message therefore still works after the sender is unblocked.
- The server always keeps the last message ID of each device in each chat, even after older IDs are deleted. A chat that was quiet or blocked for months therefore continues without looking like a message is missing.
- A message's position in the chat is the time the server saved it. That time is always later than the time of the previous message from the same device.

**Why.** Users notice when one person's messages are out of order. They rarely notice the order of two messages sent by different people at the same moment.

**Trade-off.** There is no single strict order for a whole group. In return, a missing message holds back only its sender's later messages, and no single place has to number every message in a chat. Phone clocks are not used for ordering because they can be wrong.

### 5.2 Idempotency

**Decision.** The phone creates the message ID once, saves it before sending, and reuses it on every retry until it gets an acknowledgement (ack). The database refuses a second message with the same ID, and the sender gets the original ack again.

- Checking and saving are one step in the database, so two retries arriving together cannot both be saved.
- Edits, deletes and reactions have their own IDs and follow the same rule.
- The ID is kept for 30 days after the message itself is deleted, so a late retry is still recognised. The last ID of each device in each chat is kept without a time limit (see [topic 1](#51-message-ordering)).
- Receivers ignore a message they already have.
- The wait between retries grows, with some randomness, so that many phones do not retry together.

**Why.** On a mobile network the server may save a message while its ack gets lost. The phone then has to retry, and the retry must be harmless.

**Trade-off.** The "insert only if it does not exist" check in Cassandra is slower than a normal write. It is needed once per message. A retry that arrives after the 30 days would no longer be recognised.

### 5.3 Sharding key

**Decision.** Chat data is sharded by `user_id`. Each user's messages, including their copies of group messages, are in one shard. There is no shard for a group.

**Why.** A device that reconnects reads from one shard only. Each member's copy can be deleted as soon as that member has received it, without waiting for the rest of the group.

**Trade-off.** A message is written once per member instead of once. On average that is 6 copies, or 2.4 million writes per second instead of 400,000. Media is not copied: only the link is.

### 5.4 Consistency

**Decision.** A message is saved in one shard before the ack. All other copies are made in the background.

| | One-to-one chat | Group chat |
|---|---|---|
| Saved first | Receiver's shard | Sender's shard |
| Then | Ack (single tick) | Ack (single tick) |
| In the background | Copy to the sender's shard, for their other devices | Copy to each member's shard |

- The ack is sent only after 2 of Cassandra's 3 copies are saved.
- The background copy is saved as a task in the same step as the message, and retried until it succeeds. A crash after the ack cannot lose it.
- The sender sees the message at once from their device's own database, with a clock icon until the ack arrives.

**What must be exact, and what can be late**

| Exact | May be slightly late |
|---|---|
| Messages with a single tick | Copies on other devices and for group members |
| Reading messages that a device is waiting for (read from 2 of 3 copies) | Ticks |
| Group removal and blocking, checked before a message is saved or copied to a receiver | Last seen |
| Duplicate IDs | Profile photos |

**Membership and block checks** use the copy in Redis. If an entry is missing, it is loaded from PostgreSQL and put back. PostgreSQL stays the source of truth, and a removal or block is confirmed only after both are updated, so the copy is exact. Checking PostgreSQL itself would mean one query for every message, up to 2 million a second at peak.

**Blocking** applies to one-to-one chats and calls. In a group they share, both people still see each other's messages. In a one-to-one chat, a blocked sender still gets a single tick, but the receiver's shard keeps only the message's ID and nothing is delivered.

**Why.** Saving to one shard keeps sending fast. In a one-to-one chat, a single tick means the message is already waiting for the receiver. A group message can have 1,023 receivers, so it is saved once for the sender and copied afterwards.

**Trade-off.** There are two slightly different write paths. If 2 of the 3 Cassandra copies are down, new messages for that shard wait on the sender's phone: late, but not lost.

#### Sending a one-to-one message

```mermaid
sequenceDiagram
    participant A as Sender's phone
    participant C as Connection server
    participant S as Receiver's shard
    participant D as Cassandra
    participant B as Receiver's devices
    participant O as Sender's shard

    A->>A: Save locally and show with a clock icon
    A->>C: Message with its ID and previous ID
    C->>S: Forward, shard found from the receiver's user_id
    S->>S: Check block (Redis), duplicate ID and previous ID
    S->>D: Save message and copy task (2 of 3 copies)
    S-->>A: Ack, single tick
    par Deliver
        S->>B: Send through their connection servers (found in Redis)
        B-->>S: First device has saved it
        S-->>A: Delivered, double tick
    and Background copy
        S->>O: Copy for the sender's other devices
    end
```

#### Sending a group message

```mermaid
sequenceDiagram
    participant A as Sender's phone
    participant C as Connection server
    participant O as Sender's shard
    participant D as Cassandra
    participant M as Members' shards
    participant B as Members' devices

    A->>A: Save locally and show with a clock icon
    A->>C: Message with its ID and previous ID
    C->>O: Forward, shard found from the sender's user_id
    O->>O: Check membership (Redis), duplicate ID and previous ID
    O->>D: Save message and copy task (2 of 3 copies)
    O-->>A: Ack, single tick
    O->>O: Read the current member list (Redis)
    O->>M: Copy to each member, in batches per shard
    Note over O,M: Retried until every shard has its copies
    M->>B: Deliver to connected devices
    B-->>A: Delivered and read updates, passed on by the servers
    A->>A: Count updates and change the ticks
```

### 5.5 Cache

**Decision.** Each chat shard is a small group of servers: one master and two slaves, each with a local in-memory cache. The master handles the shard's reads and writes and sends cache updates to the slaves.

- **Invalidation:** save to Cassandra first, then update the cache. If the update fails, drop that entry.
- **Eviction:** least recently used (LRU), with a memory limit.
- **After a takeover:** the new master asks Cassandra once per user for anything newer than its last update. If it has nothing for a user, it loads from Cassandra and fills its cache.

**Why.** A user's requests always reach the same shard, so a local cache works without an extra network call. The cache is only a copy and can be thrown away at any time, so no two-phase commit is needed.

**Trade-off.** Three servers hold the same cache, so it uses three times the memory. Two slaves mean that one is still ready while the other is being updated. The check after a takeover is needed because a slave can be slightly behind without knowing it.

### 5.6 Database

| Data | Store | Why |
|---|---|---|
| Messages | Cassandra | Very fast writes, grows by adding servers, and returns messages in time order |
| Users, groups, members, permissions, blocks | PostgreSQL, split by user ID and group ID | Transactions and strict rules, such as group permissions |
| Which account a phone number belongs to | PostgreSQL, in a separate table split by phone number | Guarantees one account per number, and finds a number with one lookup |
| Device locations, presence, the copy of members and blocks, shared data such as profiles | Redis | Very fast, and shared by many servers |
| Photos, videos, documents | S3-type file storage | Made for large files |
| Chat history | The user's own device | See below |

**Message retention.** The server is not the permanent home of a chat. A copy of a message is deleted from the server once all of that user's devices have confirmed they saved it. A copy that a device is still waiting for after 30 days is deleted too. The phone keeps the full history in its local database.

**Why.** Storage stays limited instead of growing by about 131 PB a year, and old chats are not on the server if it is ever broken into. This matters more because there is no end-to-end encryption.

**Trade-off.** A lost phone means lost chats, because cloud backup is not in version 1. Deletes in Cassandra leave markers that slow down reads, so reads start after the last message the device received and skip them.

### 5.7 Read and write optimisation

**Writes**

- One save before the ack; all other copies run in the background.
- Copies for a group are sent in batches per shard.
- Files never pass through the chat servers.
- Delivered and read updates are batched.

**Reads**

- Old chats open from the device's own database, with no server request.
- The server mostly reads messages that a device is still waiting for, from its local cache first and then from Cassandra.
- Membership and block checks read Redis. PostgreSQL is read only if the entry is missing from Redis.

**Why.** Keeping history on the device takes those reads off the servers, and helps meet the 200 ms target for opening a chat.

### 5.8 Routing

**Decision.** Consistent hashing on `user_id` finds the shard. Each shard is placed at many points on the ring (virtual nodes) so that users are spread evenly.

- **Shard list:** ZooKeeper holds the live list of shards and their masters. A shard that no longer owns a user passes the request to the right one.
- **Connections:** devices connect to separate connection servers. Redis stores which connection server each device is on.
- **Network:** messages and requests enter only through the load balancer and API gateway. File storage with its CDN, the TURN relay and LiveKit also face the internet, because devices talk to them directly. They accept only devices with a temporary access pass. Connection servers, chat shards and databases are private.

**Why consistent hashing.** Going from 100 shards to 101 moves about 1% of users. With a plain `hash % N` it would be about 99%. A moved user costs little, because the new shard loads their data from Cassandra.

**Why separate connection servers.** Chat servers change often. If they held the connections, every restart would disconnect their users. A load balancer cannot do this job alone: it does not know which connection belongs to which user, and it cannot send each message to a different shard.

**Trade-off.** This adds one more step inside the data centre. These are typical values, not measurements of this system:

| Step | Estimated time |
|---|---|
| Sender's phone to the data centre | 50 to 100 ms |
| Load balancer | about 1 ms |
| Connection server to chat server | about 1 ms |
| Save in Cassandra | about 5 ms |
| Redis lookup and back out to the receiver's connection | about 3 ms |
| Data centre to the receiver's phone | 50 to 100 ms |
| **Total** | **about 110 to 210 ms** |

The target is 500 ms, and most of the time is spent on the mobile network. To keep the path short, devices and servers keep their connections open instead of creating one per message.

### 5.9 Connection and offline sync

**Decision**

- Each device keeps one connection open and sends small regular signals. It counts as offline when the connection closes or the signals stop.
- Messages for an offline device wait in the database. When it reconnects, it receives them in order, saves them and confirms.
- A message counts as delivered when the **first** of the user's devices has it. It is deleted from the server only after **all** of their devices have confirmed it.
- Reading a chat on one device marks it as read on the others.
- A new phone gets the chats from the old phone after scanning a QR code, using the same transfer as the website. Photos, videos and documents are copied in full, not as previews, and the old phone is logged out only after the copy finishes.

**Why.** A message is never deleted before it is safely stored on the user's side.

**Trade-off.** The old phone is needed to move chats to a new one.

```mermaid
sequenceDiagram
    participant S as Receiver's shard
    participant D as Cassandra
    participant N as Notification queue
    participant B as Receiver's phone

    S->>D: Save message
    Note over S,B: The phone is not connected
    S->>N: Ask for a push
    N->>B: Push notification (Google or Apple)
    Note over D: Waits up to 30 days
    B->>S: Reconnect and ask for new messages
    S->>D: Read everything after the last message this device received
    S->>B: Send the messages in order
    B->>B: Save to the local database
    B-->>S: Confirm
    alt All of the user's devices have confirmed
        S->>D: Delete the message, keep its ID, sender and time
    else Another device is still offline
        Note over D: Keeps waiting
    end
```

#### Linking a website

The website works like another device. It receives new messages directly from the server, even when the phone is off. Only the old chats come from the phone.

The history includes small previews of photos and videos, not the files themselves. If the user opens a file that is no longer on the server, the phone uploads it again. The phone has to be online for that.

```mermaid
sequenceDiagram
    participant W as Website
    participant S as Server
    participant P as Phone
    participant F as File storage

    W->>S: Ask to be linked
    S-->>W: QR code, or a code to type
    P->>S: Scan the QR code or type the code in the app
    S->>S: Link the website to the account
    S-->>W: Logged in
    loop Newest chats first, in small parts
        P->>S: Upload a part of the history, with previews
        S->>W: Pass it on
        W->>W: Save in the browser's database
        S->>S: Remove the temporary copy
    end
    Note over W,P: From now on both get new messages directly from the server
    opt The user opens a file that is no longer on the server
        W->>S: Ask for the file
        S->>P: Ask the phone for it
        P->>F: Upload the file again
        F-->>W: Download the file
    end
```

### 5.10 Group delivery and ticks

**Decision.** Each member gets their own copy of a group message. Each member's device sends "delivered" and "read" updates, and the servers pass them to the sender's devices. The **sender's device** stores and counts them:

- every member has received it on at least one device: double tick
- every member has read it: blue double tick

Updates are sent in batches, such as "read everything up to this message". The message is identified by its server save time and ID, because messages in a chat are not numbered. Members who leave are no longer counted, so a tick cannot get stuck. Blocking does not affect group messages, so a block between two members cannot hold back a tick either.

**Why.** Ticks keep working after the message is deleted from the server. If the sender is offline, the updates wait for them.

**Trade-off.** One message to a full group can cause up to 2,046 updates (2 for each of 1,023 members). Batching brings this down, and ticks may be a little late.

### 5.11 Edit and delete

**Decision.** An edit or delete is sent like a normal message and carries the ID of the original message.

| Case | What happens |
|---|---|
| Edit | The app replaces the original in the same place and shows "edited" |
| Delete for everyone | The app shows "This message was deleted", or "Deleted by admin" |
| Receiver is offline | They see the final version when they reconnect |
| The change arrives before the original | The app keeps it and applies it when the original arrives |
| An edit and a delete together | The delete always wins |
| Two edits together | The one the server saved later wins |
| Time limits | Checked by the server: 15 minutes for an edit, 3 hours for a delete |
| The message was forwarded | The forwarded copy is a separate message and stays |

**Why.** One delivery path handles messages, edits and deletes, so offline devices and retries need no special treatment. The server checks the limits because a phone's clock can be changed. It can do so after the message is gone, because it keeps the ID, sender and time.

**Trade-off.** A device that is offline keeps showing the old text until it reconnects.

### 5.12 Media

**Decision.** The phone encrypts the file and uploads it directly to file storage. The message is sent after the upload finishes and contains the link, the key and a small blurred preview.

| Rule | Value |
|---|---|
| Maximum size | Documents 2 GB, videos 100 MB, photos and voice notes 16 MB |
| Interrupted upload | Continues from where it stopped |
| Quality | Photos and videos are compressed, with an HD option |
| Automatic download | Photos on mobile data, everything on Wi-Fi. Users can change this |
| Kept for | 30 days after the file was last sent, or less if no message uses it |
| GIFs | From GIPHY |
| Old files on a newly linked website | Only previews are sent with the history. The phone uploads a file again when asked, if it is no longer on the server |

One stored file can be linked to many messages. Deleting a message for everyone removes only its own link. The file is deleted when no links are left.

**Why.** Media is about 200 times the size of the text messages, so it must not pass through the chat servers. One stored file, served from copies near the users (CDN), lets a large group download the same video quickly. A download needs a temporary access pass, and the file is useless without the key.

**Trade-off.** The message waits for the upload. This is not end-to-end encryption: the server can read the key while the message is stored.

```mermaid
sequenceDiagram
    participant A as Sender's phone
    participant F as File storage and CDN
    participant S as Chat servers
    participant B as Receiver's phone

    A->>A: Compress, encrypt and make a blurred preview
    A->>F: Upload in parts
    Note over A,F: Continues if interrupted
    F-->>A: Upload finished
    A->>S: Message with link, key and preview
    S-->>A: Ack, single tick
    S->>B: Deliver the message
    B->>B: Show the blurred preview
    B->>F: Ask for the file
    F-->>B: Encrypted file
    B->>B: Unlock with the key and show it
```

### 5.13 Calls

**Decision.** Calls use WebRTC.

| | How it works |
|---|---|
| Ringing, accept, decline | Sent through the connection servers. A push wakes a phone whose app is closed |
| One-to-one call | The two devices connect directly. A TURN relay is used if they cannot |
| Group call, up to 32 people | Everyone sends one stream to a LiveKit media server, which passes it to the others |
| Ringing in a group | Groups of up to 32 members ring. Larger groups see a "Join call" option, and the first 32 people can join |
| Several devices ringing | The first to answer wins and the others stop |
| Blocked users | A blocked person cannot call you |
| Slow internet | The media server can send lower-quality video |
| Missed calls and history | History is stored on the phone. A missed call waits on the server like an undelivered message |

On the website, a call rings only while the page is open.

**Why.** A direct connection has the lowest delay. It does not work for large groups: with 32 people, each phone would have to upload its video 31 times.

**Trade-off.** Group calls need media servers to run. LiveKit is open source and written in Go, so the project does not have to build one.

### 5.14 Notifications and presence

**Notifications**

- A connected device gets the message directly, with a small banner if another chat is open.
- A device that is not connected gets a push through Google (Android) or Apple (iPhone).
- Notifications are grouped by chat, and disappear when the chat is read on another device.
- If a message is deleted, its text disappears from the notification. Users can also hide message text completely.
- A chat can be muted for 8 hours, 1 week or always.
- The website shows no notifications.

**Presence**

- Online is set when the app opens. Last seen is saved when it closes. Typing is never saved.
- Updates go only to people who have that chat open.

**Why.** With 400 million people online, sending every change to all of a user's contacts would create a huge number of updates that nobody is looking at.

**Trade-off.** Presence can be a few seconds late.

### 5.15 Search

**Decision.** Full-text search runs on the device. The phone uses SQLite's built-in search (FTS5). The website uses a small search library in the browser.

Users can search message text (in all chats or one chat), contact and group names, and document file names. Edits and deletes also update the search index.

**Why.** The server does not keep delivered messages, so it has nothing to search. A server-side engine such as Elasticsearch would need its own copy of every chat, which would undo the decision to delete them. Searching on the device also works offline.

**Trade-off.** The website finds only the chats that were sent to it, and typing mistakes are not corrected.

### 5.16 Login and security

**Login**

| Rule | Value |
|---|---|
| Phone app | Phone number and SMS OTP. Stays logged in until logout |
| Website | QR code, or a code typed into the phone app. Logs out after 7 days without use |
| OTP | Valid for 5 minutes, at most 3 an hour for each number |
| Sending | Twilio Verify makes, sends and checks the code. The limits in this table stay ours |
| Demo | Optional. Numbers that nobody can own (+1 xxx 555 01xx) get their code in the app instead of an SMS |
| Wrong OTP | 3 tries, then a wait of 5 minutes, 1 hour, 12 hours, and 24 hours after that |
| Who has to wait | The device that is trying, so wrong guesses on one device do not make the real owner wait |
| New phone | Logs out the old phone. If chats are being moved, this happens after the copy finishes |
| Logged-out phone | Counts as offline: its messages are kept for 30 days |
| Phone not used for 14 days | Linked websites are logged out |
| Removing a device | The phone can log out any device. The website can log out only itself |

**Protection**

- All traffic is encrypted, and so is stored data.
- Every connection needs a valid login. The user ID always comes from the login, never from the message.
- Only members can read a conversation.
- A user can send 60 messages a minute, and then has to wait for a short time. Accounts are not banned.
- People who are not in your contacts can message you, and you can block them.
- Deleting an account removes its data from the server and from the user's own devices. Messages on other people's devices stay.

**Trade-off.** There is no end-to-end encryption, so the server can read a message while it is stored. Short retention limits how much is exposed. Without an extra PIN, someone with a stolen SIM could take over an account, but would not see its old chats.

**Known limitation.** The limit of 3 OTPs an hour is per phone number. Someone else can use them up, and the owner then cannot log in on a new phone for up to an hour. A phone that is already logged in is not affected. This is accepted for version 1.

**Demo accounts are open.** Anyone can log in with a demo number, so nothing in such an account is private. Demo login is off unless it is switched on.

### 5.17 Failure handling

**Decision.** Every part that holds data has more than one copy, and the copies are spread across 3 nearby data centres. ZooKeeper runs on 3 servers and decides which server is the master of each shard.

| What fails | What happens |
|---|---|
| The phone loses its connection | The message waits with a clock icon and is sent again with the same ID |
| An ack is lost | The retry gets the same ack |
| A connection server | Its devices reconnect to another one after a random few seconds, and wait longer after each failed try |
| A chat shard's master | A slave takes over after about 10 seconds without a signal. New messages wait on the phones until then |
| A master that wakes up late | Each new master has a higher number, and older ones are ignored. A master that loses contact with ZooKeeper stops at once |
| 1 of 3 Cassandra copies | Nothing changes |
| PostgreSQL | A standby takes over. Chat is not affected, because members and blocks are always checked in Redis. Sign-ups, blocks and group changes wait |
| 1 of 3 ZooKeeper servers | Nothing changes |
| 2 of 3 ZooKeeper servers | Every master stops, so chat stops. New messages wait on the phones |
| Redis | A standby takes over. If its data is lost, connection servers register their devices again, and members and blocks are loaded from PostgreSQL the first time each is needed |
| The push service | No push is shown. The message arrives when the app opens |
| A group call's media server | The app shows "Reconnecting", and the call moves to another running media server |
| One slow part, such as notifications | It has its own queue, so chat does not wait for it |
| Traffic at 5 times the average | More servers are added. Until they are ready, typing, online status and group copies may be late |
| One data centre | The other two continue |
| Two or all three data centres | Chat stops. The app shows "Connecting". Old chats still open, and new messages wait on the phone |

**Why the PostgreSQL rule is safe.** While PostgreSQL is down, nobody can be removed or blocked. Every earlier removal or block is already in Redis, because it is confirmed only after both are updated.

**Trade-off.** A master that cannot reach ZooKeeper stops even if it is otherwise healthy. This prevents two masters, but chat depends on ZooKeeper: it survives one failed ZooKeeper server, not two. This is accepted, because messages wait on the phones and are not lost.

### 5.18 Contacts

**Decision.** The phone finds out which of its contacts use the app by sending their phone numbers to the server.

1. The phone asks the user for permission to read contacts.
2. It uploads the phone numbers only, not the names.
3. The server answers with the numbers that have an account.
4. The app shows those people with the names from the user's own address book, and the user can start a chat with any of them.

| Rule | Value |
|---|---|
| Numbers without an account | The server keeps nothing about them |
| A contact joins later | Appears the next time the phone checks: once a day, or when the contacts screen is opened |
| After the first upload | The phone sends only changes, plus the numbers that had no account yet |
| Website | Cannot read the phone's contacts. The phone sends it the names together with the chat history |
| Limit | Each account can check up to 5,000 phone numbers a day |

There are no friend requests. People who are not in your contacts can message you, and you can block them (see [topic 16](#516-login-and-security)).

**Why.** Keeping nothing about people who never signed up is more private and simpler to build. The daily limit stops someone from checking every possible number to find out who uses the app.

**Trade-off.** A contact who joins later can take up to a day to appear, and the phone has to send the numbers without an account again at each check.

---

## What comes next

1. Split the backend into microservices, based on this design.
2. Write the low-level design (APIs, data models, code structure) together with the code.
3. Deployment and operations.
