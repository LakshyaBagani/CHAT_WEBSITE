# Fewer heavy writes in Cassandra

**The question.** One message needs many conditional batches in Cassandra ("heavy writes": the replicas agree in four rounds instead of one). A direct message needs 5, one to a group of 100 about 300. How many are really needed, and what does the rest cost instead?

## Three ways

| | What needs a heavy write | Setting |
|---|---|---|
| **Today** | Every change of a user's log: message, copy, ack, tick, end of a task | none, the default |
| **Split tables** | The message, each copy, each ack. Ticks and finished tasks are plain writes | `CHAT_SPLIT_*` |
| **Journal** | Only what a user sends, and rare changes such as a new device. Copies, acks and ticks are plain writes | `CHAT_JOURNAL=true` |

The database does not refuse a plain write of a server that was replaced. So the server asks ZooKeeper after such a write, and each entry names the one before it. [journal.md](docs/lld/journal.md) explains this and the rules behind it.

## What one message costs

Counted **in memory**: three Chat servers with the real code, a stand-in for Cassandra, no failures, the repairs of ticks (`CHAT_FIX_*`) on in all three, everything included that is cleaned up later. Heavy + plain writes for each message.

| Traffic | Today | Split tables | Journal |
|---|---:|---:|---:|
| Direct, both online | 5.00 + 0.03 | 2.03 + 2.07 | 1.00 + 2.27 |
| Direct, and read a second later | 9.00 + 0.03 | 3.03 + 4.07 | 1.00 + 4.23 |
| Direct, one message and then 6 minutes of silence | 5.00 + 1.95 | 3.00 + 4.95 | 1.00 + 10.95 |
| Group of 10, all online | 34.00 + 0.37 | 22.33 + 11.40 | 1.00 + 22.13 |
| Group of 100, all online | 304.00 + 3.37 | 205.33 + 104.40 | 1.00 + 211.13 |
| Planned mix\*, 20 messages a second | 20.22 + 0.26 | 11.31 + 8.09 | 1.00 + 12.15 |

\* 80% direct, 18% group of 10, 2% group of 100; 90% of 1,010 people online; half of the messages is read. If a heavy write costs as much as four plain ones, the mix is 81 units today, 53 with split tables and 16 with the journal. The four is a usual estimate, not a measurement. To count again: `cd services/chat && go test -tags measure -run TestCountsOfThreeModes -v ./internal/simulation`

## How it was tested

| Test in `services/chat/internal` | What it shows | Result |
|---|---|---|
| `onelog` | One user's log: a crash, a pause or a lost, late or half-done write at every call. Nothing confirmed is missing or there twice, no tick is false | In memory: 48,000 random worlds and every crash point pass |
| `simulation` | The same for three servers with chats and groups, also without Kafka or ZooKeeper | In memory: 8,000 random worlds and all scenarios pass |
| `golden` | With all switches off nothing has changed | In memory: passes |
| `integration`, `TestChatWithJournal` | Three Chat servers. Databases stopped, servers killed and paused, a minute without Kafka, 15 s without ZooKeeper; at the end no work is left | Real servers in Docker, one Cassandra node: passes. 0.995 heavy writes a message, counted by Cassandra |
| `integration`, `TestJournalOnThreeNodes` | The same with three copies of everything, one node away | Real servers in Docker: passes. 0.82 heavy writes a message, because messages that wait together share one |
| `test/e2e` | The whole system through the gateway, with the journal | Real servers in Docker: 32 tests and 10 failures pass |
| `test/load`, up to 300 users | The same with a load, and every message checked | Real servers in Docker: all goals for messages are met, those for calls are not: none through the TURN server was set up. Not looked into here |

The worlds ran while the code was still repaired, and again with some thousand on later versions. `TestChatWithJournal` and the benchmark ran with the last change, ticks of many users in one call; `TestJournalOnThreeNodes` and `test/e2e` ran before it. After all of them came a repair of two numbers for monitoring: how much work waits, and for how long. The minute without Kafka failed once, while another test had used up all ports of the computer: 61 members of groups got their message too late, none was lost. Alone it passed five times in a row. A search program, which is not in this repository, also tried all orders of events for the rules (not for the code) in 38 small settings; 31 of them completely. It finds a loss or a repeat when one rule is taken away, and nothing with all of them.

## Benchmark

`TestCompare`: three nodes of Cassandra, three Chat servers and the load on **one computer**, the same traffic in each mode, two rounds for each. It compares the ways; it does not show what a cluster can do. The numbers are those of the planned mix with 39 messages a second. Only "at most" comes from 40 seconds with as many messages as possible.

| | Today | Split tables | Split tables, as many calls at once | Journal |
|---|---:|---:|---:|---:|
| Heavy writes a message | 19.55 | 10.91 | 10.91 | 1.00 |
| Plain writes a message | 0.00 | 7.43 | 7.43 | 11.23 |
| Reads a message | 0.05 | 0.07 | 0.07 | 0.11 |
| Messages a second, at most | 104 | 106 | 93 | 226 |
| Single tick, ms, middle / 95% | 10 / 37 | 8 / 29 | 8 / 27 | 9 / 25 |
| Arrival, ms, middle / 95% | 43 / 93 | 39 / 85 | 38 / 75 | 33 / 56 |
| Double tick, ms, middle / 95% | 480 / 612 | 471 / 567 | 472 / 559 | 470 / 568 |
| The same at most load, **seconds** | 8.6 / 17.0 | 8.2 / 15.0 | 3.7 / 7.3 | 1.1 / 1.7 |
| Lost / twice / wrong order / false ticks | 0 / 0 / 0 / 0 | 0 / 0 / 0 / 0 | 0 / 0 / 0 / 0 | 0 / 0 / 0 / 0 |

The journal makes 256 calls to other Chat servers at once, the others 16. The third column has 256 too, so compare that one with the journal. Its server also sends the ticks of many users in one call.

Where it is not better: with ten direct messages a second and nothing else, the double tick comes after 510 ms instead of 443. In one of the two rounds of the journal other programs used 1.6 processors, so its highest number may be a little low.

## Known limits

- The journal replaces heavy writes by plain ones; it does not remove them. A message to a group of 100 still makes about 211.
- It asks ZooKeeper more often: about 2 questions for a direct message, 8 for one of the mix. Questions of one server at the same moment share one look. Without ZooKeeper, copies and ticks wait.
- A quiet user costs more: 11 plain writes and 18 reads for one message, instead of 2 and 9.
- Not tested: hours of load, several data centres, a real cluster. The load test on [AWS](deploy/aws/README.md) has not run yet.

Read more: [journal](docs/lld/journal.md), [Chat](docs/lld/chat.md), [tables](docs/contracts/storage.md#14-what-chat_journal-adds), [Kafka records](docs/contracts/events.md).
