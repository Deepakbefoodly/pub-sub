# Pub-Sub Library

An in-memory publish-subscribe messaging library: topics, multiple
publishers, multiple independent consumers with their own offsets, parallel
publishing, graceful failure handling, and per-topic retention.

## Build & run

```bash
find src/main src/test -name "*.java" > sources.txt
javac -d out @sources.txt

# run the driver (4 demo scenarios)
java -cp out com.interview.pubsub.Main

# run the test suite
java -cp out com.interview.pubsub.PubSubTest
```

Requires JDK 17+ (records). Verified against JDK 21. No external dependencies.

## Package layout

```
com.interview.pubsub
├── model/      Message (immutable, offset assigned by Topic)
├── core/       Topic (offset assignment, storage, retention), MessageListener
├── publisher/  Publisher (thin, named wrapper around Topic.publish)
├── consumer/   Consumer (own thread, own offset, graceful failure handling)
├── broker/     Broker (entry point: creates topics/publishers/consumers, runs retention)
├── exception/  PubSubException, TopicNotFoundException, DuplicateTopicException
└── Main.java   Driver demonstrating all 4 required behaviors
```

## Key design decisions

- **`ConcurrentSkipListMap<Long, Message>` as the topic's storage.** This one
  choice gives three requirements almost for free: thread-safe concurrent
  inserts (parallel publishers), `tailMap(offset)` for "everything after my
  last-read offset" (independent consumer offsets), and safe iteration-while-
  removing for retention purging.
- **Offsets assigned by the Topic, never by the publisher**, via a single
  `AtomicLong`. This is what makes offsets unique and gapless even when
  many `Publisher` instances publish from separate threads at the same time
  — verified directly: a test runs 8 publishers × 100 messages concurrently
  and asserts all 800 offsets are unique and contiguous (0..799).
- **Each `Consumer` owns its own thread and its own offset.** Consumers
  never share state with each other, so one slow or failing consumer can't
  block or affect another — verified with a "fast" and a deliberately
  slow consumer on the same topic, both eventually receiving every message.
- **A failing listener is caught per-message, inside the consumer's poll
  loop**, logged, and the consumer advances past it rather than stalling —
  this is the "graceful exception handling" requirement. It also means the
  library's failure-handling policy is "best effort delivery, consumer is
  responsible for its own error handling" (e.g. logging, dead-lettering)
  rather than automatic retry — a tradeoff worth stating explicitly if asked.
- **Offset resumption**: a `Consumer` takes a `startAfterOffset` — pass
  `Consumer.OFFSET_EARLIEST` for a new consumer, or a previously-read
  consumer's `getLastProcessedOffset()` to resume exactly where it left off
  without reprocessing already-handled messages.
- **Retention naturally tolerates gaps.** Purging just removes expired
  entries from the map; `tailMap()` on a consumer that's behind simply skips
  whatever's missing. That's retention working as intended (a slow-enough
  consumer can permanently miss old messages), not a bug to special-case.
- **One shared retention-purge thread for all topics**, not one thread per
  topic — purging isn't latency-sensitive, so this avoids paying a thread
  per topic. `Broker.purgeAllTopics()` is also exposed directly so tests can
  trigger a purge deterministically instead of waiting on a real timer.
- **Injectable `Clock`** on `Broker`/`Topic`, same reasoning as the other two
  practice problems: it's what lets the retention test advance time
  instantly with a `MutableClock` instead of sleeping in real time.
- **No JUnit**, consistent with the other two solutions — no dependency-
  manager access in this sandbox. Every test body would drop into a JUnit
  `@Test` method unchanged if a framework is available.

## Verified behavior (see `PubSubTest`, plus `Main`'s 4 demo scenarios)

- 8 publishers × 100 messages published concurrently → 800 unique, gapless offsets.
- A fast and a deliberately slow consumer on the same topic both eventually
  receive all 15 published messages, independently.
- A listener that throws on one specific message doesn't stall the consumer:
  the other messages are still processed and the consumer's offset advances
  past the failure.
- A consumer that stops and is recreated with its last committed offset
  receives only the messages published after it stopped — no reprocessing,
  no gaps.
- A topic with a 300ms/10s retention window, tested via a `MutableClock`:
  messages older than the window are purged; a fresh consumer subscribing
  afterward receives none of the purged ones.
- `Topic.getMessagesAfter` returns messages in ascending offset order and
  respects the requested batch size.
- Referencing an unknown topic, or creating a duplicate topic name, both
  throw specific exceptions.
- All 8 tests pass consistently across 8 repeated runs (checked specifically
  because several are concurrency/timing-sensitive).

## If asked to extend this live (post-coding stage)

- **A consumer subscribing to multiple topics**: `Consumer` currently binds
  to one `Topic`; it would take a `List<Topic>` and round-robin/poll each in
  its loop — the per-message delivery and error-handling logic is unchanged.
- **Consumer groups (each message delivered to only one consumer in a
  group, like Kafka)**: would need a shared, atomically-advanced offset per
  group instead of per-consumer — a bigger structural change worth flagging
  as such rather than improvising live.
- **Persisted/replayable offsets across process restarts**: `Consumer`'s
  offset is in-memory only; persisting it would mean writing
  `getLastProcessedOffset()` to storage after each batch and reading it back
  as `startAfterOffset` on restart — the API already supports this, only the
  storage side is missing.
