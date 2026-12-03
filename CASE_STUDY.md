# Case study: five reasons why Kafka consumer lag grows

This case study uses one Kafka consumer program. A message is an event of an `entity` (for example an order) that belongs to a `tenant` (a customer). The handler sleeps for a fixed time, which stands for an I/O call. Each fix has a switch. The runner runs each scenario with the fix off and then on, on the same load and the same machine.

All numbers come from [RESULTS.md](RESULTS.md). They come from one run on a laptop (Apple M4 Pro), inside a Docker VM with 8 CPUs that other containers also use. In earlier runs, the producer sometimes fell behind its schedule in a row; in this run no row has that mark. Another run gives different numbers. The direction of each result is the claim, not the exact value.

## How the measurement works

- Each run makes a new topic and a new consumer group. The consumers are separate processes, so a `SIGKILL` is a real crash.
- Time 0 starts when every consumer has joined and every partition has an owner. The first join does not count.
- The producer sends at a fixed rate on a fixed schedule (open loop). A slow consumer does not slow the producer. The producer records how late each send is. If the 99th percentile is above 50 ms, the runner marks the row `producer overloaded`. No row in the published run has this mark.
- The runner reads the lag every 0.5 s with the `klag` code.
- Each consumer writes one JSON line for each callback and for each handled message. After the run, an audit reads these lines and the final committed offsets:
  - **Lost**: an offset below the final committed offset of its partition with no handled line. An offset above the committed offset is backlog, not lost.
  - **Duplicate**: a handled line for an offset that already has one.
  - **Order violation**: the first handling of a sequence number of a tenant (or of an entity) comes after the first handling of a higher one.

## What "at-least-once" means here

Kafka keeps a committed offset for each partition and group. A consumer that starts reads from that offset. If the consumer commits an offset only after the handler finishes, a crash can make it handle a message again, but it cannot skip one. This is **at-least-once delivery**. Duplicates stay, so the handler must be idempotent for a correct end state. This repository does not use Kafka transactions and does not claim exactly-once processing.

---

## 1. A slow handler and one message at a time

**Symptom.** The produce rate is 400 messages each second. The handler takes 20 ms. The consumer handles one message at a time for each partition, so 4 partitions give at most 200 messages each second. The lag grows on all partitions at the same speed and does not stop.

**How to detect it.** Watch the lag in seconds of each partition. When it rises on **all** partitions together, the consumer is too slow for the load. (When it rises on one partition only, see problem 4.) The handled rate is flat at `partitions / handler time`.

**Fix** (`FIX_CONCURRENCY`). Each partition gets 8 key lanes. A lane is one thread with a FIFO queue. The same key always goes to the same lane, so the messages of one key never run at the same time and finish in offset order. The consumer cannot commit an offset only because its message is done: a lower offset on another lane can still run. An offset tracker keeps the open offsets of each partition and gives the **contiguous watermark**: the lowest open offset. The consumer commits only that watermark.

**A trap in the lane choice.** The first version picked the lane with `crc32(key) % 8`. The default partitioner of librdkafka is `crc32(key) % partitions`. With 4 partitions, all keys of one partition have the same `crc32 % 4`, so they used only 2 of the 8 lanes. The fix-on run still had a growing lag. The lane choice now uses a different hash (BLAKE2b), and a unit test checks that the keys of one partition reach all 8 lanes.

**Result.**

| | Fix off | Fix on |
|---|---|---|
| Peak lag (messages) | 5,150 | 354 |
| Peak lag (seconds) | 16.0 | 0.9 |
| Final lag (messages) | 4,190 | 0 |
| Throughput (unique msg/s) | 195 | 333 |

With the fix on, the throughput is the produce rate over the run plus the 5 s drain, because the consumer handles every message.

**What the fix does not do.** Key lanes do not help one hot key: one key always runs on one lane. The other option is more partitions and more consumers. That option changes the partition of existing keys and needs a topic change, so it is not the fix here.

---

## 2. The poll loop blocks past `max.poll.interval.ms`

**Symptom.** The poll thread takes a batch of 100 messages and handles it before the next poll. Every 1,500 messages, a burst of 8 messages takes 1,000 ms each. A batch with some of them takes more than the 3 s `max.poll.interval.ms`. librdkafka then leaves the group. The group rebalances, the offsets of the batch are not committed, and the messages come again.

**How to detect it.** The consumer gets the `_MAX_POLL_EXCEEDED` error, and the rebalance count goes up without a deploy or a crash. Duplicates go up at the same time. The broker log shows members that leave and join the group.

**Fix** (`FIX_POLL_LOOP`). The poll thread only polls and gives the messages to the lanes. It calls `consume()` again right after it hands off a batch, and `consume()` waits for at most 100 ms when no message waits. Memory must stay bounded, so the consumer pauses a partition when 500 messages wait for it and resumes it at 250. A paused partition stays in the group; it only stops fetching.

This fix also moves the work off the poll thread: with `FIX_CONCURRENCY` off, each partition gets one lane (one thread), so the partitions run in parallel. Part of the lower peak lag comes from that change, not from the poll loop. The rebalance and duplicate rows come from the poll loop: a consumer that keeps polling stays in the group.

**Result.**

| | Fix off | Fix on |
|---|---|---|
| Rebalances | 9 | 0 |
| Duplicate messages | 595 | 0 |
| Peak lag (messages) | 2,111 | 462 |
| Partition-seconds without an owner | 54.6 | 0.0 |

A test against the broker also checks that the largest gap between two `consume()` calls stays below 500 ms during a slow burst. The poll thread measures that gap; it does not measure the time inside `consume()`, for example in a rebalance callback.

**What the fix does not do.** A slow message is still slow. The fix keeps the consumer in the group while the message runs.

---

## 3. An eager rebalance stops every partition

**Symptom.** A consumer joins or leaves. With the `range` assignor (the eager protocol), every consumer revokes every partition, and no partition makes progress until the new assignment. A busy consumer must also finish or drop its open work in the revoke callback, so the stop takes longer.

**How to detect it.** Count the **partition-seconds without an owner**: for each partition, the time from a revoke (or a lost assignment) to the next assign. Compare it with the number of partitions that really move.

**Fix** (`FIX_COOPERATIVE`). The `cooperative-sticky` assignor. Only the partitions that move are revoked. The other partitions keep running during the rebalance.

**Result.** A fourth consumer joins at 8 s and 24 s and leaves at 16 s and 32 s. The handler takes 150 ms and the keys are `tenant/entity`, so the consumers are busy and a revoke must drain real work.

| | Fix off | Fix on |
|---|---|---|
| Partition-seconds without an owner | 98.6 | 13.6 |
| Rebalances | 8 | 6 |
| Peak lag (messages) | 5,300 | 3,732 |
| Duplicate messages | 2,537 | 591 |

**What the fix does not do.** A cooperative rebalance needs two rounds: the first round revokes the partitions that move, and the second round assigns them. The second round is a full join round, so each partition that moves waits longer than in an eager rebalance. The protocol can also raise the rebalance count. In this run the count was 8 with the fix off and 6 with the fix on. The runner counts callbacks less than 1 s apart as one rebalance, so the two rounds count as one or two rebalances, by their timing.

The first version of this scenario used a 5 ms handler. Then the revoke drain was almost instant, the eager stop was very short, and the two cooperative rounds gave **more** partition-seconds without an owner than the eager protocol. The cooperative protocol helps when a revoke costs time: busy consumers, state to flush, or many partitions.

---

## 4. One hot key

**Symptom.** Half the messages have the tenant `t-0` as their key. The partitioner sends one key to one partition, and the key lanes send one key to one lane. So one lane must handle half the load. That partition falls behind, and the other consumers wait with no work.

**How to detect it.** Compare the lag of each partition with the median lag. A hot key gives one partition with a large lag and the others near 0. A slow handler (problem 1) gives a large lag on all partitions.

**Fix** (`FIX_HOT_KEY`). The producer keys each message by `tenant/entity` instead of `tenant`. The hot tenant spreads over all partitions and lanes. The order of each entity stays.

**Result.**

| | Fix off | Fix on |
|---|---|---|
| Peak lag (messages) | 8,746 | 665 |
| Final lag (messages) | 7,982 | 0 |
| Final lag (seconds) | 23.0 | 0.0 |
| Order violations by tenant | 0 | 9,339 |
| Check: order violations by entity (0 = kept) | 0 | 0 |

**What the fix does not do.** Re-keying **removes the order between the entities of one tenant**. The audit counts it: 9,339 order violations by tenant with the fix on, against 0 with the fix off. The order of each entity stays (0 violations). Use this fix only when no code needs the order of a whole tenant.

Two rejected options: a random salt on the hot key removes the order even for one entity, and a custom partitioner that gives the hot key its own partition still puts that key on one lane.

---

## 5. Auto-commit stores the offset at poll time

**Symptom.** By default, librdkafka stores the offset of a message when it gives the message to the application. The auto-commit timer commits that stored offset every 1 s. With key lanes, a message can wait in a lane after its offset is committed. A crash then loses every message that was given out but not handled. Nothing shows an error.

**How to detect it.** After a crash, compare the committed offset with the last handled offset of each partition. A committed offset **above** the last handled offset means a loss. The lag tool cannot show it (see the blind spots below).

**Fix** (`FIX_COMMIT_AFTER`). `enable.auto.offset.store=false`. The consumer stores the contiguous watermark only after the handler finishes, and the auto-commit timer commits what is stored. A revoke drains the lanes of the revoked partitions for up to 2 s, stores, and commits synchronously. A late completion for a revoked partition does not store an offset, so a consumer cannot commit for a partition that it no longer owns. Only the poll thread calls `store_offsets`: from a lane thread, the call waited behind `consume()` in librdkafka and the consumer stalled.

**Result.** The runner sends `SIGKILL` to a random consumer at 5, 9, 13, 17, 21 and 25 s and starts a new one at once.

| | Fix off | Fix on |
|---|---|---|
| Lost messages | 571 | 0 |
| Duplicate messages | 710 | 1,390 |
| Final lag (messages) | 0 | 543 |

**What the fix does not do.** Commit after processing stops lost messages. It does **not** stop duplicates: a message that is handled but not committed before the crash comes again. The number of lost messages with the fix off depends on how much work waits in the lanes at the kill. With a 10 ms handler, one tuning run lost no messages, so the published scenario uses a 25 ms handler.

The final lag row shows the first blind spot below. With the fix off, the lag looks lower, because the committed offsets ran ahead of the handled messages. The final lag with the fix on (543 messages, 9.0 s) is real backlog: after the last kill at 25 s, the partitions of the killed consumer wait up to the 3 s session timeout, and the new owner handles again every message after the committed watermark. The lag falls after the last kill, but the 5 s drain is too short to reach 0.

---

## Two blind spots of lag from committed offsets

`klag`, `kafka-consumer-groups.sh` and most lag exporters read the same source: the committed offset of the group. That source has two blind spots.

1. **Auto-commit at poll time hides backlog.** When the consumer stores offsets at poll time (problem 5 with the fix off), the committed offset can be ahead of the handled messages. The lag tool then shows less lag than the real backlog. After a crash, that hidden backlog is lost, and the lag tool shows 0.
2. **Work that is done but not committed shows as lag.** A commit after processing commits on a timer (every 1 s here) and only up to the contiguous watermark. So handled messages can still show as lag, about 1 s of work at most. A larger lag with the fix on, as in problem 5, is real backlog.

The lag in seconds is more useful than the lag in messages for an alert, because it does not change with the produce rate. It is the age of the oldest message that is not committed.

## Next steps (not in this repository)

- **More partitions and more consumers** for a slow handler, when the key-to-partition change is acceptable.
- **The KIP-848 consumer group protocol** (`group.protocol=consumer`). The broker computes the assignment and rebalances are incremental by design. This repository uses the classic protocol, because problem 3 compares two classic assignors.
- An idempotent handler (for example, a table of handled message ids) to make the duplicates harmless.
