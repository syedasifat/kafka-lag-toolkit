# Kafka lag toolkit

Five reasons why Kafka consumer lag grows, each with a measured fix, and a small lag tool (`klag`).

Each fix has an on/off switch. `make bench` runs each scenario with the fix off and then on, on the same load and the same machine. The runner writes the results to [RESULTS.md](RESULTS.md) and to the table below. Nobody types these numbers by hand.

<!-- results:start -->
| # | Problem | Fix (switch) | Measure | Fix off | Fix on |
|---|---|---|---|---|---|
| 1 | Slow handler, one message at a time for each partition | Key lanes: 8 for each partition, offsets committed in order (`FIX_CONCURRENCY`) | Peak lag (messages) | 5,189 | 344 |
| | | | Peak lag (seconds) | 16.4 | 0.9 |
| | | | Final lag (messages) | 4,200 | 0 |
| | | | Throughput (unique msg/s) | 194 | 333 |
| 2 | The poll loop blocks past max.poll.interval.ms | Poll thread only polls; pause and resume at 500 and 250 waiting (`FIX_POLL_LOOP`) | Rebalances | 10 | 0 |
| | | | Duplicate messages | 624 | 0 |
| | | | Peak lag (messages) | 1,769 | 504 |
| 3 | An eager rebalance stops every partition | The cooperative-sticky assignor (`FIX_COOPERATIVE`) | Partition-seconds without an owner | 109.7 | 25.6 |
| | | | Rebalances | 10 | 8 |
| | | | Peak lag (messages) | 5,043 | 3,512 |
| 4 | One hot key: 50 % of the messages from one tenant | Key by tenant/entity (`FIX_HOT_KEY`) | Peak lag (messages) | 8,708 | 879 |
| | | | Final lag (messages) | 8,116 | 0 |
| | | | Final lag (seconds) | 22.7 | 0.0 |
| | | | Order violations by tenant | 0 | 9,743 |
| | | | Order violations by entity | 0 | 0 |
| 5 | Auto-commit stores the offset at poll time | Store the offset after the handler finishes (`FIX_COMMIT_AFTER`) | Lost messages | 383 | 0 |
| | | | Duplicate messages | 669 | 1,182 |
| | | | Final lag (messages) | 0 | 1,082 |
<!-- results:end -->

The table comes from one run on a laptop, inside a Docker VM that other containers also use. The machine details are in [RESULTS.md](RESULTS.md). It is the third full run: in the first two runs, the producer fell behind its schedule in some rows, so the runner marked those rows `producer overloaded`. Other runs give different numbers. The direction of each result is the claim, not the exact value.

Two rows need a note. In row 4, the fix on shows order violations by tenant: re-keying removes the order between the entities of one tenant. In row 5, the final lag is lower with the fix off. That is not a better result: the committed offsets ran ahead of the handled messages, so the lag tool cannot see the backlog that a crash loses. The [case study](CASE_STUDY.md) explains each problem, how to detect it, the fix, and what the fix does not do.

## Quick start

You need Docker and [uv](https://docs.astral.sh/uv/).

```bash
make up      # start Kafka 3.9 (one KRaft node) on port 59092
make bench   # under 8 minutes; runs every scenario with the fix off and on, writes RESULTS.md
make test    # prove each fix against the real broker
make down    # stop Kafka and remove its volume
```

The runner runs in a container on the Compose network (`make bench` builds it). The consumers, the producer and the lag reader talk to the broker by its service name, not through a host port.

## Read the lag

`klag` reads the committed offsets of a consumer group and the end offset of each partition. It gives the lag in messages and in seconds.

```bash
uv run klag show --group my-group --topic orders
uv run klag show --group my-group --topic orders --json
uv run klag serve --group my-group --topic orders --port 59108   # GET /metrics
```

Example output: the group of the scenario 4 run with the fix off, read after the run ended. One partition holds the lag of the hot key. `LAG_S` also counts the time since the run ended.

```
PARTITION   COMMITTED         END       LAG     LAG_S
        0        1184        1184         0       0.0
        1        1265        1265         0       0.0
        2        1241        1241         0       0.0
        3        1442        1442         0       0.0
        4        1197        1197         0       0.0
        5        3539       11240      7701     251.3
        6        1204        1204         0       0.0
        7        1227        1227         0       0.0
    TOTAL                              7701
```

- **Lag in messages** is the end offset minus the committed offset. When the group has no commit, the tool uses the first offset of the partition.
- **Lag in seconds** is the age of the oldest message that is not committed. The tool reads that one message with a consumer that does not join the group.
- `klag serve` gives `kafka_consumer_group_lag_messages` and `kafka_consumer_group_lag_seconds` with the labels `group`, `topic` and `partition`, in Prometheus text format. It uses the standard library HTTP server.

Lag from committed offsets has two blind spots. The [case study](CASE_STUDY.md#two-blind-spots-of-lag-from-committed-offsets) explains them.

## The switches

Each environment variable turns on one fix. The value `1` turns on the fix. The default is `0` (unsafe).

| Variable | Fix |
|---|---|
| `FIX_CONCURRENCY` | 8 key lanes for each partition. The same key always goes to the same lane. The consumer commits the contiguous watermark of finished offsets. |
| `FIX_POLL_LOOP` | The poll thread only polls and gives the messages to the lanes. It pauses a partition when 500 messages wait for it, and resumes the partition at 250. |
| `FIX_COOPERATIVE` | The `cooperative-sticky` assignor instead of `range`. A rebalance revokes only the partitions that move. |
| `FIX_HOT_KEY` | The producer keys each message by `tenant/entity` instead of `tenant`. |
| `FIX_COMMIT_AFTER` | `enable.auto.offset.store=false`. The consumer stores an offset only after the handler finishes. A revoke drains the lanes for up to 2 s and commits synchronously. |

Other settings: `BOOTSTRAP` (default `localhost:59092`), `TOPIC`, `GROUP`, `HANDLER_MS` (default 10), `BATCH_SIZE` (default 100). The consumer uses a 3 s session timeout and a 3 s `max.poll.interval.ms`.

## The scenarios

Each run uses a new topic and a new consumer group. The consumers are separate processes. The producer sends at a fixed rate on a fixed schedule (open loop), so a slow consumer does not slow the producer. The runner reads the lag every 0.5 s with the `klag` code.

| # | Switch | Partitions | Consumers | Rate (msg/s) | Duration | Handler | Other switches on | Load and actions |
|---|---|---|---|---|---|---|---|---|
| 1 | `FIX_CONCURRENCY` | 4 | 1 | 400 | 25 s + 5 s | 20 ms | POLL_LOOP, COMMIT_AFTER, COOPERATIVE | 50 tenants, even spread |
| 2 | `FIX_POLL_LOOP` | 4 | 2 | 200 | 35 s + 5 s | 2 ms | COMMIT_AFTER, COOPERATIVE | A burst of 8 messages at 1,000 ms every 1,500 messages |
| 3 | `FIX_COOPERATIVE` | 12 | 3 | 600 | 40 s + 5 s | 150 ms | CONCURRENCY, POLL_LOOP, COMMIT_AFTER, HOT_KEY | A fourth consumer joins at 8 s and 24 s and leaves at 16 s and 32 s |
| 4 | `FIX_HOT_KEY` | 8 | 4 | 800 | 25 s + 5 s | 10 ms | CONCURRENCY, POLL_LOOP, COMMIT_AFTER, COOPERATIVE | 50 tenants, 1,000 entities each, 50 % of the messages from `t-0` |
| 5 | `FIX_COMMIT_AFTER` | 6 | 3 | 500 | 30 s + 5 s | 25 ms | CONCURRENCY, POLL_LOOP, COOPERATIVE | `SIGKILL` of a random consumer at 5, 9, 13, 17, 21 and 25 s; a new consumer starts at once |

"+ 5 s" is the drain time after the producer stops. Scenarios 3 and 5 use a slower handler than a first design. With a fast handler, the "fix off" run of each did not show the failure. The [case study](CASE_STUDY.md) explains why.

## Delivery: at-least-once, not exactly-once

The consumer gives **at-least-once delivery** when it commits an offset only after the handler finishes (`FIX_COMMIT_AFTER=1`). A crash or a rebalance can make the consumer handle a message again, so duplicates stay. The handler must be idempotent for a correct end state. This repository does not use Kafka transactions and does not claim exactly-once processing.

## What each fix does not do

- **Commit after processing** stops lost messages. It does not stop duplicate messages.
- **Key lanes** raise the throughput of a partition. They do not help one hot key, because one key always runs on one lane.
- **Re-keying by `tenant/entity`** spreads a hot tenant over all partitions. It keeps the order of each entity, but it removes the order between the entities of one tenant.
- **Cooperative rebalancing** makes each rebalance smaller. It needs two rounds, so it can raise the rebalance count.
- **The non-blocking poll loop** keeps the consumer in the group. It does not make a slow message faster.

## Layout

```
lagkit/    settings, producer, consumer, key lanes, offset tracker, pause control, audit, lag tool
bench/     scenarios, statistics, report, runner
tests/     pytest against a real broker: one test for each fix, off and on
```

## License

MIT
