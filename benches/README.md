# Benchmark runbook

How the numbers behind `benches/results/bench-results.json` and the charts in
`docs/public/bench/` are produced, one backend at a time.

Everything goes through `scripts/bench.sh`. It pins the matrix, picks the
right example binary and feature flag for the backend, checks the
prerequisites, and tees the harness output into `target/bench-logs/`.

## The matrix

Every published row is measured with the same sampled core matrix:

```text
--flow all --payload all --tier moderate --handler zero --consumers 1,2,4,8 --concurrent \
--drain-messages 6000000 --drain-max-bytes 3221225472 \
--load-rates 5000,25000,100000 --load-window-secs 10 --load-producers 8
```

| Knob | Value | Why |
|---|---|---|
| `--flow all` | publish single/batch, consume parallel/FIFO/batch, consumer group, broadcast, DLQ drain | one row per flow the backend supports; unsupported flows land in `unsupported[]` with a reason |
| `--payload all` | 64 B, 1 KiB, 64 KiB | the payload axis of the charts |
| `--tier moderate` | 5 000 messages per scenario | the only tier every backend finishes in minutes |
| `--handler zero` | no-op handler | measures shove and the broker, not simulated work |
| `--consumers 1,2,4,8` | four points on the scaling curve | the sampling lever for the published matrix |
| `--concurrent` | concurrent processing within each consumer | without it every consumer handles one message at a time, and the parallel flows measure ack round trips instead of throughput |
| `--drain-messages 6000000` | the drain corpus for the consume flows | see below; sized so the group assembles well inside the first half of the corpus on the fastest cell and the window still lasts several seconds. **SQS is the one exception, at 7 000 under a 7 000 KiB cap and with nothing that holds a backlog at 64 KiB** — see "The SQS corpus deviation" |
| `--drain-max-bytes 3221225472` | cap on `corpus × payload_bytes` | 3 GiB: 6 M messages at 64 B, 3 M at 1 KiB, about 49 k at 64 KiB — what the 8 GB Docker VM holds, and every containerised backend stages its corpus inside it. **In-process is the one exception, at 32 GiB** — see "The in-process byte cap deviation" |
| `--load-rates …` | the offered-load ladder for the consume flows | see below; three rungs, because the ladder measures latency at a sustained rate and the ceiling comes from the drain |
| `--load-window-secs 10` | how long each rung holds its rate | long enough for a rate |
| `--load-producers 8` | paced producer tasks sharing each rung's rate, and fill tasks for the drain | one sequential publisher tops out near 70k msg/s on Kafka; on Kafka each task gets its own connection, because publishers cloned from one client share one producer instance and cap near 260k msg/s together |

## Warmed publishers

Every publisher the harness builds is warmed with `Publisher::warm_up` before
any measured window opens: the publish flows' publisher, the drain fill's
producers and the ladder's paced producers. A cold Kafka producer is built at
its first publish and waits about 500 ms for its producer id, and every
message published behind it waits as long; before the warm-up that stall
landed inside the window, put `publish_batch` at 8.6k msg/s with a 523 ms
p99, and raised the ladder's p99 while leaving its p50 alone. Warming moves
that one-time cost out, so the windows measure steady state. Redis dials its
publisher connection in the warm-up; on every other backend the publisher is
ready once built and the warm-up returns at once, so their rows mean what
they meant before.

## The drain

The consume flows (`consumer_group`, `consume_parallel`, `consume_batch`, and
`supervisor` on SQS) are measured two ways, and every row and every
`failures[]` entry of those flows records which under `method`. The drain is
the throughput ceiling; the ladder, below, is the latency measurement. The
charts never put the two on one axis: the throughput charts publish those
flows from drain rows only, and a cell that has rungs but no drain row is
not plotted.

For each cell the harness publishes the whole corpus **before any consumer
exists**, through the same producer pool the ladder uses, then starts the
consumers and holds the readiness barrier until every one of them is assigned
and has processed a message. The clock starts there. Consumers complete
messages by unique id, so a redelivery is counted once, and the window closes
the instant the unique count crosses nine tenths of the corpus. The row
records:

| Field | Meaning |
|---|---|
| `throughput_msg_per_sec` | unique completions inside the window, over the window |
| `messages`, `drain.corpus`, `drain.published` | the corpus asked for and the fill's count; equal on every row, since a short fill fails the cell |
| `drain.fill_secs`, `drain.producers` | how long the unmeasured fill took, and over how many tasks |
| `drain.unique_at_start` | completions already done when the barrier passed: the workers that joined first were not idle |
| `drain.unique_at_end` | where the window closed, `corpus − corpus / 10` |
| `drain.unique_final`, `drain.deliveries`, `drain.duplicates` | the whole drain's completions, every handler invocation, and their difference |

A drain row's dispatch and end-to-end percentiles are zero. They would be
backlog residency, not latency, nothing publishes them, and recording one
per message is harness work inside the very window that measures the
ceiling; the latency numbers come from the ladder.

Why a slice and not the whole drain: before the barrier some workers ran
while others were still joining and every client's fetch pipeline was still
filling, so that stretch is not the steady state; at the end, partitions (or
the shared queue) run dry at different moments, so the last stretch runs with
fewer active workers than the row names. Inside the slice every worker is
assigned and the pipelines are at their steady depth, so the fetch work done
during the window is the fetch work of the messages completed in it. What the
slice does assume is that the corpus is spread evenly enough for no partition
to empty before nine tenths of the whole; null-key records under librdkafka's
sticky partitioner rotate partitions per batch, which holds that.

Two ways a drain fails rather than producing a row, both recorded in
`failures[]` with `method: drain`:

- **Consumed before assembly.** If half the corpus or more was already gone
  when the barrier passed, the remaining slice is not a steady state and the
  diagnostic names `--drain-messages` as the remedy. The tier-sized corpus a
  flag-less run drains is small enough that this is the expected outcome on
  a fast cell; the matrix's corpus is what makes the drain measurable.
- **Stalled.** A fill or a drain whose count does not advance for 60 s fails
  with the counts, so a consumer that cannot see the pre-published corpus
  ends the cell instead of hanging the sweep.

A drain is the consumers' ceiling under ideal supply: the broker serves it
from page cache with every fetch full, and no publisher competes for the
host. It is the number to compare backends and versions by, not a
prediction of what a live producer at that rate would see.

One class of row on the current host is the opposite of that, and it is not
comparable with anything: a **single-consumer** drain whose loop spends most
of each cycle waiting on the Docker VM is measured at a reduced CPU clock, so
that row is a floor rather than a ceiling. In the committed document it is
Redis `consume_batch` at 64 B and 1 KiB with one consumer, measured at
0.533x and 0.460x their `consume_parallel` cells — where an unrelated busy
process on the host takes the same cell *above* that comparator. Do not
quote, chart or diff a 1c drain rate from this host as a backend or version
result without reading **A lone consumer on the macOS host clocks down**
below; on those flows the multi-consumer cells of the same row are the
comparable ones. The document says so as well as this file: those two cells
are not in `results[]` at all but in `withheld[]`, carrying
`comparability: "host_clock_floor"`, so a reader that only parses the JSON
finds no row to derive 0.533 and 0.460 from — see **`withheld[]`: the cells
the document declines to publish**.

## The offered-load ladder

The ladder is the latency measurement. For each rate on it the harness
starts the consumers, waits for every one to be assigned and polling, and
then runs paced producer tasks that hold that rate for the window while the
consumers process alongside them. When the window closes the producers stop,
the consumers drain what is left, and the row records:

| Field | Meaning |
|---|---|
| `throughput_msg_per_sec` | what the consumers processed during the window, per second |
| `messages` | what the producer actually published |
| `load.offered_msg_per_sec` | the rate the producer was asked to hold |
| `load.achieved_publish_msg_per_sec` | the rate it held |
| `load.lag_at_window_end`, `load.peak_lag` | published minus processed when the window closed, and its peak |
| `load.producer_bound` | the producer landed under 95 percent of the offered rate while the consumers kept up with what it published, so their ceiling was never reached |
| `load.sustained` | the producer held the rate and the consumers were never more than 5 percent behind it, at the window's end or at its worst moment (`peak_lag`) |

A cell's ladder climbs in ascending order and stops at the first rung that
was not sustained, whether because the consumers fell behind, the producer
could not reach the rate, or the rung failed outright. Skipped rungs are
announced in the log and absent from the document.

Reading the verdicts:

- **Sustained** at a rate means the backend handles that offered load with
  the given consumer count. The dispatch percentiles on that row are real
  latency, since no backlog formed.
- **Not sustained** means the consumers fell behind what was published, so
  their ceiling lies between this rung and the last sustained one. The row's
  throughput is that ceiling. This holds even when the producer also fell
  short of the offered rate: on the in-process backend a full queue blocks
  the publisher, and that backlog is the consumers' doing.
- **Producer-bound** means the harness could not offer the rate on this
  host and the consumers kept up with everything it did offer. The row says
  nothing about the consumers' ceiling, and the charts withhold it. Expect
  it on every backend at 64 KiB above a few thousand messages per second,
  where the producer is pushing hundreds of megabytes a second.

The ladder's producer runs inside the harness process and contends with the
consumers for the host, so a rung it cannot hold says nothing about the
consumers: on this host every Kafka cell of the pass that introduced the
drain topped out producer-bound, which is why the ceiling comes from the
drain. A rung never supplies a throughput
point: the throughput charts publish the consume flows from drain rows only,
and a cell with rungs but no drain row is not plotted.
The ladder feeds the dispatch-latency chart alone, and only through rungs
that were **sustained**: the consumers ended the window, and never fell
mid-window, more than 5 percent behind what was published.

The matrix lives in one place, the `MATRIX` array in `scripts/bench.sh`.
Do not pass the same knob again after `--`, the harness rejects a repeated
argument.

## Running one backend

```sh
scripts/bench.sh kafka
```

| Backend | Example | Feature | Needs |
|---|---|---|---|
| `inmemory` | `inmemory_stress` | `inmemory` | nothing |
| `kafka` | `kafka_stress` | `kafka` | Docker |
| `nats` | `nats_stress` | `nats` | Docker |
| `nats-core` | `nats_core_stress` | `nats-core` | Docker |
| `rabbitmq` | `rabbitmq_stress` | `rabbitmq` | Docker |
| `redis` | `redis_stress` | `redis-streams` | Docker |
| `sqs` | `sqs_stress` | `aws-sns-sqs` | Docker |

The Docker backends start their own testcontainer and tear it down at exit.
SQS runs against the official AWS Emulator, pinned and checksummed in
`tests/support/aws-emulator.Dockerfile` (the image is built on first use).
Its numbers measure the emulator, not the AWS service, so the harness marks
them `representative: false`. The chart generator draws no non-representative
run; the performance page states its numbers in prose. AWS also says the
emulator is not tested for load testing.

Run backends one after another, never in parallel. Two harnesses on one host
contend for CPU and skew each other's windows, and two merges into the same
document race.

The RabbitMQ binary pins the broker's memory high watermark to an absolute
6 GiB rather than the image's fraction of the VM, so the limit a pass runs
under does not move with the VM: the 2026-09-07 and 2026-09-09 passes ran the
same fraction on a 7.8 GB and then a 16 GB VM. 6 GiB is the floor the 64 KiB
corpus needs (5.1 GiB resident) without tripping the alarm that #172 removed,
so give the VM 16 GB.

Run with Low Power Mode off. macOS Low Power Mode caps the CPU and the
Docker VM with it, at about 0.6x on fills, drains and publish cells alike: on
2026-09-10 the same 64 B drain filled in 176 to 181 s and drained at 17.8k to
19.5k msg/s with it off, and filled in 244 to 283 s and drained at 11.4k to
13.6k with it on, at every watermark tried. This host enables it on battery
(`pmset -g custom` shows `powermode 1` under Battery Power), which is how the
2026-09-09 RabbitMQ pass and the later cells of the 2026-09-08 NATS pass were
measured; that is the whole of their multi-consumer dips. `scripts/bench.sh`
reads the mode in effect from `pmset -g` and refuses to start unless
`powermode` is 0; `BENCH_ALLOW_LOW_POWER=1` overrides the check for a run
whose numbers will not be published. Check any pass at its first 64 B fill
(cell 7) before letting it run for the full two and a half hours.

Every backend's stress binary wires the batch-consume driver, so
`consume_batch` is measured wherever the backend implements
`HasBatchConsumption` rather than recorded as a capability hole. SQS is the
one backend whose batch size does not come from the matrix: `ReceiveMessage`,
`DeleteMessageBatch` and `ChangeMessageVisibilityBatch` all cap at 10 entries,
shove's SQS batch consumer rejects a larger `max_batch_size` at startup rather
than clamping it, and the matrix's size exceeds that. The harness clamps to 10
when it builds the scenario and the row records 10, so an SQS batch bar is a
10-message batch and is not like-for-like against a backend that ran 500.

### A lone consumer on the macOS host clocks down

Low Power Mode is not the only power management on this host, and the second
effect survives `pmset -g` reading `powermode 0`. A cell that runs **one**
consumer whose loop spends most of each cycle waiting on the Docker VM is
measured at a reduced clock, and the rate it publishes is a floor for that
flow rather than its ceiling. Where the current document shows it is Redis
`consume_batch` at 64 B and 1 KiB. At 64 B one consumer draws 154 600 msg/s
where `consume_parallel` at the same cell draws 289 859 (0.533x), while two
consumers draw 1 135 896 — 568k each, 3.7x the per-consumer rate at one. At
1 KiB one consumer draws 106 372 against 231 335 (0.460x). At 64 KiB the
effect is absent: the one-consumer batch drain runs 1.15x its
`consume_parallel` cell. Measured 2026-12-15 on shove 0.18.1, on battery in
High Power mode (`powermode 2`) with the maintainer's approval, on the
matrix's drain corpus: 6 000 000 messages at 64 B, 3 145 728 at 1 KiB and
49 152 at 64 KiB.

The 0.14.0 document showed the same two cells at 0.457x and 0.439x and the
0.18.0 document at 0.554x and 0.624x, and the investigation below was run
against the 0.14.0 one on 2026-09-11, on the same host.
The clock is the cause rather than the loop, and each of the three
measurements that say so excludes something else:

- **An instrumented drain steps mid-run.** Per-cycle cost holds at ~0.9 ms
  for the first second and then ~3.7 ms for the rest of the drain (read
  0.53-0.67 -> 1.9-2.7 ms, ingest 0.17-0.22 -> 0.6-0.9 ms, flush 0.20-0.26 ->
  0.8-1.1 ms; 137 783 msg/s overall, against the document's 132 388). **All
  three phases scale by the same ~3.7x, ingest included** — and ingest is
  client-side decode with no I/O in it, so no server-side or on-the-wire cost
  can be what slowed it; only the thread running slower can. The fast first
  second is the fill's producers having just left the cores clocked up, which
  is also why a 600 000-message drain finishes inside that window and measures
  521 753 msg/s.
- **Any unrelated busy process removes it.** `yes > /dev/null` on the host —
  touching neither Redis, the VM nor the harness — takes the same cell to
  384 000 msg/s and holds it fast throughout; so does a 250 ms `INFO` sampler
  (416-434k); so does a second consumer, which is the document's own 2c row.
  A quiet control run immediately afterwards draws 148 000 again. Nothing
  charged per entry, per message or per round trip is removed by traffic that
  shares no work with the flow.
- **The transport is not the bound.** A parse-free `XREADGROUP` probe on one
  connection fits ~0.085 ms fixed + 0.74 us per entry — 0.469 ms at COUNT 500,
  an implied 1 065 662 msg/s — and gets no faster with a second flow keeping
  the socket busy (0.438 ms). A lone serial reader pays no large fixed
  per-read cost here.

Excluded by the same pass: `XREADGROUP`/`XACK` server time, tokio cross-worker
handoff (`TOKIO_WORKER_THREADS=1` steps identically), thread QoS and
efficiency-core placement (`QOS_CLASS_USER_INTERACTIVE` on every worker, and
`taskpolicy -t 0 -l 0`, both step identically, while `taskpolicy -c background`
is slow from the first cycle), the Redis reaper's 1 s `XTRIM MINID` (disabling
it changes nothing once any companion process is present), and per-entry and
per-byte costs.

So read a single-consumer cell on this host as a lower bound and compare
across the multi-consumer cells on the same row. Repeated quiet-host runs of
that Redis cell draw from a 130-270k band, which is why the deficit is not a
stable rate to reason from. The effect needs a loop that is both
single-threaded and mostly idle: it is absent at 64 KiB, where 32 MB of reply
per cycle keeps the core busy and that 1c row runs 1.15x its `consume_parallel`
instead; absent on Kafka, whose per-cycle client work is heavier and whose 1c
batch drain runs 2.5x its `consume_parallel` cell at 64 B in the 0.18.1
document; and absent in-process, with no broker and no VM in the cycle.

Nothing in the harness compensates for it. A keep-awake companion would make
every cell measure a host state the published rows do not have, so the choice
here is to disclose the effect rather than paper over it; adding one is a
methodology decision in its own right.

The disclosure is machine-readable, not only prose: in
`benches/results/bench-results.json` both affected cells are held in
`withheld[]` rather than `results[]`, carrying
`comparability: "host_clock_floor"`, and a value outside the closed set is
refused rather than ignored at both ends. See **`withheld[]`: the cells the
document declines to publish**. Placement rather than a marker is what reaches
a reader comparing rows programmatically — it is the difference between a rate
a tool will happily divide by another and no rate for the tool to divide.

### The backlog cap on the ladder

An offered-load rung the consumers cannot sustain builds a backlog on the
broker for as long as the producers run, and at 64 KiB the 25 000/s rung
offers 1.6 GB/s to a container in an 8 GB VM: Redis stopped answering under
it and took the rest of the pass down. A rung's producers therefore stop as
soon as `lag x payload_bytes` passes the backlog cap (`--load-backlog-max-bytes`,
default 1 GiB), the rung is recorded as not sustained with the window it
actually ran and `backlog_capped` set on its row, and the ladder skips the
rungs above it as it already does after any unsustained rung. The cap is
lower than the drain cap on purpose: a drain corpus sits on an idle broker
before the consumers start, while a rung's backlog piles onto a broker that
is also serving the consumers and still reclaiming the previous cell (Redis
survived a 3.2 GB corpus and died under a 3.2 GB backlog minutes later). A
sustained rung never approaches the cap, so nothing that passes is changed
by it.

Redis needs one more guard the cap cannot give: its streams keep consumed
entries until the reaper's next `XTRIM MINID` sweep, so a 64 KiB rung at
25 000/s pushes acknowledged but untrimmed entries into memory at 1.6 GB/s
with no lag to cap. The stress container therefore runs `redis-server` with
`maxmemory 6gb` and `noeviction`: a stream that outgrows it fails its XADD,
which the harness records as that cell's failure, instead of the process
being killed and every later cell dying with it. Because `UNLINK` frees in
the background and `maxmemory` counts what is not yet freed, the purge waits
for `lazyfree_pending_objects` to reach zero before the next cell starts.
The Redis stress binary also connects with
`RedisConfig::with_trim_interval(1 s)` in place of the library's default
sweep (every handler timeout, floored at 30 s), so at most about a second of
acknowledged traffic is resident at once instead of up to 48 GB of it at the
64 KiB rung. It is a retention choice for the container, recorded here rather
than in the matrix because no other backend has the knob.

### The NatsCore drain deviation

Core NATS keeps nothing for a consumer that is not yet listening, so a corpus
published before the consumers start is never delivered and a drain would
measure nothing. The `nats-core` binary declares this to the harness
(`HarnessConfig::without_drain`), which runs every consume cell on the
offered-load ladder alone: no drain row is written, and the matrix's
`--drain-*` knobs are inert there (the harness says so rather than refusing
them, so the one pinned matrix still runs). The script prints a `deviation:`
line at the top of the log.

NatsCore is in the published results document from the 0.18.0 re-measure on,
with ladder rows for `consume_parallel` and `consume_batch`, rows for
`publish_single`, `publish_batch` and `broadcast`, and no drain row by design.

The charts follow from that. A `nats-core` consume cell holds rungs only, so
the throughput and parallel-vs-batch charts leave it out, and the performance
page says it has no drain by design; chartgen's `DRAINLESS_BACKENDS` list
mirrors the harness's. Its sustained rungs feed
the dispatch-latency chart like every other backend's, which is where its
numbers are published.

The binary also declares the flows core NATS cannot run, with the backend's
own reasons: `consumer_group` (no coordinated groups), `consume_fifo`
(sequenced topics are refused) and `dlq_drain` (its `run_dlq` reads the DLQ
subject live, so there is no backlog to drain).

### The SQS corpus deviation

SQS is also the one backend that does not drain the matrix's corpus. The AWS
Emulator holds at most 10 000 messages per queue, and silently drops what an
SNS subscription delivers past about 8 MiB of message bodies: on 2026-12-16
every 1 KiB drain of 8 000 stalled at about 7 804, with no error anywhere. A
corpus past either limit measures lost messages, so SQS drains **7 000**
messages under a **7 000 KiB** byte cap, set as `SQS_DRAIN_MESSAGES` and
`SQS_DRAIN_MAX_BYTES` in `scripts/bench.sh` and substituted into the matrix
for that target only; every other knob is shared. Both the 64 B and 1 KiB legs
drain the full 7 000. The script prints a `deviation:` line at the top of the
SQS log.

The stress binary holds the line itself rather than trusting the script: it
declares the emulator's limits to the harness (with headroom: 9 000 messages
and 7.5 MiB of encoded messages per queue), so a drain corpus past them is
refused before the sweep, its own `dlq_drain` corpus is capped to them, and an
offered-load rung stops once its backlog reaches them. A drain that loses
messages anyway stalls and is recorded as a failure, never as a short row.

Nothing that holds a backlog runs at 64 KiB. About 115 messages fit the
emulator's queue at that size: a drain of them is a window far under a second,
and an offered-load rung's backlog reaches them before its first completion.
The publish cells and `dlq_drain` fill one queue with no consumer reading it,
so they are no different. The binary skips every one of these at 64 KiB with a
printed reason, and caps the publish and `dlq_drain` corpora at the smaller
payloads to what the queue holds. Only the 64 KiB FIFO cells run, since FIFO
spreads its corpus over one queue per shard.

It is recorded on the rows rather than only here. Every drain row carries
`drain.corpus`, so the document says what each cell drained, and the
performance page names the backend whose corpus differs.

The FIFO cell deviates too, and separately, because the drain deviation never
reaches it: `consume_fifo` holds no barrier and takes no drain, so it publishes
the tier's 5 000 messages per shard and consumes them through the sequenced
path. That is 5 000 messages per shard queue, which at 64 KiB is past the
emulator's limits. SQS runs
**100 per FIFO worker** instead (one worker per shard on this backend), set
as `SQS_FIFO_MESSAGES` in `scripts/bench.sh` and passed as `--fifo-messages`,
which replaces the tier's per-consumer count in the same unit; every other
backend runs the tier's count. The row records the corpus it ran in
`messages`.

SQS was skipped in the first 0.18.1 pass and measured separately on
2026-12-16 against the AWS Emulator, on AC power with Low Power Mode off, into
the same document.

The 0.18.1 document was measured on 2026-12-15 and 2026-12-16. In-process,
core NATS, NATS JetStream and Kafka ran on AC power with Low Power Mode off.
Redis ran on battery in High Power mode (`powermode 2`), with the maintainer's
approval and the script's power check overridden, since that check refuses any
mode but 0. An earlier RabbitMQ attempt on battery was stopped part-way and
left no rows in the document; RabbitMQ was then re-run from its first cell on
AC power.

Kafka is back in it, measured with the publisher warm-up (see "Warmed
publishers"): every publisher is built and warmed before its window opens, so
no Kafka cell pays the producer's one-time setup inside its measurement.

The 0.18.1 document has other gaps a reader comparing versions should know
about, each explained on the performance page's "What the 0.18.1 document does
not show":

- NATS JetStream failed `consume_batch` at 64 KiB with four and eight
  consumers on the 25 000 msg/s rung, and `broadcast` at 64 KiB with eight
  consumers, all on the producer's publish-ack timeout.
- NATS JetStream's `consume_parallel` drains at 64 B are 4.5 % to 7.5 % below
  the 0.18.0 pass at every consumer count. That is what was observed, within
  the run-to-run variance seen on this host.
- Every Kafka drain at 64 KiB finished in under 1 s, so Kafka publishes no
  64 KiB drain rate.

Kafka is the reference backend for the batched-consume flow. Its batch and
parallel scenarios declare one partition per consumer so every group member
gets work. Its `publish_single` row is bounded by librdkafka's default 5 ms
`linger.ms`, because the publisher awaits each delivery report. That is
shove's default configuration and is what the row is meant to show.

Budget per consume cell a fill of up to six million messages, a drain of
several seconds, three rungs of ten seconds each, and group setup around
each. A backend's wall clock is set by its drain rate, because the corpus is
a count: the slower the backend, the longer the same corpus takes to fill and
drain while measuring exactly the same thing.

An hour is the right order for the fast backends and roughly half what the
slow ones want. One 64 B, two-consumer `consume_batch` drain per backend, run
back to back on one idle 8-core Linux host, measured these rates — a guide
for scheduling, not published numbers:

| backend | msg/s | full matrix |
|---|---|---|
| `inmemory` | ~1 100 000 | minutes |
| `kafka` | ~240 000 | about an hour |
| `redis` | ~166 000 | about an hour |
| `nats` | ~48 000 | about an hour |
| `rabbitmq` | ~18 000 | closer to two |
| `sqs` | not timed on the emulator yet | its corpora are small, see the deviation above |

Ratios move with the host; the ordering does not. Time one cell before
committing an evening to a backend nobody has measured here.

### The in-process byte cap deviation

In-process is the one backend that does not cap its drain corpus at the
matrix's 3 GiB. It runs **32 GiB**, set as `INMEMORY_DRAIN_MAX_BYTES` in
`scripts/bench.sh` and substituted into the matrix for that target only; every
other knob, including `--drain-messages`, is shared. The script prints a
`deviation:` line at the top of the in-process log.

This is the mirror image of the SQS deviation. SQS drains a smaller corpus
because its emulator holds less than the pinned corpus; in-process is allowed a
larger one because it is the only backend fast enough that the pinned *byte
cap* means something else there. At 3 GiB the 64 KiB leg is
49 152 messages, and the last pre-cap in-process leg drained every one of its
64 KiB cells in 0.09-0.46 s — under the 1 s floor, so the harness marked all
eleven rows `setup_bound` and the charts withheld all eleven. The fastest
backend in the set published no 64 KiB consume rate at all. That is the hole
the cap was added to close.

Why only in-process gets it: 3 GiB is not a cautious number for the others, it
is the containerised limit. Every other backend stages its corpus inside the
8 GB Docker VM — Redis and NATS in container memory, Kafka through its page
cache — where 3 GiB is already over a third of the VM, and where a 3.2 GB
backlog has already taken Redis down mid-pass (see the backlog cap). In-process
stages its corpus in the harness process on the 64 GB host and never starts a
container, so it is the one backend whose cap can rise without touching the VM.

The published in-process leg carries the cap, so the paragraphs below are
measured rows rather than a forecast. At 32 GiB the 64 KiB leg drains 524 288
messages — 32 GiB of payload staged in the harness process, which is the cap
doing exactly what it says. All twelve 64 KiB drain rows land in 3.1-10.8 s,
every one of them clears the floor as `framework`, and the leg publishes whole
where it was withheld whole. In the 0.18.1 document they land in 1.9-10.5 s.

Rates at that corpus are 43 k-147 k msg/s in the pass that introduced the cap
(44 k-241 k in the 0.18.1 document), well below the 95 k-514 k the same cells
reported at 49 152. A rate measured over a 0.1 s window does not predict
the rate over a 5 s one, so size the corpus from the window you want, not from
the throughput a sub-floor cell happened to report. `MIN_FRAMEWORK_CORPUS_MESSAGES`'s
own doc declines to chase a window that hardware speed keeps moving — a cell
landing under the floor is not plotted, which costs one bar rather
than the pass.

It moves the 1 KiB leg too, by design: at 3 GiB that leg was byte-bound at
3 145 728, and 32 GiB puts it back on the pinned count of 6 000 000 where the
64 B leg already sits. In-process now runs two of its three legs on the matrix's
own corpus rather than one, in 2.1-9.8 s per 1 KiB cell in the pass that
introduced the cap, and the 1 KiB cell that previously drained in 0.95 s
cleared the floor with the rest. In-process has since got faster: in the 0.18.1
document its 1 KiB batch drains with four and eight consumers, and at 64 B its
batch drains with two, four and eight and its parallel and group drains with
eight, finish in 0.24-0.81 s and are `setup_bound`.

As with the SQS deviation it is recorded on the rows, not only here: every
drain row carries `drain.corpus`, and the performance page states the corpus
each backend drains.

One thing it does **not** fix, so the rerun is not read as fixing it: two cells
failed "consumed before assembly" at 64 KiB with eight consumers, and the cap
clears only one. In-process cleared — its batch drain assembled at 55 000 of
524 288, comfortably inside the first half — and it has no failures left. The
other is RabbitMQ's `consumer_group`, whose eight-consumer drain ran through
47 950 of 49 152 messages before the last worker was assigned on the 0.18.0
re-measure. The cap cannot reach it: RabbitMQ stages inside the 8 GB VM at the pinned
3 GiB, and putting the assembly well under half a corpus needs ~196 k messages,
or 12 GiB inside that VM. That one is a worker-assembly cost rather than a
corpus size. On the 0.18.1 re-measure the same cell assembled at 352 of
49 152 and published a row, so the 0.18.1 document has no drain failure; the
cap is still not what cleared it.

## Results document and provenance

The harness merges each backend's run into the results document by backend
key, so running the seven backends in sequence against one path accumulates a
single cross-backend document.

The document carries one provenance block, host, OS, core count, RAM, Rust
and shove version, for every run in it. The harness refuses to merge a run
from a different environment into an existing document rather than mislabel
the rows already there. When that happens you have two honest options:

```sh
# Start a new document, moving the old one aside with a timestamp.
scripts/bench.sh kafka --fresh

# Or write somewhere else and compare by hand.
scripts/bench.sh kafka --results-file /tmp/kafka-only.json
```

Never edit the provenance block to make a merge go through.

Rerunning a single backend into the current document replaces only that
backend's entry. That is the intended way to refresh one backend after a
change to it, as long as the host and toolchain still match the document.

### `withheld[]`: the cells the document declines to publish

Every field on a row is a measurement. `comparability` is a claim *about* a
measurement — that the machine it was taken on, rather than the backend, set
the number — and the harness cannot detect that, so it is added by hand
against evidence recorded in this file. It takes one of a closed set of
values; today that set is `host_clock_floor` (see **A lone consumer on the
macOS host clocks down**), and the two cells carrying it are Redis
`consume_batch` at 64 B and at 1 KiB with one consumer.

**A withheld cell does not sit in `results[]`.** It lives in a sibling
`withheld[]` array on the backend's run, carrying the row it would have been
plus the required cause. That placement *is* the withholding, and it is the
part an earlier version of this section got wrong. The marker was first
carried as an optional field on an ordinary `results[]` row, justified on the
grounds that it "only ever withholds" — that a reader which does not know the
field publishes exactly what it published before, so it could never turn a
correct reading into a wrong one. The premise is true and the conclusion does
not follow: what such a reader published *before* is the reading the marker
exists to retract. Neither the harness's results struct nor the chart
generator's denies unknown fields, so every reader built before the marker
existed went on parsing those rows and deriving 0.457 and 0.439 as results,
with no signal that its interpretation was obsolete. A disclaimer a reader can
ignore withholds nothing from a reader that ignores it.

Moving the cell fixes that for every reader at once, including ones this
repository does not contain: a reader that has never heard of `withheld[]`
finds *no row* for those cells and cannot derive a ratio from a row it does
not have. It loses exactly the two numbers it must not publish and keeps every
number it may.

A `schema_version` bump is the usual way to make an old reader refuse a
document it can no longer read correctly, and it is the wrong instrument here —
not because the declaration would merely read oddly, but because the version
field is a **live interlock**. `merge_results_file` refuses to merge a run into
a document whose version is not the one this harness writes, and the harness
raises the same refusal before the sweep rather than after hours of broker
time. Bump the committed document past 7 to retract two cells and every later
single-backend refresh of it is refused: the only way to refresh one backend
would be to re-measure every backend. Withholding by placement needs no version at
all.

#### `document_contract`: the contract these bytes conform to, versioned in the file

What the paragraph above establishes is that the bump is unavailable. It does
not make the declaration true, and stating only the first invites reading the
second. So, plainly: **`schema_version` alone does not describe
`benches/results/bench-results.json` as it stands.** The v7 field contract
types `scaling_efficiency` as a plain `f64`, and six of the document's
`results[]` rows null it. The `7` it declares is the contract every row was
**produced** under, and the producer interlock described above; it is not, on
this artifact, a complete description of the field contract.

That leaves a real gap, and this section closed it twice without closing it:
first with prose — a read rule stated here, that a reader holding the JSON has
no reason to look for — and then with a bare list of departure names in the
document. The second is better than the first and is still not a contract. A
reader meeting a file whose field contract is not the one its `schema_version`
names has to be able to say *this is not a contract I know* and stop, and an
unordered list cannot give it that: it surfaces only the names a reader happens
not to recognise, and a later contract that re-types a field already in the
list surfaces nothing at all.

So the document carries a contract of its own, versioned independently of
`schema_version`, in a key beside it:

```json
{
  "schema_version": 7,
  "document_contract": {
    "version": 1,
    "deviations": ["nullable_scaling_efficiency"]
  },
```

Two version numbers, because there are two questions and the interlock forbids
answering them with one field. `schema_version: 7` says which contract the rows
were **produced** under, and is the producer interlock described above.
`document_contract.version: 1` says which field contract these bytes actually
**conform to**, and is what a reader keys on. A document that conforms to its
`schema_version`'s field contract carries no `document_contract` key at all —
which is every document a clean run of the harness writes.

Contract 1 is defined in one place per reader — `DOCUMENT_CONTRACTS` in
`examples/common/stress_test.rs`, mirrored in `examples/common/chartgen.rs` —
as exactly this set:

> **`nullable_scaling_efficiency`** — one or more `results[]` rows carry
> `scaling_efficiency: null`, where the declared `schema_version`'s contract
> types that field as a plain `f64`. A `null` means the family's one-consumer
> baseline is in `withheld[]`, so the quotient is disclaimed; it never means
> zero, and it is never a number that went missing.

The `deviations` array beside the version restates what the version already
names. That is deliberate: the integer is what a reader keys on and what the
refusals gate, the array is what a person reading the artifact sees without the
table to hand. Two statements of one fact are only worth carrying if nothing
can drift them apart — so the readers refuse a version whose expansion says
something else, in either direction.

An **unknown** contract version is a refusal at the declaration, and that is
what the bare list could not buy. `chartgen::parse_str` checks it in the
version probe, *before* the typed deserialisation and in the same place an
unknown `schema_version` is checked, so a document written under a later
contract is refused for the contract rather than for whichever field that
contract re-typed. The harness raises the same refusal twice: in
`refused_results_file_version`, before a sweep starts, where finding out late
costs hours of broker time, and in `merge_results_file`, which is the
authority. What no key here can do is reach a reader that predates it; that
reader is stopped by the `null` itself, which is why the retraction lives on
the field rather than in this declaration — see *Withholding a row withholds
what was derived from it* below.

That distinction is the whole difference between this and the
ignorable-disclaimer mistake this section elsewhere is the repair of. That
mistake was to make an additive key carry the **retraction** — an old reader
skips the key and republishes `7.3473…`, the withheld measurement in quotient
form. Here the retraction is the `null`, which no reader can skip; the contract
states which contract moved, for a reader that has already been stopped by it,
or refuses one that knows the key and not the version.

Because it is hand-added, the declaration is checked rather than trusted, in
every direction and by both readers. `validate_document_contract` in the
harness (`examples/common/stress_test.rs`) refuses a member outside the closed
vocabulary, a duplicate, a version outside `DOCUMENT_CONTRACTS`, an expansion
that is not the one its version names, rows that null a derivation under no
declaration, and a declaration no row exhibits — and it runs **before** the
version gate, since a document whose declared version does not describe it is
precisely the document the key exists for. The chart generator enforces the
same rules in `validate`, which is what holds the committed artifact to them on
every `cargo nextest run --no-default-features`. And the harness *derives* what
it writes from the rows (`document_contract_for`), so no run can produce a
nulled derivation without producing the statement of it, the key leaves the
document the moment the nulls do, and a future deviation with no contract
naming it stops the merge rather than being written undeclared.

The deviation is bounded and pinned as well as declared.
`the_committed_documents_only_deviation_is_the_withheld_derivations`
(`tests/chartgen.rs`) asserts its exact extent against the real artifact: the
document nulls that field on exactly six rows, all of them Redis
`consume_batch` drains at 64 B and 1 KiB with two, four and eight consumers,
each in a family whose one-consumer row is withheld — and on no other row, of
any backend or flow. A seventh null cannot arrive quietly under the v7 label.
`the_committed_document_declares_the_deviation_it_carries` pins the
declaration itself, and
`a_document_that_nulls_a_derivation_without_declaring_it_is_refused` pins both
halves of the rule against that same artifact. The contract's own two
properties are pinned beside them:
`an_unknown_document_contract_is_refused_at_the_version_not_at_a_field`
(`tests/chartgen.rs`) puts a contract from the future on the real document and
asserts the refusal names the contract even when the rows could not
deserialise at all, and
`a_document_contract_this_harness_does_not_know_is_refused_at_the_declaration`
(the harness's own tests) asserts the same on both of the harness's refusal
points, plus the version-against-expansion check. And
`the_committed_document_is_one_this_producer_would_write` (the harness's own
tests) holds the hand-edited artifact to the producer that guards every merge:
its version gates, every run's row rules, and the declaration it would derive
from those rows.

All of it expires together, and has twice already. The harness never writes a
`withheld[]` entry, so a re-measure of Redis writes ordinary rows, no nulls and
no `document_contract` key, and those tests fail by design. The 0.18.0 and
0.18.1 re-measures did exactly that; each time the same two cells showed the
same signature against the new numbers (see **A lone consumer on the macOS host clocks
down**), so they were withheld again by hand, with their six derivations nulled
and the declaration restored. A re-measure where the cells no longer show it
retires the withholding, and this section is rewritten with the tests.

The rest of what makes a hand-added claim safe in a generated document:

- **A typo cannot go quiet.** A value outside the closed set is refused by the
  harness on the way into a merged document and by the chart generator on the
  way out, rather than ignored — an unknown marker that read as "no marker"
  would leave the cell withheld with no stated cause. A `withheld[]` entry
  without a marker is refused for the same reason, and a marker left behind on
  a `results[]` row is refused because there it would not bind.
- **A cell is published or withheld, never both.** A `results[]` copy would
  chart, so the document would publish exactly the number its `withheld[]`
  copy disclaims.
- **Withholding a row withholds what was derived from it.** Moving the row is
  only half the job. `scaling_efficiency` is each family's throughput over its
  *one-consumer* row, so withholding that row while leaving the quotient
  published hands a reader the disclaimed number back in derived form: Redis
  `consume_batch` at 64 B / 2c would publish `7.347317055116929`, which is
  `1,135,896 / 154,600`, computed from the unrounded rates — the withheld
  measurement. Those rows now publish
  `scaling_efficiency: null`, and the harness refuses both mistakes: a
  quotient over a withheld baseline, and a `null` where the baseline *is*
  published (which would claim a withholding the document never declared).

  This is also where a reader of the declared contract is made to **refuse**.
  `scaling_efficiency` is a plain `f64` in the v7 field contract, so a reader
  built against that contract fails to parse a
  nulled row instead of quietly republishing a stale derivation — the refusal
  a `schema_version` bump would normally buy, on the one field whose meaning
  actually changed, and at no cost to a document that withholds nothing, where
  every row still carries a number.

  The cost that *is* paid is stated rather than hidden: serde types a
  document, not a cell, so such a reader loses the whole file rather than the
  six rows, and its error names a field rather than a version. Neither is
  avoidable here. A bump would not soften the first — an old reader refuses a
  bumped document *entirely*, which is the point of bumping — and it is not
  available for the interlock reason above. Nor would dropping the field
  instead of nulling it: absent and `null` are the same parse failure against
  a non-`default` `f64`. What the null buys over silence is that the failure
  happens at all — and what `document_contract` buys on top of it is that the
  operator reading `invalid type: null, expected f64` finds the contract the
  file conforms to named in the same file, rather than having to reach this
  page to learn which contract moved.

  That cost is asserted, not merely conceded.
  `a_v7_field_contract_reader_clears_the_version_gate_and_then_keeps_no_row_at_all`
  (`tests/chartgen.rs`) runs the most permissive v7 reader there can be — the
  nulled field typed `f64`, every other key ignored, nothing denied — over
  the real artifact: it clears the version gate the document advertises,
  then refuses the file with `invalid type: null, expected f64`, keeping no
  row of any backend. Its control fills in exactly those six cells, touches
  nothing else, and the same reader then takes every published row. So the
  nullability is the whole of what such a reader cannot take from this file.
  The one softening that argument leaves open, dropping the field rather than
  nulling it, is caught there too: against a reader carrying
  `#[serde(default)]` it would read as `0.0` for the withheld families, and
  the test fails on the error the document no longer produces.
- **A merge preserves it; a re-measure drops it.** Refreshing another
  backend's leg keeps that backend's entries. Re-measuring the withheld
  backend writes ordinary rows and no entries, deliberately: the claim is
  about one number, and a new number has to earn it again.
- **A withheld cell is never a gap.** The parallel-vs-batch chart names it in
  its legend (`redis batch: withheld`), the performance page states its cause,
  and a run whose cells are all withheld is not a silently-failed run.

## Regenerating the charts

```sh
scripts/bench.sh charts
```

This renders every SVG under `docs/public/bench/` from the results document
and then runs the chart-generator test target, which byte-compares the
committed SVGs against the committed document. Each chart carries only a
title, a one-line subtitle, its axes and legend, and a one-line provenance
footer; every caveat a reader needs lives on `docs/pages/ops/performance.mdx`
beside the chart, and a test holds that page to the document's failures,
withheld cells and non-representative runs. CI runs the same test, so a
results change that is not accompanied by regenerated charts fails there.

The unsuffixed files are the 64 B charts. The three families that slice on a
single payload (throughput vs consumers, parallel vs batch, dispatch
latency) also render at each larger harness payload as a `-1kib` / `-64kib`
sibling, each with its own `-dark` variant.

## Extra harness arguments

Anything after `--` goes to the harness verbatim, for knobs the matrix does
not pin:

```sh
scripts/bench.sh kafka -- --batch-max-size 1000 --batch-max-age-ms 100
scripts/bench.sh kafka -- --prefetch 200
scripts/bench.sh kafka -- --hardware-label "c7g.2xlarge"
```

Rows produced with a non-default knob are not comparable with the published
ones. Keep them in a separate results file.

## Reading a run

The harness prints a table per scenario and a summary at the end. What to
check before trusting a document:

- `Failed scenarios:` at the end of the log. A failed scenario is recorded in
  `failures[]` and produces no row, so a chart drawn from it is missing a
  point rather than showing a bad one.
- `handler_cost` on each row. `framework` means the window measured shove;
  `setup_bound` means the window was too short or unseparated from setup and
  the number is a stopwatch reading, not a rate.
- `setup_secs` on the consume rows. Every consume driver but one holds a
  readiness barrier and records the interval it excluded. `None` is expected on
  `consume_fifo`, which cannot hold one — a sequenced drain is not measurable,
  so that driver publishes its corpus inside the timed window and its
  negligible-handler rows stay `setup_bound`. `None` on a `dlq_drain` row is a
  row from a v6 document instead; the two are not comparable, which is why a v6
  file is refused at merge rather than written into.
- The `Offered-load rungs` table at the end of the log, one line per rung
  with its verdict. A cell whose first rung is already producer-bound is a
  host that cannot drive the ladder for that payload, not a backend result.
- The `drain:` line under each consume cell: `unique_at_start` well under
  half the corpus, `duplicates` at zero on the backends that deliver once,
  and a window of several seconds. A cell that failed as consumed before
  assembly wants a larger `--drain-messages`, not a rerun.
- Rows flat across consumer counts on RabbitMQ are the broker, not the
  harness: one classic queue is one Erlang process, and at 64 B it moves
  about 35k msg/s in this VM whether one or eight consumers drain it and
  whether they share a connection or not (2026-09-10). The publish fill hits
  the same ceiling. A cell 10 to 15 % under its neighbours is inside the
  cell-to-cell noise seen on the same host.
- A **1-consumer** cell far under its own 2-consumer per-consumer rate on the
  macOS host is that host's clock management, not the backend and not the
  flow: the measured Redis `consume_batch` 64 B row draws 155k at one
  consumer against 568k each at two, and repeated quiet-host runs of it draw
  anywhere in 130-270k. Such a row is a floor, so it is not a rate to reason
  from and not comparable across backends or versions — see **A lone consumer
  on the macOS host clocks down**, and the cell's place in `withheld[]` under
  `comparability: "host_clock_floor"`, which is the same statement in the
  data. The per-consumer rate at two consumers is
  the test, and it isolates the affected rows across the whole document: it is
  3.67x and 3.47x the 1c rate on those two Redis cells, and **at most 1.53x**
  on every other 1c `consume_batch` drain cell in the document. The 1.53x is
  in-process at 1 KiB, whose 1c row (877k) is within 1 % of the 0.18.0
  pass's 884k while its 2c row rose from 1.28M to 2.68M; every other cell is
  at most 0.97x, holding flat or falling from one to two consumers the way
  contention makes them.

## Related benchmarks

The Criterion targets under `benches/` are separate from the stress matrix
and are not part of the published document:

```sh
cargo bench -q --no-default-features --bench pure_paths            # broker-free paths
cargo bench -q --features inmemory --bench consumer_overhead       # shove's own per-consumer cost
cargo bench -q --features inmemory --bench inmemory_flows          # flow coverage over in-memory
cargo bench -q --features rabbitmq --bench publish_throughput      # Docker
cargo bench -q --features rabbitmq --bench autoscaler              # Docker
```
