# go-mini-feed

[![CI](https://github.com/chaugiakhang193/go-mini-feed/actions/workflows/ci.yml/badge.svg)](https://github.com/chaugiakhang193/go-mini-feed/actions/workflows/ci.yml)

A learning project: a small market-data feed pipeline written in Go. The pipeline receives FIX 4.4 messages
over UDP multicast, forwards the raw bytes through RabbitMQ, parses them into JSON and hands the results to
downstream consumers; the status table below shows what exists today. Everything runs locally, and every
instrument, identifier and price is synthetic.

The goal is to practise the concurrency and messaging patterns such a pipeline needs — one writer per ordered
stream, partitioning by key, backpressure, acknowledging only after the work is done, graceful shutdown — and to
measure what happens when they are done wrong.

## Status

| Component | Status |
|---|---|
| Local stack: RabbitMQ (vhosts `/lab`, `/lab-replica`) and Redis | done |
| Configuration: YAML structure + environment values, validated on load | done |
| FIX 4.4 codec: encoding, decoding, BodyLength and CheckSum checks, repeating groups | done |
| RabbitMQ labs: unroutable messages, publisher confirms, durability across a restart, retry limits, per-key order in a worker pool | done |
| `feed-gateway` | receives every group, keeps the raw feed on disk and publishes it to RabbitMQ with publisher confirms |
| `feed-sim` (exchange simulator) | done |
| `feed-processor` | consumes the raw queue with manual acknowledgements, handles it on one partition per instrument and publishes trades and quotes as JSON; its records survive a restart in Redis |
| `feed-consumer` | a downstream consumer: adds the Unix time to each trade and publishes it on a Redis channel |

## Architecture

Sizes come from `configs/config.yaml`.

```
Exchange simulator (feed-sim)
│ UDP multicast, one group per kind of data; no acknowledgements, so packets can be lost, duplicated or reordered
│   239.255.10.1:46001  security definitions   (FIX 35=d)
│   239.255.10.2:46002  market data            (FIX 35=X)
│   239.255.10.3:46003  snapshots              (FIX 35=W)
│   239.255.10.4:46004  heartbeats             (FIX 35=0)
│        ▼  all groups joined on one network interface (SERVER_IP_ADDRESS)
│
┌─ INGEST GATEWAY — process feed-gateway   (one process per market: --multicast=configs/multicast/<market>.yaml)
│
│ start-up: connect to RabbitMQ (optionally wrapped with a replica broker)
│           → create the shared channel → start one publisher goroutine
│           → start one listener goroutine per multicast group
│
│  listener security definitions ─┐
│  listener market data ──────────┤  each listener, in a loop:
│  listener snapshots ────────────┤   read UDP with a 500 ms deadline (wakes up to notice shutdown)
│  listener heartbeats ───────────┘   → copy the bytes out of the reused read buffer
│        │                             → raw log, only if enabled for the group; sent without waiting
│        │                               (a full log queue drops the line)
│        │                             → label with the group's exchange and routing key from the config
│        │                             → never parse the FIX payload
│        ▼ send without waiting: when the channel is full the listener drops the packet and counts it per group
│  shared channel  (bounded, 10,000 messages)
│        ▼
│  publisher goroutine  (exactly one: publishes in the order messages were enqueued)
│        │ declares each exchange the first time it sees it
│        ▼ publish through the broker interface
│  gateway → replicating broker ─┬─ RabbitMQ /lab            primary, synchronous, retried with exponential backoff
│                                └─ RabbitMQ /lab-replica    replica, asynchronous: one goroutine, bounded queue, circuit breaker
└──────────────────────────────────────────────────────────────────────────────────────────
│
RabbitMQ  (vhost /lab)
│ exchange demo_all_raw  (topic)   ◄── body = raw FIX bytes, unchanged
│        │ binding "#"
│        ▼
│ queue LAB_demo_all_messages      (declared by the processor at start-up; messages wait here while it is down)
│        │ pushed to the consumer, at most 1,000 unacknowledged at a time (prefetch)
│        ▼
┌─ PROCESSOR — process feed-processor
│
│ start-up: declare the output exchanges and the input queue → register handlers → serve /metrics and /health
│           → wait until Redis answers → read every record from Redis into memory
│           → start 16 partitions, one worker goroutine each → start consuming
│
│  consumer goroutine  (exactly one, manual acknowledgements)
│        │ every delivery carries its own ack / nack, which the worker calls later
│        ▼
│  dispatch: scan tag 48 (SecurityID) in the raw bytes, without a full parse
│        │ partition = FNV-1a(SecurityID) % 16     → one instrument always lands in the same partition
│        │ partition full → nack with requeue      → the consumer never blocks, but order within an instrument can break
│        ▼
│  partition 0   queue[1000] ──► worker 0   ┐
│  partition 1   queue[1000] ──► worker 1   │  one worker per partition, fixed at start-up
│  ...                                      │  parallel across instruments, sequential within one instrument
│  partition 15  queue[1000] ──► worker 15  ┘
│        │ each worker, one message at a time:
│        ▼
│  parse FIX → route by message type (tag 35) → handler      (handlers return a result; they never publish)
│        ├─ d  → cache the security definition: memory + asynchronous Redis write → nothing published
│        ├─ X  order book → resolve the symbol: memory, else Redis → JSON quote
│        │                  → exchange demo_bid_offer, routing key per board
│        │     trade      → resolve the symbol, infer the aggressor side → JSON trade
│        │                  → exchange demo_matched, routing key per board
│        └─ any other type → skipped and counted
│        ▼
│  output goroutine  (exactly one: publishes the results of all workers in batches of at most 500 messages)
│        ▼
│  handled, output confirmed if any → ack      broken message → reject         (at-least-once delivery)
│                                              └─ RabbitMQ dead-letters it: exchange demo_rejected → demo_rejected_messages
└──────────────────────────────────────────────────────────────────────────────────────────
│
RabbitMQ  (vhost /lab)
│ exchange demo_matched    ◄── JSON trades
│ exchange demo_bid_offer  ◄── JSON quotes
│        ▼
Downstream consumers declare their own queues and bind the routing keys they need
│        e.g. feed-consumer: queue LAB_demo_trades_all → add unix_time → Redis PUBLISH match
```

## Design notes

- **One publisher per gateway.** All listeners share one bounded channel read by a single goroutine, so messages
  are published in the order they were enqueued. That is not a promise about arrival order across groups:
  listeners race each other to enqueue. The channel is bounded on purpose: when it is full, a listener drops the new
  packet and counts it instead of growing memory without limit. A listener that blocked would leave the loss to the
  kernel, where the gateway cannot count it. `labs/backpressure` measures both.
- **Partition by instrument.** Messages about one instrument must be handled in order (a security definition before
  its prices), while different instruments can run in parallel. Hashing the security ID to a fixed partition gives
  both, the same way keyed partitions work in Kafka. Adding workers to one partition would break the ordering.
  The partition is chosen from tag 48 of the raw bytes. `fix.Scan` finds it without decoding the message and compares
  the tag from the start of a field, since `148=` ends in `48=` too.
- **The prefetch bounds the partitions.** RabbitMQ sends at most `rabbitmq.prefetch` messages ahead of their
  acknowledgements, so a partition whose buffer is at least that large never fills up. With a smaller
  `processor.partition_buffer` a busy instrument can fill its partition, the messages that do not fit go back to the
  queue, and they come back behind newer ones. The processor warns about that at start-up.
- **Acknowledge after the work is done.** The processor acks a message only after handling it succeeds and, when the
  message produces an output, after that output is published. A crash before the ack causes redelivery instead of
  silent loss (at-least-once). Durability end to end also needs publisher confirms and persistent messages, since a
  publish that returns has only reached the socket. See RabbitMQ's
  [consumer acknowledgements and publisher confirms](https://www.rabbitmq.com/docs/confirms).
- **Repeating groups are rebuilt from ordered fields.** In a FIX repeating group every entry starts with the same tag,
  and the group has no end marker. The decoder keeps fields in wire order, starts an entry at the group's first tag and
  ends the group at the first tag that is not a member. Parsing into a map keeps one value per tag, and searching for
  `83=` as a substring also matches `283=`. `labs/fixtraps` reproduces both next to the correct decoder. See
  [anatomy of a FIX message](https://www.onixs.biz/insights/anatomy-of-a-fix-message).
- **Synthetic, locally scoped data.** Multicast groups live in `239.255.0.0/16`, the IPv4 local scope defined in
  [RFC 2365](https://www.rfc-editor.org/rfc/rfc2365). Messages use [FIX 4.4](https://www.fixtrading.org/standards/fix-4-4/)
  framing and public tags only: FIX 4.4 tags plus three defined from FIX 5.0 SP1 onwards (MarketSegmentID 1300,
  HighLimitPrice 1149, LowLimitPrice 1148).

## Configuration

| Source | Holds | Where |
|---|---|---|
| YAML | structure that is the same on every machine: exchanges, queues, sizes, partitions, Redis DB numbers | `configs/config.yaml` |
| YAML, one file per market | multicast groups; **the file name is the market type** | `configs/multicast/<market>.yaml` |
| Environment | values that differ per machine: hosts, ports, credentials, the NIC address for multicast | `.env` (copy of `.env.example`) |
| Flags | values that differ per run | `--config`, `--multicast`, `--env-file`, `--http` |

Unknown YAML keys, a second YAML document, non-multicast addresses and duplicate groups are rejected at start-up.
Loading stops at the first file that fails to decode; validating a decoded file reports all of its problems at once. Adding a market means adding `configs/multicast/<market>.yaml` and running
another gateway with `--multicast=configs/multicast/<market>.yaml`; no Go code changes.

## Quick start

Requirements: Linux or WSL2, Go 1.26, Docker with Compose, `make`, and a C compiler for the race detector.

```bash
cp .env.example .env
make up        # RabbitMQ + Redis, waits until healthy
make smoke     # vhosts, the dev user and Redis answer
make config    # load and print the gateway configuration
make race      # unit tests with the race detector
make itest     # integration tests against the running stack, with multicast on this host
make down      # removes the containers and their data
```

RabbitMQ listens on `localhost:5673` with its management UI at `http://localhost:15673`, and Redis on
`localhost:6381`. The `lab` / `lab` user exists for local development only, and every port binds to `127.0.0.1`.

GitHub Actions runs `gofmt`, `make vet`, `go build` and `make race` in one job, and `make up`, `make smoke` and
`make itest` in another, on every push to `main` and on every pull request.

`make itest` ends with `test/pipeline`. It builds the four programs, sends one tick from the simulator to a Redis channel and
stops every program with a signal. A TCP proxy in front of RabbitMQ also cuts the connections of the gateway and of the
processor and keeps a confirm from the processor. Another one keeps Redis away while the processor starts. The containers
run on. The test uses exchanges, queues, UDP ports and Redis databases (14 and 15) of its own and removes what it
created, so it can run next to a pipeline in use. The host needs a default route on an interface that can do multicast,
and the test fails with a hint when a datagram does not come back.

The simulator needs no containers. It sends each packet kind to the multicast group of the same name in
`configs/multicast/demo.yaml`:

```bash
go run ./cmd/feed-sim -scenario one-tick    # a definition, an order book and a trade
make sim                                    # a stream of prices, snapshots and heartbeats until Ctrl+C
go run ./cmd/feed-sim -scenario stream -count 200 -drop 0.1 -dup 0.05 -reorder 0.05
```

`-drop`, `-dup` and `-reorder` make the network lose, repeat and swap packets after the sequence number (tag 34) is
assigned, so a receiver sees gaps, repeats and out-of-order numbers. `-transport unicast` sends to `127.0.0.1` on the
same ports instead of the groups. `-time-only` leaves the date out of TransactTime (tag 60), and the processor takes it
from SendingTime (tag 52) of the same packet. At the end the simulator logs one `op=sim_done` line per packet kind with
the counts.

The gateway needs the stack. Run the steps in this order. A message published before its queue is bound has no queue
to go to, and RabbitMQ drops it (see [unroutable messages](https://www.rabbitmq.com/docs/publishers#unroutable)).

```bash
make up
make gateway                                          # first terminal; Ctrl+C stops it
```

In a second terminal, declare the exchange, bind a queue to it, then start the simulator. The exchange is declared
the way the gateway declares it (durable topic). A second declaration with the same settings changes nothing, and
this step may run before or after the gateway declares the exchange. `-f` makes `curl` exit with an error on an HTTP error
status such as 404, and `&&` stops at the first failed step:

```bash
A='curl -sSf -u lab:lab -H content-type:application/json'; B=http://localhost:15673/api
$A -X PUT $B/exchanges/%2Flab/demo_all_raw -d '{"type":"topic","durable":true}' &&
$A -X PUT $B/queues/%2Flab/LAB_demo_all_messages -d '{"durable":true}' &&
$A -X POST $B/bindings/%2Flab/e/demo_all_raw/q/LAB_demo_all_messages -d '{"routing_key":"#"}' &&
go run ./cmd/feed-sim -scenario stream -rate 50 -count 100
```

`make processor` starts the other end. It declares the input queue, the raw exchange and the binding itself, so with
the processor running the `curl` step is not needed and the processor may start before or after the gateway:

```bash
make processor                                        # first terminal
make gateway                                          # second terminal
go run ./cmd/feed-sim -scenario stream -rate 2000 -count 10000
```

The processor remembers each security definition (`35=d`), since the market data packets (`35=X`) name an instrument by
its SecurityID alone. A packet with book levels becomes a quote on `demo_bid_offer`, a packet with a trade becomes a
trade on `demo_matched`. The routing key follows the board (`processor.board_keys`). The packets do not say who started
a trade, and the processor infers it from the book before the trade: a price at the best ask or above is a buy (`B`), a
price at the best bid or below is a sell (`S`), and anything in between has an empty side. `-scenario one-tick` gives
one quote and this trade:

```json
{"symbol":"AAA","board":"MAIN","session":"CONT","seq":2,"time":"2026-12-22T15:57:09.328Z","price":64000,"volume":200,"side":"B","cum_volume":200,"cum_value":12800000,"prev_cum_volume":null,"open":64000,"high":64000,"low":64000}
```

The Go types of both messages are in `pkg/feed`. A topic exchange drops what no queue is bound for, so a consumer has
to declare its queue before the messages come. Delivery is at least once. A message can arrive twice after a crash or
reconnection. Keep the first message of each type for a given `symbol`, `board`, `seq` and `time`. The sender starts
`seq` at 1 again on restart. A trade processed twice can have a different `prev_cum_volume` or `side` in its second copy.

`feed-consumer` is an example of such a consumer. It adds `unix_time`, the time of the trade in milliseconds, leaves out
copies and publishes each trade on the Redis channel `match`:

```bash
make consumer                                         # third terminal
docker exec -it go-mini-feed-redis-1 redis-cli subscribe match
go run ./cmd/feed-sim -scenario one-tick
```

`unix_time` comes from `time` and not from the clock of the consumer, which would be wrong for a feed that is played
again. `-board main` binds a second queue, `LAB_demo_trades_main`, to one routing key. A durable queue keeps its old
bindings, and a filter changed on the same queue would let the old boards through. A trade is acknowledged after the
`PUBLISH`, and while Redis is down the trades wait in the queue. A Redis that stops answering for a while and then
resumes can publish a trade twice on `match`. The consumer gives up on the `PUBLISH` and sends the trade again, and
Redis also runs the first one when it resumes. Redis [Pub/Sub](https://redis.io/docs/latest/develop/pubsub/) itself
delivers at most once, to those who are subscribed at that moment, and does not separate the numbered databases. A
queue without its consumer keeps filling up, so delete it after trying this.

The log of the processor counts the messages every 10 s and at the stop:

```
op=processor_stopped received=10047 acked=10047 requeued=0 rejected=0 unsettled=0 published=10000 skipped=27 type.0=7 type.W=20 type.X=10000 type.d=20
```

`received` is the sum of the next four. `rejected` messages are not valid FIX or lack a field the handler needs. They
are not requeued, since the same bytes would fail again and come back forever. The broker moves them to the queue
`demo_rejected_messages`, which keeps the latest 10,000 for a look at the raw bytes. A policy in
`deployments/rabbitmq/definitions.json` sets that up. RabbitMQ
[recommends policies](https://www.rabbitmq.com/docs/dlx) over queue arguments for dead lettering, since
an argument cannot be changed on a queue that exists. A stack that was started before the policy was added needs
`docker compose -f deployments/docker-compose.yml restart rabbitmq` to load it. A message whose handler panics is
rejected too and also counted as `panic.<type>` and in `feed_processor_panics_total`. The first panic of each type is
logged with its stack. What the handler changed in memory before the panic stays. Errors that Go cannot recover from,
such as running out of memory, still end the process. `skipped` messages have a
type without a handler. A `35=X` packet that arrives without its definition has no symbol. It is acknowledged and
counted as `dropped.no_definition`. A few of them are normal when prices follow the definitions at once. The two kinds
come from different multicast groups, and nothing orders one group behind another. `unsettled` messages got no answer and the broker delivers them again.
`published` and `feed_processor_published_total` count outputs in batches the broker confirmed in full. A failed
batch contributes zero even if some of its outputs already reached the broker.

Both programs serve `/metrics` in the Prometheus text format and `/health` as JSON, the gateway on `127.0.0.1:9464`
and the processor on `127.0.0.1:9465` (`--http` changes the address, and a second gateway for another market needs one
of its own):

```bash
curl -s localhost:9464/metrics | grep ^feed_
curl -s localhost:9465/health       # {"status":"ok"}
```

`/health` answers 503 while a connection to the broker is gone, the processor has no active input subscription, or
the broker [blocks publishers](https://www.rabbitmq.com/docs/connection-blocked). It names the affected component. The
processor subscribes after it has read its records from Redis, and `/health` answers 503 for `input` until then. A
Redis that goes away later does not change `/health`, since the processor goes on from memory. The replicas are not
part of it either, since the gateway never waits for them.
`feed_gateway_queue_length` shows a broker that falls behind before a packet is dropped,
`feed_gateway_dropped_total` the packets lost after that and `feed_gateway_unroutable_total` a queue that is missing.

RabbitMQ can confirm processor outputs with no queue bound to receive them and then discard them. The gateway's
`feed_gateway_unroutable_total` counts returns on the raw feed path. The processor does not request returns for its outputs.

On Ctrl+C the processor stops receiving and gives queued work and output confirms up to 3 seconds. A handler or
settlement already in progress can outlast this limit. Messages left without an acknowledgement return to the queue
when the input connection closes. The processor then exits with status 0, and a broker that is down does not change
that. An output the broker refuses ends it with status 1. Ctrl+C while the gateway, the processor or the consumer still
waits for a connection at its start is a normal stop with status 0 as well. That includes the wait of the processor for
Redis.

A broker that restarts does not end the processor. Both connections come back with the backoff of the gateway, and the
processor declares the queue and subscribes again. The log shows `WARN op=source_lost` and `op=consumer_reconnected`.
A client library that restores the connection alone would leave a process that looks alive and receives nothing. The
broker delivers everything that had no answer again. The processor finishes with the old deliveries before it takes the
new ones. Two copies of a message are never handled at the same time. An output that was published just before the break can arrive
twice. A connection the broker refuses, for a wrong password or a queue with other settings, still ends the process
with status 1.

The definitions come once, before the market opens. A processor that starts later finds them in Redis: `redis.secdef_db`
holds the definitions, `redis.stock_info_db` the last book and the totals of each instrument. The processor needs Redis
to start. While Redis is down, hangs or still loads its data, the packets wait in the queue, and the log shows
`WARN op=store_waiting` once and `op=store_ready` at the end of the wait. The wait has no time limit. A Redis that refuses
the connection, for a wrong password or a database number it does not have, ends the process with status 1. So does a
Redis user without the right to run `SCAN`, and one without `MGET` as soon as Redis holds a definition.

The processor reads every record into memory before it takes the first packet, and logs `op=records_loaded` with the
number of instruments. When Redis goes away in the middle, the processor waits again and reads everything from the
beginning. A record it cannot decode is left out and counted in `WARN op=records_left_out`.

After the start the processor works from memory and asks Redis only for an instrument it does not know, at most every
5 s per instrument. It writes in the background, every 100 ms, and never waits for a write. Ctrl+C writes the rest before
the process ends. After a `kill -9` the records can be up to 100 ms old. The first trade of an instrument may then report
a `prev_cum_volume` that is too low, or a side taken from an older book. The records can also be ahead of the output, by
the trades that were handled and not yet published. Those come again with a `prev_cum_volume` that already includes them.

When Redis goes down after the start, the processor goes on from memory, logs `WARN op=record_write_failed` once, and
retries pending writes. It has every instrument that was in Redis at its start or was defined since. An instrument that
is not in memory cannot be looked up then, and its `35=X` packets are dropped as `dropped.no_definition` until up to 5 s
after Redis is back. If Redis comes back empty, the next book or trade packet for an instrument rebuilds both its
definition and its day record. An instrument with no pending write and no new packets stays absent from Redis.

Run one processor per input queue. Two processors would split the packets of an instrument between them, and each would
overwrite the records of the other.

At start-up the gateway connects to RabbitMQ under the connection name `feed-gateway` and declares a durable topic
exchange for every exchange named in the group file. A broker that is down at that moment stops the start-up with
`op=broker_connect_failed` and no password in the message. Every packet is then published unchanged to the exchange
and routing key of its group. The management UI shows the queued messages (`http://localhost:15673`, Queues, Get
messages).

A publish that fails closes the connection, connects again after 200 ms (doubling up to 5 s), declares the exchanges
again and sends the same message, until it goes through. The gateway logs one `WARN op=publish_failed` when the outage
starts and one `op=broker_reconnected` with the number of attempts when it ends. While the broker is down the channel
between the listeners and the publisher (`gateway.queue_size`) fills up. A listener never waits for room in it. It
drops the packet and counts it per group. The raw log of the group still gets the packet. The publisher reads the
counts every 10 s between publishes. The first drop of a group is then logged as
`WARN op=queue_full group=... dropped=...`, and `op=packets` and `op=gateway_stopped` end with the total `dropped`.
During an outage the publisher waits inside a publish, so the warning follows `op=broker_reconnected`. A listener that
waited would stop reading its socket, and the kernel would drop the packets that no longer fit in the receive buffer
without the gateway counting them (`labs/backpressure` measures both).

The gateway publishes persistent messages and waits for the broker to
[confirm](https://www.rabbitmq.com/docs/confirms) them. It does not wait after every packet. It sends what is queued,
at most 500 packets, and waits once for all of them. `published` counts confirmed packets. A connection that breaks
before the confirm leaves the gateway without an answer, and it sends the unconfirmed packets again on the next one.
Some of them can arrive twice. A packet that no queue is bound for is confirmed too and then gone. The broker returns
it first, and the gateway logs the first one as `WARN op=message_unroutable` and the total at the stop. The replicas get
neither confirms nor persistent messages.

With `multiplexer.enabled: true` the gateway also connects to every vhost under `multiplexer.replicas`, under the
connection name `feed-gateway-replica`. A replica that cannot be reached at start-up stops the start-up like the
primary does. Each packet goes to the primary first, and its errors and retries are the ones described above. Only a
packet the primary accepted is copied to the replicas. Each replica has its own queue of `multiplexer.queue_size`
packets and one goroutine that publishes from it in order, with a 1 s timeout per publish. A slow or stopped replica
never holds up the primary. A full queue drops the packet for that replica. After 5 failed publishes in a row the
replica's circuit breaker opens and the packets are skipped for 5 s. One publish then tries the replica again, and
success closes the breaker. A replica can miss packets. The packets it gets keep the order of the primary. The
gateway logs `WARN op=replica_breaker_open` and `op=replica_breaker_closed` when the breaker changes state. On exit
the replicas get at most 2 s more to publish what is queued, and each logs one `op=replica_stopped` line with `sent`,
`dropped`, `skipped` and `failed`.

On Ctrl+C the listeners stop first and the publisher then sends what is still queued, for at most 3 seconds. A
broker that is down keeps the retries going until that limit. The packets still queued then are not sent, and
`op=gateway_stopped` counts them in `unpublished` next to `published`. Once shutdown has begun, the gateway restores
the default handlers for Ctrl+C and SIGTERM on a goroutine of its own. A signal that arrives after that stops the
process at once, without the drain. A broker that does not confirm the close of the connection is logged as
`WARN op=broker_close_failed`, and the gateway still exits with status 0.

It joins every group on the interface that owns `SERVER_IP_ADDRESS` (empty: the kernel picks one from its routing
table). An address on no interface, or on an interface that is down or has no `MULTICAST` flag, such as a Linux
loopback, stops the start-up: joining a group there succeeds and then receives nothing. Groups with `raw_log: true`
are written to `logs/<UTC date>/<market>/<group>.raw`, one line per packet: the receive time (RFC 3339, UTC), the
payload length and the payload bytes unchanged, SOH and line breaks included. A full raw log queue drops packets and
logs `op=raw_log_dropped` instead of slowing the socket reader. A raw file that cannot be written, on a full
disk for example, is logged once as `op=raw_log_write_failed` and tried again every 5 seconds. A line that was only
partly written is cut off, and `op=raw_log_resumed` gives the packets lost in between. The packets still go to RabbitMQ.
On exit `op=raw_log_closed` has the totals, and the gateway ends with status 1 because the raw log has a gap.

The gateway logs `op=packets` every 10 seconds while packets arrive and `op=gateway_stopped` with the count per group on
exit, as `packets.<group>=n`. Groups may share a port: each socket receives only the groups joined on it (on Linux,
`IP_MULTICAST_ALL` is turned off).

Each socket asks for `read_buffer_bytes` of receive buffer. Linux caps the request at `net.core.rmem_max` without an
error, so the gateway reads the granted size back and logs it:

```
WARN op=read_buffer group=price requested=8388608 granted=4194304 hint=raise net.core.rmem_max
```

The gateway keeps running with the smaller buffer; a burst larger than the granted size is dropped by the kernel.

## Labs

Each program under `labs/rabbitmq/` tests one broker behaviour and prints what it measured. They need the local
stack (`make up`) and use only `lab_*` exchanges and queues on vhost `/lab`. Every run that builds an experiment
deletes those objects and declares them again first. `replicaaudit` is the exception. It uses the queue
`LAB_replica_audit` bound to the raw exchange in both `/lab` and `/lab-replica` (the vhosts of
`configs/config.yaml`). The results below are from RabbitMQ 4.3.6.

```bash
go run ./labs/rabbitmq/unroutable
go run ./labs/rabbitmq/confirms -n 1000
go run ./labs/rabbitmq/retrylimit -scenario xdeath
go run ./labs/rabbitmq/retrylimit -scenario limit
go run ./labs/rabbitmq/poison
go run ./labs/rabbitmq/reconnect -scenario outage
go run ./labs/rabbitmq/reconnect -scenario leak
go run ./labs/rabbitmq/resubscribe
go run ./labs/rabbitmq/publishretry
go run ./labs/rabbitmq/memoryalarm     # needs the commands below in a second terminal
go run ./labs/rabbitmq/replicafanout -scenario order
go run ./labs/rabbitmq/replicafanout -scenario missing
go run ./labs/rabbitmq/requeue

# keyorder seeds the input queue, runs the pool, then audits the results per key
go run ./labs/rabbitmq/keyorder -phase seed
go run ./labs/rabbitmq/keyorder -phase run -mode lanes -lanes 4
go run ./labs/rabbitmq/keyorder -phase audit

# durability runs in two phases with a broker restart in between
go run ./labs/rabbitmq/durability -phase publish
docker compose -f deployments/docker-compose.yml restart rabbitmq
make up        # the restart returns before the broker accepts connections
go run ./labs/rabbitmq/durability -phase count

# replicaaudit binds its queue in both vhosts, then audits a gateway run with multiplexer.enabled
go run ./labs/rabbitmq/replicaaudit -phase setup
go run ./labs/rabbitmq/replicaaudit -phase audit
```

Between the two phases of `replicaaudit`, start the gateway and the simulator, and stop the gateway before the audit.
These commands close the replica vhost while packets arrive and open it again:

```bash
C=go-mini-feed-rabbitmq-1
docker exec $C rabbitmqctl set_vhost_limits -p /lab-replica '{"max-connections": 0}'
docker exec $C rabbitmqctl close_all_connections --vhost /lab-replica test
sleep 10
docker exec $C rabbitmqctl clear_vhost_limits -p /lab-replica
```

`memoryalarm` waits up to a minute for a memory alarm. It does not change the broker itself. Start it, then raise the
alarm and clear it in a second terminal. The second `set_vm_memory_high_watermark` puts back 0.6, the watermark RabbitMQ
4.3.6 starts with. `check_alarms` exits with 0 once no alarm is left. An alarm that stays on blocks every publisher of
the broker:

```bash
C=go-mini-feed-rabbitmq-1
docker exec $C rabbitmqctl set_vm_memory_high_watermark absolute 1MB
sleep 8
docker exec $C rabbitmqctl set_vm_memory_high_watermark 0.6
docker exec $C rabbitmq-diagnostics check_alarms
```

| Lab | Result |
|---|---|
| `unroutable` | Publishing to an exchange with no queue bound returns `nil` and the broker drops the message. A queue bound afterwards holds only the message published after the bind. |
| `confirms` | Waiting for each confirm is far slower than collecting the confirms at the end. An unroutable message is still acked; with `mandatory` the broker also returns it with code 312. A full queue set to `reject-publish` answers with a nack. |
| `durability` | In a durable classic queue the transient messages are gone after the restart and the persistent ones remain. A quorum queue keeps both. |
| `retrylimit` | A consumer can stop retrying by counting rejections in the `x-death` header. A quorum queue with `x-delivery-limit` dead-letters a message returned with `basic.reject`, but keeps redelivering one returned with `basic.nack`. |
| `poison` | 10 messages that can never be handled, 1000 good ones behind them, prefetch 10. With a requeue the broken messages fill the prefetch, and after 3 s they have been delivered 20669 times and no good message once. With a reject and a dead letter exchange all good messages are done after 0.13 s and the 10 broken ones are in the dead letter queue. |
| `keyorder` | 2000 messages over 4 keys. With 4 lanes (one worker each, the lane chosen by FNV-1a of the key) every key keeps its order. 60 lanes take the same time, since only 4 of them get work. One lane holding 1000 deliveries overflows, the requeued deliveries come back behind newer ones, and 927 to 964 results arrive out of order (the count varies by run). One goroutine per message is several times faster and puts most results out of order. |
| `replicaaudit` | 6170 packets with the replica vhost closed for about 10 s in the middle. The replica gets 4120 of them, the gateway counts the other 2050 as skipped or failed, and every message the replica holds is in primary order with none extra (`verdict=ok`). In two other runs the replica missed one and two packets more than the gateway counted. A publish to a replica has no confirm, and a packet on its way when the connection breaks is counted as sent. |
| `reconnect` | The connection is cut for 2 s. A watcher that gives up after three dials and keeps receiving from its closed `NotifyClose` channel wakes 5 to 11 million times in the next second, uses a full core and stays disconnected. One that dials until it succeeds and registers a new channel wakes once. After 20 channel errors, each answered with a new connection, 21 connections are open. With a `Close` of the old one first there is 1. |
| `resubscribe` | 100 messages before the connection is cut and 100 after the consumer has dialed again. A consumer that opens a new connection and a new channel without calling `Consume` looks healthy, with both of them open. The queue has no consumer, all 100 new messages wait in it and none is received. One that also calls `Consume` receives all 100. |
| `publishretry` | 1000 messages at 250 per second, the connection cut for 2 s, a queue in memory in front of the publisher. A publisher that makes three attempts 40 ms apart and goes on to the next message loses 22 to 23 of them, although the queue has room for all. One that keeps the message until it is confirmed loses none. Its queue grows to 599 to 608 messages and is empty 1.1 to 1.8 s after the broker is back. In two of seven runs one message arrived twice, since the cut took its confirm. With room for only 100 the queue decides. The publisher that keeps its message drops 500 to 525 at the full queue. The other one drops 379 to 403 and loses 22 to 23, since giving up frees room. In every run arrived, lost and dropped add up to 1000. |
| `memoryalarm` | 300 messages for each of two publishers in 3 s of a memory alarm. The broker has stopped reading from both connections. For the publisher that checks the error of `Publish`, all 300 calls return `nil` and its queue holds nothing. The other one gets a `connection.blocked` notice after its first message, sees that the confirm is overdue after 1 s and holds the other 299. Waiting for the confirm is enough to hold them. The notice tells the publisher the reason. After the alarm all 300 messages of each arrive. Until then those of the first publisher exist only in socket buffers. RabbitMQ 4.3.6 sends the [notice](https://www.rabbitmq.com/docs/connection-blocked) only to a connection that publishes during the alarm. |
| `replicafanout` | Two ways to copy a stream to a second broker, with at most 1000 messages in flight. At 1000 messages per second a goroutine per message delivers between 265 and 1187 of 5000 out of order. One goroutine that reads a channel delivers none out of order. When every 200th message goes to an exchange the replica does not have, the 404 closes the channel, and 8 to 182 of the 4975 other messages are lost with it. Both counts vary by run and were higher on a busy machine. With the exchange declared nothing is lost. |
| `requeue` | The queue holds messages 1 to 6. The lab takes 1 to 3 and gives them back. After the channel closes, or after a nack in the order 1 2 3, the next read gives 1 2 3 4 5 6. A nack in the order 3 2 1 shows the difference between the queue types. A classic queue still reads 1 2 3 4 5 6, the [old places](https://www.rabbitmq.com/docs/nack). A quorum queue reads 3 2 1 4 5 6, since it delivers returned messages first and [in the order they came back](https://www.rabbitmq.com/docs/quorum-queues#returned-messages). In `keyorder` the newer messages have already been delivered, and a requeued one comes behind them. |

The two programs were also run through broker faults, with 400 to 500 packets per second going in:

```bash
C=go-mini-feed-rabbitmq-1
docker stop $C && sleep 5 && docker start $C
docker exec $C rabbitmqctl set_vm_memory_high_watermark absolute 1MB    # and back with 0.6
docker exec $C rabbitmqctl close_all_connections --vhost /lab test
```

| Fault | Result |
|---|---|
| the broker stops for 5 s, 14000 packets | Both programs are back 21 s after the stop, most of it the start of the broker and the backoff. The queue of the gateway holds the packets of that time and nothing is dropped. All 14000 outputs arrive, and 2 of them twice. While they wait, the gateway uses about 12% of a core, with 400 packets per second still coming in, and the processor less than 1%. |
| a memory alarm for 4 s | The broker stops reading from connections that publish. The gateway waits in one publish while its queue grows to 2076 packets, and `/health` answers 503. Deliveries and acknowledgements go on, since they have a connection of their own. After the alarm everything arrives once. |
| all connections on the vhost closed, 3 times | Every connection is back after about 210 ms. There are 4 of them before and after, none is left over. All 9000 outputs arrive, and 11 of them twice. |
| no queue bound yet | 520 packets are published, confirmed and gone. The first one is logged as `WARN op=message_unroutable`, and the counter says 520. |

Background reading: RabbitMQ's guides on [publishers](https://www.rabbitmq.com/docs/publishers),
[confirms](https://www.rabbitmq.com/docs/confirms), [dead lettering](https://www.rabbitmq.com/docs/dlx) and
[quorum queues](https://www.rabbitmq.com/docs/quorum-queues).

`labs/fixtraps` needs no stack. It is a test package that runs two common FIX parsing mistakes and the decoder in
`internal/fix` on the same bytes:

```bash
go test -v ./labs/fixtraps
```

An order book with six entries parsed into a map keeps one price, the last ask, and every level looks like an ask.
Searching for `83=` in a message without tag 83 returns the value of LocationID (`283`).

`labs/feedtraps` needs no stack either. It does the same for three mistakes in reading market data, next to the
tracker of the processor:

```bash
go test -v ./labs/feedtraps
```

A book is not known by its number of entries. Near a price limit one side has fewer levels, and three entries are not
the six of a full book. MDEntryType (tag 269) says what an entry is. A time of day does not belong to the date on the
clock of the receiver. That is wrong for a recorded packet that is replayed and for a packet read just after midnight.
TotalVolumeTraded (tag 387) includes the trades the receiver has missed. A `cum_volume - prev_cum_volume` above `volume`
means that trades in between are missing or came out of order. The volume missing so far is the highest `cum_volume` of
the day minus the sum of `volume` over distinct trades. A late trade can reduce the amount missing so far.
The final amount is the same for any arrival order once the same set of distinct trades has arrived.

`labs/racetraps` needs no stack either. Goroutines that share a logger with the buffer of its unfinished line write over
the lines of each other. The test starts this mistake in a process of its own and expects the race detector to report it.
Without `-race` the test passes and only counts the wrong lines, 702 to 12952 of 160000 in 40 runs. A logger that
builds each line in a buffer of its own has nothing to share:

```bash
go test -race -v ./labs/racetraps
```

`labs/mcastdump` needs no stack either. It joins the four groups of `configs/multicast/demo.yaml` and prints every
datagram on one line with the group, the length, tag 34 and the message, SOH shown as `|`. Start it first, then the
simulator in a second terminal:

```bash
go run ./labs/mcastdump -count 3
go run ./cmd/feed-sim -scenario one-tick
```

Each group has its own reader goroutine. The readers copy their datagrams into one channel with a buffer of 1024 and
a single goroutine prints from it, so lines of different groups never interleave. `-count N` exits after N packets and
`-transport unicast` listens on `127.0.0.1` instead of joining the groups (use the same flag on `feed-sim`).

`labs/backpressure` needs no stack. It runs the listener and the publisher of the gateway against a broker stand-in
that takes `-delay` for every publish, feeds them over a UDP socket on `127.0.0.1`, and prints one
`op=backpressure_result` line that accounts for every datagram it sent:

```bash
go run ./labs/backpressure -scenario slow
go run ./labs/backpressure -scenario stop -drain 0
go run ./labs/backpressure -scenario stop -drain 3s
go run ./labs/backpressure -scenario slow -listener waits
```

`slow` sends `-count` datagrams at `-rate` per second (10000 at 2000/s) to a publisher that manages about 1000 per
second, waits 1 s and stops the gateway. `stop` asks the sender and gateway to stop after `-stop-after` (2 s), when the
queue is full. The sender can leave its wait between datagrams as soon as it gets that request. With `-drain 0` the publisher is cancelled together with the listeners. That is the shape of a shutdown
whose drain runs on the cancelled context. `-drain 3s` gives the publisher the separate, bounded drain the gateway
uses.

The line counts `sent`, `read` (packets that reached the publisher), `published`, `unpublished` (left in the queue at
the stop), `app_dropped` (dropped by the gateway), `kernel_dropped` (the `drops` column of `/proc/net/udp`, Linux
only), `unread` (still in the socket buffer at the stop) and `held` (read by the listener but neither queued nor
counted). `gaps` counts the sequence numbers missing from what the broker got. `balanced=true` means that `sent`
equals published + unpublished + app_dropped + kernel_dropped + unread. The receive buffer is small on purpose
(`-rcvbuf 65536`, which Linux doubles, see `SO_RCVBUF` in socket(7)). A reader that stalls overflows it in a fraction
of a second.

The table below has three runs of each scenario with the default flags (`-rate 2000 -delay 1ms -queue 1000 -rcvbuf
65536`), Go 1.26.5, Linux 6.18 on WSL2. `-listener waits` blocks until the queue has room. `-listener drops`, the default,
is the listener of the gateway. Ranges are the lowest and highest of the three runs.

| Scenario | Listener | sent | published | unpublished | app_dropped | kernel_dropped | unread | held | balanced |
|---|---|---|---|---|---|---|---|---|---|
| `slow` | waits | 10000 | 4866–4892 | 0 | 0 | 5108–5134 | 0 | 0 | true |
| `slow` | drops | 10000 | 4767–4905 | 0 | 5095–5233 | 0 | 0 | 0 | true |
| `stop -drain 0` | waits | 3999–4002 | 1531–1563 | 1001 | 0 | 1321–1361 | 105–116 | 1 | false |
| `stop -drain 0` | drops | 3998–4001 | 1578–1593 | 916–1001 | 1411–1503 | 0 | 0–1 | 0 | true |
| `stop -drain 3s` | waits | 3999–4001 | 2500–2552 | 0 | 0 | 1343–1382 | 105–116 | 1 | false |
| `stop -drain 3s` | drops | 3999–4002 | 2459–2556 | 0 | 1446–1540 | 0 | 0 | 0 | true |

A publisher that manages about 1000 packets per second loses about half of a 2000 per second feed whichever listener
runs. The difference is where the loss shows. A listener that waits leaves it to the kernel. Only `/proc/net/udp`
counts it, and the gateway logs nothing about it. A listener that drops counts it, `op=gateway_stopped` ends with
`dropped=`, and the raw log of the gateway still gets the dropped packets. Either way `gaps` follows the loss, since the newest packets are the
ones lost.

`stop_ms` measures from the stop request. With `-drain 0`, up to 1001 queued or in-flight packets were lost and the
stop took 0–100 ms. With `-drain 3s`, the publisher sent all queued packets and the stop took 1177–1223 ms. The
listener that waits held one packet and left 105–116 datagrams unread. The listener that drops held none and left
at most one unread. The listener can wait for its next read deadline (100 ms in the lab) before it notices the
stop, and the publisher can keep sending in that interval.

## Layout

```
cmd/feed-consumer/         downstream consumer: adds Unix time and publishes trades to Redis
cmd/feed-gateway/          gateway: joins the groups, raw log, publishes to RabbitMQ, shutdown on Ctrl+C
cmd/feed-processor/        processor: raw queue in, JSON trades and quotes out, one partition per instrument
cmd/feed-sim/              exchange simulator: flags, UDP sockets, shutdown on Ctrl+C
internal/broker/           the Broker interface the binaries publish through
internal/broker/multiplexer/  primary and replica publishers
internal/broker/rabbitmq/  RabbitMQ client: durable topic exchanges, publish, reconnect with backoff, consumer
internal/cli/              reads the command line of the programs, which takes flags only
internal/config/           YAML + environment loading and validation
internal/gateway/          one publisher for all listeners: routing, drain on shutdown
internal/instrument/       per instrument state: definition, book, totals; FIX packets to JSON messages
internal/fix/              FIX tag=value encoding, decoding and repeating groups
internal/logger/           raw feed files per day, market and group
internal/monitor/          health endpoints and Prometheus metrics
internal/multicast/        interface choice, group join, receive buffer check, read loop
internal/partition/        worker pool that keeps the order of each key
internal/processor/        runs the handlers on the pool, publishes their output and answers the broker
internal/refstore/         Redis persistence for instrument definitions and day records
internal/relay/            validates, deduplicates and forwards trades
internal/sim/              synthetic market: instruments, packets, order books, trades, scenarios, network faults
pkg/feed/                  JSON messages the processor publishes, importable by consumers
test/args/                 programs with flags refuse any other argument
test/pipeline/             one tick through the four programs, against the local stack
labs/rabbitmq/             RabbitMQ experiments, one program each
labs/fixtraps/             deliberate FIX parsing mistakes next to the correct decoder
labs/feedtraps/            mistakes in reading books, times and totals next to the tracker
labs/racetraps/            a data race in a shared logger next to one without shared state
labs/mcastdump/            prints the datagrams of the multicast groups as they arrive
labs/backpressure/         packet loss behind a slow publisher and at shutdown, without a broker
configs/                   config.yaml and one multicast file per market
deployments/               docker-compose and RabbitMQ definitions
Makefile                   make help lists every target
```
