# riftlog

A replicated, partitioned event log in Go with a commit-offset protocol, plus a
transactional key-value store. Both are checked by
[Maelstrom](https://github.com/jepsen-io/maelstrom), the fault injector behind
Jepsen: it partitions the cluster, kills nodes and adds latency, then checks the
recorded history against a consistency model.

Every number below came from a workload run on this repository. The commands are
in the table so you can reproduce them, and `make workloads` reruns the lot.

## What is in here

| Path | What it is |
| --- | --- |
| `cmd/echo` | the smallest node: every request is returned with its payload unchanged |
| `cmd/uniqid` | unique IDs, available under any partition |
| `cmd/broadcast` | an eventually consistent grow-only set, topology-aware and efficient |
| `cmd/gcounter` | a grow-only counter, readable during a partition |
| `cmd/kafka` | single-node append-only log with committed offsets |
| `cmd/txnkv` | transactions that stay available during a partition |
| `cmd/riftlog` | the service this repo is named for: multi-node log, replicated, partitioned, with commit offsets |
| `internal/maelstrom` | the node runtime: newline-delimited JSON on stdin/stdout, RPC correlation, one goroutine per request |

## Evidence

Run on Go 1.26, OpenJDK 11, Maelstrom 0.2.3. `:workload :valid? true` means
Maelstrom's checker found no anomaly in the history it recorded.

| Workload | Command | Result |
| --- | --- | --- |
| echo | `-w echo --node-count 1 --time-limit 5` | 23/23 ops ok, availability 1.0 |
| unique ids | `-w unique-ids --node-count 3 --time-limit 20 --rate 500 --availability total --nemesis partition` | valid, availability 1.0 (19,040 messages) |
| broadcast, single node | `-w broadcast --node-count 1 --time-limit 15 --rate 10` | valid, 2.03 messages/op, 0 lost |
| broadcast, five nodes | `-w broadcast --node-count 5 --time-limit 15 --rate 10` | valid, 7.70 messages/op, 0 lost |
| broadcast, partition | `-w broadcast --node-count 5 --time-limit 20 --rate 10 --nemesis partition` | valid, 7.70 messages/op, 0 lost, 114 stable elements |
| broadcast, grid topology and partition | `-w broadcast --node-count 5 --time-limit 20 --rate 10 --topology grid --nemesis partition` | valid, 7.56 messages/op, 0 lost, 94 stable elements |
| g-counter | `-w g-counter --node-count 3 --time-limit 20 --rate 100 --nemesis partition` | valid, availability 1.0, 3.16 messages/op, no errors |

`docs/broadcast-partition.svg` is the spacetime diagram Maelstrom drew for the
partitioned broadcast run: time runs down the page, each vertical bar is a node,
each arrow is a message. You can see the partition, the retries that time out,
and the repair traffic that closes the gap when it lifts.

| single-node log | `-w kafka --node-count 1 --concurrency 2 --rate 50 --time-limit 20` | valid, availability 0.996 |
| replicated log | `-w kafka --node-count 3 --concurrency 2n --rate 20 --time-limit 20 --nemesis partition` | valid, availability 0.977, 7.2 messages/op |

Those last two rows come from a CI run on 26 December 2026; `make workloads`
reproduces all of them, and the run's full evidence (histories, verdicts,
per-node logs) is archived as a build artifact.

### What does not pass yet

The transactional service, `cmd/txnkv`, produces no verdict at all. Maelstrom
fails while setting up its own bookkeeping for the run, with `Client read
timeout` in `maelstrom.db/setup!`, which means the node did not answer the
workload's opening transaction in time. That is a bug in the service, not a
consistency violation the checker caught, and until it is fixed the transactional
store has no evidence behind it, and it is issue #4. The rest of the suite is unaffected.

## How riftlog works

Offsets for a key come from a counter in Maelstrom's linearizable `lin-kv`
service, advanced by compare-and-set. Every node therefore agrees on the order
of entries for a key, and no offset is handed out twice. Offsets are contiguous
from zero, which is what makes a hole in a replica detectable.

The log body lives on every node. A `send` allocates its offset, appends
locally, answers the client, and replicates to peers in the background; a
periodic anti-entropy pass exchanges per-key digests (highest offset plus the
offsets missing below it) so a node that missed entries during a partition
repairs itself once the partition lifts. A `poll` returns a contiguous run of
entries from the requested offset and stops at a hole rather than skipping it,
so a client never observes an offset past an entry it has not seen. Commit
offsets are monotonic per key and stored in `lin-kv`, so a consumer that
reconnects to a different node sees the offset it committed.

The honest tradeoff: offset allocation and committed offsets depend on a
linearizable service, so the log is available exactly as long as that service
is. Replacing it with a per-key owner and an election is the next piece of work
(issue #1).

## How txnkv works

The whole store is one compare-and-set register in `lin-kv`, serialised as JSON.
A transaction reads the register (from a local cache when it has one), applies
its micro-operations to a copy, and commits with a single CAS from the value it
read to the value it produced. A lost race means the whole transaction is
replayed against fresh state, so nobody observes a half-applied transaction.
One register means one writer at a time, which is the deliberate tradeoff at
this scale; sharding the state and committing per shard is issue #2.

## Run it yourself

```bash
make build          # builds every binary into bin/
make maelstrom      # downloads Maelstrom 0.2.3 into .maelstrom/
make workloads      # runs every workload, writes results/summary.txt
make test           # unit tests for the node runtime
```

`make workloads` needs Go, a JDK and gnuplot. Each run leaves Maelstrom's full
evidence under `results/<workload>/`: `results.edn` (the checker's verdict),
`history.edn` and `history.txt` (every operation), `messages.svg` (the Lamport
diagram), `timeline.html` and the per-node logs.

Single workload by hand:

```bash
.maelstrom/maelstrom test -w broadcast --bin bin/broadcast \
  --node-count 5 --time-limit 20 --rate 10 --topology grid --nemesis partition
```

## License

MIT, see [LICENSE](LICENSE).
