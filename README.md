<div align="center">

# riftlog

**A replicated, partitioned event log in Go with contiguous commit offsets, a transactional key-value store, and a live fault-injection workbench — continuously verified by [Maelstrom](https://github.com/jepsen-io/maelstrom).**

[![Go](https://img.shields.io/badge/Go-1.22%2B-00ADD8?style=flat-square&logo=go&logoColor=white)](go.mod)
[![Dependencies](https://img.shields.io/badge/dependencies-stdlib%20only-34d399?style=flat-square)](go.mod)
[![Maelstrom](https://img.shields.io/badge/verified%20by-Maelstrom%200.2.3-38bdf8?style=flat-square)](scripts/run-workloads.sh)
[![License](https://img.shields.io/badge/license-MIT-8b9bb4?style=flat-square)](LICENSE)

[Quick Start](#quick-start) · [Interactive Workbench](#interactive-workbench-ui) · [Architecture](#architecture) · [Verification Evidence](#verification-evidence) · [Project Layout](#project-layout)

</div>

---

![riftlog Live Cluster Workbench showing a 3-node riftlog cluster with node n2 isolated, live red dashed partition links, lin-kv offset and commit registers, and amber HOLE slots in the Log Replica Matrix](docs/ui-workbench.png)

*Live capture from `cmd/ui`: a 3-node `riftlog` cluster running real Go binaries over stdio. `n2` is isolated from `n0`, `n1`, and `lin-kv` after offset `5`, so writes `6:107` and `7:108` replicate to `n0`/`n1` while `n2` surfaces amber `6:HOLE` and `7:HOLE` slots (with offsets `0–3` committed via indigo rings). Healing the partition triggers automatic `300ms` digest anti-entropy repair.*

## Highlights

- **Zero external dependencies** — pure Go standard library across every node binary, the shared Maelstrom runtime, and the embedded web UI (`go.mod` has no `require` entries).
- **Real fault-injection verification** — every claimed workload is checked by Maelstrom/Jepsen under network partitions, concurrency, and synthetic client crashes.
- **Interactive observability workbench (`cmd/ui`)** — spawns the real compiled Go binaries over stdio, routes newline-delimited JSON through an in-process linearizable `lin-kv` service, injects live partitions/latency/drops, animates wire RPCs, and browses real Maelstrom evidence from `results/`.
- **Honest design tradeoffs** — every service documents its exact consistency model, message-flow mechanism, and current scalability limits.

## Services

| Path | Service | Description |
| --- | --- | --- |
| `cmd/riftlog` | **riftlog** | Flagship multi-node replicated, partitioned event log with `lin-kv` offset allocation, hole-stopping `poll`, digest anti-entropy `sync`, and monotonic commit offsets |
| `cmd/txnkv` | **txnkv** | Transactional KV store executing optimistic compare-and-set replay over a single linearizable `lin-kv` JSON register |
| `cmd/broadcast` | **broadcast** | Topology-aware eventually consistent grow-only set with bidirectional delta `gossip` and `150ms` anti-entropy |
| `cmd/gcounter` | **gcounter** | Grow-only CRDT counter (one slot per node, `50ms` dirty-gated `gc_merge` max-union) readable during partitions |
| `cmd/kafka` | **kafka** | Single-node in-memory append-only log with sparse-safe offsets and committed offsets |
| `cmd/uniqid` | **uniqid** | Coordination-free globally unique ID generator (`<nodeID>-<counter>`), totally available under any partition |
| `cmd/echo` | **echo** | Minimal Maelstrom node returning incoming JSON payloads unchanged |
| `cmd/ui` | **ui** | Zero-dependency HTTP/SSE workbench serving the interactive live cluster sandbox and Maelstrom evidence explorer |
| `internal/maelstrom` | **runtime** | Shared node runtime: newline-delimited JSON on stdin/stdout, RPC correlation, timeouts, `AfterInit` hooks, and one goroutine per request |

## Interactive Workbench UI

`cmd/ui` is a self-contained Go server (`net/http` + `embed`) with no build step, no Node.js toolchain, and no mock data — every button dispatches a real Maelstrom RPC to the compiled node binaries.

```bash
# Build all binaries (services + UI)
go build -o bin/ ./cmd/...

# Launch the workbench (Linux / macOS)
./bin/ui -addr 127.0.0.1:8090 -bin bin -results results -docs docs -start riftlog

# Launch the workbench (Windows PowerShell)
.\bin\ui.exe -addr 127.0.0.1:8090 -bin bin -results results -docs docs -start riftlog
```

Open `http://127.0.0.1:8090` to access three views:

| View | What it gives you |
| --- | --- |
| **Live Cluster** | Service switcher for all 7 binaries · node count & topology (`grid`, `ring`, `line`, `star`, `full`) · interactive SVG topology with click-to-sever/heal links and live animated packets · nemesis controls (`Split Brain`, `Isolate Node`, `Heal All`, latency `0–1000ms`, drop rate `0–60%`) · replica state matrix (`riftlog` offsets/holes/commits, `txnkv` caches/CAS retries, `broadcast` convergence %, `gcounter` CRDT slots, `uniqid` duplicate tracker) · `lin-kv` register inspector · live Lamport spacetime diagram · filterable wire JSON stream |
| **Maelstrom Evidence** | Automatically parses `results/*/results.edn` to display verdicts, availability, server `msgs/op`, lost/stable/duplicate counts, zoomable `messages.svg`, embedded `timeline.html`, `history.txt`, and per-node logs |
| **Architecture** | Protocol walkthroughs, documented consistency tradeoffs, and the repository's reference `docs/broadcast-partition.svg` diagram |

### Try a partition & self-heal in 15 seconds

1. On **Live Cluster** (`riftlog`, 3 nodes), click **Burst 6 Sends** to populate `orders` offsets `0–5` across `n0`, `n1`, and `n2`.
2. Set **Poll / Commit Offset** to `3` and click **commit** — offsets `0–3` gain an indigo committed ring and `commitlog/commit/orders` appears in `lin-kv`.
3. Click **Isolate n2**, then click **send** twice on `n0` — `n2` immediately displays dashed amber **`6:HOLE`** and **`7:HOLE`** slots while `sync` arrows fail in red.
4. Click **Heal All** — within ~1–2 seconds, `300ms` anti-entropy `sync` repairs `n2` automatically over SSE without manually polling.

## Architecture

### How `riftlog` works

```mermaid
flowchart LR
    C["Client (c1)"] -->|"1. send(key, msg)"| N0["Node n0"]
    N0 -->|"2. CAS commitlog/offset/key"| KV["lin-kv (linearizable)"]
    KV -->|"offset = k"| N0
    N0 -->|"3. local append + send_ok"| C
    N0 -.->|"4. async append"| N1["Peer n1"]
    N0 -.->|"4. async append"| N2["Peer n2"]
    N2 <-->|"5. sync digest {hi, holes[]}"| N1
    C2["Consumer"] -->|"6. poll(key, from)"| N2
    N2 -->|"contiguous run, stops at hole"| C2
    C2 -->|"7. commit_offsets"| N0
    N0 -->|"CAS commitlog/commit/key (monotonic)"| KV
```

- **Contiguous offset allocation**: every `send` advances `commitlog/offset/<key>` in `lin-kv` via compare-and-set. Offsets start at `0` with no gaps, which makes missing entries on any replica detectable as explicit holes.
- **Fast local acknowledgement**: once the offset is allocated, the entry is stored locally and acknowledged immediately before background `append` RPCs finish, keeping writes available even while peers are partitioned.
- **Digest-based anti-entropy**: every `300ms`, nodes send a `sync` digest containing `{hi, holes[]}` (up to `128` holes below `hi`). Peers respond with entries above `hi` or matching listed holes (up to `256` per pass).
- **Hole-stopping `poll`**: consumers receive a contiguous run starting at the requested offset (max batch `10`) and stop at the first hole so no client skips over an unseen entry.
- **Monotonic commit offsets**: stored in `lin-kv` under `commitlog/commit/<key>`, allowing consumers that reconnect to a different node to resume from their last committed offset.

> **Tradeoff & roadmap:** offset allocation and commit offsets depend on linearizable `lin-kv`, so availability tracks `lin-kv` reachability. Replacing `lin-kv` with a per-key owner and election is tracked as issue #1.

### How `txnkv` works

The entire database state lives in a single JSON register (`txnkv/state`) in `lin-kv`. A transaction reads from the node's local cache, applies all `r` and `w` micro-operations to a copy (skipping CAS if read-only), and commits with a single `cas(from=raw, to=encoded)`. A lost race refreshes from `lin-kv` and replays the full transaction (up to `500` attempts), so transactions never leave partial writes observable.

> **Tradeoff & roadmap:** one register serialises writers cluster-wide; sharding state across multiple registers is tracked as issue #2.

### How `broadcast` & `gcounter` work

- **`broadcast`**: writes locally and pushes only the delta each neighbor is not yet known to hold (`peerHas[peer]`). Replies return the sender's missing delta, so one `gossip` exchange repairs both directions. A `150ms` anti-entropy ticker heals partitions automatically.
- **`gcounter`**: each node owns one key in a grow-only counter map. `add` updates the local slot and returns immediately; a `50ms` dirty-gated ticker exchanges maps via `gc_merge` and merges with per-node `max`.

## Verification Evidence

Every workload in [`scripts/run-workloads.sh`](scripts/run-workloads.sh) is verified against Maelstrom 0.2.3. `:valid? true` confirms Maelstrom's checker found no consistency, availability, timeline, or exception anomaly.

Latest local verification run (`LIMIT=10`, Go 1.25.3, OpenJDK 21, gnuplot 6.0.4, Maelstrom 0.2.3):

| Workload | Maelstrom Command | Verdict | Availability | Server msgs/op | Notes |
| --- | --- | --- | --- | --- | --- |
| `echo` | `-w echo --node-count 1` | `:valid? true` | `1.000` | `0.00` | 48/48 ops ok |
| `unique-ids` | `-w unique-ids --node-count 3 --rate 500 --availability total --nemesis partition` | `:valid? true` | `1.000` | `0.00` | 4,630/4,630 ok, 0 duplicates |
| `broadcast-3a` | `-w broadcast --node-count 1 --rate 10` | `:valid? true` | `1.000` | `0.00` | 44 stable, 0 lost, 0 dup |
| `broadcast-3b` | `-w broadcast --node-count 5 --rate 10` | `:valid? true` | `1.000` | `6.23` | 48 stable, 0 lost, 0 dup |
| `broadcast-3c` | `-w broadcast --node-count 5 --rate 10 --nemesis partition` | `:valid? true` | `1.000` | `6.95` | 58 stable, 0 lost, 0 dup |
| `broadcast-3d` | `-w broadcast --node-count 5 --rate 10 --topology grid --nemesis partition` | `:valid? true` | `1.000` | `4.08` | 48 stable, 0 lost, 0 dup |
| `g-counter` | `-w g-counter --node-count 3 --rate 100 --nemesis partition` | `:valid? true` | `1.000` | `1.29` | 332/332 adds ok, final reads `(632 632 632)` |
| `kafka` | `-w kafka --node-count 1 --concurrency 2 --rate 50` | `:valid? true` | `0.994` | `0.00` | `assign` 60/60, `poll` 233/233, `send` 216/216 |
| `txn` | `-w txn-rw-register --node-count 3 --concurrency 2n --rate 50 --consistency-models read-uncommitted --availability total --nemesis partition` | `:valid? true` | `1.000` | `4.26` | 469/469 ok, 0 anomalies |
| `riftlog` | `-w kafka --node-count 3 --concurrency 2n --rate 20 --nemesis partition` | `:valid? true` | `0.957` | `8.84` | `assign` 24/24, `poll` 94/94, `send` 83/83 |

*(For `kafka` and `riftlog`, Maelstrom runs with `:crash-clients? true` and injects synthetic client crash events; every client RPC returned `:ok`.)*

CI runs the exact same suite with `LIMIT=20` in [`.github/workflows/maelstrom.yml`](.github/workflows/maelstrom.yml) and archives all run evidence (`results.edn`, `history.edn`, `history.txt`, `messages.svg`, `timeline.html`, `node-logs/`) as a build artifact.

See [`docs/broadcast-partition.svg`](docs/broadcast-partition.svg) for a full Lamport spacetime diagram showing partitioned broadcasts, timed-out retries, and repair traffic once the partition lifts.

## Quick Start

### Prerequisites

- **Go 1.22+** — required to build and unit-test all services and the UI
- **Java (OpenJDK 11+)** and **gnuplot** — required only to run Maelstrom workloads (`gnuplot` renders latency charts; Maelstrom fails to write `results.edn` without it)

### Common Commands

```bash
# Build all binaries (services + UI) into bin/
make build

# Run unit tests for the shared node runtime
make test
go test -race -count=1 ./...

# Static checks
go vet ./...
gofmt -l .

# Download Maelstrom 0.2.3 into .maelstrom/ and run all 10 workloads
make maelstrom
make workloads LIMIT=20
```

Run a single workload by hand:

```bash
.maelstrom/maelstrom test -w kafka --bin bin/riftlog \
  --node-count 3 --concurrency 2n --rate 20 --time-limit 20 --nemesis partition
```

Run the interactive UI workbench:

```bash
./bin/ui -addr 127.0.0.1:8090
```

| Flag | Default | Purpose |
| --- | --- | --- |
| `-addr` | `127.0.0.1:8090` | HTTP listen address |
| `-bin` | `bin` | Directory containing compiled service binaries |
| `-results` | `results` | Directory containing Maelstrom workload runs |
| `-docs` | `docs` | Directory containing repository docs SVGs |
| `-start` | `riftlog` | Service to auto-start on boot (empty string to start stopped) |

> **Windows note:** Jepsen/Maelstrom creates POSIX symlinks (`store/current`, `store/latest`). On Windows, enable **Developer Mode** (or run from an elevated shell) before running `maelstrom test` natively, or run `make workloads` inside WSL. The Go binaries and `bin/ui.exe` run natively on Windows with no special privileges.

## Project Layout

```text
riftlog/
├── cmd/
│   ├── riftlog/              # Replicated, partitioned event log (flagship service)
│   ├── txnkv/                # Transactional KV store (CAS register in lin-kv)
│   ├── broadcast/            # Topology-aware delta-gossip broadcast
│   ├── gcounter/             # Partition-available grow-only CRDT counter
│   ├── kafka/                # Single-node append-only log
│   ├── uniqid/               # Coordination-free unique ID generator
│   ├── echo/                 # Minimal echo service
│   └── ui/                   # Interactive web workbench & evidence explorer
│       ├── main.go           # HTTP server, embedded assets, REST + SSE APIs
│       ├── cluster.go        # Subprocess harness, lin-kv, nemesis, wire router
│       ├── results.go        # Maelstrom results.edn parser & file server
│       └── web/              # Single-page frontend (index.html, style.css, app.js)
├── internal/
│   └── maelstrom/            # Shared JSON/stdio node runtime + unit tests
├── scripts/
│   └── run-workloads.sh      # Single source of truth for all 10 Maelstrom runs
├── docs/
│   ├── ui-workbench.png      # Live cluster workbench screenshot
│   └── broadcast-partition.svg
├── .github/workflows/
│   └── maelstrom.yml         # CI: gofmt, vet, build, -race tests, Maelstrom suite
├── Makefile
├── CONTRIBUTING.md
└── LICENSE
```

## Contributing

Contributions are welcome — see [CONTRIBUTING.md](CONTRIBUTING.md) for ground rules. In short: keep `internal/maelstrom` free of service logic, back any correctness change with a Maelstrom workload run, and keep `scripts/run-workloads.sh` and the evidence table above accurate.

## License

MIT — see [LICENSE](LICENSE).
