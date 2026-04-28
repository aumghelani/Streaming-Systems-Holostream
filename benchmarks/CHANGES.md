# benchmarks/CHANGES.md — by AG

Tracks files I created/modified for the performance metrics + CloudLab/TiKV deployment work on the `integration-batch-overlap` branch.

Working rule on this branch: **append-only on existing files (with `// Appended by AG` comments); ASK before changing existing lines.** All work below is in NEW files only — no existing teammate file was modified.

---

## [2026-04-27] Local performance metrics + CloudLab/TiKV deployment scripts

### What this adds

End-to-end ability to run the cache-strategy performance benchmarks **two ways**:

1. **Locally** (in-process Go test on a developer's machine, against Pebble/memory backend) — for fast iteration.
2. **On a CloudLab cluster with TiKV** as the state backend — for realistic distributed perf numbers.

Both produce the same metric format (SQLite `metricCollector.db`) and feed into the same `analyze_metrics.py` for CSV + chart output.

### New files (11 total)

| File | Purpose |
|---|---|
| `benchmarks/run_all_perf.sh` | Local runner. Iterates over `TestPerf_*` test functions, runs each as a SEPARATE `go test` invocation (sequential subtests in one process trip on stale TCP ports), then runs the analyzer. |
| `benchmarks/analyze_metrics.py` | Reads any directory of `<exp>/metricCollector.db` files, produces `summary.csv` and 4 PNG charts (avg batch latency comparison, fetch/process/flush stacked breakdown, throughput comparison, time-series of total batch latency). Works for both local results AND CloudLab results. |
| `scripts/perfCloudlab/README.md` | Step-by-step CloudLab + TiKV usage guide. Cluster layout, prerequisites, all 5 steps, troubleshooting, list of files. |
| `scripts/perfCloudlab/setup_node.sh` | Idempotent installer for ONE node: Go 1.25.6, build-essential, librdkafka-dev (for confluent-kafka-go CGo), sqlite3, python3+matplotlib. |
| `scripts/perfCloudlab/setup_all_nodes.sh` | SSH-loops `setup_node.sh` to all 4 nodes from node0. Prints fallback instructions if SSH between nodes is broken. |
| `scripts/perfCloudlab/install_tiup.sh` | One-time installer for tiup (the official TiKV cluster manager) on node0. |
| `scripts/perfCloudlab/tikv_start.sh` | Detects node0's `10.x.x.x` private IP, generates `/tmp/holostream-tikv-topology.yaml` with the user's actual SSH user + that IP (the team's `scripts/tikv/topology.yaml` is left untouched), then deploys + starts a single-node TiKV cluster via tiup. |
| `scripts/perfCloudlab/tikv_stop.sh` | Stops or `--destroy`s the TiKV cluster. |
| `scripts/perfCloudlab/config.tikv.template.yaml` | A separate config file used ONLY by the perf runner. Three placeholders (`__TIKV_ADDR__`, `__DISABLE_CACHE__`, `__METRICS_DB_PATH__`) are filled in per experiment. The team's `config.yaml` is never touched. |
| `scripts/perfCloudlab/distribute_with_config.sh` | Like the team's `cluster_distribute.sh` but takes the config path as an argument (the team's version hardcodes `config.yaml`). Builds, scp's the worker binary + chosen config to node1/2/3, starts coordinator + workers across nodes round-robin. |
| `scripts/perfCloudlab/collect_metrics.sh` | After each experiment, copies `data/metricDB/metricCollector.db` (and -wal/-shm sidecars) into `scripts/perfCloudlab/results/<exp_name>/`. |
| `scripts/perfCloudlab/run_perf_cloudlab.sh` | Main entry point. For each experiment in the matrix: generates per-experiment config, distributes, deploys job via `./bin/client deploy`, waits, cleans up via the team's `cluster_cleanup.sh`, collects metrics. After all experiments, runs `analyze_metrics.py`. |

### Files NOT touched

- `cluster_distribute.sh`, `cluster_cleanup.sh`, `CLUSTER_DEPLOYMENT.md` (team's existing cluster scripts)
- `scripts/tikv/topology.yaml` (team's TiKV topology — we generate `/tmp/holostream-tikv-topology.yaml` separately)
- `config.yaml` (team's main config — we generate per-experiment configs in `/tmp/`)
- `internal/configuration/config.go` (Go config struct)
- `api/stateClient/stateClient.go` (state client logic)
- `query/test/performance_suite_test.go`, `query/test/e2e_correctness_test.go` (test files — they reference fields that don't yet exist in the Go config struct on this branch; waiting for teammate to land cross-batch before extending)
- `user/user.go` (DefaultDataflow used by `bin/client deploy`)
- `Makefile`

### Current experiment matrix (CloudLab runner)

Today, only `DisableStateCache` exists as a cache knob in the Go config struct on this branch. The matrix is:

| Experiment | DisableStateCache |
|---|---|
| `tikv_cache_enabled` | false |
| `tikv_cache_disabled` | true |

When a teammate adds `StateCacheMode`/`CrossBatchCacheCapacity`/`CrossBatchEvictionPolicy` to `internal/configuration/config.go` and brings cross-batch logic into `api/stateClient/stateClient.go`, expanding the matrix is one extra block per row in `run_perf_cloudlab.sh` and one new placeholder in `config.tikv.template.yaml` — no other file needs to change.

### How to run (quick reference)

**Locally:**
```bash
bash benchmarks/run_all_perf.sh
# -> benchmarks/summary.csv, graphs/perf_*.png
```

**On CloudLab + TiKV** (run from node0 in project root):
```bash
chmod +x scripts/perfCloudlab/*.sh
bash scripts/perfCloudlab/setup_all_nodes.sh <username>
bash scripts/perfCloudlab/install_tiup.sh
source ~/.profile
bash scripts/perfCloudlab/tikv_start.sh <username>
bash scripts/perfCloudlab/run_perf_cloudlab.sh <username> 3 60
# -> scripts/perfCloudlab/results/<exp>/metricCollector.db
# -> scripts/perfCloudlab/results/summary.csv
# -> scripts/perfCloudlab/results/charts/perf_*.png
```

See `scripts/perfCloudlab/README.md` for the full step-by-step.

### Open items (waiting on teammate)

The `integration-batch-overlap` branch has these unresolved compile errors that prevent the local `go test` runner from being validated end-to-end:

- `query/test/performance_suite_test.go` references `config.StateCacheMode`, `config.CrossBatchCacheCapacity`, `config.CrossBatchEvictionPolicy` (fields don't exist), calls `configuration.ReadConfig("../../config.yaml")` (actual signature has no args), and calls `CreateTestDataflow(reuse, rate, max, mode)` (actual signature has 3 args).
- `query/test/e2e_correctness_test.go` has the same issues.

These need either (a) a teammate to merge the cross-batch implementation into this branch, or (b) explicit authorization to change those existing lines. I have **not** changed them.

The CloudLab scripts are NOT blocked by this — they use the binary deployment path (`bin/coordinator` + `bin/worker` + `bin/client`) which compiles fine.
