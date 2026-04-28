# perfCloudlab — HoloStream Performance Testing on CloudLab + TiKV

This directory contains scripts to run the HoloStream cache-strategy performance benchmarks on a CloudLab cluster, with TiKV as the state backend. Everything here is additive — no existing project file is modified. The team's existing `cluster_distribute.sh` and `cluster_cleanup.sh` are reused as-is.

## Cluster Layout

| Node  | Role |
|-------|------|
| node0 | Coordinator + scripts entry point + **TiKV server** (single-node TiKV cluster lives here) |
| node1 | Worker |
| node2 | Worker |
| node3 | Worker |

This matches the team's `CLUSTER_DEPLOYMENT.md` layout. TiKV is colocated on node0 so we don't need an extra node.

## Prerequisites

1. **CloudLab experiment up** with at least 4 nodes (Ubuntu 22.04).
2. **SSH from node0 to node1/node2/node3 works.** This is the same precondition the team's existing scripts have. Quick check on node0:
   ```bash
   ssh -n node1 hostname && ssh -n node2 hostname && ssh -n node3 hostname
   ```
   If those fail: on node0, run `ssh-keygen -t ed25519 -N ""` then `ssh-copy-id <username>@nodeN` for each worker node.
3. **Repo cloned** at `/users/<your-cloudlab-username>/HoloStream-Team-5` on node0.

Each teammate runs everything as their own CloudLab user — no shared user name needed. Scripts take `<username>` as their first argument.

## Step-by-Step

All commands are run **from node0**, in the project root, unless noted. Replace `sanyamj` with your own CloudLab username everywhere.

### 1. Install dependencies on every node

This installs Go 1.25.6, gcc, librdkafka-dev, sqlite3, python3 + matplotlib.

```bash
chmod +x scripts/perfCloudlab/*.sh
bash scripts/perfCloudlab/setup_all_nodes.sh sanyamj
```

If SSH between nodes is broken, you can run the setup manually on each node instead:

```bash
# On each of node0, node1, node2, node3 separately:
bash scripts/perfCloudlab/setup_node.sh
```

### 2. Install tiup (the TiKV cluster manager)

One-time per CloudLab experiment, on node0:

```bash
bash scripts/perfCloudlab/install_tiup.sh
source ~/.profile      # so this shell picks up tiup's PATH
```

### 3. Bring up TiKV

```bash
bash scripts/perfCloudlab/tikv_start.sh sanyamj
```

This script:
- Detects node0's private IP (the `10.x.x.x` address).
- Generates `/tmp/holostream-tikv-topology.yaml` with your username and that IP. (The team's `scripts/tikv/topology.yaml` is left untouched.)
- Deploys + starts a single-node TiKV cluster via tiup.
- Prints the PD endpoint to use as `TiKVAddr` (e.g. `10.10.1.1:2379`).

You can verify with:
```bash
tiup cluster display holostream-tikv
```

### 4. Run the perf suite

```bash
bash scripts/perfCloudlab/run_perf_cloudlab.sh sanyamj 3 60
#                                               ^user  ^workers ^duration_sec
```

This loops through each experiment:
1. Generates a per-experiment config file in `/tmp/` from `config.tikv.template.yaml` (your `config.yaml` is **never modified**).
2. Calls `distribute_with_config.sh` to build, scp binaries to node1/2/3, and start coordinator + workers with the generated config.
3. Submits the job via `./bin/client deploy <config>`.
4. Waits the requested duration.
5. Calls the team's `cluster_cleanup.sh` to stop everything.
6. Copies `data/metricDB/metricCollector.db` to `scripts/perfCloudlab/results/<experiment_name>/`.

After all experiments, `analyze_metrics.py` runs to produce:
- `scripts/perfCloudlab/results/summary.csv`
- `scripts/perfCloudlab/results/charts/perf_*.png`

### 5. Tear TiKV down

When you're done with experiments:

```bash
bash scripts/perfCloudlab/tikv_stop.sh                # stop, keep data
bash scripts/perfCloudlab/tikv_stop.sh --destroy      # full wipe
```

## Current Experiment Matrix

This branch (`integration-batch-overlap`) has only the `DisableStateCache` boolean in the Go config, so the matrix today is:

| Experiment name | DisableStateCache |
|---|---|
| tikv_cache_enabled | false |
| tikv_cache_disabled | true |

Once a teammate lands the cross-batch implementation (adds `StateCacheMode`, `CrossBatchCacheCapacity`, `CrossBatchEvictionPolicy` to `internal/configuration/config.go` and brings over the `Prepare/Prefetch` logic in `stateClient.go`), this matrix will be expanded to include `cross-batch` and the eviction policy variants. The change is one extra block per experiment in `run_perf_cloudlab.sh` — no other file needs modification.

## Files in this Directory

| File | Purpose |
|---|---|
| `setup_node.sh` | Installs Go, gcc, sqlite3, librdkafka-dev, python on a single node |
| `setup_all_nodes.sh` | Runs `setup_node.sh` on all 4 nodes via SSH |
| `install_tiup.sh` | Installs tiup + cluster component on node0 |
| `tikv_start.sh` | Generates a node-specific topology and brings up TiKV via tiup |
| `tikv_stop.sh` | Stops (and optionally destroys) the TiKV cluster |
| `config.tikv.template.yaml` | Config template with `__PLACEHOLDERS__` filled in per experiment |
| `distribute_with_config.sh` | Like the team's `cluster_distribute.sh` but takes a config path arg |
| `collect_metrics.sh` | Copies `metricCollector.db` into a per-experiment results subdir |
| `run_perf_cloudlab.sh` | Main entry point — runs the full experiment matrix |
| `README.md` | This file |

## Reused (NOT modified) From the Team

| File | Used by |
|---|---|
| `cluster_cleanup.sh` (project root) | `run_perf_cloudlab.sh` calls it after each experiment |
| `cluster_distribute.sh` (project root) | NOT used by this folder (we needed a config-path-aware variant); remains for direct deploys |
| `scripts/tikv/topology.yaml` | NOT used by this folder (we generate `/tmp/holostream-tikv-topology.yaml` instead) |
| `Makefile` (`make build`) | Called by `distribute_with_config.sh` |
| `bin/client deploy <config>` | Called by `run_perf_cloudlab.sh` |
| `user/user.go DefaultDataflow()` | The query that gets deployed; currently `test.CreateTestDataflow("high", 1000, 30000)` |

## Troubleshooting

**`ssh: connect to host nodeN port 22: ...`**
Set up SSH keys on node0 (`ssh-keygen` + `ssh-copy-id`). See Prerequisites step 2.

**`tiup: command not found`** after `install_tiup.sh`
Run `source ~/.profile` (or open a new shell). The installer adds tiup to `~/.profile` but the current shell needs to pick it up.

**`metricCollector.db not found`** when collecting
The experiment didn't run long enough or the coordinator didn't get a chance to flush metrics. Increase `duration_sec` in the run command. Default is 60s.

**Job deployment hangs**
Check `coordinator.log` (project root on node0) and `worker_*_port_*.log` on each worker node. Common cause: TiKV not actually running — verify with `tiup cluster display holostream-tikv`.

**Want to run a different query than `test.CreateTestDataflow("high", 1000, 30000)`**
Edit `user/user.go DefaultDataflow()`. (That's a teammate file — coordinate with them before changing.)
