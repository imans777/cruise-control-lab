# PR #3 — what is being tested here, and how

[imans777/cruise-control#3](https://github.com/imans777/cruise-control/pull/3)
"Show disk-level details in `rebalance_disk` and `remove_disks` results".

PR #3 changes **what the response reports**, not what the optimizer does. So the test
is an A/B of two builds against one unchanged cluster, plus a check of the new numbers
against the cluster they claim to describe.

```
pr3/
  README.md            this file
  review-comments.md   the accumulating review -- the actual output of this exercise
  run.sh               capture | verify | compare       (all dryrun=true)
  verify.py            the checks; also `codes` for run.sh
  after_exec.py        the one claim a dry run cannot settle (needs a real execution)
  overlays/            the Cruise Control overlay, used by BOTH sides of the A/B
  runs/pr/             responses + ground truth from the PR build   (cc-pr3,  39eb3f00)
  runs/base/           the same requests from its merge base        (cc-base, 24a555b6)
  runs/exec/           kept for the real-execution check
```

## Running it

```bash
# PR side
pkill -f KafkaCruiseControlMain
REPO=builds/cc-pr3  OVERLAY=pr3/overlays/overlay-pr3.properties ./start-cc.sh &
BUILD=pr   ./pr3/run.sh capture pr

# base side -- same overlay, same cluster, only the build changes
pkill -f KafkaCruiseControlMain
REPO=builds/cc-base OVERLAY=pr3/overlays/overlay-pr3.properties ./start-cc.sh &
BUILD=base ./pr3/run.sh capture base

./pr3/run.sh verify  pr          # the numbers, against Kafka's own
./pr3/run.sh compare base pr     # the JSON schema diff
```

`run.sh` reads `cc/.running-build` and the live process's classpath and **aborts** if
the build serving :9090 is not the one `BUILD` claims. Let the cluster model populate
first — `wait_model_ready` handles it, and `plan/model_ready.py` explains why
"5 windows" alone is not enough.

## What each side is asked

| capture file | request | what it is for |
|---|---|---|
| `rebalance-dryrun.*` | `rebalance?rebalance_disk=true&dryrun=true&verbose=true` | the main artifact: proposals, per-goal `DISKS`, before/after, load tables |
| `rebalance-nondisk.*` | `rebalance?dryrun=true&verbose=true` | **the non-disk path must be untouched** — no disk fields anywhere (also the shape a non-JBOD cluster produces) |
| `proposals-disk.json` | `proposals?rebalance_disk=true&verbose=true` | same content through the GET endpoint |
| `proposals-inter.json` | `proposals?verbose=true` | inter-broker proposals carry no log dirs |
| `load-diskinfo.*` | `load?populate_disk_info=true` | the four new per-log-dir network columns |
| `remove-disks-*.json` | `remove_disks?...&dryrun=true` | load before/after, capacity drop, the 4 newly accepted parameters |
| `logdirs.json`, `describe.txt`, `partition_load.json`, `capacity.json` | Kafka + CC | the ground truth every number is checked against |

Requirements this scenario has on the cluster, all now set up in the shared rig:

- **`broker.rack` per broker** (`config/bN/server.properties`), or the default goal
  list dies in `RackAwareGoal` and the non-disk control case is impossible to run;
- **every broker listed in `cc/capacity-jbod.json`**, not just `-1`, or
  `/load?populate_disk_info=true` cannot resolve capacity (`remove_disks` is fine
  either way -- `LoadMonitor.clusterCapacity()` is the path that ignores
  `allow_capacity_estimation`);
- **`disk.balance.threshold=1.4`**, or no balanced layout exists on the `stacked`
  profile and `unbalanced disks -> 0` can never happen;
- **`max.active.user.tasks=30`**, or the sixth request of a capture fails with an
  HTTP 500 that looks exactly like a rejected parameter.

`HARNESS.md` has the reasoning for each, under "PR #3".
