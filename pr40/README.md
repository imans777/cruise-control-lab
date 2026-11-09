# PR #40 -- remove_disks places the replicas of removed disks with the intra-broker goals

`remove_disks` used to run `IntraBrokerDiskCapacityGoal(true)` alone. It sorted the remaining disks by room once per
broker, so every replica of the removed disk went to the disk with the most room at first. PR #40 (variant "V1",
picked 2026-11-04):

- the capacity goal (emptying) runs first, then the other `intra.broker.goals` in their configured order;
- while disks are marked for removal, those goals only move the replicas of the removed disks again, only on their
  brokers; only each replica's final disk is proposed, so each replica moves once and nothing else moves;
- removed disks are left out of the usage/I/O goals (never a destination, not in averages, not reported);
- the capacity goal re-sorts the candidate disks before each move.

Fork PR #40 (branch `claude/remove-disks-intra-broker-goals` f10a1f2d, base = #3's branch), upstream PR #2486 from the same
branch (on #2439), issue #2485; worktree `builds/cc-pr40`. experiment-all with #40 right after (Int 26->16): fork tip
0f8bfdd8 (same tree as the lab-tested ad9f60fc), worktree `builds/cc-ea-v2` branch `ea-pr40`, frozen for the lab in
`builds/cc-ea-lab-pr40`.

## Cells and scenarios

    ./pr40/cc.sh base|pr      base = builds/cc-ea-lab (experiment-all 0f3cd2de), pr = builds/cc-ea-lab-pr40 (ad9f60fc)
    ./pr40/run.sh             numbered list; 1-2 dry runs on both cells, 3-4 EXECUTE on pr, 5 reset
    ./pr40/plan.py <json> <broker> <logdir>   per-disk space/I-O before and after, moves, the three checks

Overlay `overlays/pr40.properties`: the pr1/pr39 lab overlay with the remote cluster's goals (Capacity, I/O, Usage;
both bands 1.4).

## Results (2026-11-04, START layout of `stacked`)

| scenario | base (0f3cd2de) | pr (ad9f60fc) |
|---|---|---|
| 1: remove broker 2 d2 (6 hot, 9.0 MB/s I/O) | all 6 to d4: d4 9189 KB/s | 1/2/3 to d1/d3/d4: 2519/3003/3518 KB/s; I/O FIXED, usage VIOLATED (3 big on d1 cannot move) |
| 2: remove broker 1 d1 (3 big, 1.7 GB) | all to d4: d4 1669 MB | one big per disk: 929/557/573 MB; usage NO-ACTION, I/O VIOLATED (hot on d2 cannot move) |
| 3: rebalance broker 2 first (executed), then remove its disk with no big (d3) | not run | Capacity FIXED, I/O FIXED, Usage NO-ACTION: every goal met |
| 4: scenario 3's removal executed | -- | d3 empty in kafka-log-dirs; 21/21 replica placements as the executed plan said; no future replica |

In every pr run the removed disk ends empty and only its replicas move, only on its broker. What V1 cannot fix is
imbalance among replicas that stay: scenarios 1-2 report the goal it would take moving those.

## Facts this run established

- remove_disks now needs the model completeness of all its goals: right after a restart, and right after an execution,
  it answers HTTP 500 `NotEnoughValidWindowsException` (1 or 3 valid windows of 5) where the old build needed one
  window. Same as `rebalance_disk`; documented in REST-APIs.md.
- `pr3/after_exec.py` read #3's later `newReplicaLogdirs` format (a map keyed by broker id) as a list, and reported
  every replica WRONG ("proposal said 2"). Fixed to read both.
- `reset_lab` / `topics.sh --no-prefill` only re-pin the 39 designed replicas. An intra-broker execution that moves
  internal topics or other PRs' scratch topics leaves them moved: `restore_nondesigned.py` puts broker 2's back from a
  snapshot (one reassignment), then clear the retention stall again.
