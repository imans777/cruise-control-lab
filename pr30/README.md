# PR #30 on the JBOD lab — replication throttles that hang the executor or are left behind

[imans777/cruise-control#30](https://github.com/imans777/cruise-control/pull/30) head `ba74af5b`,
base `fc85868e` (the fork's main; `builds/cc-pr30-base`). The earlier crash-only write-up (run through
the pr25 rig) is kept as `runs/README-pr25-rig-2026-10-21.md`.

## Drive it

```bash
./pr30/run.sh prep       # once: lab-pr30-fast (5 records) + lab-pr30-slow (~146 MB), RF2 on [1,2]
./pr30/run.sh            # the scenarios; ./pr30/run.sh N runs N on the PR then the base (SIDES="pr")
./pr30/cc.sh pr|base     # switch :9090
./pr30/run.sh reset      # delete the pair, clear what this PR set, back to START
```

Every scenario moves ONLY the scratch pair: `topic_configuration?topic=lab-pr30-.*&replication_factor=3&
goals=RackAwareGoal` gives each a replica on broker 3 -- two moves that touch all three brokers. `fast`
finishes in the first progress check, so its clearThrottles runs while `slow` still moves -- the window
every stop/failure/shutdown race here is about. `slow` carries a FOREIGN `99:2` entry in both
throttled.replicas keys (a partition no plan can contain): it must survive every clear.
`pr30/race.py` fires each intervention on the executor's own log line (a stop, `kafka3` down, SIGTERM,
kill -9), so the windows are hit, not guessed at.

## Results -- PR side

| # | scenario | PR `ba74af5b` |
|---|---|---|
| 1 | ordinary two-round execution, 4 MB/s, C=1 | completed; round 2 re-SETs all three broker rates (the PR accepting a stale read after a DELETE does NOT make a later SET be skipped); end clean, `99:2` survives; 15 `Attempt 1/30` WARNs, one per stale read-back; the idle minute after: no config RPC at all |
| 2 | operator's cluster-wide DEFAULT 2 MB/s while CC clears its own 16 MB/s | **converges**: `Found DYNAMIC_DEFAULT_BROKER_CONFIG config ... skipping comparison` per broker; idle 41 s after the clear began; the operator's default intact |
| 3 | inherited rate == requested (default 16 MB/s, request 16 MB/s) | `Skipping removal for leader/follower throttle rate not set on broker N` x6; only 4 IncrementalAlterConfigs (topics), none to a broker; the default intact |
| 4 | CONTROL: stop in the progress-check sleep (`force_stop=true`) | `Proposal execution stopped. For replica reassignments force-stop is deprecated and acts as a graceful stop.`; `slow` DEAD and rolled back to [1,2]; `1 tasks dead, 1 tasks completed`; throttles clean |
| 5 | the stop RACE: stop 1 ms after round 1's clear began (fast done, slow moving) | IN-WINDOW; idle 45 s after; **nothing in flight**, only the two `99:2` markers left |
| 6 | `kafka3` stopped while the broker rates were being SET (after broker 1's) | ERROR `Executor got exception during execution`; then `Removing leftover ... from brokers [1, 2] ...` and `Retaining the replication throttles of brokers [3] ... until ... the brokers are available.`; when `kafka3` came back: `Removing leftover ... from brokers [3]` within ~5 s |
| 7 | `kafka3` stopped MID-MOVE (round 2) | brokers 1, 2 and the topics cleared; `WARN Failed to remove the replication throttled rate from broker 3.` then `IllegalStateException: Failed to remove the replication throttles of brokers [3] and topics [].`; broker 3 retained, swept ~5 s after it registered again |
| 8 | the backoff CAP: a writer re-adds broker 1's 16 MB/s rate every ~3 s while CC removes it; the operator restores at T+170 s | WARN `Attempt k/30: configs {...=null} are not applied to ConfigResource(type=BROKER, name='1') yet, current values: {...=16777216 (DYNAMIC_BROKER_CONFIG)} ...` at T+0, 10, 30, 60, 90, 120, 150 s -- gaps **10, 20, 30, 30, 30, 30: capped at 30 s**; converged at the read after the restore, idle T_restore+41 s |
| 9 | graceful SIGTERM mid-execution (round 2, `slow` moving) | exit **27.7 s** with the whole shutdown sequence: broker DELETEs, `Inter-broker partition movements stopped ...`, `Blocking new execution from proceeding.`, `Executor shutdown completed.`, `Kafka Cruise Control shutdown completed.`; ProposalExecutor `TIMED_WAITING (sleeping)`, not BLOCKED -- **no deadlock**; after exit nothing in flight, `slow` rolled back to [1,2], throttles clean. 27.7 s is close to `KafkaCruiseControl.shutdown()`'s 30 s join on 3.7.2 (each broker DELETE pays a ~10 s stale read) |
| 10 | CONTROL, the crash gap: kill -9 mid-move | (1) dead CC: rates `2097152` on 1-3, `slow: 0:1,0:2,0:3,99:2`; (2) restarted +15 s: **unchanged, 0 sweeper lines** (the record is in memory -- by design); (3) Kafka finished `slow` unsupervised, throttles still there |
| 11 | PR only: broker 1's rate fought for ~17 min -- a clear that NEVER converges | `Attempt 1/30` at 14:51:38 ... `Attempt 30/30` at 15:05:38 (**840 s**, as designed) -> `WARN Failed to remove the replication throttled rate from broker 1.` -> `ERROR Executor got exception` (`Failed to remove the replication throttles of brokers [1] and topics []`) -> the finally sweep tries 5 more times (`Attempt 1/5`..`5/5`, 10/20/30/30 s) -> `Will retry later` -> `Retaining the replication throttles of brokers [1] ...` -> `Execution failed` (1011 s). 4 s later the idle sweeper's next cycle DELETEd it again and converged (no WARN); the 16 MB/s seen afterwards is the writer re-adding a key Cruise Control no longer owns -- out of scope by design |

**Lab fact (2026-10-26):** a TOPIC `*.throttled.replicas` DELETE reads back clean on Cruise Control's
FIRST read (milliseconds later) on Kafka 3.7.2 -- so an external writer can never make a topic clear
fail to converge. A BROKER rate DELETE reads back stale first and is retried 10 s later, which a writer
re-adding every ~3 s wins every time. `pr30/fighter.sh` therefore fights broker 1's rate.

## Results -- base side (`fc85868e`), same scenarios

| # | base |
|---|---|
| 1 | completed; same end state; **0** WARN lines (base logs nothing on a stale read); round 2 re-SETs the rates too |
| 2 | **the hang**: 160 s after the clear began still `INTER_BROKER_REPLICA_MOVEMENT_TASK_IN_PROGRESS` with 2/2 movements finished; ProposalExecutor `TIMED_WAITING (sleeping)` in the retry; broker 1 cleared, brokers 2 and 3 still at 16 MB/s, `slow` still listed. After the operator removed the default it needed another **182 s** to notice (its next read was already scheduled far out by the uncapped doubling). PR: converged in 41 s |
| 3 | **deletes a key it never set and hangs**: no `Skipping removal`, a DELETE per broker, then `IN_PROGRESS` 62 s after the clear (the inherited 16 MB/s never reads back as "deleted"); idle 8 s after the default was removed. PR: 6 skip lines, no broker write, done in ~10 s |
| 4 | CONTROL: identical to the PR (`slow` DEAD and rolled back, `1 tasks dead, 1 tasks completed`, throttles clean) |
| 5 | **the leftover**: IN-WINDOW stop; `NO_TASK_IN_PROGRESS` 10 s later while `slow` was STILL reassigning in Kafka; once it finished: rates `1048576` on brokers 1-3 and `slow: 0:1,0:2,0:3,99:2` left behind with nothing reassigning. PR: nothing in flight, only the `99:2` markers |
| 6 | **the leftover**: `Executor got exception during execution`, then nothing; **brokers 1 and 2 stay at 16 MB/s** after `kafka3` returns (nothing records them). PR: removed 1 and 2 at once, retained 3, swept it on return |
| 7 | **partial leftover**: brokers 1, 2 DELETEd (10 s stale sleep each), broker 3's describe times out after ~50 s -> `Executor got exception`; the exception escapes before any topic op, so `slow: 0:1,0:2,0:3,99:2` stays, and broker 3 keeps `1048576` after it returns. PR: topics and 1, 2 removed, 3 retained and swept on return |
| 8 | the backoff, uncapped: read-backs at gaps **10, 20, 40, 80, 160 s**; no WARN at all; after the operator restored at T+169 s it needed **173 s** more (its next read was already ~160 s out). PR: gaps capped at 30 s, done 41 s after the restore |
| 9 | **the shutdown deadlock**: exit **30.5 s** -- cut off by `KafkaCruiseControl.shutdown()`'s 30 s join, not finished: `WARN Shutdown executor may take long because execution is still in progress.`, `Waiting for ongoing execution to stop completely if any.`, then nothing; no `Executor shutdown completed`. ProposalExecutor `TIMED_WAITING (sleeping)` in `ReplicationThrottleHelper.waitForConfigs`. After exit `slow` still reassigning, rates `1048576` on 1-3, `slow: 0:1,0:2,0:3,99:2`; still there after `slow` was cancelled. PR: 27.7 s, the full sequence, rolled back, clean |
| 10 | CONTROL: identical to the PR -- rates `2097152` on 1-3 and `slow`'s entries survive the crash and the restart, 0 sweeper lines, Kafka finishes `slow` unsupervised with the throttles still on |

## Summary

| # | what | base `fc85868e` | PR `ba74af5b` |
|---|---|---|---|
| 1 | ordinary execution | OK, silent | OK; **15 WARNs** for a run that succeeded (one per stale first read-back on 3.7.2) |
| 2 | operator's cluster-wide DEFAULT | **hangs** the executor; 182 s to notice a restore | converges in 41 s, default intact |
| 3 | inherited rate == requested | DELETEs a key it never set, **hangs** | skips, no broker write |
| 4 | stop in the sleep (control) | clean | clean |
| 5 | stop RACE in the clear | **leaves** rates on 1-3 + `slow`'s entries | clean |
| 6 | broker down while SETting | **leaves** brokers 1, 2 at 16 MB/s forever | removes 1, 2; retains 3, sweeps on return |
| 7 | broker down mid-move | **leaves** `slow`'s entries + broker 3's rate | same as 6 |
| 8 | a fought clear, then restored | gaps 10..160 s uncapped, silent; +173 s | gaps capped at 30 s, WARN each; +41 s |
| 9 | SIGTERM mid-move | **30 s join cuts it off**; `slow` still moving, throttles left | 27.7 s, rolled back, clean |
| 10 | kill -9 (control, out of scope) | throttles left | throttles left (same) |
| 11 | a clear that never converges | n/a | gives up after 840 s, retains, the idle sweeper converges 4 s later |

**Verdict: PASS.** Every bug the PR names reproduces on the base (2, 3, 5, 6, 7, 8, 9) and is fixed on
the PR; both controls (4, 10) match. Two things for the review, neither a blocker:

* **The SIGTERM margin is thin (S9).** 27.7 s of the 30 s join, on 3 brokers. Each broker DELETE pays
  one ~10 s stale read-back on 3.7.2 and the brokers are cleared one after another, so a 4th throttled
  broker would likely push the rollback past the join -- the base's outcome. Inferred from the
  timings, not measured (the lab has 3 brokers).
* **WARN noise (S1).** `Attempt 1/30 ... not applied ... yet` is a WARN even on the first read-back of a
  run that then succeeds; on 3.7.2 that is every broker DELETE. INFO (or WARN from attempt 2) would
  keep the WARN for the case S8 and S11 show.
