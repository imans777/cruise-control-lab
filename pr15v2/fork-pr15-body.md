## Summary
1. Why: Cruise Control keeps the state of an ongoing execution only in memory. If it crashes or restarts mid-execution (e.g. a pod restart during a multi-day rebalance, or during the self-healing of a failed disk), all progress is lost: the execution is not resumed, there is no record of which moves were done, and the replication throttles set by the execution are left on brokers and topics with nothing to clean them up (see upstream issue cruise-control-for-kafka/cruise-control#2365).

   Recovering an execution must not do harm either. Resuming a plan made for a cluster that changed while Cruise Control was down -- e.g. an operator moved replicas onto the broker the plan moves data to -- can overload or fill that broker. Removing "leftover" throttles must not remove a rate an operator set in the meantime. And the recovery must never wedge the executor or run unseen.
2. What: This PR persists the state of the ongoing execution continuously and recovers an interrupted execution on startup -- resuming it only when the cluster is as the execution left it, and otherwise cleaning it up as a visible, stoppable and bounded execution.
   - **Pluggable `ExecutionStateStore`** (`executor.state.store.class`) with a default `FileExecutionStateStore` (JSON file at `executor.state.file.path`, default `fileStore/executionState.json`; written to a temp file, synced to the storage device and atomically renamed, then the directory is synced; owner-only permissions; a corrupt file is set aside) and a `NoopExecutionStateStore` to opt out.
   - **What is persisted:** the execution parameters (uuid, reason, removed/demoted brokers, requested concurrencies, strategy, throttle, ...), the proposals, the latest state of **every task** (`PENDING`, `IN_PROGRESS`, `COMPLETED`, `ABORTING`, `ABORTED`, `DEAD`) plus the executor phase, and **fingerprints of what the execution does not move** (format version 2): an order-independent hash of the replica sets of all other partitions with the replica count per broker (`ReplicaPlacementFingerprint`), and -- for an execution with intra-broker moves -- a hash of the logdirs of the other replicas of its brokers.
   - **When it is written (only on change):** when the execution starts; **write-ahead**, after tasks are marked in progress and *before* they are submitted to Kafka (reassignments, logdir moves, leader elections), so every move Kafka may be running is recorded as `IN_PROGRESS`; on progress checks where tasks finish; on phase changes; on stop. The JSON is streamed to the file rather than built in memory.
   - **Lifecycle:** deleted when the execution completes, is stopped by the user, or fails (a failed delete is alerted); retained on crash and on graceful shutdown.
   - **Recovery on startup** (`KafkaCruiseControl.startUp()` -> `Executor.recoverInterruptedExecution`, before anomaly detection starts and before the REST server answers). The persisted task states are reconciled against Kafka (`ExecutionRecoveryUtils.reconcile`): an in-progress move Kafka is still running is **adopted** (monitored, not resubmitted); a move already on its new replicas is **completed**; a move on its old replicas is **pending**; a deleted or otherwise reassigned partition is **dropped**. Intra-broker tasks are checked via replica logdirs, leadership tasks via the current leader.
   - **Resume (opt-in, `resume.interrupted.execution.on.startup=false` by default)** with the original parameters and UUID, adopted tasks going straight into the in-progress set -- **only if all of these hold**, and the execution is cleaned up otherwise:
     - it last made progress within `resume.interrupted.execution.max.age.ms` (1 h) and was resumed fewer than `resume.interrupted.execution.max.count` (3) times, and no earlier start already decided to clean it up (the state is marked `cleanupOnly` then);
     - every task is where the execution left it -- pending on its old replicas (or logdir), completed on its new ones, in progress on either or being reassigned towards its new replicas -- and none of its partitions was deleted (`ExecutionRecoveryUtils.taskDivergences`);
     - the replicas **outside** the execution did not move and no partition was created or deleted (the persisted fingerprint); for an intra-broker execution, the logdirs of the other replicas of its brokers did not change;
     - no partition reassignment or logdir move of someone else is ongoing, every destination broker is alive, the throttled rates of its brokers are what it left, and its destinations have the usable space (`describeLogDirs`) for its pending movements, with a 10% margin.

     The reason not to resume, and every difference found, are reported -- e.g. `broker 3: 16 -> 17 replicas outside the execution`.
   - **Cleanup (when not resuming)** runs as an ongoing execution in the new executor state **`RECOVERING_INTERRUPTED_EXECUTION`**:
     - new executions and self-healing wait for it -- the error names it: `Cannot start a new execution while there is an ongoing execution (Cruise Control is cleaning up the execution <uuid> that was interrupted by a restart)`;
     - it waits for the interrupted execution's in-flight reassignments, for at most `interrupted.execution.cleanup.timeout.ms` (1 h); a stop request (`stop_proposal_execution`, or a new request with `stop_ongoing_execution=true`) or the timeout **cancels** them right away;
     - it then removes the leftover replication throttles -- **a broker rate only if it is still set on the broker to the interrupted execution's throttle**; a rate set by someone else meanwhile is kept and reported -- and deletes the state;
     - if Kafka cannot be reached it retries with a backoff (until the timeout); config read-backs use 5 attempts instead of 30, so it ends in minutes; a shutdown leaves it at once and keeps the state, so the next start retries it;
     - the brokers being demoted/removed by the interrupted execution are kept as recently demoted/removed.
   - **Visibility:** `/state` reports a `recovery` block for the latest interrupted execution until the next execution starts: `status` (`RESUMED`, `WAITING_FOR_IN_FLIGHT_MOVEMENTS`, `WAITING_FOR_KAFKA`, `CANCELLING_IN_FLIGHT_MOVEMENTS`, `REMOVING_THROTTLES`, `CLEANED_UP`, `FAILED`, `RETAINED_FOR_RESTART`), `reasonNotResumed`, `divergences`, `tasksByRecoveryAction`, `inFlightPartitionMovements`, `cleanupDeadline`, `keptThrottles`, `error`.
   - **Also fixed (affects every execution):** removing a broker or topic throttle key whose value then reads back *inherited* -- e.g. from an operator's cluster-wide default rate, or Kafka's stale `DEFAULT_CONFIG` read-back -- is now accepted as removed. Before, `waitForConfigs` compared the inherited value with the expected `null` until it gave up after 30 attempts (~14 min), holding the executor thread.

## Expected Behavior
- While an execution runs, its state file always reflects the latest task states; a task submitted to Kafka is never recorded as merely pending.
- After a Cruise Control crash/restart mid-execution:
  - with `resume.interrupted.execution.on.startup=true` and an unchanged cluster, the remaining tasks are resumed; moves that Kafka is still executing are monitored until completion instead of being submitted again, and moves completed during the downtime are skipped;
  - otherwise, the executor reports `RECOVERING_INTERRUPTED_EXECUTION` while it waits (bounded, stoppable) for the in-flight reassignments, then removes the leftover throttles it set -- and only those -- and `/state` says why it did not resume.
- Default behavior of new executions is otherwise unchanged; resume is opt-in.

## Actual Behavior
Before this change, a restart during an execution lost all execution progress (the execution was neither resumed nor recorded), in-flight Kafka reassignments continued unmanaged, and replication throttles set by the execution were left behind indefinitely.

## Steps to Reproduce
1. Start a throttled rebalance (e.g. `POST /kafkacruisecontrol/rebalance?dryrun=false&replication_throttle=1000000`) that moves many partitions.
2. Kill Cruise Control (e.g. `kill -9` / pod restart) while the execution is moving replicas.
3. Restart Cruise Control.
4. Before this change: the execution is gone, and `leader.replication.throttled.rate`/`follower.replication.throttled.rate` (brokers) and `*.replication.throttled.replicas` (topics) remain set. After this change: the throttles are removed and, if enabled and the cluster is unchanged, the remaining moves are resumed.

## Known Workarounds
Manually removing throttle configs with `kafka-configs.sh` and re-running the rebalance after waiting for fresh metric windows.

## Additional evidence
1. New configs (documented in `docs/wiki/User Guide/Configurations.md`, `Pluggable-Components.md`, `REST-APIs.md` and `config/cruisecontrol.properties`): `executor.state.store.class`, `executor.state.file.path`, `resume.interrupted.execution.on.startup`, `resume.interrupted.execution.max.age.ms`, `resume.interrupted.execution.max.count`, `interrupted.execution.cleanup.timeout.ms`. New executor state `RECOVERING_INTERRUPTED_EXECUTION` and the `recovery` block are in the OpenAPI schema (`executorState.yaml`).
2. Tests (all passing locally with checkstyle and SpotBugs; 113 tests in `executor.*`, `ResponseTest`, `KafkaCruiseControlTest`, `AbstractKafkaSampleStoreTest`):
   - `PersistedExecutionStateSerdeTest`, `FileExecutionStateStoreTest`, `ReplicaPlacementFingerprintTest` -- round trip incl. the v2 fields, reading a v1 state, streamed JSON, atomic save/load/delete, permissions, corrupt-file handling; the fingerprint ignores replica order and excluded partitions and reports per-broker differences.
   - `ExecutionRecoveryUtilsTest` -- every reconciliation case, and every divergence rule: inter-broker and intra-broker task states vs. the cluster, leadership tasks, dead destination brokers, throttle divergences, free space, foreign logdir moves, the logdir fingerprint.
   - `ReplicationThrottleHelperTest#testInterruptedExecutionCleanupKeepsRatesSetByOthers`, `#testConfigsEqual` (inherited config accepted as removed).
   - `ExecutorRecoveryTest` (embedded cluster) -- persistence until completion; completed during downtime; user stop; cleanup removes leftover throttles; resume; resume adopts an ongoing reassignment; **an operator's rate is kept**; **resume refused when a replica outside the execution moved**; **refused when too old**; **the cleanup is an ongoing execution that refuses new ones and is cancelled by a stop**; **the cleanup timeout cancels an in-flight reassignment**; **a cleanup-only state is never resumed**.
   - `KafkaCruiseControlTest#testSanityCheckDryRun` -- the error names the recovery.
3. Cluster test (Kafka 3.7.2, 3 brokers, JBOD; one execution adds a replica to two partitions, one of them ~146 MB and still moving when Cruise Control is killed or stopped):

   | scenario | resume | result |
   |---|---|---|
   | ordinary throttled execution | -- | state file written (with the outside fingerprint) and deleted; nothing left |
   | `kill -9` mid-move | off | `RECOVERING_INTERRUPTED_EXECUTION` while the in-flight move finishes; a new execution gets `Cannot start a new execution while there is an ongoing execution (Cruise Control is cleaning up the execution ... that was interrupted by a restart)`; throttles removed; nothing left |
   | `kill -9` mid-move, cluster unchanged | on | resumed, the in-flight move adopted (not resubmitted); a new execution gets `... (the ongoing execution ... is resumed after a Cruise Control restart)`; nothing left |
   | `SIGTERM` mid-move | on | adopted after the restart; nothing left |
   | an operator moves a replica of another topic from broker 2 to broker 3 while Cruise Control is down | on | **not resumed**: `the cluster has changed since the execution was interrupted (2 difference(s), e.g. broker 2: 19 -> 18 replicas outside the execution)`, both differences in `/state`; cleaned up |
   | an operator sets broker 1's rates to 10 MB/s while Cruise Control is down | off | broker 1's rates **kept** and reported in `keptThrottles`; the execution's rates removed elsewhere |
   | an operator's cluster-wide default rate at recovery | off | cleaned up 85 s after the restart (the first revision of this PR held the executor here until the read-backs gave up); the default untouched |
   | the in-flight move kept slow (100 KB/s); `stop_proposal_execution` during the cleanup | off | in-flight move listed in `/state`; new execution refused; the stop cancelled it and the cleanup was over 29 s later |
   | the same with `interrupted.execution.cleanup.timeout.ms=60000` | off | cancelled at the timeout, cleaned up |
   | the state is 2 h old | on | **not resumed**: `it last made progress 7206 seconds ago, more than resume.interrupted.execution.max.age.ms (3600000 ms)`; cleaned up |
   | `stop_proposal_execution` on a resumed execution | on | stopped like any execution, the move rolled back, the state deleted |
   | `kill -9`; a broker is down when Cruise Control restarts | off | the other brokers cleaned; the down broker's rate reported as an alert and in `keptThrottles` (see Known limits) |
   | `demote_broker` killed in its leadership phase | on | resumed (all checks passed), the remaining 10 leader movements done, broker demoted |
   | `remove_disks` killed mid-copy (one move done, a 150 MB future replica in flight) | on | resumed (logdir fingerprint, foreign-move and free-space checks passed), the future replica adopted, only the 2 pending moves started; the disk emptied |

4. Overhead of persisting (synthetic plans, one replica moved per partition, JBOD logdirs; this machine's SSD; each write includes syncing the file and its directory):

   | partitions | file | write (before / after this revision) | garbage per write (before / after) | load at startup |
   |---|---|---|---|---|
   | 1,000 | 0.6 MB | 5 / 25 ms | 8 / 1 MB | 6 ms |
   | 10,000 | 6.1 MB | 28 / 42 ms | 72 / 9 MB | 37 ms |
   | 50,000 | 31 MB | 215 / 105 ms | 345 / 48 MB | 0.26 s |
   | 100,000 | 62 MB | 504 / 203 ms | 689 / 96 MB | 0.68 s |

   A write happens at most twice per progress check (default 10 s) and only when a task changed, on the executor thread. Up to ~10k partitions per execution this is not measurable.
5. Known limits (left for follow-ups):
   - The throttled rates of a broker that is down while the cleanup runs cannot be removed; they are reported (`keptThrottles`, an alert), not retried later. A persisted record of the throttles still to remove would close this.
   - A stop of a resumed intra-broker execution waits on a future replica that Kafka 3.7 parked, like any intra-broker stop today.
   - A graceful shutdown rolls back in-flight inter-broker moves, so a resumed execution copies them again rather than adopting them; when the shutdown runs into the existing ~30 s shutdown timeout, they keep running and are adopted.
   - Runtime changes via `change_parameters` are not persisted.

## Integration notes
For when other PRs of this fork are merged with this one -- whichever lands second carries the change:
- **#30** (replication throttles that hang the executor or are left behind): one cleanup mechanism -- the interrupted execution's throttles go into #30's `AppliedThrottles`, persisted next to the execution state so they outlive it (tested locally as a wiring commit: 11/11 restart scenarios clean, incl. a broker down during the cleanup -- this PR's remaining known limit). `configsEqual` gets the same inherited-config rule in both PRs; keep one. With #30's shutdown fix, a graceful shutdown with resume on can leave in-flight moves running so the restart adopts them.
- **#13** (throttle adjuster): an execution requested with neither `replication_throttle` nor `default.replication.throttle` is throttled by the adjuster, but this PR persists `null` and its cleanup then skips the throttles. Persist the rate actually applied (or the adjuster's starting rate). Workaround until then: set `default.replication.throttle`.
- **#17** (runtime throttle changes): persist each change -- a throttle added to an unthrottled execution is the same `null` case, and a removed one is re-applied on resume.
- **#26 / #17** (log dir throttle): persist `replica.alter.log.dirs.io.max.bytes.per.second` and the value it replaced, or a crash leaves it set for good.
- **#14** (time window): persist the window, or a resumed execution ignores it.
- **#1** (broker by broker): persist `intraBrokerMovementsBrokerByBroker`, or a resumed disk rebalance runs on every broker at once.
- **#11** (one replica per partition): persist each step -- the original proposal per partition plus each task's step -- reconcile along the step chain, and resume with a proposal rebased on the current replicas; otherwise a resumed step can move a replica back. Until then, this PR's divergence check refuses to resume a partition left between steps (instead of reporting it completed), but the cleanup misses the throttles of the later steps' brokers.
- **#2** (intra-broker rollback on stop): add a no-progress timeout and the cancel trick for adopted future replicas that Kafka 3.7 parked.
- **#5** (RF decrease): keep its `hasDataMovement` filter on this PR's recovery path, which calls `clearThrottlesForProposals` directly.
- **#20** (brokers and disks in one rebalance): nothing to do -- the logdirs of new replicas are persisted, so a resumed plan keeps its disk half.

## Categorization
- [x] documentation
- [x] bugfix
- [x] new feature
- [ ] refactor
- [ ] security/CVE
- [ ] other

This PR resolves cruise-control-for-kafka/cruise-control#2365.

🤖 Generated with [Claude Code](https://claude.com/claude-code)
