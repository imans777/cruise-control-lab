# Instructions for AI agents driving this lab

You are helping someone test Cruise Control changes on a local Kafka JBOD cluster. Read `README.md` first (what the lab is,
quick start, scenario index), then only the parts of `HARNESS.md` you need (`grep -n '^## ' HARNESS.md` is its table of
contents). Before running a PR's scenarios, read that PR's `pr<N>/README.md`: it says what each scenario shows, what was
measured, and what is known to be flaky.

## What to do, and what not to

- **Do not run the unit tests to "check" a scenario.** Every PR here already passed its tests and CI. The lab exists for what
  tests cannot do: real endpoints, a real multi-disk cluster, A/B against the exact merge base. If a scenario finds a code bug,
  say so; the fix and its test belong in the PR, not in this lab.
- **Use the drivers, not hand-written curls.** `./pr<N>/run.sh` lists the scenarios as a numbered menu, `./pr<N>/run.sh N`
  runs one, `./pr<N>/cc.sh <cell>` serves one build + config on :9090. The drivers already encode the traps below.
- **A cell's build is pinned.** `builds.tsv` names every build by commit; `ensure_build` (lib.sh) makes a missing one and
  refuses one at another commit. Never "fix" a pin mismatch by moving a worktree: it would make a cell test different code.
- **A result needs the cell that answered.** Stamps lie when two sessions share the lab: the driver checks the live process
  (`cell` in `prkit.sh`). A capture labelled `pr` that the base build answered is a silently wrong A/B.

## Ground rules

1. **Executions are the user's call.** Dry runs are always fine. A scenario marked EXECUTES moves data on the lab cluster:
   run it when the user asked for that scenario or it is one you designed and said you would run; otherwise prepare it and
   hand over the command. Never send `dryrun=false` through `remote/remote.sh`: that is a real cluster.
2. **Say before you change the lab's running state**: stopping the load, repinning replicas, restarting brokers, switching
   which build serves :9090 for a long stretch. One line, before, and what will be put back. The user may be using the lab
   between turns: re-read its state first (`./status.sh`, `cc/.running-build`, the `.running-*` stamps, the newest
   `pr*/runs/logs/cc-*.out`, POSTs in `logs/kafkacruisecontrol-request.log` that are not yours). A layout that differs from
   the designed one after a gap is someone's work, not drift: ask before resetting it.
3. **Leave a clean lab, on the PR you tested.** At the end: the designed START layout (`./topics.sh --no-prefill`, or the
   driver's `reset` / `cleanup` / `reset_lab` in prkit.sh), your scratch topics deleted, throttles and failed disks
   restored, and :9090 left on the PR you just tested, warm, so the user can play with it. Say exactly what you left running.
4. **Disk and CPU are shared with the user's machine.** Check free space (`df -h .`) before anything that writes a lot: a new
   build (~130 MB), a pre-fill (~20 GB), a second data set (`./kver.sh` parks a full copy). If the user gave a floor, keep it.
   `./disk.sh` shows where the space went. One Gradle run at a time, `--max-workers=2`, only the test classes a change
   touches, never during a scenario. Say before a heavy run starts.
5. **Narrate long work.** One visible line per step: what is about to happen, what came back, what is next. Silence during
   a 20-minute pre-fill is indistinguishable from a hang. If something runs in the background, say what and for how long.
6. **Keep lab tooling simple.** New drivers get a numbered menu (`./x.sh` lists, `./x.sh N` runs one, `./x.sh all`), defaults
   that need no arguments, and the knowledge in the script, derived from the repo where possible. No query strings to type.
7. **Report what was measured, not what was expected.** Name the build (cell + commit) behind every verdict. An unexplained
   gap between a measurement and the expectation is a finding, not noise: chase it or report it as open.

## New scenarios

Put them under the PR's directory: a numbered item in `run.sh`, a cell in `cc.sh` if a new build or config is needed, a line
in `builds.tsv` for a new build (full SHA; a patch in `patches/` if the commit is not pushed anywhere), an overlay in
`pr<N>/overlays/` (lab files as `@LAB@/...`), and the measured result in `pr<N>/README.md`. Prove a data layout with
`plan/placement.py feasibility` before a 20-minute pre-fill. Outputs go to `pr<N>/runs/` (gitignored); never commit them.
Use synthetic identifiers in published examples. Check staged text, patches and screenshots for operator names,
host addresses, real topic names, broker and rack IDs, execution IDs, local paths and workstation details.

## Facts that cost hours to establish

Read the HARNESS section before you debug any of these as a setup problem.

- **Kafka 3.7 JBOD is early access** (KIP-858; production-ready from 3.8). On `apache/kafka:3.7.2`: log-dir moves park as
  `isFuture: true` forever while the executor reports success; retention stops trimming a log that was moved until the broker
  restarts; a per-partition size metric can read 0 while every coverage figure says healthy. HARNESS "Kafka 3.7.2 caveats".
  An `alterReplicaLogDirs` back to the replica's current dir cancels a parked move in seconds, cheaper than a restart.
- **The model can be ready and wrong.** `wait_model_ready` is not enough before trusting a plan: run `./modelcheck.sh`.
- **Goal status is cluster-wide and binary**, so two dry runs of one config can disagree: repeat and tally (`./trials.sh`).
  "No violation reported" has four meanings (HARNESS). Per-disk I/O is not observable in responses: execute and read the
  placement back. `rebalance_disk=true` takes its goal order from `intra.broker.goals` only (restart to change it).
- **Proposal counts vary across Cruise Control restarts** with no code change: `Partition`, `Host`, `Rack` and `Load` use
  identity hashes, so hash iteration order shifts. To A/B proposals, run both cells with
  `KAFKA_OPTS="-XX:+UnlockExperimentalVMOptions -XX:hashCode=2"`, or diff the proposal sets and check whether the difference
  is leadership-only reorders outside the request's topics.
- **Replication throttle quotas count in-sync traffic.** Both Kafka sides record every throttled partition's bytes, in-sync
  or not, and Cruise Control lists old and new replicas in both throttled-replica lists. A throttle below in-sync traffic plus
  catch-up strands every mover. HARNESS "Choosing a replication throttle" and "Fix 1". On Kafka 4.3.2 a follower copies
  nothing under a 1 B/s throttle.
- **Cruise Control's broker replication-bytes metrics are always 0**: `HolderUtils` sums per-topic metrics Kafka never sends.
  Unit tests mock it away; anything consuming broker network metrics through `BrokerLoad` is affected.
- **Stopping an intra-broker execution** takes exactly one `execution.progress.check.interval.ms`. A replica on an offline
  log dir makes `describeReplicaLogDirs` complete with nulls, not throw (an NPE in the progress loop on old builds).
  A stopped in-flight move is counted DEAD and FINISHED at once. HARNESS "PR #2".
- **"Disk falls, du flat"**: a log-dir move that never promotes keeps deleted 10 MB index mappings alive on a 3.7.2 broker
  while its process is running. On macOS, APFS can keep that space allocated. `grep -c '(deleted)' /proc/1/maps` in the broker shows it; restart that broker.
- **Building a worktree**: on a branch, never detached; delete a stale
  `cruise-control/src/main/resources/webroot/openapi.json` before building after a reset (it is regenerated only when
  `yaml/base.yaml` changes); `--offline` fails on current main. `builds.sh` does all three.
- **Responses**: `proposals` appear only with `verbose=true`; a terminal async response is decided by the HTTP status, not the
  body. `lib.sh` runs under `errexit` + `pipefail`, so a no-match `grep` inside `$(...)` kills a script: end it with `|| true`.
- **Process hygiene**: never `pkill -f` a bare pattern (the command line contains the lab's path); start Cruise Control with
  `detach.py`, not `nohup ... &`; never edit a bash script while it runs (bash reads it by offset).

## Contributing a fix upstream

`cruise-control-for-kafka/cruise-control` requires a DCO sign-off on every commit (`git commit -s`, matching `user.name` /
`user.email`). An upstream PR body is adapted from the fork PR's, not copied: fork `#N` references are mapped or removed.
HARNESS "Pushing anything upstream" has the details.

Reading CI:

- **"CI failed" on a fork PR usually means the fork's own CI.** `imans777/cruise-control` runs a `CI` workflow on each PR
  with two jobs, `test` (~40 min) and `integration-test` (~15 min): `gh pr checks <n> --repo imans777/cruise-control`.
  It runs only on PR events, so pushing a branch with no PR gets no CI.
- **Upstream CI does not run until a maintainer approves it.** A fresh upstream PR shows its run as
  `completed / action_required / 0s` and `gh pr checks` lists only `DCO`. Not a failure; nothing to fix.
- **The integration-test job flakes on an ephemeral port collision**: e.g. `TopicAnomalyIntegrationTest >
  testTopicAnomalyFinder[0]` fails with `Socket server failed to bind to localhost:<port>: Address already in use` /
  `Unable to start acceptor for PLAINTEXT` while `[1]` of the same test passes moments later (the second
  parameterization reuses a port the first has not released). It fails in the embedded broker's startup, before any
  Cruise Control code. Check that the failing test cannot even reach the change and that a sibling parameterization
  passed, then `gh run rerun <id> --failed --repo imans777/cruise-control`. It tends to appear after a rebase onto a newer
  main; it does not mean the rebase broke the PR.
