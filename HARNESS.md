# Cruise Control JBOD test harness — the reference

This lab is a reusable rig for testing **any** Cruise Control change that needs a
real multi-disk Kafka cluster under real load. It was built for
[imans777/cruise-control#16](https://github.com/imans777/cruise-control/pull/16)
(`IntraBrokerDiskIORateDistributionGoal`) but nothing about the plumbing is
specific to that PR. `README.md` is the quick start and the scenario index;
`pr16/README.md` is the original PR-16 narrative; this file is the reference: how
the rig works, what it established about Cruise Control and Kafka, and one section
per PR. Dates are when a fact was measured. Read the sections you need: the
headings are the table of contents (`grep -n '^## ' HARNESS.md`).

## What this lab is for — and what it is not

**This lab does not run the unit tests, and should not be asked to.** Every PR tested
here was already covered by its own tests locally and by a green CI pipeline before it
was opened; re-running `./gradlew test` adds nothing and costs minutes per iteration.
What CI cannot do is put the change on a real multi-disk cluster under real load and
let someone poke at it, so that is the only job here:

- drive the real endpoints against a real cluster and read what comes back;
- play out scenarios the tests do not encode — goal order, thresholds, a disk that
  cannot be emptied, a cluster with no JBOD at all;
- check the numbers in the response against the cluster they describe;
- A/B the PR build against its exact merge base, so "did this change anything else?"
  has an answer.

The only build step is `:cruise-control:jar :cruise-control:copyDependantLibs` for each
worktree under test (`./builds.sh` does it, below). If something here fails in a way
that looks like a code bug rather than a scenario finding, the fix belongs in the PR's
own test suite, not in this lab.

## Per-PR layout

The lab root is the **shared rig**; everything PR-specific lives under `pr<N>/`, so it
is always obvious which PR a file belongs to:

```
HARNESS.md  lib.sh setup.sh topics.sh load.sh start-cc.sh ...   shared rig
builds.sh builds.tsv patches/   the Cruise Control builds, one worktree each (builds/, gitignored)
local.env           this machine's settings (gitignored; local.env.example)
cc/                 shared Cruise Control config (capacity, log4j, merged properties)
plan/               shared python: placement.py, roles.py, model_ready.py
runs/               output of a run with no PR set
pr16/  README.md (the PR-16 narrative)  review-comment.md  overlays/  runs/
pr3/   README.md  review-comments.md  run.sh  verify.py  after_exec.py  overlays/  runs/
pr10/  README.md  run.sh (numbered menu)  cc.sh  measure.py  disks.py
       swapcapacity.py  capacity-*.json  log4j2-*.properties  overlays/  runs/
pr1/   README.md  review-comments.md  run.sh (numbered menu)  cc.sh
       scope.py  execute.py  capacity-tightcap.json  overlays/  runs/
pr29/  README.md  run.sh (numbered menu)  cc.sh  watch.py  displace.py
       notifier/lab/ (a logging ExecutorNotifier)  jmx/LabJmx.java  overlays/  runs/
```

`PR=<N>` routes `bench.sh` and `trials.sh` output into `pr<N>/runs/` (`OUT_DIR` in
`lib.sh`); without it they write to `runs/`. A PR's own driver writes there directly.
`start-cc.sh` records which build is serving :9090 in `cc/.running-build`, and
`pr3/run.sh` refuses to capture if that does not match the label you passed — a
capture labelled `pr` that was answered by the base build is a silently wrong A/B, and
that happened once.

## Driving it

```bash
PROFILE=<name> ./setup.sh     # cluster: formats, N log dirs, internal topics
PROFILE=<name> ./topics.sh    # create + pin to log dirs + pre-fill   (slow)
./load.sh                     # steady producers + consumer groups
./start-cc.sh                 # Cruise Control on :9090 from the PR worktree
./diskio.sh                   # live per-disk I/O + space + replica roles
./status.sh ./disk.sh         # cluster state; where the disk is going
./trials.sh N label           # repeat a dry run N times, tally goal statuses
./bench.sh label              # reset -> dry run -> EXECUTE -> measure
./pr3/run.sh capture|verify|compare  # PR #3's disk-level output vs ground truth (dry run)
./pr10/run.sh                 # PR #10's scenarios as a numbered list; ./pr10/run.sh N runs one
./apis.sh                     # which REST APIs this PR changes; ./apis.sh N runs one
./pr1/run.sh                  # PR #1's scenarios as a numbered list; ./pr1/run.sh N runs one
./pr29/run.sh                 # PR #29's scenarios -- an EXECUTOR change, so every one executes
./pr2/run.sh                  # PR #2's scenarios -- stopping an intra-broker execution mid-move
./pr8/run.sh                  # PR #8's scenarios -- which disks are in the model, and whose capacity counts
./pr8/check.py                # does CC's disk model match the log dirs Kafka reports? (phantom + failed disks)
./pr13/run.sh                 # PR #13's scenarios -- the concurrency adjuster moving the replication throttle
./pr15/run.sh                 # PR #15: persisted execution state -- crashes, restarts, resume, bad files
./pr30/run.sh                 # PR #30: throttles that hang the executor or are left behind (scratch pair)
./pr4/run.sh                  # PR #4: destination_broker_ids in replica SWAPS (tilted capacities, load frozen)
./pr5/run.sh                  # PR #5: RF decrease with offline replicas / lagging followers
./pr6/run.sh                  # PR #6: included_topics vs base's excluded_topics=^(?!(P)$).* workaround
./pr11/run.sh                 # PR #11: OneReplicaPerPartitionMovementStrategy (RF1->RF3, Kafka-side poller)
./pr18/run.sh                 # PR #18: excluded_topics on demote_broker (every plan checked by an oracle)
./pr20/run.sh                 # PR #20: brokers and disks in one rebalance (pads make d1 Kafka's default)
./pr24/run.sh                 # PR #24: execution-progress + self-healing JMX metrics (port 9099)
./pr9/run.sh                  # PR #9: idle-side exception -- a hot movement admitted ahead of ones that fit (before/after A/B)
                              #   all nine source prkit.sh -- see 'Per-PR playgrounds of 2026-10-26'
./pr35/run.sh                 # PR #35: disk-capacity-aware executor (lab 1-2; tmpfs mini cluster 3-6, ./pr35/mini.sh)
./pr15x30/run.sh              # PR #15 cherry-picked onto PR #30 (+ a wired cell): does anything dangle across restarts?
./pr40/run.sh                 # PR #40: remove_disks placed by the intra-broker goals (base/pr A/B; 3-4 EXECUTE)
./prdemote/run.sh             # demote a DISK whose leaders have lagging followers (experiment-all; 7-8 EXECUTE)
./pr29/watch.py -v            # sample /state during an execution, next to kafka-log-dirs
./pr1/bands.py                # which brokers can EVER reach FIXED on space, proven exhaustively
./modelcheck.sh               # does CC's model agree with the cluster? run before trusting a plan
./throttle.sh                 # slow log-dir moves so an execution can be watched; ./throttle.sh N
./fix1/kept_follower.py cc|fix1|clean  # no CC: can a kept follower that fell out of the ISR catch up?
./limits.sh                   # what the VM and the containers may use; ./limits.sh N caps it
./faildisk.sh 3 d4            # take a log dir away from Kafka; status | restore
./ask.sh [-G|-j] "<endpoint?query>"  # one raw request, polled to completion
./stop.sh [--wipe] [--engine] # tear down; --engine stops Docker's VM too
./engine.sh status|stop|start # Docker Desktop's VM on macOS, without its dashboard
./builds.sh [N|name|all]      # the Cruise Control builds: list, or make some
```

`PROFILE` is sticky: `setup.sh` writes it to `.env` and records `.built-profile`.
Switching profile **automatically stops the containers and wipes the log dirs**
(`ensure_profile_clean` in `lib.sh`) because the topics *and* the disk count
differ between profiles; every other script refuses to run against data built for
a different profile (`require_profile_built`). An explicit `PROFILE=x` on the
command line always beats the one in `.env`.

Which build Cruise Control runs from:

| | |
|---|---|
| `./start-cc.sh` | `REPO_PR` (default `builds/cc-pr16`), overlay `cc/overlay-pr.properties` |
| `BASELINE=1 ./start-cc.sh` | `REPO_MAIN`, overlay `cc/overlay-main.properties` |
| `OVERLAY=<file> ./start-cc.sh` | any overlay — this is how goal order and thresholds are varied |
| `REPO=<worktree> ./start-cc.sh` | any worktree, overriding both defaults — how the PR #3 A/B switches sides |
| `LOG4J=<file> ./start-cc.sh` | any logging config — how PR #10 reads the goal's own DEBUG lines |

Overlays are **appended** to the repo's own `config/cruisecontrol.properties`
(`java.util.Properties` lets the last definition win), so no tracked file is ever
edited. A properties file expands nothing, so an overlay names lab files as
`@LAB@/...` (and builds as `@BUILDS_DIR@/...`); `start-cc.sh` fills them in when it
writes the merged file. Point `REPO_PR` at a different worktree and the same rig
tests a different PR.

### Builds

Every cell names its build by a line of `builds.tsv`: a name, the commit (full SHA),
an optional patch, and what it is. The build is the worktree `$BUILDS_DIR/<name>`
(default `builds/`, gitignored) on branch `lab-build/<name>`, made from a bare clone of
`$CC_GIT_URL` (the fork; every pinned commit is fetchable by SHA there, including PR
heads that were force-pushed away later). The few builds that were never pushed are a
public base commit plus `patches/<name>.diff`, committed with a fixed author and date.
`ensure_build` in `lib.sh` makes a missing build the first time a cell starts it, and
refuses one that sits at another commit than the cell pins, so a cell can never A/B the
wrong code. `./builds.sh` lists every build's state; `./builds.sh <name>` makes one
ahead of time. Each build is ~130 MB plus one Gradle run (`--max-workers=2`).

`local.env` (gitignored; `local.env.example` lists the keys) holds what differs per
machine: `BUILDS_DIR`, `CC_SRC` (reuse an existing cruise-control clone instead of a
new bare one), `GRADLE`, `JAVA_HOME`, `MIN_FREE_GB_BUILD`, and `remote/remote.sh`'s
`BOOTSTRAP_IP` / `UI_DIST`.

## Adding a scenario for a new PR

**Start by asking what the PR changed about the API: `./apis.sh`.** It reads the
worktree serving :9090 (`cc/.running-build`) and its merge base with `main`, and
answers with the endpoints to test and a ready dry-run command for each —
`./apis.sh N` runs one, `./apis.sh all` runs the lot into `pr<N>/runs/apis/`. The
mapping is derived from the OpenAPI spec in the repo (`yaml/base.yaml` →
`yaml/endpoints/<stem>.yaml` → `yaml/responses/*.yaml`), so it needs nothing written
down per PR: a changed endpoint yaml names its own parameters, a changed response
schema fans out to every endpoint that returns it (`optimizationResult.yaml` reaches
eight), and a changed `<X>Parameters.java` / `<X>Runnable.java` maps by stem. Where
the spec is silent the java diff is searched for each parameter's own spellings
(`populate_disk_info` / `populateDiskInfo` / `POPULATE_DISK_INFO`) — which is the only
reason `/load` shows up in PR #3 at all, since the PR rewrote how `LoadRunnable`
honours that parameter without touching `load.yaml`. Generated requests are always
`dryrun=true`; executions stay with `./pr3/exec-check.sh`.

Two answers on this cluster are facts about the rig, not findings, and `./apis.sh`
says so rather than letting them read as regressions: `fix_offline_replicas` has
nothing to fix while every replica is online, and `remove_broker` cannot satisfy
`RackAwareGoal` because RF=3 spans all three racks.

A profile is a dict in `plan/placement.py` — topics plus a starting placement —
and everything else derives from it: topic creation, the `kafka-reassign-partitions`
JSON that pins every replica to a log dir, the pre-fill record counts, the
expected-layout report, the load generators, and the feasibility proofs.

```python
"myprofile": {
    "topics": {
        # rate_kbps is the TOPIC total; per-partition P = rate_kbps / partitions
        "foo": dict(partitions=9, size_mb=60, rate_kbps=4500, groups=3),
        "bar": dict(partitions=3, size_mb=540, rate_kbps=0, groups=0),
    },
    # per topic: one row per partition, leader FIRST, as (broker, logdir)
    "placement": {
        "foo": [[(1, "d2"), (2, "d2")], ...],
        "bar": [[(1, "d1"), (2, "d1"), (3, "d1")], ...],   # RF=3 is fine
    },
},
```

Then add the profile to the `NDISKS` case in `lib.sh` if it needs more than 3
disks, and to `NDISKS` in `placement.py`. `setup.sh` renders `log.dirs` and
`cc/capacity-jbod.json` from `NDISKS`, so the disk count is a one-line change plus
a rebuild.

**Prove the scenario before building it** — a 20-minute pre-fill is a slow way to
discover the premise was impossible:

```bash
PROFILE=myprofile python3 plan/placement.py expect        # the designed start layout
PROFILE=myprofile python3 plan/placement.py feasibility   # exhaustive: is each band reachable?
PROFILE=myprofile python3 plan/placement.py solve         # local search for a both-balanced target
PROFILE=myprofile python3 plan/placement.py footprint     # GB needed, what setup.sh checks
```

`feasibility` enumerates every placement of a broker's replicas over its disks, so
it can prove a target does *not* exist; `solve` only ever finds one.

## Choosing a replication throttle: the floor below which a move never finishes

Measured on this rig 2026-10-17 by stepping the throttle on a live inter-broker move
(`hot-5`, 62 MB, 225 KB/s of production, `retention.bytes=60 MB`, `segment.bytes=8 MB`):

| configured throttle | peak size the new replica reached | result |
|---|---|---|
| 512 KB/s | 4.7 MB | truncated, forever |
| 675 KB/s | 11.8 MB | truncated, forever |
| 1000 KB/s | 19.7 MB | truncated, forever |
| **1500 KB/s** | 69.6 MB (full) | **joined ISR, move completed** |

**Why a too-low throttle never finishes rather than being slow.** A new replica starts
at the leader's `logStartOffset`. Retention deletes whole segments, so that start offset
does not creep -- it jumps. If a jump lands past the follower's position, Kafka logs
`Truncate fully and reset fetch offset ... because the local replica's end offset is
smaller than the current leader's start offsets`, **deletes everything the follower has
copied**, and restarts it at the new start offset. The follower therefore has to build a
lead larger than one deletion before the next deletion arrives, from zero, every time.
Below that line it sawtooths forever at whatever peak its surplus buys.

**The condition.** With `W` = the partition's produce rate and a deletion every
`segment.bytes / W` seconds needing a lead of `segment.bytes`:

```
(R - W) * (segment.bytes / W) > segment.bytes   ->   R > 2W
```

where `R` is the **achieved** fetch rate. Use `3W` in practice: the follower restarts at
a random point in the deletion cycle, so on average it gets half an interval, and
segments are often deleted before reaching `segment.bytes` (this rig saw ~5 MB drops
every ~18 s, not 8 MB every 36 s).

**Converting to the number you actually set.** The achieved rate is well below the
configured quota -- Kafka delays throttled fetch responses rather than trimming them.
Measured here: ~250 KB/s achieved against 512 KB/s configured, so `k = achieved/configured
~= 0.5`. Re-measure `k` on any new cluster: set a throttle, watch the destination replica
grow, divide.

```
                3 * C * W                              B
  throttle >=  -----------        catch-up time ~=  ----------
                    k                                k*T/C - W
```

`C` = concurrent throttled movements sharing that broker's quota
(`concurrent_partition_movements_per_broker`), `B` = retained log size.
With `k ~= 0.5` that is the rule of thumb **throttle >= 6 x C x W**.

Check against the table: W = 225 KB/s, C = 1 gives 1350 KB/s -- which is exactly where
the measured boundary sits, between the 1000 that failed and the 1500 that worked.

**Only applies under retention pressure.** If the partition's log is below
`retention.bytes` (nothing is being deleted) there is no race at all: any `T > W/k`
finishes, in `B / (k*T - W)` seconds. The 6x floor is for partitions sitting at their
retention cap, which on a busy cluster is most of them.

**A replication quota of 0 is a hard stop, not a trickle.** Measured 2026-10-24 with
`pr17/zeroquota.py 0`, by hand and with no Cruise Control: a third replica added to
`hot-5` while `leader.replication.throttled.rate=0` and
`follower.replication.throttled.rate=0` were set on all three brokers and the
partition was listed in both `throttled.replicas` configs.

```
   0.0s     20.00 MB   b1/d1     <- pre-allocated sparse indexes, not data
  87.1s      0.00 MB   b1/d1
  grew 0.00 MB in 84s = 0.0 KB/s     replicas [3, 2, 1], isr [3, 2]
```

Zero bytes in 84 s, the new replica never enters ISR, the reassignment stays pending --
and it catches up and joins ISR within seconds of the configs being deleted. So 0 is
not "unlimited" and not "one fetch per quota window": it is a complete block for any
replica the quota actually applies to. Useful as a lever (a reliable way to freeze an
inter-broker move without touching a broker) and as a trap (the only movement timeout
in the executor is `_leaderMovementTimeoutMs`, for leader actions, so a replica
movement blocked this way is waited on forever). `pr17/zeroquota.py off` is the
control: the same move completes in seconds.

**In-sync replicas are never blocked, but their bytes COUNT.** (Corrected 2026-11-02: this
paragraph used to say in-sync replicas are exempt and not to budget for them, and the PR #13
v3 adjuster was built on that.) Kafka never blocks a follower that is in the ISR -- leader side
`quota.isThrottled(tp) && !partition.inSyncReplicaIds.contains(replicaId)`, follower side
`lag > 0` -- but both sides RECORD the bytes of every throttled partition, in-sync or not
(`KafkaApis.sizeOfThrottledPartitions`, `ReplicaFetcherThread`). So the healthy followers'
ordinary replication of a moving partition eats the quota first, and the copies and catch-ups
share what is left. Budget for both. Measured with `./fix1/kept_follower.py`: a 1 MiB/s quota
carrying 1 MB/s of in-sync replication left a copy 0.1 MB/s on the follower side and ~0.07 MB/s
on the leader side -- see "Fix 1" below.

## Pushing anything upstream: DCO is mandatory

`cruise-control-for-kafka/cruise-control` requires **every commit to be signed off**
under the Developer Certificate of Origin -- CONTRIBUTING.md cites the project
Charter (Section 7.b.ii), and the sign-off name and email must match the repo's
`user.name` / `user.email`:

```
Signed-off-by: Your Name <you@example.com>
```

Commits written by an AI coding assistant are authored by the assistant and carry
**no** sign-off, so such a fork branch is never DCO-clean as-is. Before opening or
updating an upstream PR:

```bash
git fetch https://github.com/cruise-control-for-kafka/cruise-control.git main:refs/remotes/upstream/main
git rebase --signoff refs/remotes/upstream/main        # signs every commit AND syncs
git push --force-with-lease=<branch>:<last-known-sha> <fork-https-url> <local>:<branch>
```

`git rebase --signoff` does both jobs at once: it re-applies each commit onto current
upstream main (so the PR is never "behind") and adds the trailer from the git config.
It also drops any sync-merge commits, which is what upstream wants -- a linear branch.

Practicalities, each of which cost a round trip once:

* **Always `--force-with-lease=<branch>:<sha>`, never a bare `--force`.** Other
  people or agent sessions may push to the same branch while you work: during the PR #29
  work a commit appeared on the branch mid-flight and a bare force push would have eaten
  it. Re-fetch immediately before pushing and pin the lease to the sha you just saw.
* **A "Run AbstractKafkaSampleStoreTest without PowerMock" commit on a PR branch is
  deliberate, not contamination.** It is carried per branch to make upstream CI pass --
  PRs #2440 and #2441 each have their own copy. Do not offer to drop it.
* **The upstream PR body starts from the fork PR's body, but is NOT verbatim.**
  (`gh pr view <n> --repo imans777/cruise-control --json body -q .body`.) Three things
  must change, as in #2457 and #2458: a bare `#26` in an upstream body links to
  *upstream's* ancient PR #26, so every fork reference is mapped to its upstream number
  (fork #26 -> #2457; fork #25 has no PR of ours upstream, its counterpart is
  acgtun's #2367) or removed; the fork's **Integration notes** section is dropped,
  because it describes the fork's own integration branch (experiment-all); and the
  footer carries no links to private sessions. `grep -oE '(^|[^/0-9A-Za-z])#[0-9]+'` over the
  draft is the check -- only upstream numbers may survive.
* **A fork PR stacked on another goes upstream on the PARENT's upstream branch**, not
  on `main`. Upstream PRs can only use upstream branches as base, so it targets `main`
  and carries the parent's signed-off commits until those merge. PR #17 -> #2458: built
  with `git rebase --onto 5b391d52 94fb65a5 --exec 'git commit --amend --no-edit -s'`
  on #2457's head, whose tree was identical to the fork parent's, then every commit's
  tree compared against the tested fork commit (all SAME). The body opens with
  "Depends on #2457 ... please review only the last four commits".

**Upstream CI does NOT run until a maintainer approves it.** A fork PR's workflow
run lands as `completed/action_required` and `gh pr checks <n>` shows only the DCO
check -- which reads exactly like "CI is broken" or "the PR is misconfigured", and
is neither. A first-time contributor's PR sits in that state until approved. The practical
consequence: **the fork's own CI run is the only pre-submission signal you control**,
so wait for it to go green on the exact commit you are about to submit (`gh api
repos/imans777/cruise-control/actions/jobs/<id> -q .conclusion`) rather than relying
on the upstream run. Note a force-push mid-run supersedes it and the old run reports
"no checks reported on the branch", which also is not a failure.

Timing for that wait: the `test` job's `gradle build` step takes **15-20 minutes**.
An agent should poll with an `until` loop in a backgrounded command, not a long
foreground sleep that its tool timeout cuts off.

**`--offline` stopped working for worktrees on current upstream main** (2026-10-23):
a dependency bump wants `io.github.ben-manes.versions:0.66.0`, which may not be in a
local Gradle cache, and the wrapper now asks for Gradle 8.14. Running Gradle 8.5
**online** builds and tests current main fine; it is
only `--offline` that fails, and it fails at plugin resolution with
`Plugin [id: 'io.github.ben-manes.versions', version: '0.66.0'] was not found`,
which looks like a broken checkout rather than a cache miss.

**A clean rebase is not a compiling rebase.** `Use Admin instead of AdminClient
(#2446)` removed the `AdminClient` import from `ExecutorAdminUtils.java`; PR #2's
new method took an `AdminClient` parameter, and `git rebase` applied all of it
without a single conflict and produced a branch that does not compile. Always
build after a rebase onto a moved main, and fold the API fixup into the commit that
introduced the affected code (`git commit --fixup=<sha>` plus
`GIT_SEQUENCE_EDITOR=true git rebase -i --autosquash <base>` -- the env var is what
makes `-i` usable without an editor) so every commit still builds on its own.

## Facts about Cruise Control this rig established

Verified at runtime, not read off the docs.

**The I/O model under replication.** `GoalUtils.replicaDiskIORate = NW_IN + w·NW_OUT`,
and with `P` = per-partition produce rate, `G` = consumer groups, `rf` = replication
factor:

```
leader   NW_IN = P    NW_OUT = G·P + P·(rf-1)    io = P·(1 + w·(G + rf - 1))
follower NW_IN = P    NW_OUT = 0                 io = P
```

A follower's `NW_OUT` is zeroed by `MonitorUtils.toFollowerMetricValues()`, and
`MonitorUtils.fillInReplicationBytesOut` sets `replicationBytesOut = leaderBytesIn × (replicas-1)`.
Two consequences that drive every scenario here: a follower costs the *same write
load* as its leader, so **at `read.weight=0` the goal cannot distinguish a leader
from a follower at all**; and per-partition `NW_OUT` is *derived*, not reported —
`SamplingUtils.buildPartitionMetricSample()` divides topic-level bytes-out by the
number of that topic's leaders on that broker.

**The balance band.** `avg × (1 ± (disk.balance.threshold − 1) × BALANCE_MARGIN)`
with `BALANCE_MARGIN = 0.9`. There is **no I/O-specific threshold config** — the
I/O goal reuses `disk.balance.threshold`, shared with the usage goal and
`ClusterModelStats`. At the default 1.1 the band is ±9%, which is narrower than a
single replica in most realistic layouts, so the goal cannot act at all.

**Goal status semantics** (`GoalOptimizer`, `OptimizerResult.goalResultDescription`):
`FIXED` = changed something **and** succeeded; `NO-ACTION` = changed nothing and
succeeded; `VIOLATED` = did not succeed. The status is **cluster-wide and binary**,
so one marginal disk on one broker flips it — two dry runs of the same config
minutes apart can disagree. Always use `./trials.sh`, never a single run.

**Goal order is config-only.** `rebalance_disk=true` resolves goals from
`intra.broker.goals` "in the order of priority" and **rejects an explicit `goals=`
with HTTP 400** (`ParameterUtils.getGoals`). Changing priority means editing the
overlay and restarting CC. Order decides which goal wins when two cannot both be
satisfied — and therefore which physical layout the cluster ends up in.

**Intra-broker proposals never name a log dir.** `ExecutionProposal.toString()`
maps replicas through `brokerId()` only, and `getJsonStructure()` likewise, so an
intra-broker move prints `{foo-3, oldLeader: 1, [1, 3] -> [1, 3]}` — source and
target identical. The load tables carry `NW_IN`/`NW_OUT` per **broker** but only
`DISK(MB)` per log dir. **So you cannot see the resulting per-disk I/O anywhere in
Cruise Control's output**: you must execute and read the live placement back
(`./bench.sh`, `plan/roles.py`).

**Polling an async EXECUTION by re-POSTing can run it twice.** Cruise Control's async
protocol is "re-send the same request with the `User-Task-ID` header to collect the
result", and for a dry run that is free. For `dryrun=false` it is not: once the first
task completes its id stops being recognised, and the next identical POST is treated as
a **new request**, which starts a **second execution**. Measured on 2026-10-13:

```
02:47:13  task ba6cbe6b  POST /rebalance?rebalance_disk=true&dryrun=false...
          -> Starting 0 inter-broker, 15 intra-broker partition movements
02:54:17  task 6d77a52c  the same URL, re-POSTed by the poll loop
          -> a second rebalance; 0 proposals this time, because the first one
             had already balanced the cluster
```

Nothing was damaged because the second run found nothing to move, but on a cluster still
out of balance it would have moved more data — and the response the loop finally saved
was the **no-op** one, so the plan that actually ran was lost and could not be checked
against the resulting placement. So for an execution: **POST exactly once**, collect the
result with the task id only while the body still says "in progress", then watch
`/state?substates=executor` until `NO_TASK_IN_PROGRESS`, and assert that the number of
`dryrun=false` entries in `/user_tasks` grew by exactly one. `pr3/exec-check.sh`'s
`execute_once` does this; its `poll` is for dry runs only.

**Config requirements that fail as startup `ConfigException`:**
`sanityCheckSamplingPeriod()` builds a `CruiseControlMetricsReporterConfig` from
CC's own properties, so `cruise.control.metrics.reporter.metrics.reporting.interval.ms`
must appear in the CC config and be ≤ `metric.sampling.interval.ms`;
`metadata.max.age.ms` must not exceed the sampling interval; and
`sanityCheckGoalNames()` requires the inter- and intra-broker goal lists to be
**disjoint**. The capacity file must use the `num.cores` CPU form consistently or
`SamplingUtils.skipBuildingPartitionMetricSample()` silently drops every sample.
Its `DISK` keys must be byte-identical to `log.dirs` as `describeLogDirs` reports
them.

**Warm-up.** `AbstractGoal.configure` sets `_numWindows = num.partition.metrics.windows`
and `clusterModelCompletenessRequirements()` demands all of them, so the floor is
`num.partition.metrics.windows × partition.metrics.window.ms` (100 s here). But
`NW_IN`/`NW_OUT` are `valuesForId.avg()` over **all retained windows** while only
`DISK` uses `latest()`, so rates need **5–8 minutes** to converge and any
pre-fill or replication burst stays in the average until it ages out. With
`NoopSampleStore` the whole warm-up repeats after every CC restart.

**Disks come only from the capacity file** (`Broker.java`), and replica→disk
placement from `AdminClient.describeLogDirs` (`MonitorUtils`). A follower is given
**the size its leader reports**, which manufactures phantom space imbalance when
the two genuinely differ.

**A terminal async response is decided by the HTTP status, not the body.** This is
the same lesson as `pr3.sh`'s `fetch`, but there is a second body format that defeats
a text test. The plaintext progress report for `/rebalance` is

```
Rebalance:
(    25 ms) - (100.0%) PENDING: Operation enqueued, waiting to be executed.
(  9960 ms) - (  0.0%) OPTIMIZING IntraBrokerDiskUsageDistributionGoal: ...
```

and contains neither `in progress` nor a JSON `progress` key, so a loop that greps
for those accepts it as the result. `ask.sh` has this hole. Poll while the status is
**202** and stop at **200**. Short optimizations never show it, because Cruise Control
blocks and answers 200 directly; it appears once a goal takes tens of seconds.

**"Finished" includes DEAD and ABORTED, so a failed execution reports 100%.**
`ExecutorState.numFinishedMovements()` is literally
`taskStat[DEAD] + taskStat[COMPLETED] + taskStat[ABORTED]`, and
`finishedIntraBrokerDataMovement` is credited the same way. Measured by killing a
disk and then a broker mid-move (`./pr1/run.sh 9`, `10`): both executions ended with
`6/6 (100.00%) intra-broker partition movements completed. 3342/3342 (100.00%) MB
have been moved.` while one and then two tasks had moved **zero bytes**. The only
place the truth appears is `deadIntraBrokerPartitionMovement` in the *verbose*
executor state, i.e. only while the execution is still running. Any measurement that
trusts the progress line, or the final MB figure, as evidence that data moved is
wrong; read the placement back instead.

**An interrupted log-dir move resumes by itself after a broker restart.** Kafka keeps
the move intent in the future-replica directory on disk, not in Cruise Control. Stop
a broker mid-`alterReplicaLogDirs` and Cruise Control marks the task DEAD and walks
away — but when that broker comes back it **continues the copy and promotes the
replica** (measured: 51 → 562 MB and 36 → 562 MB over ~160 s at a 5 MB/s throttle),
landing the layout the plan originally asked for. Two consequences for the rig: a
"failed" execution can still change the placement minutes later, so verify the
placement *after* the futures drain rather than straight after the executor goes
idle; and this is the same machinery as the 3.7.2 stuck-future bug seen from the
other side -- there the copy never resumes, here it resumes unsupervised.

**`describeReplicaLogDirs` does NOT fail for a replica on an offline log dir — it
succeeds with every field null.** Measured 2026-10-22 against Kafka 3.7.2 with
`pr2/admin/LabReplicaDirs.java` (a 40-line AdminClient reader, compiled against
Cruise Control's own `dependant-libs`), with `b1/d4` chmod-000'd:

```
idle-3-1                 COMPLETED  current=null (lag -1)  future=null (lag -1)
idle-3-2                 COMPLETED  current=/var/lib/kafka/d4 (lag 0)  future=null
```

`KafkaAdminClient` skips a log dir whose error is `KafkaStorageException` and then
completes every requested replica from a map pre-seeded with an empty
`ReplicaLogDirInfo`, so the future never throws. Three consequences for the
executor, all verified by running it:

- `ExecutorAdminUtils.getLogdirInfoForExecutionTask` only drops a task when the
  per-replica future *throws*, so a task whose replica's own disk died is still
  in the map — with a null current log dir.
- `ExecutionUtils.isIntraBrokerReplicaActionDone` is then
  `logdirInfoByTask.get(task).getCurrentReplicaLogDir().equals(...)` on a null,
  i.e. **a NullPointerException inside the executor's progress loop**, which ends
  the whole execution with `Executor got exception during execution` /
  `Execution failed`, leaving any in-flight future replica orphaned. Reproduced on
  both `02ba9cfb` and `b2bea48e` (`./pr2/run.sh 4`); the stack is
  `ExecutionUtils.java:712` ← `waitForIntraBrokerReplicaTasksToFinish`.
- So `maybeMarkTaskAsDead`'s `!containsKey` test (below) does **not** fire for a
  dead log dir, despite its "destination disk is down" message. It fires for an
  unreachable *broker*, where the future really does throw.

Note which disk is which: failing the move's **destination** leaves
`current=<source>` and is handled gracefully; failing the replica's **own** disk is
the null case above. Both were previously filed under "the disk died".

**An `alterReplicaLogDirs` to a replica's CURRENT log dir cancels an ongoing move,
including a PARKED one.** The mechanism PR #2 is built on, confirmed by hand with
`kafka-reassign-partitions.sh` and no Cruise Control in the picture:
`Partition.futureReplicaDirChanged(dir)` is true (the future log is elsewhere) so
the broker removes the future replica, and `maybeCreateFutureReplica` returns false
because the requested dir is the current one, so no new move starts. On this rig the
future directory disappeared within 4 s with no `-delete` directory left behind.
Useful on its own: this is a **cheaper fix for the 3.7.2 stuck-future bug than a
broker restart** — the move used for the check had parked at `isFuture: true,
offsetLag 0`, and cancelling it cleared it.

**A log-dir move in progress is visible on the host with no RPC at all.** Kafka
names it `<topic>-<partition>.<uniqueId>-future` inside the DESTINATION log dir
(and `<...>-delete` for an async deletion), and the lab's log dirs are bind mounts,
so `os.scandir` over `b*/d*` finds every in-flight move instantly —
which is the observable that makes "was this task really mid-copy when I stopped
it?" answerable, given that `ExecutorState` usually never catches an intra-broker
task `IN_PROGRESS`. `pr2/stopexec.py:host_scan` is the implementation. **Two
caveats**: the byte count over-reports by ~20 MB while the first segment is open,
because the offset and time indexes are pre-allocated sparse files
(`log.index.size.max.bytes`, 10 MB each) and are trimmed at the first segment roll —
visible as the size *dropping* between the first two samples (44.9 → 24.9 MB); and
the host view cannot distinguish a promoted replica from one that never moved, so
the before/after placement still has to come from `kafka-log-dirs`.

**`stop_proposal_execution` answers 200 "Proposal execution stopped." even when
nothing is running.** `stopExecution()` is a `compareAndSet`, so repeat calls are
no-ops internally, but the response is identical whether an execution was stopped,
was already stopping, or never existed. Do not read a 200 here as evidence that
something was running.

**`maybeMarkTaskAsDead` has exactly one condition for an intra-broker task**, and it
is `!logdirInfoByTask.containsKey(task)` — i.e. `describeReplicaLogDirs` no longer
returning info for that replica. A dead *disk* and an unreachable *broker* both
satisfy it, which is why a stopped broker produces the message "Killing execution
for task ... because the destination disk is down". There is **no timeout** on the
intra-broker path (only `LEADER_ACTION` has `_leaderMovementTimeoutMs`), so a
replica that stays reachable and simply never arrives is waited on indefinitely.
`./pr1/execute.py --fail disk:<broker>:<dN> | broker:<id>` injects either failure at
the moment a task is genuinely `IN_PROGRESS`, which is the only way to land it
mid-copy rather than racing the progress tick.

**`ExecutorState` is a per-tick snapshot, so an intra-broker move is usually never
seen IN_PROGRESS.** `/state?substates=executor&verbose=true` returns
`pendingIntraBrokerPartitionMovement` / `inProgressIntraBrokerPartitionMovement` /
`completedIntraBrokerPartitionMovement`, each task carrying its own `brokerId`
(`ExecutionTask.getJsonStructure` adds `BROKER_ID` for `INTRA_BROKER_REPLICA_ACTION`
only) — which looks like exactly the way to watch an execution. But the Executor
refreshes that state once per `execution.progress.check.interval.ms`, and a move of
a 550 MB replica here finishes well inside one 10 s tick: the task is `PENDING` in
the snapshot taken at tick N and `COMPLETED` in the one at tick N+1, and **no
snapshot ever catches it in flight**. Sampling faster does not help; the data is
not there to sample. Two consequences:

- The reliable observable is the **per-broker pending/completed split**, which moves
  in discrete steps at the ticks, plus the executor's own progress lines in the log
  (`2/6 (33.33%) intra-broker partition movements completed`), which survive the
  final snapshot being cleared when the execution ends.
- `IN_PROGRESS` *does* appear once a move outlives a tick. On PR #1's runs the
  parallel execution showed it (six concurrent moves contending for one APFS volume,
  so each took longer than 10 s) while the serialized one never did — the presence
  of in-flight tasks is a statement about move duration, not about correctness.
  `pr1/execute.py` reports both and says which it used.

**`execution_progress_check_interval_ms` has a floor, and crossing it is a 500.**
`min.execution.progress.check.interval.ms` defaults to 5000, and asking for 2000
answers **HTTP 500 with a stack trace** (`IllegalArgumentException: Attempt to set
execution progress check interval [2000ms] to smaller than the minimum ...`), not a
400 — so a parameter-validation failure is indistinguishable from a server fault if
you only read the status. The request still registers as a `dryrun=false` user task
even though nothing executes, which matters for the "exactly one execution" check.

**`OptimizationResult` reports a per-goal duration, and it is the right number to
measure.** `[  6002 ms] Stats for IntraBrokerDiskUsageDistributionGoal(VIOLATED)` in
the `verbose=true` body comes from a timer `GoalOptimizer` wraps around
`goal.optimize()` alone (`optimizationDurationByGoal`, also the JSON
`optimizationTimeMs`). Prefer it to request wall time, which measures poll
granularity on an async endpoint, and to process CPU, which includes the background
inter-broker precompute thread.

**Declared capacity is a free scenario lever, in two directions.** Disks come only
from the capacity file (`Broker.java`), and the goals' bands are on utilization
*percentage* while `isChangeViolatingLimit` compares absolute MB against
`capacity * threshold - utilization`. So a disk's declared capacity sets its headroom
independently of the bytes on it:

- *reshaping headroom.* `pr10/swapcapacity.py` solves for a per-disk split that puts
  one disk's headroom inside a ~46 MB window — wide enough for a `big`↔`hot` swap,
  too narrow for a `big` move — which is the only way the usage goal reaches a
  successful swap on this profile. Each broker's total stays 40000 MB. This replaced
  ~4.5 GB of `alterReplicaLogDirs` and a run-in with the 3.7.2 stuck-future bug.
- *adding disks.* Log dirs listed in the capacity file that **do not exist on the
  brokers** are modelled as alive, empty disks. Give them a capacity small enough
  that nothing can be moved onto them and they are pure count: 20 per broker took the
  busy loop from 12 disks to 72 and from 6 s to 36 s, which is how the 500 ms/disk
  slope was measured on one cluster. Dry runs only — a plan could otherwise name a
  log dir Kafka does not have.

**Any outcome that turns on less than ~20 MB needs the producers stopped.**
`_balanceUpperThresholdByBroker` is computed **once** in `initGoalState` from the
broker's initial average disk utilization, so the band moves with the `hot` replicas,
which drift ~15 MB over a session as retention deletes whole segments. At
`disk.balance.threshold=1.1` the decision "does this 562 MB replica fit on that disk"
had **1.5 MB** of margin — and an A/B across that boundary reported a PR as a
regression that it was not (`pr10/README.md`). `./stop-load.sh` freezes sizes within
~2 minutes and they then hold exactly; `./load.sh` puts the load back. Also compare
each build against **its own** before-table: printing one build's "before" beside
both builds' "after" renders drift as a difference.

**Never truncate a log file log4j has open.** `: > logs/kafkacruisecontrol.log` to get
a clean slice leaves a sparse file — the appender keeps writing at its own offset —
and the lines written before the truncation vanish. Record a byte offset and stream
from it (`pr10/measure.py`). Relatedly, a `RegexFilter` on a newly declared
`RollingFile` appender silently received nothing here; routing a turned-up logger to
an existing appender works.

**`vertx.enabled=true` cannot start** from this layout —
`RouterBuilderException: Cannot load the spec in path jar:...!/yaml/base.yaml`.
Use `vertx.enabled=false` (Jetty); no Swagger UI.

**The executor's slow-task alert goes nowhere by default.** `executor.notifier.class`
defaults to `ExecutorNoopNotifier`, whose `sendAlert()` body is empty, and
`Executor.sendSlowExecutionAlert()` builds the message and hands it to the notifier
**without logging it**. So on a stock build no slow/stuck task alert can be observed
at all -- not in the log, not over HTTP, not as a metric. To see one, put an
`ExecutorNotifier` that logs on the classpath: `kafka-cruise-control-start.sh`
appends to `$CLASSPATH` when it is already set, so a compiled class directory passed
through the environment is enough and no worktree is touched
(`pr29/notifier/lab/LabAlertLogNotifier.java`, wired up by `pr29/cc.sh`).

**The executor metrics are JMX-only.** `KafkaCruiseControlApp` exports the dropwizard
registry through `JmxReporter` in domain `kafka.cruisecontrol` and there is no HTTP
route to it. `kafka-cruise-control-start.sh` turns `JMX_PORT=<n>` into the
`jmxremote` flags, and `pr29/jmx/LabJmx.java` is a 40-line reader
(`java LabJmx 9099 Executor`). The mbean names are
`kafka.cruisecontrol:name=Executor.<metric>`.

**`/state?substates=executor` returns `{state}` and nothing else once the executor is
idle.** Every per-phase field -- totals, finished data, the task lists -- is inside
`if (state == ...)` branches, so the moment an execution ends there is no way to read
back what it moved. Any measurement of an execution must be taken *during* it; the
csv in `pr29/watch.py` exists for that.

**Unknown config keys are accepted silently.** Cruise Control never calls
`AbstractConfig.logUnused()`, so a property that no `ConfigDef` defines produces no
warning anywhere. Convenient for an A/B (one overlay can serve a build that has a new
key and one that does not), dangerous in a rollback -- a config carrying a key the
running build does not know does nothing and says nothing.

**The slow-task alerting threshold is per task and estimate-derived.**
`ExecutionTaskPlanner` sets each task's alert time to
`max(dataToMoveInMB / <inter|intra>.broker.replica.movement.rate.alerting.threshold * 1000,
task.execution.alerting.threshold.ms)`. **And the intra-broker branch is missing the `* 1000` the inter-broker branch has**,
so its result is milliseconds-as-seconds: a 557 MB replica yields 2785 ms, the
`max()` collapses to the 90 s default, and **every** intra-broker move longer than
90 s is alerted as slow. Measured on this rig three ways: the base build alerted on
six healthy 5 MB/s moves at 90 s, PR #29 with progress tracking on did not alert at
all over 255 s, and the same build with tracking off alerted again at 91 s
(`pr29/README.md`). Had the conversion been right the figure would be 2785 s, so a
correct fix changes the intra-broker alert from "always" to "after 46 minutes" --
which is the estimate-based behaviour PR #29 replaces with an observed rate.

## `intra.broker.disk.io.read.weight` — measured, not guessed

The weight is the whole ballgame for the I/O goal, and the default is not a safe
choice. Measured on the `stacked` profile at `disk.balance.threshold=1.4`, five
dry-run trials per setting on an identical cluster, plus a real execution:

| w | leader:follower | predicted slack | `IORate FIXED` | plan stability | executed: leaders stacked / disks out of I/O band |
|---|---|---|---|---|---|
| 0.0 | **1:1** | — (blind) | **5/5** | 18 moves, 4103–4151 MB | **2 disks with 2 leaders / 7 of 12** |
| 0.5 | 3:1 | **1.00** | **5/5** | 15 moves, 3920–3926 MB (±6) | **0 / 1 of 12** |
| 1.0 (default) | 5:1 | 0.07 | **2/5** | 15 **or** 18 moves, 3929–4601 MB | — |

Both rows marked "executed" are real `dryrun=false` runs from the same restored
start layout, measured with `plan/roles.py`. At w=0.5 every broker ended with
exactly one `hot` leader per disk and all three followers consolidated on the
fourth, and the per-disk I/O came out uniform to the kilobyte (2899/2899/2899,
2805/2804/2804, 2461/2461/2460, followers disk ~1600–1716). At w=0.0 the goal
reported the same `FIXED` while stacking two leaders at 5789 KB/s against a 3510
ceiling. Space was left badly violated at w=0.5 (12 of 12 disks) because this
profile is built so the two goals cannot both win — that is the designed trade,
not a regression.

Three things follow.

**`w = 0` is silently useless, not conservative.** A follower writes every byte its
leader writes, so write load is symmetric and at `w = 0` a leader and its follower
are modelled identically. The goal then balances replica counts, reports `FIXED`,
and leaves two leaders sharing a disk at 5789 KB/s against a 3510 ceiling while
other disks idle at 560. The config validator only rejects negative values, so
nothing warns you. **The goal's entire value lives in the `NW_OUT` term.**

**The default `w = 1.0` sits on the feasibility edge here.** `slack` below is the
distance from the nearest band edge as a fraction of the band half-width, for the
best layout available:

```
leader io = P * (1 + w*(G + rf - 1));  follower io = P
w=0.00  slack 0.07   BLIND (cannot see leaders)
w=0.30  slack 0.31
w=0.50  slack 1.00   <- target layout sits dead-centre in the band
w=1.00  slack 0.07   <- default: 7% of the best
w>=1.10 slack <0     no balanced layout exists at all
```

At slack 0.07 the outcome is a coin flip on a few MB of size drift, which is
exactly what the 2/5 measured. Too *large* a weight is equally bad: past w≈1.05
the followers-only disk falls below the band and the goal can never succeed.

**Plan stability is a free diagnostic.** A goal running comfortably inside its band
produces an identical plan every run (15 moves, ±6 MB at w=0.5). One at the edge
goes bimodal (15 moves when it certifies, 18 when it cannot). The `FIXED`/
`VIOLATED` status cannot tell you *how close to the edge* you are; the move-count
spread across `./trials.sh` runs can.

**Choosing a weight for a real cluster.** `w` should be the disk-I/O cost of a byte
served to a consumer relative to a byte written, i.e. `actual disk read bytes /
NW_OUT bytes`. Tailing consumers are served from page cache and cost almost no
disk reads (w → 0); backfill and cold reads hit the disk (w → 1). This lab cannot
measure that for you — all four "disks" are bind mounts on one APFS volume — so
derive it from real device counters. Note the tension this creates: the physically
accurate weight for a cache-friendly workload is near zero, which is precisely
where the goal stops working.

Re-derive any of this for a new profile with
`PROFILE=<name> python3 plan/placement.py feasibility`, and sweep with the
`cc/overlay-*-w*.properties` pattern.

## Kafka 3.7.2 caveats — not this setup, and not the image

JBOD on KRaft shipped as **early access** in 3.7 and was explicitly *not
recommended for production*; it became production-ready in **3.8**. Two of its
documented rough edges dominate this rig, and both are control-plane logic in
Scala/Java — nothing platform- or arm64-specific, and the official
`apache/kafka:3.7.2` image is fine.

- **Stuck future replicas.** An `alterReplicaLogDirs` move parks as
  `isFuture: true` forever while the executor reports the task complete. Because
  the executor moves only 2 replicas per broker at a time, the two stuck ones
  block everything behind them and a broker silently stays at its old layout. A
  **broker restart completes them.** `bench.sh` checks `isFuture` after every
  execution and restarts, because an undetected stall invalidates the whole run.
- **Retention stall after a move.** The promoted log stops being trimmed —
  `hot` replicas at a 100 MB cap were measured at **810 MB** — until the broker
  restarts. `LogManager.cleanupLogs()` takes its deletable set from
  `cleaner.pauseCleaningForNonCompactedPartitions()` when the cleaner is enabled
  and from `currentLogs` when it is not, which is why
  `log.cleaner.enable=false` (set in `config/bN/server.properties`) is the
  workaround here — every lab topic is `cleanup.policy=delete`, so the cleaner is
  not needed. `clear_retention_stall` in `lib.sh` restarts and then *verifies*
  every replica is within 1.6× its cap before any measurement.

- **A stale `PARTITION_SIZE` metric, reported as perfect health.** Observed
  2026-10-15 after a reset cycle (restart → re-pin → restart): `big-1` sat at
  562 MB on all three brokers per `kafka-log-dirs`, and at **0.0 MB** in
  `/partition_load`, for over three minutes — about eight metric windows, so not
  warm-up. Throughout, `numMonitoredWindows=5`, `numValidPartitions=23/23`,
  `monitoringCoveragePct=100.0`, `numFlawedPartitions=0`: every readiness check
  this rig has said the model was ready. The damage is not a missing number but a
  **plausible wrong plan** — a disk rebalance scoped to that broker proposed
  2 moves / 131 MB instead of 2 moves / 1114 MB, because the 562 MB replica the
  goal should have moved was invisible to it. Restarting that one broker fixed it
  in the next window (0.0 → 562.5 MB). Note the replica was zeroed on *all three*
  brokers from one broker's bad metric, because a follower is given the size its
  leader reports.

  This is the worst of the three, because the other two announce themselves
  (`isFuture`, oversized replicas) and this one does not. **`./modelcheck.sh`
  exists for it**: it diffs the model's per-log-dir `DiskMB` against
  `kafka-log-dirs` and lists any partition at DISK 0, and `-q` makes it a
  precondition for a run. Run it before trusting any plan — "the model is ready"
  is not "the model is right". Only one capture in PR #1's run was taken under it,
  and the audit that found that is in `pr1/README.md`.

Also: `retention.bytes` is enforced by deleting whole **segments**, so a replica
settles up to one segment above its cap. `topics.sh` sets `segment.bytes` to 1/8
of the retention target (floor 8 MB) — a per-topic `segment.bytes` is a
`DYNAMIC_TOPIC_CONFIG` and **overrides** `log.segment.bytes` in
`server.properties`, which is easy to get wrong.

## Docker Desktop on macOS: driving it without the dashboard

Only for Docker Desktop on macOS; any other Docker engine (Linux, Colima, ...) needs
none of this, and the rest of the lab does not depend on it. `./engine.sh` was written
for an install whose dashboard would not open (an old bundle on a much newer macOS:
the window binary exits at once, while `docker`, `docker compose` and the API keep
working). Without the window there is no Stop/Quit button, and an idle VM still
reserves everything in Settings > Resources — which is what makes the machine crawl
while the lab sits unused. `./engine.sh` drives the control socket the window would
have used, `~/Library/Containers/com.docker.docker/Data/backend.sock`, so it is also
the scriptable way to stop, start or resize the VM on a healthy install:

| | |
|---|---|
| `POST /engine/stop` | stop the Linux VM, keep the ~60 MB backend |
| `POST /engine/start` | start it again |
| `POST /app/quit` | quit Docker Desktop altogether |

A `GET` on one of them answers `405 Method Not Allowed`, not `404`, which is how to
check for a route without firing it. `./engine.sh start` falls back to `open -a Docker`
when the backend itself is gone (with `autoStart` false in `settings.json`, a login
does not bring it back).

**The VM's allowance is readable and writable over that same socket, which is the
only way to change it with no UI.** `GET /settings` answers the live settings JSON
(`cpus`, `memoryMiB`, `swapMiB`, `diskSizeMiB`, `useResourceSaver`) and a POST of a
modified copy applies it and bounces the VM. `~/Library/Group Containers/group.com.docker/settings.json`
may not be a usable route: from a normal shell the directory can be unreadable
(`open()` is "Operation not permitted"), so the socket is it.

This matters because Docker Desktop's default can hand the VM every CPU and half the
memory — enough to make the machine unresponsive whenever the lab spikes (broker
restarts, pre-fill, log-dir moves). `./limits.sh` is the lever, as a numbered menu:

| | |
|---|---|
| `./limits.sh` | what macOS has, what the VM may take, each container's cap vs live use |
| `./limits.sh 1` | cap the containers: brokers 1.0 cpu / 1500m, load generators 0.3 cpu / 350m |
| `./limits.sh 2` | cap the VM (see `limits.sh` for the values) — stops the cluster, applies, brings it back |
| `./limits.sh 3` | `./stop-load.sh` — instant and free |
| `./limits.sh 4` | undo 1 |

Measured after capping (2026-10-15): the producer still ran at its designed
4.40 MB/s, brokers sat at 8–14% of their one-core cap, and **container memory fell
from ~5.5 GB to ~1.75 GB** — most of that because a JVM sizes its default heap from
what the container can see, so capping a load generator at 350m shrank its heap
without touching any Kafka option. The container caps therefore cost nothing; it is
the VM's `cpus` that gives cores back to macOS. Two mechanics worth knowing: compose
`cpus`/`mem_limit` only take effect on a **recreate** (`up -d`), not a `restart`;
and `./limits.sh 1` edits `docker-compose.yml` and `load.sh` in place, so option 4
exists to take it back out.

Cost tiers, cheapest first — the containers are only as expensive as the VM they run
in, so the VM is the one that matters:

| | |
|---|---|
| `./stop-load.sh` | drop the producers/consumers, keep the cluster warm |
| `./stop.sh` | + Cruise Control and the brokers; data kept in `b1/b2/b3` |
| `./stop.sh --engine` | + stop the VM (this is the one that frees the VM's memory) |
| `./stop.sh --quit` | + quit Docker Desktop (also releases deleted-file space) |

`./engine.sh stop` refuses while `cclab-` containers are up: stopping the VM under a
live broker is a power cut on bind-mounted log segments. Restarting is
`./engine.sh start && docker compose up -d && ./load.sh && ./start-cc.sh` — no
`./setup.sh`, the formatted log dirs survive.

## Throttling log-dir moves, so an execution can be watched

An unthrottled log-dir move on this cluster runs at over 100 MB/s — a whole
six-move disk rebalance finishes in 20–30 s, which is too fast to watch by hand and
too fast for `ExecutorState` to ever show a task `IN_PROGRESS` (above).
`./throttle.sh` fixes that, as a numbered menu: `1` = 2 MB/s, `2` = 5 MB/s,
`3` = 20 MB/s, `4` = off, `5` = measure it, no argument = status with the implied
timings per broker.

**Cruise Control cannot do this, and not for the reason the PR #1 description
gives.** `replication_throttle` sets `leader.replication.throttled.rate` /
`follower.replication.throttled.rate` and the matching `...throttled.replicas`
topic configs, which Kafka enforces in the leader/follower replication quota
managers behind `ReplicaFetcherThread` — inter-broker traffic. A log-dir move is
done by `ReplicaAlterLogDirsThread`, which answers to a different quota manager
with its own config, `replica.alter.log.dirs.io.max.bytes.per.second`. And in
`Executor.java` the `ReplicationThrottleHelper` is constructed and used only inside
`interBrokerMoveReplicas()`; `intraBrokerMoveReplicas()` never touches it. So a
Cruise Control disk rebalance is unthrottled **at any Kafka version** unless an
operator sets that quota out of band.

**The quota is accepted *and enforced* on Kafka 3.7.2** — measured 2026-10-16, which
matters because PR #1's motivation says versions below 3.9 "cannot throttle
disk-to-disk moves":

```
configured  replica.alter.log.dirs.io.max.bytes.per.second=5242880   (5.0 MB/s, all 3 brokers)
moved       big-1, 562.5 MB, broker 1, /var/lib/kafka/d3 -> /var/lib/kafka/d1
result      129.6 s  ->  4.3 MB/s overall, 4.5 MB/s across the sampled window
curve       linear: 156 MB at t=37s, 295 MB at t=68s, 443 MB at t=101s, 552 MB at t=126s
unthrottled the same broker moved 1114 MB inside one 10 s progress tick (>111 MB/s)
```

`plan/logdir_move.py` is the measurement — it moves one real replica between two log
dirs, samples the future replica's size every two seconds, and prints the achieved
rate next to the configured one, because "`kafka-configs.sh --alter` returned
success" and "the quota is honoured" are different claims and only the second one
is useful. `./throttle.sh 5` drives it and always ends back on the designed layout.

Three things to know before leaving a throttle on:

- It is a **dynamic broker config**, stored in cluster metadata, so it survives
  broker restarts and `./stop.sh`. It stays until `./throttle.sh 4` removes it.
- It throttles **only** log-dir moves. Producers, consumers and inter-broker
  replication are untouched, so the lab's load keeps running at its designed rate.
- It also slows **the lab's own reset**, because `./topics.sh --no-prefill` re-pins
  replicas with exactly these moves: after a full rebalance that is ~3.3 GB, so
  about 11 minutes at 5 MB/s instead of under one. `./pr1/run.sh reset` prints a
  warning when a throttle is in force rather than letting it look like a hang.

The side effect worth having: with the moves slowed below the progress-tick
interval, `inProgressIntraBrokerPartitionMovement` is finally populated for a
serialized execution, so `pr1/execute.py`'s timeline shows the broker-by-broker
staircase *in flight* (`>`) instead of only at its completion steps (`#`).

## Failing a disk on purpose

`./faildisk.sh <broker> <disk>` takes one log dir away from its broker the way a dying
disk does, `./faildisk.sh status` shows what is failed in both Kafka's and Cruise
Control's view, and `./faildisk.sh restore` gives it back.

The mechanism is `chmod 000` on the host directory. The log dirs are bind mounts and
Docker Desktop performs container file access as the host user, so the host's permission
bits are what the broker actually gets — container root does not get around them. Kafka
then fails its next write there (it checkpoints every log dir every
`log.flush.offset.checkpoint.interval.ms`, 60 s by default, and sooner if a partition on
that disk takes a produce), routes the IOException through `LogDirFailureChannel`, marks
the dir offline and tells the controller. Measured on this rig: **noticed in about three
seconds**, because the lab's producers keep writing.

What the two sides then report, with `3 d4` failed:

```
kafka-log-dirs --describe   broker 3 /var/lib/kafka/d4  KafkaStorageException  (0 replicas)
GET /kafka_cluster_state    offline log dirs: {'3': ['/var/lib/kafka/d4']}
                            offline replicas: {'3': 3}        <- after metadata.max.age.ms
GET /load?populate_disk_info=true
                            broker 3 state=BAD_DISKS
                            /var/lib/kafka/d4: every metric 'DEAD', NumReplicas 0
```

Two things to know before using it:

- **A failed log dir stays offline for the life of the broker.** Kafka only scans its
  log dirs at startup, so `restore` chmods the directory back *and* restarts that
  broker. Nothing is deleted at any point — this is a permission change, and the
  segments are still there afterwards.
- **Restore the permissions before starting a stopped broker.** A `chmod 000` log dir
  is a bind mount Docker cannot set up, so if that broker is down, `docker start`
  fails with `error while creating mount source path '...': mkdir ...: file exists`
  — which reads like a corrupted container, not a permission bit. `chmod 755` the
  dir first (`./faildisk.sh restore` does it in that order; starting the container
  by hand does not).
- **The offline-replica count lags.** `kafka-log-dirs` reports the storage error
  immediately, but Cruise Control's `offline replicas` only fills in after its metadata
  refresh (`metadata.max.age.ms`, 10 s in the lab overlay). An empty
  `OfflineReplicaCountByBrokerId` right after failing a disk means "not yet", not "no
  offline replicas".

**What a failed disk does to the intra-broker goals.** Cruise Control renders the log
dir in the load table as

```
/var/lib/kafka/d4,       DEAD/ DEAD,     0/0
```

and that is not only cosmetic — it changes the arithmetic every disk-level scenario is
built on, in two ways that are easy to miss:

- `rebalanceForBroker` starts with `if (!disk.isAlive()) continue;`, so the dead disk is
  never balanced and never costs the swap phase anything. On PR #10's busy loop that is
  directly measurable: failing one of broker 1's four disks took the base build from
  **12 spin lines / 6000 ms** to **11 / 5500 ms** — exactly one disk's 500 ms — with an
  identical plan on both builds. It is a third point on the 500 ms/disk slope, and a
  cheap way to vary the disk count without touching `log.dirs`.
- `GoalUtils.averageDiskUtilizationPercentage` sums **only alive** disks, so the broker's
  whole band is recomputed over the survivors. Failing one of broker 1's four disks moved
  its average disk utilization from 5.28% to 6.97% — the band moved by a third. Any
  scenario solved against the old band (`pr10/swapcapacity.py`, and the ±1.5 MB
  feasibility edges in general) is invalid on that broker until it is re-solved.

The capacity file is **not** the place to express this: the dead disk must stay listed
there. Its entry is what `Broker.java` builds the `Disk` object from, and the aliveness
comes from Kafka's offline-log-dir report, not from the file. Three scripts in `pr10/`
therefore filter on the `error` field that `kafka-log-dirs --describe` puts on a failed
dir — `swapcapacity.py` (excludes it from both the utilization and the capacity budget),
`disks.py` (bands over the disks that actually appear in the table) and `sizes.py` (so
failing or restoring a disk is not mistaken for the cluster still settling).

A paused broker (`docker pause cclab-kafka1`) is the neighbouring scenario: Cruise
Control reports the broker as `DEAD` with `OfflineLogDirsByBrokerId: {'1': ['broker_dead']}`
and every replica on it offline, which is a different code path from a bad disk on a
live broker (`State.BAD_DISKS`). Both are worth testing against a disk-level change, and
the plaintext-rendering bug in `pr3/review-round2.md` only shows up in the paused-broker
one.

## Disk discipline

Two things will eat the disk, neither of them the dataset:

- **Cruise Control's logs.** The shipped `config/log4j2.properties` writes to a
  **relative** `./logs` (so into the repo worktree, not here), has **no size cap
  or rollover limit**, and double-logs every line via additivity. Left running
  against a dead cluster, `AdminMetadataManager` logs `Rebootstrapping with
  Cluster(...)` at INFO per retry with no backoff — **30 GB in ten hours**, one
  file of 26 GB. `cc/log4j2-lab.properties` caps every appender (~130 MB total),
  silences that logger, and `start-cc.sh` points CC at it.
- **Docker Desktop holding deleted files.** The VM
  (`com.apple.Virtualization.VirtualMachine`) keeps virtiofs handles on the
  bind-mounted segment files, so deleting them on the host — `./stop.sh --wipe`,
  or Kafka's own retention — does **not** return the space. 3190 deleted files
  were holding **32 GB** while `du` showed the directories empty. **Quitting
  Docker Desktop releases it all** — `./stop.sh --wipe --quit`, since there is no
  UI to quit from (next section). `./disk.sh` reports this explicitly.

`./setup.sh` refuses to start below the profile's own footprint
(`placement.py footprint`); `./start-cc.sh` refuses below 8 GB free.
`.metadata_never_index` keeps Spotlight out, and `.vscode/settings.json` excludes
`b*/` from the file watcher and search.

## Counting a build's AdminClient RPCs

Needed by any PR that claims to make fewer calls to Kafka (PR #25 batches the
throttle config RPCs). Cruise Control reports no such number, but the AdminClient
logs one per call, so the ledger is a logging config plus a parser:

```
logger.adminClient.name=org.apache.kafka.clients.admin.KafkaAdminClient
logger.adminClient.level=trace
logger.adminClient.additivity=false
logger.adminClient.appenderRef.admin.ref=adminClientFile    # its OWN appender
```

`pr25/log4j2-rpc.properties` is that file and `pr25/rpcs.py` the parser
(`count <offset>`, `timeline <offset>`, `--ledger <saved slice>`). Four things
about it are not obvious and each cost a wrong number once:

* **The appender must be its own, with no `BurstFilter`.** Every appender in
  `cc/log4j2-lab.properties` carries `filter.burst.level=WARN`, and a BurstFilter
  at a level rate-limits that level *and everything below it* — so WARN, INFO,
  DEBUG and TRACE alike get capped at 20 events/s and the ledger silently
  under-reports. `additivity=false` for the same reason in reverse: without it
  every TRACE line is also written to the shared log.
* **Three line kinds, and they count different things** (read off
  kafka-clients-4.3.1 with `javap`, since none is documented):
  `Queueing Call(callName=X, ...)` is a queued call, `Sending <Request> to <node>`
  is a wire send (and appears again on a retry), and
  `Call(callName=X, ...) got response <X>Data(...)` carries every
  `resourceName='...'` in the batch, which is the batch size as Kafka saw it.
* **A "batched" call is not one request.** `KafkaAdminClient.nodeFor()` routes a
  BROKER (or BROKER_LOGGER) config resource to that broker, so one
  `describeConfigs` over three brokers queues **three** calls and sends three
  requests, while one over 48 TOPICS queues one and sends one (topic resources go
  to a `LeastLoadedNode`). Any claim about batching config RPCs is therefore two
  different claims, one per entity type.
* **Several AdminClients are in the log.** The `[AdminClient clientId=adminclient-N]`
  prefix tells them apart — the executor's is the one on the throttle path — and
  `rpcs.py` splits by it when more than one appears for the same call.

Request builders that do not override `toString` print as
`org.apache.kafka.common.requests.DescribeConfigsRequest$Builder@6d1`, so the
resources in a `describeConfigs` send cannot be read from the send line; the ones
that do (`IncrementalAlterConfigsRequestData(...)`) print their whole payload,
dotted config names and all. Cut the name at the first `(` or `$` *before*
splitting on dots or the parser returns a fragment of the payload.

## Kafka 3.7.2: a config write is not visible to the next read

Measured 2026-10-20 with `pr25/configlag.py` and visible in every PR #25 run.
`incrementalAlterConfigs` returns success, and the `describeConfigs` that follows
it **still reports the old value**. Anything in Cruise Control that writes a
config and then verifies it by reading it back therefore fails its first check and
waits: `CruiseControlMetricsUtils.retry(fn, maxAttempts)` uses
`DEFAULT_RETRY_BACKOFF_SCALE_MS = 5s` and base 2, so the first sleep is **10 s**,
then 20, 40, 80 ... with `maxSleepMs = -1`, i.e. uncapped.

A **10.0 s gap** in `./pr25/rpcs.py timeline` is exactly one such sleep. That is
the unit every throttle measurement here is denominated in.

Worse for a delete: right after a successful DELETE of
`leader.replication.throttled.rate`, `describeConfigs` returns the key again as

```
ConfigEntry(name=leader.replication.throttled.rate, value=16777216,
            source=DEFAULT_CONFIG, isReadOnly=true, synonyms=[])
```

— the value that was just deleted, dressed as a default, on a cluster with **no**
`--entity-default` throttle set anywhere. `ReplicationThrottleHelper.configsEqual`
on `main` forgives an inherited value only when the source is
`STATIC_BROKER_CONFIG`, so it rejects that and retries until the entry really
disappears. It does disappear, so `main` converges — it just pays 10 s per
entity to do it.

## A topic with no traffic is invisible to the analyzer

`numValidPartitions` sat at **23 of 71** for four minutes after 48 new topics were
created, and the goal saw none of their replicas. A partition is sampled from the
broker's per-topic metrics, and Kafka never creates those metrics for a topic that
has never seen a byte — so there is nothing to report, the partition never becomes
valid, and `min.valid.partition.ratio` is never met. **One record per topic fixes
it**: the metric is created and Kafka's Meters keep reporting it (decaying to
zero) in every later window. `./pr25/topics.py seed` does that, and
`plan/model_ready.py` is what catches the state.

The lab's own `idle` topic is what makes this confusing: it is zero-byte too and
*is* valid, because it has existed since `./setup.sh` and was sampled while the
cluster was being built.

## `kafka-configs --delete-config` is all-or-nothing

`--delete-config a,b` **rejects the whole request** if any named key is not
currently set on that entity:

```
$ kafka-configs.sh --alter --entity-type brokers --entity-name 1 \
      --delete-config leader.replication.throttled.rate,follower.replication.throttled.rate
Invalid config(s): leader.replication.throttled.rate
```

On a broker carrying only the follower rate, that deleted **neither** key. Cost an
hour on 2026-10-21 because the cleanup helper named both keys unconditionally and
sent the error to `/dev/null`, so "clean" reported success while the throttle was
still there. Read the entity first and delete exactly the keys it has
(`pr25/throttles.py clean` now does), and never discard this command's stderr.

Note Cruise Control itself is not exposed to this: it uses
`incrementalAlterConfigs` with an explicit `DELETE` op per entry, which tolerates
deleting a key that is not set. This is a `kafka-configs.sh` behaviour only.

## `kafka-reassign-partitions --verify` deletes throttle configs

Found 2026-10-20 the hard way: a throttle config planted by hand on `idle` was gone
before Cruise Control ever read it, and the merge it was supposed to test could not
be measured.

`pr29/displace.py` finishes with `kafka-reassign-partitions.sh --verify`, and that
command does not only report progress — on a completed reassignment it **removes
the replication throttle configs** for the topics it verified and the
`*.replication.throttled.rate` on the brokers. That is documented Kafka CLI
behaviour ("Throttle was removed"), and it is why this lab keeps coming back with a
clean throttle state after a displacement.

So in any scenario that plants a throttle config by hand, plant it **after** the
displacement, not before. And do not read "no throttles on the cluster" after a
displacement as evidence that Cruise Control removed them.

## Getting an inter-broker plan out of `stacked`

`stacked` is replica-count symmetric by design, so `ReplicaDistributionGoal` has
nothing to do on it and `pr29/displace.py` exists to break that. Two numbers decide
whether a displacement is enough: 52 replicas over 3 brokers is a mean of **17.3**,
and the goal's band is `mean x replica.count.balance.threshold` — at the shipped
1.10 that is **[15.8, 19.1]**. A displacement that lands a broker on exactly 19 is
INSIDE the band and answers NO-ACTION, which is what happened once the PR #25 runs
had already moved some of the candidates (`displace.py hot:3 idle:2` could only
find four, reaching 19).

Two levers, and prefer the second for a scenario that only needs *some*
inter-broker plan:

* displace more replicas (`displace.py hot:5 idle:2`), or
* set `replica.count.balance.threshold=1.02` in the overlay, which narrows the band
  to [17.0, 17.7] so any unequal counts produce a plan. What is under test in an
  executor PR is not which plan the analyzer picks.

Also: probe for a plan only **after** `wait_model_ready`. A dry run against a
just-restarted Cruise Control answers 200 with zero moves, which reads exactly
like "the cluster is balanced" and triggers a displacement that was not needed.

**And exclude `idle`, not just `big`, whenever the plan needs to move DATA.**
`ReplicaDistributionGoal` balances the replica COUNT, and a zero-byte `idle`
replica fixes the count exactly as well as a 60 MB `hot` one — so it picks the
cheap ones. Measured on a 22/15/15 cluster in the same minute:

```
excluded_topics=big           5 inter-broker moves,   0 MB   (all of them `idle`)
excluded_topics=big|idle      5 inter-broker moves, 266 MB   (all of them `hot`)
```

With only `big` excluded the execution finishes inside one progress tick having
moved nothing, which looks like a working rebalance and measures nothing. `big` is
RF=3 on every broker so it cannot move anyway; `idle` is the one that has to be
named. `./pr25/run.sh prep` does this.

## PR #15 and PR #30 — the other two throttle PRs, and which covers what

Three PRs touch `ReplicationThrottleHelper`, they overlap, and only one of them
covers a crash. Worktrees and sides:

```bash
./pr25/cc.sh pr        builds/cc-pr25       7d5c6f48   PR #25, batches the config RPCs
./pr25/cc.sh base      builds/cc-base       24a555b6   its base
./pr25/cc.sh pr30      builds/cc-pr30       ba74af5b   PR #30, sweeps leftovers on every exit path
./pr25/cc.sh pr30base  builds/cc-pr30-base  fc85868e   its base (the FORK's main)
./pr25/cc.sh pr15      builds/cc-pr15       cbd09850   PR #15, persists the execution
./pr25/run.sh 7        the crash scenario -- see pr15/README.md and pr30/README.md
```

| | #25 | #30 | #15 |
|---|---|---|---|
| convergence hang (cluster default throttle) | fixed | fixed | not touched |
| cost of the throttle path | **batched: 496 s -> 43 s at 31 topics** | unchanged | unchanged |
| leftovers after stop / failure / shutdown | no | **yes** | partly (via recovery) |
| leftovers after a **crash** | no | **no** (record is in memory) | **yes** (state persisted) |

The crash case measured on this rig: `kill -9` mid-execution, restart.

* **#30**: throttles dangle; the sweeper never even looks, because
  `removeLeftoverReplicationThrottles()` returns on `isEmpty()` and a restarted
  process has an empty `AppliedThrottles`. Zero `leftover` lines in the log.
* **#15**: `Recovering the interrupted execution {...}` ->
  `Waiting for 1 in-flight partition reassignment(s) to finish: [hot-3]` ->
  `Removing leftover replication throttles of 3 partition(s)`, then the state file
  is deleted. A broker still carrying an in-flight movement keeps its rate until
  that movement completes, which the mid-wait snapshot catches.

**Timing matters in this scenario, and getting it wrong gives a different answer.**
`setThrottles` WRITES the configs and then verifies them through the 10 s backoff,
so "throttles are visible on the cluster" happens BEFORE any reassignment is
submitted and before `checkpointExecutionState()` records the tasks. Killing there
tests "crash before any movement"; killing once
`kafka-reassign-partitions --list` reports a reassignment tests "crash mid-movement".
`S7_KILL_ON=inflight` (the default) does the latter. Detect the busy state by the
idle sentinel ("No partition reassignments found."), not by guessing at the busy
format -- the busy lines read `<topic>-<partition>: replicas: ...`.

Also, with `concurrent_partition_movements_per_broker=1` a round on this cluster is
roughly **40 s of throttle set/verify/clear around ~6 s of actual movement**, so the
in-flight window is narrow: poll it every second.

## PR #3 — disk-level detail in `rebalance_disk` / `remove_disks` results

[imans777/cruise-control#3](https://github.com/imans777/cruise-control/pull/3) is the
PR this lab was, without knowing it, built to need: the "Intra-broker proposals never
name a log dir" paragraph above is the problem it fixes. It changes only what the
response *reports*, so the test is an A/B on one cluster:

```bash
REPO=builds/cc-pr3  OVERLAY=cc/overlay-pr3.properties ./start-cc.sh   # PR  (39eb3f00)
REPO=builds/cc-base OVERLAY=cc/overlay-pr3.properties ./start-cc.sh   # base (24a555b6)
BUILD=pr   ./pr3.sh capture pr        # every endpoint PR #3 touches + the ground truth
BUILD=base ./pr3.sh capture base      # same requests, same cluster, older code
./pr3.sh verify  pr                   # the numbers, against Kafka's own
./pr3.sh compare base pr              # the JSON schema diff
```

`cc-base` is PR #3's exact merge base, so the diff is this PR and nothing else. One
overlay serves both sides because PR #3 adds no config key. Everything `pr3.sh` does
is `dryrun=true`; the one claim that needs a real execution has its own script
(`plan/pr3_after_exec.py`, below).

**Use `disk.balance.threshold=1.4`, not 1.3.** The new summary line reports
`unbalanced disks <before> -> <after>`, which only means something if a balanced
layout exists. On `stacked` each broker holds 3 `big` (540 MB) + 6 `hot` (60 MB)
≈ 1980 MB over 4 disks, so avg ≈ 495 MB and the band is `avg × (1 ± (thr−1)×0.9)`:
1.3 gives `[376, 654]`, 1.4 gives `[330, 673]`. Only 3 `big` replicas exist for 4
disks, so one disk gets no ballast and can hold at most 6×60 = 360 MB — below 376.
**At 1.3 no layout clears the floor and `after` can never be 0; at 1.4 it can.**
Measured: `unbalanced disks 12 -> 0, max disk utilization 17.33% -> 6.18%, max spread
within a broker 16.62 -> 2.83pp`.

### What the A/B showed

| | base (24a555b6) | PR #3 |
|---|---|---|
| intra-broker proposal | `{hot-7, oldLeader: 2, [2, 3] -> [2, 3]}` | `{hot-7, oldLeader: 2, [2-/var/lib/kafka/d3, 3-/var/lib/kafka/d2] -> [2-/var/lib/kafka/d2, 3-/var/lib/kafka/d2]}` |
| per-goal stats | both intra-broker goals print the **same** broker-level `AVG/MAX/MIN/STD`, unchanged from before optimization | one `DISKS:{alive: 12 unbalanced: 12 → 0 ...}` line per goal, no broker block |
| disk balance before | nowhere in the response | `Disk balance (before -> after): ...` + 6 JSON fields |
| log-dir rows | `DISK(MB)`, `LEADERS/REPLICAS` only | `+ LEADER_NW_IN, FOLLOWER_NW_IN, NW_OUT, PNW_OUT` |
| `remove_disks&verbose=true` | HTTP 400 `Unrecognized endpoint parameters in REMOVE_DISKS POST request: [verbose]` | 200 with load before/after and log dirs |
| JSON | — | **+26 keys on `rebalance`, 0 removed** (same for `proposals`, `remove_disks`, `load`) |

`./pr3.sh verify pr`: **207 checks pass, 0 fail.** The ones worth knowing about:

- Every log-dir row's four new rates **sum exactly to the broker row**, and each
  equals the per-partition `/partition_load` numbers it aggregates. The arithmetic is
  checkable by hand against the documented I/O model — broker 1, `hot` at P ≈ 466 KB/s,
  3 consumer groups, RF=2:

  ```
  d1  LEADER_NW_IN  466.2  FOLLOWER_NW_IN     0.1  NW_OUT 1863.8  PNW_OUT 1864.1   1 hot leader
  d2  LEADER_NW_IN    0.0  FOLLOWER_NW_IN  1560.8  NW_OUT    0.0  PNW_OUT 6242.3   3 hot followers
  d3  LEADER_NW_IN  466.3  FOLLOWER_NW_IN     0.0  NW_OUT 1864.1  PNW_OUT 1864.1   1 hot leader
  d4  LEADER_NW_IN  466.2  FOLLOWER_NW_IN     0.1  NW_OUT 1863.8  PNW_OUT 1864.1   1 hot leader
  ```

  `NW_OUT = 4P = G·P + P(rf−1)` on a leader's disk and **0** on a follower's, exactly
  as `MonitorUtils.toFollowerMetricValues()` implies. `PNW_OUT` is the one genuinely
  new piece of information: d2 serves nothing today but would serve **6242 KB/s** if
  its three followers were elected — the number you want before moving leadership, and
  not derivable from anything the base build prints.
- `oldReplicaLogdirs[i]` is the log dir the replica **actually lives on right now**
  (checked against `kafka-log-dirs --describe` for every replica of every proposal),
  not a copy of the target. The plaintext `brokerId-logdir` rendering matches the JSON
  arrays proposal for proposal.
- `remove_disks` now accepts `verbose`, `get_response_schema` and
  `allow_capacity_estimation` (400 on base, 200 on the PR); the removed disk reports
  real usage instead of `DEAD`, and broker `DiskCapacityMB` drops by exactly 10000 —
  40000 → 30000 — while the other brokers' capacity is untouched.
- The disk balance **before** is taken before the disk is marked: it counts 12 disks
  while the goal's own stats see 11. Marking first would have reported 0 unbalanced
  disks, which is the bug the PR's own test guards.

### Facts this PR's run added

**`numUnbalancedDisks` uses a wider band than the goal it describes.**
`DiskBalanceStats.compute` takes `BalancingConstraint.resourceBalancePercentage(DISK)`
— the raw `disk.balance.threshold` — as a multiplier: `upper = brokerUtil × thr`,
`lower = brokerUtil × max(0, 2−thr)`. `IntraBrokerDiskUsageDistributionGoal` applies
`BALANCE_MARGIN = 0.9` first: `brokerUtil × (1 ± (thr−1)×0.9)`. At 1.4 that is ±40%
reported against ±36% enforced, so a disk between 1.36× and 1.40× of its broker
average is reported balanced while the goal still wants to move it. The formula is
**upstream's** — `ClusterModelStats` computed `numUnbalancedDisks` exactly this way
before this PR and simply never reported it — but PR #3 is what puts it in front of
users. On `stacked` both bands count 12, so nothing diverged here; a profile with a
disk in that 4% sliver would show it.

**`remove_disks` cannot empty a disk holding an excluded topic — and that is a bug, not
a rule.** `remove_disks` is meant to force-move everything off the target the way
`remove_broker` does. The exemption exists but is keyed on the wrong thing:
`ReplicaSortFunctionFactory.selectReplicasBasedOnExcludedTopics` returns
`r.isOriginalOffline() || !excludedTopics.contains(topic)`, so an **offline** replica is
exempt while a replica on a disk merely *marked for removal* (still `state=ALIVE`) is
not. So with `topics.excluded.from.partition.movement=__.*` an internal-topic replica
pins the disk and the capacity goal fails before any output is produced:

```
[IntraBrokerDiskCapacityGoal] Utilization (5.82) for disk
Disk[logdir=/var/lib/kafka/d1,state=ALIVE,capacity=0.000000,replicaCount=1]
on broker 1 is above capacity limit. Add at least 1 disk with a total capacity of 7.27.
```

`capacity=0.000000` is the mark-for-removal and `replicaCount=1` the replica that
cannot move. On `stacked` **b1/d2 is the only disk in the cluster whose replicas are
all movable** — every other disk holds a `__consumer_offsets` or
`__CruiseControlMetrics` replica. `pr3/run.sh` defaults to it for that reason; print the
candidates before picking another disk, or clear the exclusion (see the levers table) to
work around it. Filed as review item 1 for PR #3.

**`/proposals` is a GET endpoint.** A POST answers
`Unrecognized endpoint parameters in request '/proposals'` with the POST endpoint list,
which reads like a missing feature. It also rejects `skip_hard_goal_check`. And with
one rack and RF=3 the default goal list dies in `RackAwareGoal` ("Insufficient number
of racks: Current 1, Needed 3") before producing a proposal, so an inter-broker control
request has to name a soft goal: `?goals=DiskUsageDistributionGoal`.

**The capacity file must list every broker, not just `-1`.**
`LoadMonitor.clusterCapacity()` resolves capacity with `allowCapacityEstimation=false`,
so it never falls back to the `-1` default, and `allow_capacity_estimation=true` on the
request does not help. A `-1`-only file makes `/load?populate_disk_info=true` fail with
`BrokerCapacityResolutionException: Unable to resolve capacity of broker N` *even with*
`allow_capacity_estimation=true` on the request. `remove_disks` is **not** affected --
tested both ways, it resolves the `-1` default fine, and only
`allow_capacity_estimation=false` makes it refuse (which is the parameter working as
intended). `cc/capacity-jbod.json` now lists brokers 1-3 explicitly
alongside `-1`, and `setup.sh` renders `DISK` into **every** entry rather than only the
first. This also drops the "capacity estimated" flag from every number, which matters
when the numbers are the thing under test.

While confirming that: the `else if (isClusterUsingJBOD())` guard in `LoadRunnable`
throws `"Cannot set populate_disk_info=true for non-JBOD Kafka clusters"` when the
cluster **is** JBOD — the condition is inverted (upstream #1358, unchanged by PR #3).
It never fires because it asks `clusterCapacity()`, which builds a model with no disk
information, so `Broker::isUsingJBOD` is always false there. Dead code either way,
which is presumably why nobody noticed.

**`max.active.user.tasks` defaults to 5, and the 6th request fails in a way that lies.**
A finished async task stays in `UserTaskManager`'s *active* map until its periodic
scanner moves it, so a capture firing ~15 requests back to back gets
`HTTP 500 "There are already 5 active user tasks, which has reached the servlet
capacity."` — indistinguishable from a rejected parameter if you only read the status
code, and the exact wrong answer when the question is "does `remove_disks` accept
`verbose=true`". `cc/overlay-pr3.properties` raises it to 30 on both sides of the A/B.

**Two bugs in this harness, found by using it.** Both are fixed:

- *The readiness check was vacuous.* `bench.sh` waited on
  `numMonitoredWindows >= 5 && numValidPartitions == numTotalPartitions`, but a
  just-restarted Cruise Control reports `{"numMonitoredWindows": 5,
  "numValidPartitions": 0, "numTotalPartitions": 0}` — and `0 == 0` is true. The wait
  returned instantly and the next step optimised an **empty cluster model**. Now
  `wait_model_ready [min_partitions]` in `lib.sh` (via `plan/model_ready.py`) also
  requires a partition count.
- *A plaintext error is not a retry.* An async poll loop that decides it is finished by
  grepping the body for `"summary"` or `errorMessage` never terminates on a **plaintext**
  4xx — `"Unrecognized endpoint parameters in REMOVE_DISKS POST request: [verbose]."`
  contains neither — so the capture appeared to hang for 200 s on precisely the response
  the A/B wanted to record. `pr3.sh`'s `fetch` decides on the HTTP status instead.

**The lab is single-tenant, and nothing enforces it.** Only one Cruise Control can bind
:9090, so two drivers that each restart CC will silently interleave: the second
`pkill`s the first's process mid-measurement, and both then wait on the same cluster
model. Hit three times in one session, and the symptom is never an error — it is a
cell that stalls, or a result labelled with the wrong configuration. Two rules:

- **Never run two CC-restarting scripts at once.** Check with
  `ps -eo command= | grep '[p]r10/run.sh'` before starting one; a `pgrep -f` count is
  misleading because it matches your own command line and the `bash -c` wrapper.
  `pkill` the stragglers and verify they are gone, since a killed driver's cleanup trap
  does not run under `SIGKILL`.
- **Never `pkill -f` a bare pattern.** Cruise Control's command line contains this
  lab's own path (the log4j path and `LOG_DIR` are both under it). The lab's first
  directory was `cc-kafka-log-dirs/`, so `pkill -f kafka-log-dirs` — meant for a hung
  `kafka-log-dirs.sh` poll — **killed Cruise Control**, silently, and the next
  request fails with `Couldn't connect to server` minutes later when nothing
  obviously related has happened. This is the mirror image of the matching rule for
  `cc/.running-build`: match on something specific
  (`pkill -f KafkaCruiseControlMain`, or `/<dir>/cruise-control/build/`), never on
  `cc-*` or `kafka-log-dirs`.
- **Never edit a shell script while it is executing.** Bash reads a script lazily from a
  byte offset, so an edit mid-run makes it resume at the wrong place; one `pr10/run.sh`
  died silently that way, three cells in.

The defence that worked is making every measurement self-describing rather than relying
on discipline: `pr10/measure.py` reads the build from the running process's own
classpath, the threshold and the capacity file from the merged properties, and names its
output directory after all three — so a cell cannot be mislabelled even when the grid is
run wrongly. Two runs recorded as "base / 1.4" differed by 5500 ms because they were
different capacity files, which is how that hole was found.

**Comparing a size in the model with Kafka's bytes needs a real tolerance.** `DISK` is
the only resource taken from `latest()`, but that is still the last sampled window (up
to `partition.metrics.window.ms` old) on a cluster writing 4.5 MB/s, and
`retention.bytes` deletes whole segments, so each replica oscillates over a segment
independently. Observed spread: 2-10 MB per disk. `pr3_verify.py` allows one segment
per replica plus 1% — a real aggregation bug is off by a whole replica (60 MB for
`hot`, 540 MB for `big`) and still fails. The exact check worth keeping is the
internal one: per-log-dir `DiskMB` must sum to the broker's `DiskMB` to the kilobyte.
Likewise `maxDiskUtilizationBroker` is **not** a stable fact here — all three brokers
hold d1 within 0.05pp of each other, so the argmax is decided by retention drift and
by the order `DiskBalanceStats.compute` iterates brokers in (strict `>` keeps the
first). Assert the winner is tied for the maximum, not which broker it is.

### Round 2 — the review fixes, head `581c605e`

The 11 items posted on the PR came back as 8 commits on
`claude/jolly-ptolemy-qqebta` (`39eb3f00..581c605e`). What was checked live on this
rig, with `disk.balance.threshold=1.4` and `topics.excluded.from.partition.movement=__.*`:

| checked | observed |
|---|---|
| `remove_disks` vs excluded topics | `remove_disks?brokerid_and_logdirs=1-/var/lib/kafka/d3` moves `__consumer_offsets-0` off d3 and the capacity goal reports `FIXED`, with `Excluded Topics: [__CruiseControlMetrics, __consumer_offsets]` still in force. Before: the capacity-limit error plus a false `UNDER_PROVISIONED` recommendation. |
| intra vs inter rendering | a `remove_disks` response now carries no broker-level block at all — no `BrokerStats`, no `HOSTS`/`BROKERS` lines, only `DISKS` / `DISK USAGE` |
| `goals=` on disk endpoints | `rebalance_disk=true&goals=IntraBrokerDiskUsageDistributionGoal` is accepted; `goals=RackAwareGoal` is a 400 that names `intra.broker.goals` and what it holds |
| the balance line | `unbalanced: 9` before → **`0`** after `IntraBrokerDiskUsageDistributionGoal(FIXED)`; the band is now the goal's own `1 ± (thr−1)×0.9` |
| `remove_disks` with no target | HTTP 400, `brokerid_and_logdirs is required ...` — was a 200 with a random proposal |
| disk stats shape | `diskStatistics: {numAliveDisks, usage: {AVG, MIN, MAX, STD, maxSpreadWithinBroker, numUnbalancedDisks, numDisksAboveCapacityLimit}}`, `MIN`/`MAX` carrying `broker` + `logdir`, every value under `utilizationPct`; text form prints `DISK USAGE AVG/MAX/MIN/STD` |
| alive-disk count | `DISKS:{alive: 11}` under a one-disk removal against `12` on a plain rebalance — the before/after sets are now distinguishable |
| `/partition_load` log dirs | `populate_disk_info=true` adds `leaderLogdir` and `followerLogdirs` to every record |

Not reproducible without a lever: the `/load?populate_disk_info=true` capacity failure
needs the `-1`-only capacity file (below).

### Scenario levers — how to reach the awkward states cheaply

Four of PR #3's edges needed a cluster state the `stacked` profile does not produce.
None of them required rebuilding the cluster, which is the point of writing them down:

| want | lever | cost |
|---|---|---|
| a NORMAL (inter-broker) rebalance that actually moves something | `./pr3/skew.sh` — moves two 0-byte `idle` followers and two `hot` followers onto broker 1 (20/17/15 replicas) | seconds; undo with `./topics.sh --no-prefill` |
| a **dead** disk, to exercise the `DEAD` rendering | set that log dir's capacity to `-1` in `cc/capacity-jbod.json` — `Disk`'s constructor turns `diskCapacity < 0` into `State.DEAD` | one CC restart, **no Kafka change at all** |
| a disk that `remove_disks` can actually empty | `topics.excluded.from.partition.movement=` (empty) — works around the bug above; with the default `__.*`, 11 of 12 disks hold an immovable internal replica and only `b1/d2` can be emptied | one CC restart |
| the goal-classification divergence | `intra.broker.goals` without `IntraBrokerDiskCapacityGoal` — `remove_disks` builds that goal in code, so it still runs, but PR #3 then renders it as an inter-broker goal | one CC restart |

The last two live in `pr3/overlays/overlay-pr3-no-exclusion.properties` and
`overlay-pr3-goals-subset.properties`. Note that dropping the capacity goal from
`intra.broker.goals` makes `rebalance_disk` fail outright —
`IllegalArgumentException: Goals [IntraBrokerDiskCapacityGoal] are not supported` —
because `ParameterUtils.getGoals()` hardcodes the pair while goal resolution only
accepts configured goals; `remove_disks` is unaffected because it instantiates its goal
directly.

**Always check which build answered.** `start-cc.sh` writes `cc/.running-build` and
`pr3/run.sh` resolves the live build from the running process's classpath, refusing to
capture when it disagrees with `BUILD`. This exists because a capture labelled `pr` was
once served by a still-running base Cruise Control: the A/B then compares base against
base and every check passes. Match on `/<dir>/cruise-control/build/`, not on `cc-*` —
the latter also matches this lab's own directory name in the log4j path.

### The one claim a dry run cannot settle

PR #3 prints where each replica *will* go. Whether it lands there needs a real
execution, which the dry-run tooling deliberately does not do:

```bash
mkdir -p pr3/exec
curl -sS -X POST "http://localhost:9090/kafkacruisecontrol/rebalance?rebalance_disk=true&dryrun=false&verbose=true&json=true" \
     -o pr3/exec/rebalance-exec.json
# wait for ExecutorState to return to NO_TASK_IN_PROGRESS, then clear the 3.7.2
# future-replica and retention stalls (bench.sh steps 4-5 do exactly this), then:
python3 plan/pr3_after_exec.py pr3/exec/rebalance-exec.json
```

It reads the placement back with `kafka-log-dirs` and reports every replica that did
not arrive at its proposal's `newReplicaLogdirs`, counting pending `isFuture` replicas
separately — on Kafka 3.7.2 a parked future replica is a Kafka bug, not a wrong
prediction. Keep the **execution's own** response: the plan is recomputed at execution
time, so a dry run's log dirs are not the ones that were acted on.

## PR #10 — the `IntraBrokerDiskUsageDistributionGoal` busy loop, and one-way swaps

[imans777/cruise-control#10](https://github.com/imans777/cruise-control/pull/10).
`pr10/README.md` is the narrative; this is the index.

```bash
./pr10/run.sh        # the scenarios, numbered
./pr10/run.sh 1      # run one   (1,2,3 = timing + control; 4 = the swap; 5 = the slope)
```

Three builds, because the PR holds two independent fixes and they do very different
amounts of work: `base` = merge base `b2bea48e`, `c1` = the PR's **first** commit only
(busy loop fixed, swap still one-way), `pr` = head `21c8c8fd`. `pr10/cc.sh <side>
<threshold> [debug|trace]` switches cells; `pr10/measure.py` takes the numbers and
refuses to measure unless the build, threshold **and capacity file** serving :9090 are
the ones it is about to label.

Headline, on this cluster, frozen (`./stop-load.sh`):

| | base | PR |
|---|---|---|
| 12 unbalanceable disks (`thr=1.0`) | 6000 ms, 0 proposals | 1 ms |
| 72 unbalanceable disks (declared, see the capacity lever above) | 36003 ms, 0 proposals | 5 ms |
| a disk that needs a swap (`thr=1.4`, `capacity-swap.json`) | 5500 ms, the overloaded disk **untouched** | 1 ms, 562 MB taken off it |
| control (`thr=1.4`, uniform capacities) | 1 ms, 6 moves, `FIXED` | identical |

`(36003 - 6000) / (72 - 12) = 500.05 ms` per unbalanceable disk — `PER_DISK_SWAP_TIMEOUT_MS`
measured from the outside, which is what becomes minutes on the 800-disk cluster in
upstream #2373.

Two things this PR's run added to the rig, both written up above: the **declared
capacity lever** (reshaping headroom, and adding disks that do not exist), and the
rule that **any outcome turning on less than ~20 MB needs the producers stopped** —
learned by nearly reporting a regression that was retention drift.

## PR #1 — scoping a disk rebalance, and running it broker by broker

[imans777/cruise-control#1](https://github.com/imans777/cruise-control/pull/1).
`pr1/README.md` is the narrative and `pr1/review-comments.md` the review notes;
this is the index.

```bash
./pr1/run.sh         # the scenarios, numbered
./pr1/run.sh 1       # 1-3 dry runs (scope, validation, capacity veto)
./pr1/run.sh 4       # 4-7 REAL executions, each resetting the layout first
./pr1/cc.sh pr|base  # 273eca63 | b2bea48e, which IS this PR's merge base
```

Two builds, and `builds/cc-pr10-base` serves as the base side because it already
sits on `b2bea48e`. One overlay for both sides — the PR adds no config key.

Headline, `stacked` at `disk.balance.threshold=1.4`:

| | base | PR |
|---|---|---|
| `rebalance_disk=true&destination_broker_ids=2` | 6 moves, brokers 1,2,3 (parameter inert) | 2 moves, broker 2 only |
| an out-of-scope broker over capacity | **every** request refused, incl. `destination_broker_ids=3` | only requests whose scope contains it |
| `rebalance_disk_broker_by_broker=true` | 400 unrecognized | 200, and the execution serializes |
| EXECUTION, 6 moves / 3342 MB | 20 s, 3 brokers and 6 tasks in flight at once | 30 s, one broker per 10 s tick |
| one broker unbalanceable, `destination_broker_ids=1` | VIOLATED (it still judges broker 3) | **FIXED** — the scope narrows the success criterion too |
| a disk or the active broker dies mid-move | — | task DEAD in 20-30 s, next broker starts, Kafka finishes the copy after the restart |

**The usage goal's band is a constant per broker, so "can this broker ever reach
FIXED?" is decidable.** `GoalUtils.averageDiskUtilizationPercentage` is
`sum(utilization of alive disks) / sum(capacity of alive disks)` — a *weighted*
average, not the mean of per-disk percentages — and the band is
`avg × (1 ± (thr−1)×0.9)`. An intra-broker move changes neither the broker's total
utilization nor its total declared capacity, so **avg cannot move**, and each disk's
admissible size window is `[lo × capacity_i, hi × capacity_i]`, also fixed. Add the
replicas pinned by `topics.excluded.from.partition.movement` and feasibility becomes
a packing problem over fixed windows, which `pr1/bands.py` decides by exhaustive DFS
with upper-bound pruning — so `INFEASIBLE` there is a proof, not a failed search,
and it distinguishes that from hitting its node cap. `--sweep <broker> <disk> lo hi
step` searches declared capacities for a value that makes one broker stuck.

This replaces guessing at scenarios: PR #1's scenario 8 needed "broker 3 can never
be balanced, brokers 1 and 2 still can", and the answer was *broker 3's d4 declared
at 600 MB* — its window becomes [28.9, 61.4] MB while it holds 24.5 MB of pinned
internal replicas and the smallest movable replica is 90 MB, so 24.5 or 114.5 are
the only reachable values and both are outside. Note the second constraint that
search has to respect: shrink the disk far enough to matter in the *balanced* layout
and `IntraBrokerDiskCapacityGoal` fails first (utilization above `capacity × 0.8`),
which is a different scenario than an unsatisfiable *distribution*.

Three things this PR's run added to the rig, all written up above: the
**`ExecutorState` per-tick snapshot** (and therefore how to watch an execution at
all), the **stale `PARTITION_SIZE`** quirk and `./modelcheck.sh`, and `./limits.sh`
for the Docker VM's allowance. A fourth, specific to this PR but reusable: the
**declared-capacity lever used downward** — `pr1/capacity-tightcap.json` declares
one broker with four 600 MB disks so `IntraBrokerDiskCapacityGoal.initGoalState`
throws `Insufficient disk capacity at broker 1` on any request that includes it,
which is a one-CC-restart way to manufacture an under-provisioned broker with no
change on Kafka's side at all. It joins the two capacity levers PR #10 found
(reshaping headroom, adding disks that do not exist).

The measurement tool worth reusing is `pr1/execute.py`: it POSTs a `dryrun=false`
execution **exactly once** (the double-execution trap above), samples the executor
every second, and reports a per-broker timeline plus a SERIAL/PARALLEL verdict
derived from completion steps rather than from the in-flight set — which is the
only reading that works when `IN_PROGRESS` is never populated.

## PR #2 — stopping an intra-broker execution mid-move

[imans777/cruise-control#2](https://github.com/imans777/cruise-control/pull/2).
`pr2/README.md` is the narrative; this is the index.

```bash
./pr2/run.sh             # the scenarios, numbered -- every one is a real dryrun=false execution
./pr2/run.sh 1           # the headline on the PR build; 2 is the same request on base
./pr2/cc.sh pr|base      # 02ba9cfb | b2bea48e, which IS this PR's merge base (= cc-pr10-base)
./pr2/stopexec.py        # the engine: POST once, stop on OBSERVED progress, diff the placement
./pr2/admin/LabReplicaDirs.java   # what describeReplicaLogDirs says about an offline log dir
```

`cc-pr10-base` serves as the base side for the third time (PR #1, #10, this one),
and one overlay serves both sides — the PR adds no config key.

**A throttle is the precondition, not a convenience.** Unthrottled, all six of
this plan's 557 MB log-dir moves finish inside one 10 s progress tick, so there is
no instant at which a stop can arrive mid-move and the two builds cannot be
distinguished at all. `./throttle.sh 2` plus
`num.concurrent.intra.broker.partition.movements=2` gives each move ~2.5 MB/s.

Headline, `stacked` at `disk.balance.threshold=1.4`, stop fired once a future
replica held 100 MB:

| | base | PR |
|---|---|---|
| stop → executor idle | **311 s** | **6.1 s** |
| replicas that changed log dir | **6 of 6** | **0** |
| data moved after the stop | ~2.7 GB | none |
| final task states | COMPLETED × 6 | DEAD × 6, `[Stopped: [0..5]]` |
| "Intra-broker partition movements stopped." | never printed (unreachable on base) | printed |
| after restarting every broker | — | still START, nothing resumed |

**Stop latency is one `execution.progress.check.interval.ms`, floor and ceiling.**
`getClusterForExecutionProgressCheck()` sleeps it at the top of each iteration, so
the PR's future replicas keep growing for ~5 s after the stop is POSTed, and a stop
fired at t=1 s with nothing to roll back still takes 10.2 s. There is also **no
observable window between dispatch and copying**: by the time `ExecutorState` first
says `INTRA_BROKER_REPLICA_MOVEMENT_TASK_IN_PROGRESS`, all six `alterReplicaLogDirs`
calls are away and all six future replicas exist.

**A stop on the base build can hang forever.** In the base run, four moves completed
and broker 1's two parked (the 3.7.2 stuck-future bug) at `offsetLag 0`; with no
timeout on the intra-broker wait path the executor sat in `STOPPING_EXECUTION`
indefinitely and no further execution could start. It only ended because broker 1
was restarted by hand. The PR removes that exposure for the stop case, because
cancelling a future replica also clears a parked one (above).

**The reporting defect this PR newly exposes**: the stop marks tasks `DEAD`, and
`numFinishedMovements()` is `DEAD + COMPLETED + ABORTED`, so a stopped execution now
logs `6/6 (100.00%) intra-broker partition movements completed. 3342/3342 (100.00%)
MB have been moved.` two lines above `Intra-broker partition movements stopped. ...
6 tasks dead`, with a measured placement delta of zero. Before this change a stop
produced no DEAD intra-broker tasks, so the 100% line was true.

**And that is NOT a divergence from inter-broker — measured, not assumed.** A
throttled inter-broker rebalance stopped ~5 s into a ~40 s reassignment logs
`Finished tasks: [... INTER_BROKER_REPLICA_ACTION ... DEAD].. [Stopped: [6]]`, then
`1/2 (50.00%) ... 62/122 (50.82%) MB have been moved`, then `1 tasks dead, 0 tasks
completed` — the same shape, same self-contradiction. Both `numFinished*` getters
are `COMPLETED + DEAD + ABORTED` and `updateDataMovement` credits
`_finished...DataMovementInMB` on DEAD for both task types in one branch. (A stop
arriving with nothing in flight reports honestly — `3 tasks cancelled, 0 tasks
dead, 1 tasks completed, 188 remaining data to move` — which is what identifies
the DEAD crediting as the cause.) **Getting an inter-broker execution to stop
mid-flight needs care**: `pr29/displace.py` to break `stacked`'s count symmetry,
`replica.count.balance.threshold=1.02`, `excluded_topics=big|idle` so the plan
moves DATA, and the stop fired within a few seconds of a task going IN_PROGRESS —
`setThrottles` costs ~40 s of verification backoff before the first task starts,
and a stop 20 s later landed after the move had finished and tested nothing.

**Two real intra-vs-inter differences in the stop path, both in intra's favour.**
Inter-broker tests `_stopSignal` **first** in the task loop; the intra path tests
it **third**, after deleted/done — so a move that completed in the same progress
tick as the stop is recorded COMPLETED instead of being marked DEAD and rolled
back, where inter-broker re-submits the original replica set, i.e. a real reverse
move. And inter-broker rolls back **dead** tasks as well as stopped ones, while
the intra path rolls back only stopped ones, which is correct for a log-dir move
whose disk has gone (there is no current log dir to return to — see the
`describeReplicaLogDirs` fact above). Neither should be "fixed" to match.

Four facts this PR's run added to the rig, all written up above: what
`describeReplicaLogDirs` returns for an offline log dir (and the NPE that follows
from it), that an `alterReplicaLogDirs` to the current dir cancels a move
*including a parked one*, the host-side `-future` directory as a zero-cost
in-flight observable, and `stop_proposal_execution` answering 200 unconditionally.

## PR #25 — batching the throttle config RPCs

[imans777/cruise-control#25](https://github.com/imans777/cruise-control/pull/25).
`pr25/README.md` is the narrative; this is the index.

```bash
./pr25/run.sh            # the scenarios, numbered
./pr25/run.sh 1          # one ordinary throttled inter-broker rebalance
./pr25/run.sh 2          # the same with 48 zero-byte topics in ONE round
./pr25/run.sh 3          # a cluster-wide default throttle: does the clear converge?
./pr25/run.sh reset      # delete thr-*, clear every throttle, restore START
./pr25/cc.sh pr|base     # 7d5c6f48 | 24a555b6 (merge base 4ae60250 + build-only commit)
./pr25/rpcs.py count <offset>     # the AdminClient call ledger
./pr25/rpcs.py timeline <offset>  # the same with the 10 s backoff sleeps visible
./pr25/throttles.py      # what throttle configs are on the cluster; clean|watch|default
./pr25/topics.py         # create|seed|repin|delete the 48 throttle-only topics
./pr25/configlag.py      # how long Kafka takes to admit a config write
```

**This PR is reachable from one place only.** `Executor.interBrokerMoveReplicas()`
builds the `ReplicationThrottleHelper`; `intraBrokerMoveReplicas()` never touches
it, and the helper does nothing unless a throttle rate is set. So no dry run
reaches it, every scenario is a real `dryrun=false` inter-broker rebalance with
`replication_throttle` on the request, and the lab's usual `rebalance_disk`
scenarios are irrelevant to it. `setThrottles`/`clearThrottles` are called **once
per executor round**, not once per execution, so `concurrent_partition_movements_per_broker`
decides how many entities one call covers — set it high to measure a batch.

Headline, 31 moves over 31 topics in one round:

| | base | PR |
|---|---|---|
| `describeConfigs` / `incrementalAlterConfigs` calls | 184 / 68 | **21 / 8** |
| resources per request | 1 | **up to 31** |
| 10 s verification sleeps | 48 | **3** |
| executor round | **496 s** | **43 s** |
| the same figures at ONE topic | 24 / 8, 8 sleeps, 86 s | 21 / 8, 3 sleeps, 35 s |

The PR's column does not move between 1 topic and 31; the base build's scales with
the entity count. Both wrote identical configs and both left the cluster clean.

With a cluster-wide default throttle (`kafka-configs --entity-default`), base's
clear **never converges**: 10/20/40/80/160 s sleeps, executor still IN_PROGRESS
after 421 s, brokers 2 and 3 left throttled, and a 30-attempt budget worth ~170
years. The PR skips the comparison in 55 ms. See
"Kafka 3.7.2: a config write is not visible to the next read" above — the same
branch fires with no default set at all, which is why ordinary throttled
executions on `main` pay one 10 s sleep per entity.

**Two ways a throttled execution goes wrong when a broker disappears** (`./pr25/run.sh 6`,
which stops `kafka3` as soon as all three brokers are throttled — which, because of
the 10 s verification sleep, lands inside `setThrottles`'s verification):

| | base | PR |
|---|---|---|
| verification of the dead broker's config | silently passed as verified | kept pending, retried |
| executor | failed in 98 s (`ERROR` + `Execution failed`) | stalled 422 s+, recovered when the broker returned |
| left behind once the broker was back | **its throttle rate AND the topic's throttled replicas** | nothing |

Useful as a general lab recipe: stopping a broker container mid-execution is a
reliable way to make one AdminClient resource unreadable without touching anything
else, and `./pr25/throttles.py` reads the consequence straight off the cluster.

Three traps this PR's driver hit, all now fixed in `pr25/run.sh` and worth
remembering for the next driver:

* **`| head -N` on a pipeline kills the script.** `head` closes the pipe, the
  writer gets SIGPIPE, and lib.sh's `pipefail` + `errexit` abort the whole run —
  which truncated a scenario-2 run right after it had saved its ledger. Use
  `sed -n '1,Np'`, which reads to EOF.
* **Tag A/B artifacts with the side.** Both sides wrote `s2-scale-ledger.log` and
  the second run silently overwrote the first.
* **Never edit `run.sh` while it is running.** Bash reads a script lazily by byte
  offset, so inserting lines into a running script can make it execute garbage
  after the current statement.

## PR #17 — changing a running execution's throttles

[imans777/cruise-control#17](https://github.com/imans777/cruise-control/pull/17).
`pr17/README.md` is the narrative, `pr17/review-comments.md` the notes,
`pr17/integration-notes.md` what the rebase makes stale in the PR body.

```bash
./pr17/cc.sh pr | prdef | slowtick | base    # cc-pr17 | + default throttles | + 30 s tick | cc-pr26
./pr17/run.sh                                # the scenarios, numbered 1-8
./pr17/run.sh reset                          # clear every throttle, restore START
./pr17/watch.py --mode logdir --update 20971520 --at 45
./pr17/watch.py --mode repl   --update 33554432 --at 25
```

`watch.py` is the reusable part: it follows an execution AND fires the `admin` request
itself at a chosen second, so the moment of the change sits in the same series as the
rates it changes, and it reports the host growth rate before and after. It samples the
executor state, the throttle configs read from Kafka, and the bytes in partition
directories that did not exist when the execution started — which covers both paths
(`-future` dirs for an intra-broker move, the destination replica's dir for an
inter-broker one).

**The `admin` endpoint is synchronous, and these two parameters are the first thing on
it that talks to the cluster.** Measured three times on a three-broker cluster with
ONE topic in flight: a `replication_throttle` update blocked the HTTP request for
**35.6 s, 30.3 s and 40.3 s**. `ReplicationThrottleHelper#setThrottles` pays a
describe + alter + verify per broker and per topic, and on 3.7.2 a config write is not
visible to the next read, so each verification eats a ~10 s backoff (see "Kafka 3.7.2:
a config write is not visible to the next read"). The batched log dir helper answered
the equivalent request in **1.1 s**. Budget for this when driving the endpoint: a
scenario that fires an update and expects to sample the next second will instead sit
in `urlopen` for half a minute.

**An UNTHROTTLED inter-broker move is too fast to observe, and the lever is the tick,
not the data.** `execution.progress.check.interval.ms=30000` (`pr17/overlays/slowtick.properties`)
keeps a batch `IN_PROGRESS` from the executor's point of view for at least that long,
because `waitForInterBrokerReplicaTasksToFinish` sleeps the interval at the TOP of each
iteration. That is how to reach the state "tasks in progress, no throttle installed"
on a rig where the move itself is over in two seconds — the first attempt at scenario 8
asked its question at t=11 s and got a truthful "there is no ongoing inter-broker
replica movement", which is a real answer to a question that was never asked.

**On the inter-broker path the throttle CONFIG work, not the data, sets the duration.**
Measured 2026-10-24 on a five-move rebalance with
`concurrent_partition_movements_per_broker=1`: **406 s total**, new replica directories
appearing at t=21, 138, 215, 292, 367 -- i.e. rounds of ~77 s, each containing about
**4 s** of copying. The quota itself was exact on both sides of a mid-flight raise
(6.12 MB/s measured against a configured 6; a whole 85 MB replica inside one 4 s sample
against a configured 32), and the throttle configs were settled on all three brokers in
only **22 of 79 samples** -- the other 57 caught them mid-set or mid-clear. The same
work with every move in ONE round (`concurrent_partition_movements_per_broker=5`) took
**136 s**, of which ~30 s was setting the three brokers and ~40 s clearing them. So for
any scenario whose claim is about transfer SPEED, put the moves in one round and read
the peak over one sampling interval; a total-duration comparison measures the unbatched
config path instead.

**And never report an average of the host byte curve as a transfer rate.** It averages
over wall clock that is mostly config churn, and a `hot` destination replica at
`retention.bytes` is trimmed as fast as it is filled, so the directory hovers. The
first version of `pr17/watch.py` printed `BEFORE 2.64 MB/s AFTER 0.65 MB/s` across a
raise from 6 to 32 MB/s -- which reads as "the raise slowed it down" and is purely an
artefact. It now reports the peak over one sampling interval and labels the average.

**The per-round throttle churn makes a single sample meaningless.** With
`concurrent_partition_movements_per_broker=1` the broker rate configs oscillate
`[b1] -> [b1,b2] -> [b1,b2,b3] -> [b2,b3] -> [b3] -> [none] -> [b1] ...` on a ~45 s
cycle: each round sets the brokers one at a time and `clearThrottles` removes them one
at a time. A mid-execution reading of "no throttle" is this churn. It is also why the
round time on this rig is dominated by throttle RPCs rather than by data movement —
five 85 MB moves took **415 s** at 32 MB/s.

**The host byte curve does NOT measure an inter-broker move on `stacked`.** The `hot`
replicas sit at `retention.bytes`, so the destination directory is trimmed as fast as
it is filled and its size hovers (~85 MB) instead of climbing. Use the curve for
intra-broker moves (future dirs, where it is exact) and judge the inter-broker path by
the configs plus progress instead. The inter-broker quota's enforcement is already
measured in "Choosing a replication throttle" above.

**Gate a scenario on `./modelcheck.sh`, and split the two disagreements.** A zero-size
partition (the 3.7.2 stale per-logdir metric) does not heal, shrinks a whole log dir in
the model and can zero out the plan — the first scenario 4 run went
`GENERATING_PROPOSALS` -> `NO_TASK_IN_PROGRESS` in 8 s with 0 tasks and reported
`throttle NEVER SET`, which reads exactly like a broken feature. Abort on that and
bounce the leader. A mere SIZE lag (the model trailing live produce plus a retention
trim) heals within a window or two: wait up to four minutes, then proceed and record
it. `require_model_agrees` in `pr17/run.sh` is the implementation.

Two scripting traps this cell paid for, both silent:

* **`out=$(cmd)` with a failing `cmd` aborts the script under `errexit`** — the model
  gate ran `out=$(./modelcheck.sh 2>&1)` to inspect the failure it had just detected
  and the whole run exited 1 printing nothing. `|| true` inside the substitution.
* **`if update and ...` never fires for 0 in Python.** Scenario 3 exists to send
  `replication_throttle=0`; its first run sent nothing at all and still produced a
  plausible-looking timeline. `if update is not None`.

## PR #13 — the concurrency adjuster adjusts the replication throttle

[imans777/cruise-control#13](https://github.com/imans777/cruise-control/pull/13).
`pr13/README.md` is the narrative, `pr13/review-comments.md` the draft review.

```bash
./pr13/cc.sh on | off | diag | fix | lowcap   # PR as first shipped | adjuster off | + input logging | + HolderUtils fix | small NW cap on b3
./pr13/cc.sh v2 | v2lowcap | v2limit | v2slowwin | v2hetero   # the fixed PR head (builds/cc-pr13-v2) | 12 MB/s NICs | 10 ms produce limit | 30 s samples | 10G+10G+1G
./pr13/cc.sh v2clear                          # v2 config + clear.replication.throttles.before.execution=true (PR #30 bug 3)
EA_REPO=builds/cc-ea-next EA_REPLACES=builds/cc-pr13-v2 ./pr13/cc.sh v2   # any variant, served by another build
./pr13/run.sh                                 # the scenarios, numbered 1-17 (+ reset); 15 also samples lagt's throttled-replica
                                              # lists; 17 = stale throttles around a leadership-only execution
./pr13/watch.py                               # rates per broker, adjuster lines, new replica size, per sample
java -cp '<cc dependant-libs>/*' pr13/metrics/LabBrokerMetrics.java localhost:19092 60   # raw broker metrics
```

**Cruise Control's broker-level `REPLICATION_BYTES_IN_RATE` / `REPLICATION_BYTES_OUT_RATE`
are always 0, on any Kafka version.** `BrokerLoad.prepareBrokerMetrics` overwrites every
`ALL_TOPIC_*` metric in `HolderUtils.METRIC_TYPES_TO_SUM` with the sum of its per-topic
counterpart, and Kafka registers `ReplicationBytesIn/OutPerSec` only on the all-topics
`BrokerTopicMetrics` (`if (name.isEmpty())`, read with javap from kafka-storage 4.3.1). On
this rig: 0 `TOPIC_REPLICATION_BYTES_*` records in 60 s against 18 each of the all-topic
ones, and the broker sample read 0.0 while the reporter sent 550-3300 KB/s. Anything that
reads those two broker metrics gets 0 -- PR #13's additive increase never fires because of
it. `pr13/metrics/LabBrokerMetrics.java` decodes `__CruiseControlMetrics` with CC's own
`MetricSerde` and is the way to see what the brokers really report (`COUNTS=1` adds a
record count per raw type, which is how a metric that is never sent shows up).

**When a decision is invisible, build an instrumented copy instead of guessing.** PR #13's
adjuster logs only the decisions that CHANGE something, so "it did nothing for 13 minutes"
had no evidence in the log. `builds/cc-pr13-diag` (branch `lab/pr13-diag`, never pushed) is
the PR head plus one INFO line per broker per run with every input of the decision; it
found the zero in one metric check, after half an hour of reading code had not. Keep such
builds on a `lab/` branch in their own worktree and give them their own `cc.sh` variant.

**A stalled `hot` move on this rig: 500 KB/s through 1 MB/s all stall** (W ~ 470-530 KB/s,
at its retention cap; no completion in 300-840 s), **2 MB/s completes** (4 of 4 moves, 22-68 s
after the throttle reached it, round 4 of `pr13/README.md`). So the floor is ~2-4 x W here, i.e.
"twice the write rate" is NOT enough at the retention cap -- consistent with "Choosing a
replication throttle" above.

**Progress of an inter-broker move = leader log size - new replica's log size**, both from one
`describeLogDirs` of the brokers involved (non-future replicas). A stalled move at its retention
cap shows the lag flat or growing run after run (43-68 MB here); a moving one shrinks it by MBs
per 12 s.

**The new replica can be the leader before the executor calls the move done.** When a
reassignment completes, the controller moves leadership into the target set at once; the
executor notices at its next progress check (~5-10 s later). In between, "current leader" and
"replica being added" are the same broker. Anything that charges a move to its current leader
must skip new replicas already in the ISR (seen: a throttle raised for one run on a finished move).

**Mixed NICs: declare them in the capacity file.** `pr13/capacity-hetero.json` (used by
`./pr13/cc.sh v2hetero`) declares brokers 1-2 at 1250000 KB/s and broker 3 at 125000 KB/s; the
containers are identical, only CC's view differs -- enough for anything that scales with capacity.

**`excluded_topics` on a request REPLACES `topics.excluded.from.partition.movement`**
(`GoalOptimizer#_defaultExcludedTopics` is only the fallback). With
`excluded_topics=big|idle` a plan is free to move `__CruiseControlMetrics` and
`__consumer_offsets` replicas -- PR #13's scenario 5 did. Name `__.*` in the request too
(`pr13/run.sh` does); pr17 and pr25 still pass `big|idle` only.

**A follower that REALLY falls behind, with its broker still registered: starve its CPU.**
`docker update --cpus 0.05 cclab-kafka3` while it follows a topic written at ~7.8 MB/s
(`kafka-producer-perf-test --throughput 800 --record-size 10240`, acks=1): its followers leave
the ISR ~35-60 s later and broker 3 stays registered (no fencing), i.e. AtMinISR with an online
out-of-sync replica. `docker update --cpus 1.0` and they rejoin within seconds. `docker pause`
cannot do this: the 9 s session timeout fences the broker long before `replica.lag.time.max.ms`
(30 s) shrinks the ISR. `pr13/run.sh 9` is the implementation.

**A metric window is never "empty right after it rolls".** `MetricSampleAggregator#addSample`
rolls to a new window when a sample for it arrives, and one sampling round brings every broker's
sample, so only a broker that missed that round has an empty current window (measured: 0
occurrences with 20 s or 60 s windows, or with four 7 s broker pauses).

**`scheduleAtFixedRate` + a slow run = catch-up bursts.** A periodic task that sometimes takes
longer than its period (config writes verified through the 10 s backoff) runs its missed
executions back to back: seen as several throttle halvings within one second. Use
`scheduleWithFixedDelay` for anything that acts on the cluster.

**A one-replica (RF=1) topic is a free lever for anything that reads MinISR state.** ISR ==
minISR by construction, so it is "AtMinISR" with no broker stopped and nothing offline:
`kafka-topics --create --topic solo --replica-assignment 1,2,3` puts one on every broker.
`./pr13/run.sh reset` deletes it.

## PR #13 x PR #9 — the throttle adjuster and the throttle-aware strategy together

`pr13x9/README.md` has the arms, the three cases and every number. What is worth reusing:

**Converging moves onto one broker: displace off it, then rebalance with `destination_broker_ids`.**
`pr13x9/run.sh` takes every `hot` replica off broker 3 (5 unthrottled reassignments, ~5 s). A
ReplicaDistributionGoal rebalance with `destination_broker_ids=3&concurrent_partition_movements_per_broker=5`
then moves 3-4 of them back at once, so they all share broker 3's follower throttle. A low declared
`NW_IN` for that one broker (`pr13x9/capacity-x9.json`) makes its headroom small without touching the containers.

**A broker's real network rate: read its NIC, not Kafka.** `pr13x9/nic.py` samples
`/sys/class/net/eth0/statistics/{rx,tx}_bytes` in each `cclab-kafka*` container every 3 s. It covers
produce, replication, reassignment and consumer traffic, and it is how "over capacity" was measured.

**The START reset can restart brokers, and that pollutes the next measurement.** `topics.sh` restarts
them when Kafka 3.7.2 leaves log-dir moves pending. For minutes after, replicas catch up unthrottled and
producers retry in bursts: Cruise Control read one `hot` partition at ~1.8 MB/s instead of ~0.5. Wait for
0 under-replicated partitions, re-elect, and settle before measuring (`pr13x9/run2.sh`'s `restore`).

**After a stop, an unfinished move can complete unthrottled.** The executor removes the throttles first,
so a stalled `hot` move finishes in a second at ~190 MB/s. Measure a stalled arm only up to the stop
(`pr13x9/report.py`).

## PR #8 — which disks are in the cluster model, and whose capacity is counted

[imans777/cruise-control#8](https://github.com/imans777/cruise-control/pull/8). The
narrative, the four builds and every measured number are in `pr8/README.md`; what
follows is the part worth reusing.

**A disk in the capacity config that Kafka does not have is a one-line lever.** Add a
log dir to a broker's `DISK` map that is not in its `log.dirs`
(`pr8/capacity-phantom.json` adds `/var/lib/kafka/d5` to broker 1) and point an overlay
at the file. No cluster change, no restart of anything but Cruise Control. On a build
without PR #8 that disk is modelled `ALIVE` with its full declared capacity and zero
replicas, which makes it the most attractive destination on the broker — so it is also
the cheapest way to get a *deliberately impossible* intra-broker plan out of any build.

**An execution onto a log dir that does not exist is safe to run, and moves nothing.**
`ExecutorAdminUtils.executeIntraBrokerReplicaMovements` catches
`LogDirNotFoundException` from `alterReplicaLogDirs` and marks the task aborting, then
dead, so there is no hang and no partial state — unlike the "replica that stays
reachable and never arrives" case, which has no timeout. Pick the plan so that *every*
task targets the phantom disk (`remove_disks` on the one log dir whose replicas are all
movable) and the scenario costs nothing to reset: measured, 6 tasks dead in 60 s at
concurrency 1, layout byte-identical afterwards.

**The 100%-on-failure report is not intra-vs-inter and not PR-specific — it is also
reached when a task never starts.** The PR #2 notes record `DEAD` being credited as
finished for a *stopped* move; the same two lines
(`numFinishedIntraBrokerPartitionMovements()` = `COMPLETED + DEAD + ABORTED`, and
`updateDataMovement` crediting the bytes in the `DEAD` branch) make a move that was
rejected by the broker in its first millisecond report as `6/6 (100.00%) ... 386/386
(100.00%) MB have been moved`. Never read the progress line as evidence that bytes
moved; read `deadIntraBrokerPartitionMovement` in the verbose executor state **while
the execution runs**, or the placement afterwards.

**To test a failed log dir that the capacity config does not list, fail it FIRST.** A
*live* log dir missing from the capacity config makes `ClusterModel.createReplica`
throw `Missing disk information for disk ... on broker ...` on every build, which is a
different and pre-existing error. Once Kafka reports the dir with an error it holds no
replicas, so nothing is placed there and the model reaches the branch under test.
Order: `./faildisk.sh 3 d4`, then switch to the capacity file without `b3/d4`, then
restart CC (`./pr8/run.sh 6` does exactly this).

**Sizing a capacity file so that a goal's limit becomes decisive.**
`IntraBrokerDiskCapacityGoal#initGoalState` compares a broker's disk load with
`capacity x disk.capacity.threshold`, so to make the dropping of a failed disk's
capacity change the outcome you need a declared capacity that sits between the two
loads. `pr8/capacity-tight-b3.json` shows the arithmetic: per-disk capacities must
still clear each disk's OWN utilization x threshold (`d1` holds 1663 MB, so it cannot
be declared below ~2080), and only the broker-level sum has to be tight. Brokers 1 and
2 stay at 10000 per disk as the control, since the check is per broker.

**`./pr8/check.py` is reusable for any disk-model question.** It takes the capacity
config that CC actually loaded (from `cc/.running-pr8`), the log dirs Kafka actually
reports (`kafka-log-dirs --describe`, including the `error` field), and the model CC
actually built (`/load?populate_disk_info=true`), and prints the three side by side per
log dir — `config / kafka / model` — with the broker's capacity against the sum of the
disks Kafka has alive. `--json f` saves everything the report was built from and
`--from f` re-renders it later with no cluster involved, which is how a run survives
the disk being restored.

**An inter-broker model has NO disks, so no disk-level scenario can be driven through a
non-disk endpoint.** `Broker`'s constructor sets `_diskByLogdir =
Collections.emptySortedMap()` unless `populateReplicaPlacementInfo` is true, and only
four requests pass it true: `rebalance?rebalance_disk=true`, `remove_disks`,
`demote_broker?brokerid_and_logdirs=`, `load?populate_disk_info=true`. Everything else
-- plain `rebalance`, `add_broker`, `remove_broker`, `fix_offline_replicas`,
`proposals` -- cannot see a log dir at all. It is visible in any goal error from such a
request: `Broker[id=3,rack=r3,state=BAD_DISKS,replicaCount=18,logdirs=[]]`. The diskless
model still knows a broker is `BAD_DISKS` and which replicas are offline (that is
cluster metadata), so "does CC know the disk died" and "does CC know what it cost" are
two different questions.

**On `stacked`, a failed disk makes a default-goals inter-broker rebalance impossible.**
The offline `big` replicas are RF=3 across all three racks, so `RackAwareGoal` has
nowhere to put them and the request is a 500 -- and `excluded_topics=big` does not help,
because offline replicas are relocated regardless of topic exclusion. To get an
inter-broker plan while a disk is failed, drive `hot` (RF=2) through
`goals=ReplicaDistributionGoal&skip_hard_goal_check=true` after
`pr29/displace.py`, which is what `pr8/exec-interfail.sh` does.

**`max.active.user.tasks=30` belongs in every overlay.** The default is 5 and counts
recently COMPLETED tasks, so the fifth or sixth request of a scenario comes back as
HTTP 500 "There are already 5 active user tasks, which has reached the servlet
capacity" -- which reads exactly like a rejected parameter. Every pr1/pr2/pr10 overlay
sets it; the pr8 overlays did not at first, and a three-request scenario lost two
requests to it.

**Size a replication throttle from the replica's MEASURED size.** The `6 x C x W` floor
tells you the rate; the replica's size tells you the duration, and on this rig those
diverge: a `hot` replica designed at 65 MB was found at **214 MB** because the Kafka
3.7.2 retention stall had been re-triggered by the broker restarts that
`./faildisk.sh restore` performs. Run `clear_retention_stall` (or read
`kafka-log-dirs`) before computing a throttle, or an interruption window planned for
40 s will not be where you expect it.

## PR #7 — an intra-broker disk band of its own

[imans777/cruise-control#7](https://github.com/imans777/cruise-control/pull/7).
`pr7/README.md` is the narrative; this is the index.

```bash
./pr7/run.sh                 # the scenarios, numbered
./pr7/run.sh 3               # 3 is the headline; 9 is the sweep
./pr7/cc.sh pr 1.1 1.4       # any (build, disk.balance.threshold, intra) cell
./pr7/plan.py diff A B       # are two captured plans the same plan?
```

Two builds, `base` = current upstream main `3cb54bb0` and `pr` = the same two commits
rebased onto it. Every scenario is a **dry run** — the PR changes a threshold the
analyzer reads, so the proposal is the whole story and the layout is never touched.

Headline, on `stacked`, producers stopped:

| | intra plan | `disk.balance.threshold` |
|---|---|---|
| base, `disk=1.4` | 6 moves, 3342 MB, `FIXED` | 1.4 — inter-broker loose too |
| pr, `disk=1.1` + `intra=1.4` | **the same plan, byte for byte** | 1.1, the shipped default |
| base, `disk=1.1` | 2 moves, 1104 MB, `VIOLATED` | 1.1 |
| pr, `disk=1.4` + `intra=1.1` | **the same plan, byte for byte** | 1.4, left loose |

and with `intra` pinned, `disk.balance.threshold` swept 1.1 → 1.4 → 2.0 gives one
plan three times: the intra goal no longer reads it at all.

Three things this PR's run added to the rig:

**One overlay, two thresholds, substituted.** `pr7/overlays/*.template.properties`
carries `@DISK_THRESHOLD@` / `@INTRA_LINE@` / `@CAPACITY@` and `pr7/cc.sh` renders it
into a per-cell `pr7/runs/overlay-<side>-<disk>-<intra>-<cap>.properties` (see the
bookkeeping note at the end of this file for why per-cell and not one file). A PR *about* two interacting config values
needs a cell per pair, and eight near-identical overlay files is how that goes wrong.
`cc.sh` also **refuses to put an intra threshold on the base build** — an unknown key
in a CC properties file is accepted and silently dropped, so that run would look like
it proved independence while proving nothing.

**`pr7/plan.py` — five readings are the plan.** `numIntraBrokerReplicaMovements`,
`intraBrokerDataToMoveMB`, the set of `(topic, partition)` in `proposals`, every
`loadAfterOptimization[].DiskState[logdir].DiskMB`, and both goal statuses. The
per-disk figures matter because an intra-broker *proposal* never names a log dir, so
`loadAfterOptimization` is the only place the resulting layout appears. Each capture
records the build and both thresholds from `cc/.running-pr7`, and `diff` prints a NOTE
when the two captures saw a different cluster, so a drifted A/B cannot be read as a
finding. Note that an **inter-broker** response has no `DiskState` at all — the model
has no disks — so the digest falls back to the broker row.

**The declared-capacity lever used for an INTER-broker question.** `stacked` is
replica- and space-symmetric, so `DiskUsageDistributionGoal` is `NO-ACTION` at every
threshold and the "does the new key leave the inter-broker goal alone?" half has
nothing to measure. `pr7/capacity-b1-8000.json` declares broker 1 at 8000 MB per disk,
lifting its `DiskPct` to 6.95% against a 5.98% mean — outside the 1.1 band
[5.44, 6.51], inside 1.4's [3.82, 8.13] — so the goal is `FIXED` with 3 `hot` moves at
1.1 and `NO-ACTION` at 1.4, with the intra key provably inert across both. This joins
the three capacity levers already written up (reshaping headroom, phantom disks,
`tightcap` downward).

**A goal status can be `VIOLATED` on the very plan that a looser threshold calls
`FIXED`.** Scenario 9 sweeps the intra threshold with `disk.balance.threshold` pinned:
1.3 and 1.35 produce the *same six moves and the same final layout*, reported
`VIOLATED` and `FIXED` respectively. The status is a statement about whether the final
layout is inside the band, not about whether the goal did all it could — so "how many
moves did it make" and "did it succeed" are independent readings and a scenario must
capture both. On this cluster the disk that decides it is **d2, on its lower bound**:
broker 1's mean is 553.6 MB, the band floor is 404.1 MB at 1.3 and 379.2 at 1.35, and
d2's six `hot` replicas total 389.5 MB. The crowded disk everyone looks at (d1) is
inside the band either way.

## `apis.sh` trusted a `main` branch nobody fast-forwards

`plan/api_diff.py`'s `base_rev` tried `main` then `origin/main` and took the **first**
that resolved. The lab's local `main` is a pointer in `cruise-control-main` that no
script updates: on 2026-10-23 it sat **19 commits behind** `origin/main`, and
`./apis.sh` answered PR #7 — two commits touching four files — with **11 endpoints and
194 changed files**, which reads exactly like a sprawling PR rather than a stale ref.
Fixed to take the *latest* of `main`, `origin/main` and `upstream/main` by
`git merge-base --is-ancestor`; `BASE=<ref> ./apis.sh` still overrides. Re-checked
against PR #8 (`b2bea48e..0114606a`, unchanged).

The general form of the trap: **every lab script that says "main" has to say which
main.** `REPO_MAIN` in `lib.sh` points at the `cruise-control-main` worktree, so
`BASELINE=1 ./start-cc.sh` builds whatever that worktree's `main` happens to be
checked out at too. A PR tested against the wrong baseline is a silently wrong A/B,
which is why PR #7 got its own `cc-pr7-base` worktree pinned to `origin/main` rather
than reusing `REPO_MAIN`.

## One shared overlay file makes "what is running?" unanswerable

`pr7/cc.sh` first rendered its threshold template into a single
`pr7/runs/overlay-active.properties` and recorded only `<side> <disk> <intra> <cap>`
in `cc/.running-pr7`. Both are wrong in the same way: the **next** cc.sh overwrites
the one overlay, so the file no longer describes the CC that is actually serving, and
the stamp cannot be cross-checked against anything. On 2026-10-23 that produced ten
minutes of forensics — `cc/.running-pr7`, the overlay, the merged properties file and
the per-cell `.out` files each told a different story about which thresholds :9090 was
answering with, because `nohup ... > "$OUT"` **truncates** a log that the dying
previous CC still holds open, so a log's tail can be the *previous* process's shutdown
lines while its head is the live one's banner.

Fixed three ways, worth copying into any new per-PR `cc.sh`:

* **one overlay per cell**, `overlay-<side>-<disk>-<intra>-<cap>.properties`, so the
  file that a running CC was started with is never overwritten;
* **the stamp records the overlay path, the log path and the pid**, not just the cell;
* the "in force" report prints the **last** definition of each key (the repo's own
  `config/cruisecontrol.properties` sets `disk.balance.threshold` too, and printing
  both reads like a contradiction) and the live pid with its start time.

The ground truth, when a stamp is ever in doubt, is the process itself:

```bash
pid=$(pgrep -f KafkaCruiseControlMain | head -1)
ps -o lstart= -p $pid                       # when it actually started
lsof -p $pid -a -d 1 | awk 'NR>1{print $NF}'  # which .out it is writing -> which cell
```

## `nohup ... &` is not enough to keep Cruise Control alive — use `./detach.py`

Every `cc.sh` in this lab started Cruise Control with
`nohup "$LAB/start-cc.sh" > "$OUT" 2>&1 &`. That makes it ignore SIGHUP but leaves it
in the **process group of the shell that launched it**, so anything signalling that
group stops it. On 2026-10-23 a CC started that way went down fourteen minutes later,
mid-session, with nobody asking: the log ends in a clean
`Shutting down Cruise Control...` / `Cruise Control shutdown completed` sequence, there
is no `hs_err_pid*`, and the disk had 25 GB free. **A graceful shutdown with no
request behind it means a signal, not a crash** — which is worth knowing because it
looks exactly like a crash until you read the log.

`./detach.py <logfile> <command> [args...]` double-forks with `setsid()` between, so
the process gets a session of its own and only a signal aimed at its own pid can stop
it. It returns as soon as the first child is forked, so no `&` is needed:

```bash
REPO="$REPO" OVERLAY="$ACTIVE" python3 "$LAB/detach.py" "$OUT" "$LAB/start-cc.sh"
```

`pr7/cc.sh` uses it. Worth copying into the other `cc.sh` scripts and `start-cc.sh`
callers. Verify with `ps -o pid=,ppid=,pgid= -p <jvm pid>`: a detached JVM shows
**ppid 1** and a pgid that is not the calling shell's (`ps -o pgid= -p $$`).

**And `pgrep -f KafkaCruiseControlMain` matches two processes**, the `bash`
`kafka-cruise-control-start.sh` wrapper and the JVM it spawns, so
`pgrep ... | head -1` can record the wrapper's pid — which is gone a moment later and
makes a recorded pid look wrong. Use `pgrep -f 'java.*KafkaCruiseControlMain'`.

## Two sessions in this lab silently steal each other's Cruise Control

The rig assumes one driver. Three shared resources break when there are two, and all
three fail *quietly*:

* **`pkill -f KafkaCruiseControlMain`** — every `cc.sh` starts with it, and it matches
  **any** session's CC, not just the caller's. `detach.py` does not help: a new session
  is not a signal to a process group, it is a signal to that exact pid.
* **`cc/cruisecontrol-lab.properties`** — `start-cc.sh` writes the merged config to this
  one path for every build. Two `start-cc.sh` runs in the same second leave a file that
  is part one overlay and part the other.
* **`cc/.running-build` / `cc/.running-<pr>`** — written by *your* `cc.sh`, and nobody
  updates them when another session wins :9090. They keep naming your cell while
  someone else's build answers.

Measured on 2026-10-23, mid-session: `pr26/` appeared at 09:29 while a PR #7 run was
waiting on CI. At 09:41 a PR #7 `cc.sh` reported `:9090 answering after 8s` and wrote
its stamp — and the JVM actually holding :9090 was the other session's PR #26 build
with `pr26/capacity-nojbod.json`, which declares **one** log dir per broker. The next
`rebalance?rebalance_disk=true` came back 500 with

```
IllegalStateException: Missing disk information for disk /var/lib/kafka/d4 on broker
Broker[id=3,rack=r3,state=ALIVE,replicaCount=1,logdirs=[/var/lib/kafka/d1]]
```

which reads exactly like a broken capacity file or a dead broker — Kafka was healthy and
reporting four log dirs on all three brokers throughout.

**The stamp cannot answer "whose CC is this?"; the process can.** A CC's stdout is the
per-cell `.out` its own `cc.sh` redirected it to, so the path names the owner:

```bash
pid=$(pgrep -f 'java.*KafkaCruiseControlMain' | head -1)
lsof -p "$pid" -a -d 1 | awk 'NR>1{print $NF}'     # .../pr26/runs/logs/... -> not yours
```

`pr7/plan.py` now **refuses to capture** unless that path is under its own
`pr7/runs/logs/`, which is the cheap version of the rule this file already states for
A/B labels: never trust a label, assert the build. Worth adding to every PR's driver.

The honest conclusion for a shared lab: a capture's provenance has to be checked from
the process, and a long run should expect to lose :9090 and re-claim it. Cross-check a
suspicious result against the capture's own recorded build and its timestamp — the PR #7
captures were all taken 08:14-08:52 and the other session's first CC log is 09:21:34,
which is what established that none of them were contaminated.

## `start-cc.sh` was writing Cruise Control's log into the worktree, not the lab

Fixed 2026-10-23, and worth knowing because it cost a detour on PR #26: this file
used to state that `kafka-cruise-control-start.sh` "prepends
`-Dkafka.logs.dir=$LOG_DIR` either way". **On current `main` it never does.** Upstream
`aaf355da` ("Introduce CRUISE_CONTROL_ env vars") reads our `KAFKA_LOG4J_OPTS` through
the `CRUISE_CONTROL_LOG4J_OPTS` alias, so the lab's log4j config IS used — but `LOG_DIR`
there only names the console-output file and the GC log. Our log4j config resolves
`${sys:kafka.logs.dir:-./logs}`, the launcher ends in `cd $REPO`, so
`kafkacruisecontrol.log` landed in **`<worktree>/logs/`** for every build this rig has
started. Nothing here looks there, which made a DEBUG line that was being written
faithfully look like a line that was never logged.

`start-cc.sh` now passes the property itself:

```bash
export KAFKA_LOG4J_OPTS="-Dlog4j.configurationFile=file:$LOG4J -Dkafka.logs.dir=$LOG_DIR"
```

Check it with `ps -ax -o command | grep KafkaCruiseControlMain | tr ' ' '\n' | grep logs.dir`.
Old files are still sitting in the worktrees (`builds/cc-pr*/logs/`); the appenders are
size-capped by `cc/log4j2-lab.properties`, so they are bounded, not a repeat of the
30 GB incident.

## "No violation reported" has four meanings — only one of them is a verdict

For any PR that touches the anomaly detector, an empty `recent*Violations` in
`/state?substates=anomaly_detector` can mean:

1. the goal was evaluated and the cluster is within band — the only real "quiet";
2. the detector skipped the check by design (e.g. PR #26's JBOD gate);
3. the goal never ran: `WARN Skipping ... because load completeness requirement is not
   met` — `meetCompletenessRequirements(goal.clusterModelCompletenessRequirements())`
   is `validWindows(cluster, minMonitoredPartitionsPercentage).size() >=
   minRequiredNumWindows`, and a **distribution** goal asks for
   `num.partition.metrics.windows` valid windows where a **capacity** goal asks for 1.
   So in one cycle the capacity goal is evaluated and the distribution goal is skipped;
4. no detection cycle has happened yet (the detector also skips when the model
   generation has not changed).

This is not hypothetical: PR #26's threshold-multiplier scenario first "passed" in
state 3. **Assert the reason, not the absence** — `pr26/anomalies.py` is the pattern
(exit code per reason, plus the detector's own last log line). Two practical notes:

* The distribution-goal skip is **intermittent for minutes after every Cruise Control
  restart**, and the lab runs `NoopSampleStore`, so every restart starts the aggregator
  empty. `/state` meanwhile says `numMonitoredWindows: 5, monitoringCoveragePct: 100.0`,
  because that field is the size of `validPartitionRatioByWindows`, not the valid-window
  count the goal is tested against. Budget 6-8 minutes, not 100 seconds.
* A dry run issued before the first window exists answers **HTTP 500
  `NotEnoughValidWindowsException ... Window index (current: 0, oldest: 0)`**, which
  reads like a broken build. Call `wait_model_ready` first in every scenario that asks
  for a plan.

The same skip exists on `main` for inter-broker detection goals
(`GoalViolationDetector`, "Skipping goal violation detection for {} because load
completeness requirement is not met"), so it is inherited behaviour, not something a
PR introduced — but it does mean detection fires in some cycles and not others, and the
only signal is a WARN.

## Never edit a `run.sh` while one of its scenarios is running

`bash` reads a script by byte offset as it executes, so editing the file under a
running scenario makes it resume at the wrong place. Seen on 2026-10-23 as
`./pr26/run.sh: line 350: t: command not found` printed after a scenario had already
printed its verdict — the scenario itself was fine; the edit landed mid-run.

## `/state`'s `recent*Violations` is a HISTORY list, not "what this cycle found"

`recentGoalViolations` / `recentIntraBrokerGoalViolations` (and the other
`recent*` lists) are the detector's retained history. A scenario that fails a disk
and then reads them gets a violation that was detected *before* the disk failed and
concludes the opposite of the truth — that happened on 2026-10-23 in PR #26's
scenario 12. **For "what did the detector do just now?", grep the log by time**, the
way `pr26/run.sh` s12 does:

```bash
from=$(date "+%Y-%m-%d %H:%M")      # before the action
...
awk -v f="$from" '$0 >= "["f' logs/kafkacruisecontrol.log | grep -E '<the decision>'
```

## `wait_model_ready` is not enough before asking for a PLAN — add `modelcheck.sh`

Twice in one afternoon a dry run and then a real execution came back with **0 moves
and an unchanged balancedness score on a visibly imbalanced cluster**, because one
partition reported `DISK = 0` in Cruise Control's model (the Kafka 3.7.2 stale
per-logdir metric). The effect is not just "a smaller disk": the per-broker mean
drops with it, the band narrows in absolute terms, and then **every candidate move
of a 555 MB replica overshoots the destination bound, so the goal proposes nothing**.
It looks exactly like "the goal is broken" or "the threshold is wrong".

`./modelcheck.sh` names it in one line (`partitions with DISK = 0 in the model:
big-0 (leader 1)`), and bouncing that partition's leader clears it within a metric
window. `pr26/run.sh` now has a `modelok` helper that blocks until the model agrees,
called by every scenario that asks for a plan. Worth copying into other PR drivers.

Also note the reverse direction: a **reset** (`topics.sh --no-prefill`, i.e. a batch
of log-dir moves) is what tends to produce the stale metric, so the check belongs
*after* the reset, not once at the start of a session.

## Probing a throttle with `grep MB/s` matches `throttle.sh`'s own help text

`./throttle.sh` with no argument prints a menu containing `2 MB/s`, `5 MB/s`,
`20 MB/s`, so `./throttle.sh | grep -q 'MB/s'` is **true on an unthrottled cluster**.
A scenario that waited for a throttle that way killed Cruise Control before the
throttle was ever set and reported a clean pass. Count the config instead:

```bash
docker compose exec -T kafka1 /opt/kafka/bin/kafka-configs.sh --bootstrap-server kafka1:9092 \
  --describe --entity-type brokers | grep -c 'replica.alter.log.dirs.io.max.bytes.per.second='
```

## Per-PR playgrounds of 2026-10-26 and the shared kit `prkit.sh`

Nine playgrounds were built in one session, strictly one PR at a time on the lab:
`pr15/ pr30/ pr4/ pr5/ pr6/ pr11/ pr18/ pr20/ pr24/`. Each has the same interface:

```bash
./pr<N>/run.sh          # the scenarios, numbered, one line each (what, ~minutes, EXECUTES / INTRUSIVE)
./pr<N>/run.sh K        # run one; it switches :9090 to the cell it needs by itself
./pr<N>/cc.sh <cell>    # put that build/overlay on :9090;  ./pr<N>/cc.sh  says what is serving
```

They all source **`prkit.sh`** (after `lib.sh`, with `PRN=<N>`), which turns this file's lessons
into functions so no driver re-learns them:

* `cc_start <cell> <repo> <overlay> [log4j]` -- detached start (detach.py), **one `.out` per start**
  (`pr<N>/runs/logs/cc-<cell>-<YYYYmmdd-HHMMSS>.out`: detach.py opens with O_TRUNC, so a fixed name
  per cell erases the previous start's lines -- fatal for a restart-recovery PR), stamp with pid.
* `cell` / `assert_cell` -- which of THIS PR's cells serves :9090, read from the JVM's stdout path
  (`lsof -p <pid> -a -d 1`), never from a stamp. `cc_term` (timed SIGTERM) and `cc_kill9` refuse to
  signal a Cruise Control that is not this PR's.
* `fetch` (dry runs, polls while 202), `get`, `execute_once` (exactly one POST), `exec_state`,
  `wait_idle`, `warm`, `modelok`, `log_offset`/`log_since`, `inflight` (--list sentinel),
  `throttles`, `leaders`, `futures`, `order_diff`.
* `baseline_report` / `reset_lab` -- the clean START baseline every PR starts from and leaves: 3
  brokers, executor idle, no reassignment, no throttle (replication, default or log-dir), no failed
  disk, no future, no `lab-pr<N>-*` topic, placement = START, **replica order = designed**, preferred
  leaders. `reset_lab` does only what its checks ask for: an ORDER-only difference (a demotion) is a
  zero-data reorder + elect; only a placement difference runs `topics.sh --no-prefill` +
  `clear_retention_stall` (which restart brokers).

Traps hit while building them, each fixed in the kit:

* **`lib.sh` sets errexit + pipefail**, so `pid=$(pgrep ... | head -1)` on an idle lab, or any
  `grep` that legitimately matches nothing inside a pipeline, kills the script SILENTLY. Every such
  call is `{ grep ... || true; }`. `exec_state` printed `UNREACHABLE` twice for the same reason.
* **0 valid windows right after an execution.** Sampling pauses during an execution; one longer than
  the 5 x 20 s history leaves the model empty, and the next POST answers 500
  `NotEnoughValidWindowsException ... only 0 valid windows` for ~15-30 s -- while `wait_model_ready`
  (the /state monitor counters) already says ready. Gate a follow-up execution on a DRY RUN of the
  same request answering 200.
* **`pgrep -f '<script> N'` matches the waiting loop's own command line**, so "wait until the script
  is gone" never ends. Append an `EXIT <rc>` line to the run's log and wait for that instead.
* **An orphan from 2026-10-13 still polls /state every 15 s**: `bash /tmp/pr3-wait.sh` (pid 31823,
  script deleted, failing on a Python SyntaxError every 15 s, writing 13 MB). It is why
  `kafkacruisecontrol-request.log` shows a `state?substates=monitor` GET every 15 s with nobody
  driving the lab. Harmless; kill it if the noise matters.

## PR #15 -- persisted execution state and recovery after a restart

`./pr15/run.sh` (11 scenarios), `./pr15/cc.sh pr|resume|noop|altpath|base|basebad`, `./pr15/state.py`.
Full results in `pr15/README.md`; A/B base is `b2bea48e` (not fc85868e). Facts worth keeping:

* **A crash is A/B'd on ONE wreck**: kill once, start the BASE on it first (it ignores the file), then
  the PR cell with `KEEP_STATE=1`. Two separate crashes never land at the same moment.
* The recovery/cleanup lines are OPERATION_LOG lines: they reach the per-start console `.out` and
  `logs/kafkacruisecontrol-operation.log`, never `kafkacruisecontrol.log`.
* `demote_broker` submits all its reorders in ONE batch, and with `auto.leader.rebalance.enable=true`
  (60 s here) Kafka itself finishes a demotion's leadership phase once the reorders are done -- so an
  interrupted demotion needs CC back within ~60 s for resume to have anything to do.
* A SIGTERM during the LEADERSHIP phase exits in ~7 s and runs the PR's retain branch; during the
  INTER-broker phase it takes ~30 s (the pre-existing `Executor.shutdown` deadlock) and the file is
  a crash leftover.
* A move frozen with a 0 rate stays in flight indefinitely: the lever for "a move still running
  across restarts" (`freeze` in pr15/run.sh). Freeze it only when Kafka's `--list` shows it, not when
  the state file says IN_PROGRESS -- a small move finishes in between.
* The persisted proposal JSON stores replicas as `{"brokerId": n}` objects, not ints.

## PR #30 -- replication throttles that hang the executor or are left behind

`./pr30/run.sh` (11 scenarios, `SIDES=pr|base`), `./pr30/cc.sh pr|base`, `./pr30/pair.py`,
`./pr30/race.py`, `./pr30/fighter.sh`. Full results in `pr30/README.md`; A/B base is `fc85868e`.
Facts worth keeping:

* **Only the scratch pair moves.** `topic_configuration?topic=lab-pr30-.*&replication_factor=3&
  goals=RackAwareGoal` adds a broker-3 replica to `lab-pr30-fast` (5 records) and `lab-pr30-slow`
  (~146 MB). `fast` finishes in the first progress check, so its clear runs while `slow` still moves:
  the window for every race. The gate wants exactly 2 moves and `rates[none]
  replicas[lab-pr30-slow:99:2]`; `99:2` is a foreign marker that every clear must leave alone.
* **Interrupting a chain leaves `fast` at RF3** and the gate then refuses: `./pr30/pair.py repin`
  then `clean` (which re-plants `99:2`).
* **Read-backs on 3.7.2:** a TOPIC `*.throttled.replicas` DELETE reads back clean on the FIRST read; a
  BROKER rate DELETE reads back stale and is retried 10 s later. Only a broker rate can be fought
  (`fighter.sh` re-adds broker 1's rate every 3 s from inside `kafka1`, stopped by a stop file).
* `race.py <offset> <action> <regex>...` fires stop / `kafka3` down / SIGTERM / kill -9 on the
  executor's own log line. Guessing the timing with a sleep misses windows this narrow.
* Stopping `kafka3` mid-move makes CC's broker-3 describe time out after ~50 s, not at once.
* The base's read-back backoff doubles with no cap (10..160 s), so after the operator fixes things
  the base still waits out a read it already scheduled: 173-182 s, against 41 s on the PR.
* SIGTERM during the inter-broker phase: the base is cut off by `KafkaCruiseControl.shutdown()`'s
  30 s join with ProposalExecutor asleep in `ReplicationThrottleHelper.waitForConfigs`; the PR
  finishes in 27.7 s, about 10 s per throttled broker.

## Fix 1 -- the kept follower and the follower throttled-replica list

Cruise Control puts every old and new replica of a moving partition on BOTH
`*.replication.throttled.replicas` lists; Kafka's own `kafka-reassign-partitions` puts only the
replicas being added on the follower list (`calculateFollowerThrottles`, 3.7.2). "Fix 1" (planned for
PR #30, 2026-11-02) does what Kafka's tool does. `./fix1/kept_follower.py` tests it with no Cruise
Control: `fix1-p` [1,2] -> [1,2,3] written at 1 MB/s, `fix1-q` (400 MiB) copied [1,3] -> [1,2] into
broker 2, broker 2 (the kept follower, never the active controller) paused 40 s, then watched.

| run | lists | the low throttle | broker 2 after the unpause |
|---|---|---|---|
| `cc` | old+new on both | follower on 2 and 3: 1 MiB/s | out of the ISR 180 s later, 46 -> 136 MB behind (catch-up 0.49 MB/s, the copy into 2 the other 0.52) |
| `fix1` | follower = added only | follower on 2 and 3: 1 MiB/s | back in the ISR in 11 s |
| `fix1 --leader-rate 1048576 --rate 104857600` | follower = added only | leader on 1: 1 MiB/s | out 180 s later, 70 -> 177 MB behind (0.37 MB/s; the two copies 0.31 + 0.39) |

* Fix 1 frees the kept follower from its OWN broker's follower quota -- the pattern a large
  production cluster showed. It does nothing for the leader side: the leader's quota is per partition, cannot
  exempt one follower, and counts the in-sync replication too, so a leader throttle below the
  in-sync traffic plus the catch-ups strands every replica behind (run 3). That needs PR #13's
  floor (fix 2), not a list change.
* Before the pause the in-sync replication alone filled the 1 MiB/s quota: the copy into 2 ran at
  0.1 MB/s under `cc` against 1.0 MB/s under `fix1`; in run 3 both copies sat near 0.
* The CLI calls stall while a broker is paused (the admin client picks the paused node), so the
  `paused` rows are sparse and run 3's pause lasted ~65 s. The ISR after the unpause is what counts.
* `kafka-reassign-partitions --cancel` clears the topics' throttled-replica configs itself
  ("Clearing topic-level throttles"); the script then deletes the topics and exactly the broker rate
  keys that are set, and prints what is left over.

### With Cruise Control (experiment-all `b2db4814`, 2026-11-03, `./pr13/run.sh 15` and `17`)

- **Fix 1 in an execution** (s15, adjuster on, `replication_throttle=6291456`): while 'lagt' moved, its lists were
  `L 0:1,0:2,0:3,1:1,1:2,1:3,2:1,2:2,2:3 | F 0:1,1:1,2:1` -- only broker 1 (the replicas being added) on the follower list,
  not broker 3, whose replica of one partition the move keeps.
- **Fix 2, the leader minimum**: broker 2's leader throttle went 6.0 -> 23.6 MB/s at the first adjuster run = 3 new replicas
  x 2 x 2.6 MB/s + 3 in-sync followers x 2.6 MB/s (15.6 without the in-sync term). With broker 3 paused for 45 s ten seconds
  into the moves (`STARVE_MODE=pause STARVE_WHEN_MOVING=1 STARVE_AT=10 STARVE_SECS=45 POST_DELAY=1`): all 3 of broker 3's replicas
  out of the ISR 16 s after the unpause, back within the next sample (<= 32 s) while the moves still ran (done 3 min later);
  broker 2's leader minimum 23.6 -> 31.5 MB/s while they lagged (each lagging replica 2 x w), back to 23.6 once in sync. The
  MinISR brake halved brokers 1, 2 (follower) and 3 meanwhile -- the "brake the others" pattern fix 3 is about.
- A 0.05-core CPU cut of broker 3 (the old s15) no longer knocks it out of the ISR at these rates; use `STARVE_MODE=pause`.
- **Bug 3** (s17, rewritten to move a small topic 'clr' -- a leadership-only trigger does not work: Kafka's own preferred-leader
  rebalancing fixes the swapped order before CC looks, and CC answers "already satisfied"): v2clear -> "Removed the
  replication throttles found before the execution: the throttled rates of brokers [3] and the throttled replicas of topics
  [stale]" before "Starting 3 inter-broker partition movements"; v2 (default) -> 'stale' keeps `L 0:1,0:2 | F 0:1,0:2`.
- Host load matters: with a game at 420% CPU (load ~50) every admin call took ~60 s and the first s15 failed in setThrottles
  (TimeoutException reading the starved broker's configs); #30's sweep then removed all its throttles. Check `uptime` first.

### Fix 3 -- slow down the broker that is behind (experiment-all `8d4dc8e7`, 2026-11-03)

- Same s15 pause of broker 3 (kept follower) as above: the brake now changed ONLY broker 3 ("based on its replicas of
  (At/Under)MinISR partitions being out of sync (leader: 6291456 -> 3145728, follower: 6291456 -> 3145728)"); brokers 1 and 2 kept
  climbing (b2 leader 31.5 -> 63 -> 126 MB/s). Before fix 3 the same run halved b1's leader and b2's follower too. b3 back in the ISR
  23 s after the unpause, moves done in 234 s, nothing left behind.
- The admission hold-back ("starting no new inter-broker replica movement to or from brokers [..]") is only exercised when a move is
  pending while a broker is behind; covered by ExecutionTaskManagerTest, not seen in these runs (all moves start at once).
- Lab traps for "a broker behind", all paid for on 2026-11-03:
  - a pause longer than `broker.session.timeout.ms` (9 s) FENCES the broker: its replicas are then offline, and partitions with
    offline replicas are excluded from the brake by design -- the brake only acts in the window after the unpause, while the
    broker is alive and catching up;
  - if the fenced broker is a NEW replica of an in-progress move, upstream CC kills the task ("Killing execution for task ...
    because the new replica {Broker: 3} is down") and stops the execution with a rollback (s15d) -- timing-dependent;
  - a follower throttle set by hand (1 MiB/s, 8-14 MB/s of writes) did NOT push an in-sync follower out, even after a 7 s gap
    (`STARVE_MODE=throttle`, `LAGW=1`); the lab's disks catch up within seconds.
- New s15 knobs: `STARVE_BROKER`, `CONC`, `LAGT_ASSIGN` (e.g. `2,2,2`), `DEST` (`destination_broker_ids`), `LAGW=1` (busy
  non-moving topic on [2,3]), `STARVE_MODE=throttle`.

## PR #15 x PR #30 -- the two stacked, and the restarts between them

`./pr15x30/run.sh` (12 scenarios, `CELLS=wired|both|p30|p15`), `./pr15x30/cc.sh x|xr|w|wr|p30|p15|p15r`,
`./pr15x30/recov.py`. Full results in `pr15x30/README.md`. `x` = the stack `lab/pr15x30` (`builds/cc-pr15x30`),
`w` = stack + local wiring `lab/pr15x30-wired` (`builds/cc-pr15x30w`); `r` suffix = resume on. Facts worth keeping:

* **Each PR covers the other's documented hole, and the hand-off between them leaks.** #15 closes #30's crash
  gap, #30 fixes #15's startup wedge on a cluster default; but #30's retained throttles live in memory while #15
  deletes its file at the execution's end, and #15's startup cleanup skips dead brokers for good. Stacked: 3 of
  11 scenarios dangle (broker 3's rate); wired (`AppliedThrottles` persisted as `<state file>.throttles`, the
  recovery cleanup routed through it): 0 of 11.
* **The VERDICT line counts a leftover state file or `.throttles` file as dangling** -- the next start acts on it.
* **`recov.py` reads the start's console `.out`**, which is where #15's OPERATION_LOG and `LAB-EXECUTOR-*` lines go.
* **A mid-move SIGTERM exceeds the 30 s shutdown join on 3 brokers** in 3 of 5 measured runs (30.5 s cut off; two
  left slow's topic entries). Not a stack effect: each broker DELETE pays ~10 s on 3.7.2, serially.
* **The first read-back after a broker rate DELETE can be `source=DEFAULT_CONFIG` with the STALE value** --
  accepted as removed by #30's lower-precedence rule. So `pr30/fighter.sh` only produces a fight when that first
  read is the `DYNAMIC_BROKER_CONFIG` kind; scenario 12 is a race (fought on `x`, not on 2 runs of `w`).
* **Stopping kafka3 while a pair move is rolled back leaves `b3/d1/lab-pr30-slow-0.<uuid>-stray`** (renamed at its
  restart, never deleted); `pr15x30/run.sh`'s reset removes `lab-pr*-stray`.
* `run.sh` and `cc.sh` were swapped by rename (`os.replace`) while a scenario ran: bash keeps reading the old inode,
  so a running driver is not corrupted. Editing in place would be.

## PR #4 -- `destination_broker_ids` honoured by replica swaps

`./pr4/run.sh` (10 scenarios), `./pr4/cc.sh pr|base`, `./pr4/skew.py`, `./pr4/stray.py`. Full results
in `pr4/README.md`; A/B base is `b2bea48e`. Facts worth keeping:

* **A swap-only imbalance is built from DECLARED capacity**, not data: `skew.py plan` writes a
  capacity file that puts b1 over the `DiskUsageDistributionGoal` band, b2 under, b3 inside, and
  makes every one-way move of the big scratch replica overshoot. The load must be frozen
  (`stop-load.sh`) or sizes drift past the ~60 MB margins; `skew.py verify` checks the model first.
* **The lab log4j file appender drops TRACE.** Its `BurstFilter level=WARN` rate-limits everything at
  WARN or below to 20/s, so goal TRACE floods lose lines silently. `pr4/log4j2-swaps.properties` has
  it removed; copy that when you need complete TRACE.
* Inter-broker swap TRACE: `Trying to apply legit and self-satisfied swap (a-0<->b-0, 1<->2, SWAP)`.
* `goals=...` with `ignore_proposal_cache=true` is a 400.
* With the load frozen the model gate passed ~36 s after a fresh CC start (20 s windows).
* **Tiered brokers (S11-16, `pr4/tiers.py`):** `destination_broker_ids` only filters move TARGETS; with
  broker 1 at 1/10 the network capacity and `dest=2,3`, 2 of 6 `hot` replicas stay on it (capacity goal
  stops under 80%, distribution goals balance PERCENT, ReplicaDistributionGoal is capacity-blind).
* **A capacity file must list every broker explicitly**, not rely on `-1`: `modelcheck.sh` asks `/load`
  with `allow_capacity_estimation=false`, which 500s on default-resolved brokers and makes `modelok` spin.
* `remove_broker` on this 3-broker lab always 500s (RackAwareGoal): RF3 `big`/`__consumer_offsets`.

## PR #5 -- RF decrease with offline replicas or lagging followers

`./pr5/run.sh` (8 scenarios), `./pr5/cc.sh base|pr`, `./pr5/rf.py`, `./pr5/expect.py`, `./pr5/lag.sh`,
`./pr5/evac.py`. Full results in `pr5/README.md`; A/B base is `b2bea48e`. Facts worth keeping:

* **A lagging (online, out-of-ISR) follower on demand** (`pr5/lag.sh`): 0 replication quota on every
  broker + `throttled.replicas=*` on ONE topic, a producer, then `docker pause kafka2` for 20 s (>
  the 9 s session timeout). In-sync replicas are exempt from the quota, so only that topic's b2
  replicas stay behind. Write the quota BEFORE the pause (a broker config write is routed to it).
* **Failing a disk with only scratch replicas on it** (`pr5/evac.py`): one log-dirs-only reassignment
  moves everything else off it first (141 MB on b1/d3, 12 s unthrottled), `faildisk.sh` fails it,
  restore moves it all back.
* **`-stray` dirs**: a replica removed while its disk/broker was away comes back as
  `<tp>.<uuid>-stray` and Kafka 3.7.2 leaves it on disk for good. `reset_lab` now deletes
  `lab-pr*-stray`; `b3/d3/idle-2.7d2cf05f...-stray` (4 KB, 2026-10-20) predates the playgrounds and
  was left alone.
* `topic_configuration` executes leadership reorders of unrelated topics along with the RF change
  when the leader goals are violated -- don't read "only the scratch topics moved" into it.
* `expect.py` compares the retained replica SET; the order after it is the leadership goals'.

## PR #6 -- `included_topics`

`./pr6/run.sh` (10 scenarios), `./pr6/cc.sh base|pr`, `./pr6/req.py`, `./pr6/plan.py`,
`./pr6/scratch.py`, `./pr6/snapshot.py`. Full results in `pr6/README.md`; A/B base is `b2bea48e`.
Facts worth keeping:

* **The A/B for a parameter the base rejects**: pair `included_topics=P` with the base's
  `excluded_topics=^(?!(P)$).*` -- it is what the feature replaces, and it produced the identical
  excluded set and plan for all 11 patterns tried.
* `pr6/plan.py assert-allowed <resp> <regex>` checks every proposal (replica AND leadership-only)
  full-matches; `pr6/snapshot.py save/diff` proves an execution touched only those partitions.
* Offline replicas are relocated whatever the topic exclusion says, on `fix_offline_replicas` and a
  plain `rebalance` alike (pre-existing).
* On 3 racks every `remove_broker` is a RackAwareGoal 500; useful only for its error text and the
  `Optimization options: [excludedTopics=[...]` INFO line in the console `.out`.
* macOS `wc -c` pads its number with spaces -- strip it before `tail -c +N`.

## PR #11 -- `OneReplicaPerPartitionMovementStrategy`

`./pr11/run.sh` (11 scenarios), `./pr11/cc.sh pr|prdef|base`, `./pr11/watch.py`, `./pr11/scratch.py`,
`pr11/LabReassign.java`. Full results in `pr11/README.md`; A/B base is `b2bea48e`. Facts worth keeping:

* **Watching Kafka's side at 1 s**: `pr11/LabReassign.java` (an Admin client run as a single-file Java
  launch on the PR build's `dependant-libs`) prints replicas / adding / removing / ISR / leader;
  `watch.py` merges it with the dirs on disk and can FIRE a command on a Kafka-side trigger
  (`first-reassign`, `step2`, `adding2`), so a stop or kill lands in a chosen step.
* On 3 brokers the only proposal that adds two replicas at once is RF1 -> RF3 via
  `topic_configuration&goals=RackAwareGoal` -- the vehicle for any "adds k replicas" test.
* **`max.active.user.tasks=30` in every overlay**: the default 5 counts recently completed tasks and
  turns the sixth request in a burst into a 500.
* **Test a driver per scenario, not only via `all`**: `all` calls `"s$n" || echo FAILED`, which turns
  errexit off inside the scenario and hides pipefail traps that `./run.sh N` hits.
* A DEAD task stops the whole execution; an ABORTED one (deleted topic) does not.

## PR #18 -- `excluded_topics` on `demote_broker`

`./pr18/run.sh` (10 scenarios), `./pr18/cc.sh pr|base|prtwo|basetwo`, `./pr18/expect.py`,
`./pr18/snap.py`. Full results in `pr18/README.md`; A/B base is `b2bea48e`. Facts worth keeping:

* `pr18/expect.py <snap> <resp> --broker N [--logdir D] --pattern RE|NONE [--follower-demotion]` predicts
  a demotion plan from a snapshot (demoted replica to the END, URPs skipped, followers only on request)
  -- 40+ PASS on both builds; use it for any demotion change.
* `pr18/snap.py save/diff/restore`: a demotion moves no data, so it is undone exactly by one
  reorder reassignment + preferred election; `restore` also drops `recentlyDemotedBrokers`.
* Two-step verification cells (`*two`) for any parameter that must survive the purgatory; resubmit
  with `review_id` ALONE.
* Identify a build by a class signature (`javap`), not by the cell's label.

## PR #20 -- brokers and disks in one rebalance

`./pr20/run.sh` (10 scenarios), `./pr20/cc.sh <side> plain|phantom|defaultgoals|scalar`,
`./pr20/pads.py`, `pr20/PreDir.java`. Full results in `pr20/README.md`; A/B base is `b2bea48e`.
Facts worth keeping:

* **Making "which dir did a new replica land in" mean something**: pads (`pr20/pads.py create 3`) make
  `d1` the fewest-logs dir on every broker = Kafka's default; `d1` holds `big`, so no plan picks it.
  Landed on `d1` = Kafka chose; elsewhere = the requested dir was honoured.
* **Kafka 3.7.2 remembers a dir set before the replica exists**: `alterReplicaLogDirs` returns
  `ReplicaNotAvailableException`, and the reassignment that follows still creates the replica there
  (`pr20/PreDir.java`, S1).
* A phantom dir in the capacity file (`capacity-phantom-all.json`) is how to make the broker REJECT a
  planned dir.
* `modelcheck.sh` now exempts `lab-prN-pad` zeros and accepts a declared-only EMPTY dir; it also
  `import re`s -- a NameError there was swallowed by `except Exception` and silently disabled the zero
  check (2026-10-26).
* Don't let a control scenario move replicas between a displacement and the scenarios that need it.
* **v2 (2026-10-29): `./pr20/cc.sh v2 <cell>`** = `builds/cc-pr20-v2` branch `pr20-fixes` (rebased + the review fixes).
  Scenario 11 calls the build's own package-private `ExecutorAdminUtils.setLogdirsOfReplicasToAdd` by REFLECTION
  (`pr20/GuardCheck.java`, classpath = the build's `libs` + `dependant-libs`) -- the way to test an executor helper
  against the real cluster without staging a stale plan.
* **Making a disk "almost full" without filling the host's disk**: declare it small in the capacity file. The `tight`
  cell declares b3:d1 at 1700 MB (1663 MB of `big`) and widens `disk.balance.threshold` to 2.0, so the disk goals empty
  b3:d1 and move a ~70 MB `hot` replica into it. Which replica lands there (an inter-broker immigrant or a native from
  d2) varies run to run; either way it must wait for the `big` replicas to leave.
* **Host `du` over-reports a log dir by ~25%** (b3/d1: 2085 MB on disk vs 1663 MB Kafka reports -- preallocated index
  files). Measure a dir against its declared capacity with `pr20/LogdirWatch.java` (describeLogDirs every 0.5 s).
* The lab brokers run `log.segment.delete.delay.ms=1000` (Kafka's default is 60000): a moved-off log leaves the disk
  ~1 s after Kafka stops reporting it.
* **Running `ExecutorTest`'s Testcontainers cases needs the lab's 7 containers STOPPED** (`docker stop`, then
  `docker start` brokers first): 3 more `apache/kafka:4.3.1` brokers do not fit next to them in the 6.8 GB VM.

## PR #24 -- execution-progress and self-healing metrics (JMX)

`./pr24/run.sh` (11 scenarios), `./pr24/cc.sh pr|base` (JMX 9099), `./pr24/watch.py`,
`pr24/jmx/Pr24Jmx.java`. Full results in `pr24/README.md`; A/B base is `fc85868e`. Facts worth keeping:

* **Reading CC's own sensors**: `JMX_PORT=9099` through `cc_start`; `Pr24Jmx dump` lists every
  `kafka.cruisecontrol:` attribute, `Pr24Jmx watch <ms>` streams a fixed set as TSV.
* **An idle `stop_proposal_execution` poisons the NEXT execution's tracker** (`_stopRequested` is only
  cleared at an execution's end): `Executor.replica-action-pending` reads 0 throughout it, on the base
  too. Never POST an idle stop before a scenario that reads executor gauges.
* **Self-healing per type at runtime**: `POST admin?enable_self_healing_for=<TYPE>` / `disable_...`;
  with `self.healing.enabled=false` in the overlay only the type you enable acts. A
  `TopicReplicationFactorAnomalyFinder` with target RF 2 and a scratch topic created RF1 (or RF3 with
  `min.insync.replicas=3` for an unfixable one) gives TOPIC_ANOMALYs on demand.
* **A parked log-dir move that the cancel trick does not clear**: restart the broker holding it
  (`unstick` in `pr24/run.sh`); `cc.sh` refuses to switch builds while the executor is busy.


## PR #9 -- the idle-side exception (review 6500892522)

`./pr9/run.sh` (1 scenario, both sides), `./pr9/cc.sh before|after`, `./pr9/scratch.py`, `./pr9/watch.py`. Results in
`pr9/README.md`. Facts worth keeping:

* **Two movements into one broker's follower throttle from different leaders, on 3 brokers**: RF1 -> RF3 of
  `[1]` and `[2]` via `topic_configuration&goals=RackAwareGoal`; both add a replica on broker 3.
  `PrioritizeLargeReplicaMovementStrategy` chained in front decides which is first (size, not execution id).
* **Time any PR #9 execution to mid-window** (`mid_window`): its write-rate cache is reset at the start of the
  inter-broker phase, and until the window's first sample every partition reads 0 B/s, so the first planning
  call admits everything. With 20 s windows and 10 s sampling that is up to half of all starts.
* **An admitted movement reaches Kafka 30-40 s later** (`ReplicationThrottleHelper` sets throttles ~10 s per
  broker on 3.7.2). Stop rules keyed on Kafka-side events must allow for it -- `watch.py --stop-after-start`.
* Scratch producers run as `cclab-pr9-prod-*` containers (`--cpus 0.3 --memory 350m`, like `load.sh`), a name
  `stop-load.sh`'s `cclab-prod-` filter does not match; `./pr9/run.sh cleanup` removes them.



## PR #35 -- the executor defers movements that would overflow a log dir

`./pr35/run.sh` (6 scenarios), `./pr35/cc.sh pr|base lab|mini-true|mini-over`, `./pr35/mini.sh`, `./pr35/mini.py`,
`pr35/DirSpace.java`. Results in `pr35/README.md`; A/B base is `f63d19c3`. Facts worth keeping:

* **This lab's log dirs all report the host's one volume** in `describeLogDirs` (KIP-827 totalBytes/usableBytes): 471,482 MB
  total, ~73,700 MB usable, on all twelve dirs. Anything that reads those numbers (PR #35's tracker does) sees ~398 GB "used"
  per dir. `java -cp '<cc>/cruise-control/build/dependant-libs/*' pr35/DirSpace.java localhost:19092` prints them.
* **A real per-dir filesystem, cheaply: the tmpfs mini cluster** (`pr35/mini/compose.yml`, project `cclab35`, ports
  29092-29094, 3 x `apache/kafka:4.3.2` x 3 dirs of 250 MB tmpfs). A dir that fills up really fails (`No space left on device`
  -> the dir offline), so "would the base have broken the disk?" is measurable, not inferred. Runs NEXT TO the lab (~650 MB of
  VM memory idle; tmpfs pages count against each container's `mem_limit`). CC reaches it through an overlay with
  `bootstrap.servers=localhost:29092,...` and its own capacity file. `mini.py layout` = one 1-partition topic per item, pinned
  and filled to an exact size; `mini.py watch` = `df` every 0.5 s. A stopped container loses its tmpfs: `mini.sh reset`.
* Kafka 4.3 deletes a replaced replica exactly `log.segment.delete.delay.ms` after the swap (dynamic cluster default honoured),
  and deleted topics keep their space for the same time -- wait for the `-delete` dirs before refilling.

## PR #40 -- `remove_disks` placed by the intra-broker goals

`./pr40/run.sh` (A/B: `base` = experiment-all 0f3cd2de on `builds/cc-ea-lab`, `pr` = ad9f60fc on `builds/cc-ea-lab-pr40`;
narrative and results in `pr40/README.md`). Three things the run taught that apply beyond the PR:

* **`reset_lab` does not restore everything an intra-broker execution moves.** `topics.sh --no-prefill` re-pins the 39
  designed replicas only. Internal topics (`__consumer_offsets`, `__CruiseControlMetrics`) and other PRs' scratch topics
  (`lab-pr37-*`) that a `remove_disks` or a `rebalance_disk` moved stay where they went, and the baseline report still says
  `placement = designed START`. Snapshot the broker first (`./pr40/disks.py <broker>`) and put them back with one
  intra-broker reassignment (`./pr40/restore_nondesigned.py` is the pattern), then `clear_retention_stall` again: those
  are log-dir moves too.
* **`pr3/after_exec.py` read the old `newReplicaLogdirs` list format.** #3's later rounds key it by broker id; zipping
  `newReplicas` with the dict paired each broker with a key, and every replica came out WRONG ("proposal said 2"). Fixed to
  read both formats. A verifier that says 0 of N is a reason to read its input before believing it.
* **A goal list that includes the usage or I/O goal needs all metric windows.** remove_disks on #40 answers HTTP 500
  `NotEnoughValidWindowsException` for ~2 min after a CC restart (1 valid window of 5) AND after any execution (3 of 5:
  windows that overlap the moves are not valid). Retry; `run.sh`'s `need` waits for 5 monitored windows, not valid ones.


## Demoting a disk with lagging followers -- `prdemote/`

`./prdemote/run.sh` (11 items), `./prdemote/cc.sh ea`, `./prdemote/show.py [resp]`. Results in `prdemote/README.md`.
Facts worth keeping:

* **Lagging followers chosen per replica, not per topic.** Use `follower.replication.throttled.rate=0` on the follower
  brokers and list only the chosen replicas in `follower.replication.throttled.replicas`, then pause each follower
  broker for 20 s in turn. Do NOT list the leader side: `leader.replication.throttled.replicas` blocks every lagging
  follower of that partition, including the ones that should catch up.
* **Keep the quota sensor busy.** From Kafka's `Sensor.checkQuotas`, a 0 quota is acceptable at a measured rate of 0, so
  a broker whose only throttled replicas are blocked should get one fetch per ~11 s window. This is reasoned, not
  measured. `lab-prdemote-pace` puts in-sync throttled bytes on brokers 2 and 3 (b1-led, so no leader change resets a
  follower's fetch state). List its replicas only AFTER they have rejoined the ISR, or they are blocked too.
* `skip_urp_demotion` / `exclude_follower_demotion` exist (OpenAPI spec and wiki) but cruise-control-ui has no field
  for them.

## Two Kafka versions: `./kver.sh` (added 2026-11-07 for the experiment-all vs Kafka 4.2.1 test)

`./kver.sh` shows which Kafka runs; `./kver.sh 4.2.1` / `./kver.sh 3.7.2` switch. Each version keeps its own data set (b1-b3,
`.env` with CLUSTER_ID + KAFKA_IMAGE, the stamps, the reporter jar); the other waits in `kdata/<version>/`. A first switch builds
the START layout (setup + topics.sh + __consumer_offsets). Results and traps: `experiment-all/k421/REPORT.md`, `PROGRESS.md`.

Traps paid for there:
- Docker Desktop can serve the OLD directory of a bind mount right after `mv` (a broker read the other set's meta.properties and
  refused to start); kver.sh waits until a throwaway container sees the new cluster id.
- A fresh cluster has no `__consumer_offsets` (drivers wait for 23 partitions) and none of the scratch topics old sessions left;
  other PRs' scratch topics change ReplicaDistributionGoal plans (pr13, pr13x9, pr24, pr29 preconditions).
- Scenarios leave state behind: an execution, rebalanced disks, pr2's 5 MB/s log-dir throttle (which holds retention while log-dir
  moves run), a self-healing CC (pr26 selfheal) that heals a START restore back. `experiment-all/k421/batch3.sh` resets all four.
- `pr13x9/run.sh restore` removes EVERY throttled-replica list (prdemote's and pr30's 99:2 markers included): put them back.
- Never edit a bash script while it runs (bash reads it by offset); `sed -i` is safe (new inode), an in-place editor is not.

### Named data sets and min ISR (2026-11-08, `experiment-all/minisr/`)

`./kver.sh 3.7.2-fresh` keeps a SECOND data set of one version (`<version>-<tag>`; `.env` `KAFKA_SET`, `lib.sh` `KSET`): a clean
3.7.2 for same-build A/Bs next to the main one. `./experiment-all/minisr/minisr.sh [1|2]` shows / sets the cluster min ISR (the lab's
RF-2 metrics topic keeps 1). Results: `experiment-all/minisr/REPORT.md`.

Traps paid for there:
- Item logs are named `-k<set>`: a rerun at another min ISR overwrote the earlier ones. `run.sh` now appends `$EA_LOG_SUFFIX`, and
  `minisr/m4.sh` sets it to `-minisr<N>`.
- Kafka 4.x with ELR refuses a per-broker `min.insync.replicas` and refuses REMOVING the cluster-level one: set it back to 1.
- CC caches each topic's min ISR for 12 h: restart CC after `minisr.sh`.
- At RF == min ISR a slow follower flaps in and out of the ISR every 15 s (frozen high watermark): a script that polls for "out of
  the ISR" can miss it for minutes (pr13 s9 `PRESTARVE_WAIT`), and prdemote can't build its "no follower in ISR" case.
- prdemote item 3 runs right after its cell's cold start: 500 NotEnoughValidWindows on every run. Warm the cell first.
- pr30 prep after a batch reset waits 600 s for a model no CC serves ("FATAL: cluster model not ready"): harmless, the item starts
  its cell afterwards.
