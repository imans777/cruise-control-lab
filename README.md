# Cruise Control lab

A local, reproducible lab for testing [Cruise Control](https://github.com/cruise-control-for-kafka/cruise-control)
changes on a real Kafka cluster: three KRaft brokers in Docker, each with several log dirs (JBOD), under steady
produce load, with Cruise Control running on the host on :9090. Every scenario of the
[imans777/cruise-control](https://github.com/imans777/cruise-control) fork's PRs, and of their integration branch
`experiment-all`, is here: the driver, the configs, and the measured results.

The lab does not run unit tests; CI does that. It does what CI cannot: real endpoints against a real multi-disk
cluster, scenarios the tests do not encode, the numbers in a response checked against the cluster, and every PR
A/B-tested against its exact merge base.

## What you need

- Docker with Compose v2 (`docker compose`). The scripts honor `DOCKER_HOST`. On macOS, the
  [Docker Desktop guide](HARNESS.md#docker-desktop-on-macos) covers VM controls and resource limits.
- About 25 GB of free disk for the default data set (`python3 plan/placement.py footprint` prints the exact
  figure), plus ~130 MB per Cruise Control build.
- JDK 17, Python 3 (standard library only), git, curl, nc, lsof.
- Network access to GitHub (builds are fetched by commit) and to Docker Hub (`apache/kafka:3.7.2`).

## Quick start

```bash
git clone https://github.com/imans777/cruise-control-lab.git && cd cruise-control-lab
cp local.env.example local.env   # optional: where builds go, which Gradle/JDK, ...

./setup.sh       # the cluster: 3 brokers x 3 log dirs, internal topics            ~1 min
./topics.sh      # topics, each replica pinned to its log dir, pre-filled            ~15-20 min
./load.sh        # steady producers
./status.sh      # cluster state; ./diskio.sh shows per-disk I/O and space

./pr18/run.sh    # a PR's scenarios, as a numbered list
./pr18/run.sh 1  # scenario 1 on the PR build, then on its merge base: both are built and started first
```

Some menus have a `prep` item that creates scratch topics, and a `cleanup` or `reset` item that puts the starting
layout back; their headers say so. `BASELINE=1 ./start-cc.sh` runs plain upstream main. `./stop.sh` stops
everything and keeps the data; `./stop.sh --wipe` deletes it.

## How it works

- **Scenarios.** Each `pr<N>/` holds one PR's scenarios: `run.sh` lists them as a numbered menu and runs one by
  number, `cc.sh <cell>` puts one build + config ("cell") on :9090, and `README.md` holds the measured results.
  Most PRs have a `pr` cell and a `base` cell (the PR's exact merge base), so every result is an A/B.
- **Builds.** `builds.tsv` pins every build a cell uses: a commit on the fork, sometimes plus a patch from
  `patches/`. A cell builds what it needs the first time it starts; `./builds.sh` lists the builds and their
  state, `./builds.sh <name>` makes one ahead of time. Builds live in `builds/` (gitignored) unless `local.env`
  says otherwise.
- **Configs.** A cell's overlay (`pr<N>/overlays/*.properties`) is appended to the build's own
  `config/cruisecontrol.properties`, so the last definition wins and nothing in the build is edited.
- **Data profiles.** `plan/placement.py` defines the topics and where every replica starts (`PROFILE=coexist` by
  default). `./topics.sh --no-prefill` restores that starting layout after a scenario changed it.

`HARNESS.md` is the reference: driving the rig, the facts it established about Cruise Control and Kafka 3.7
JBOD, and a section per PR. `AGENTS.md` is the brief for an AI assistant driving the lab.

## Safety

- Scenarios are dry runs unless the menu marks them **EXECUTES**; those move data on the lab cluster only.
- `remote/remote.sh` connects a lab build, read-only, to a real cluster you reach through `ssh -D`. Its settings
  stay in gitignored files. A `dryrun=false` request sent through it **would move data on that cluster**.
  See [switching remote targets and builds](#switching-remote-targets-and-builds).
- `setup.sh`, `start-cc.sh` and `builds.sh` refuse to start below a free-disk floor; `./disk.sh` shows where the
  space went.

## Switching remote targets and builds

1. Once the executor is idle, stop the remote instance with `./remote/remote.sh 4`.
2. Set `BOOTSTRAP_IP` for the new cluster. Run `./remote/remote.sh 5` to regenerate
   `remote/capacity.json`. Startup reuses that file if it already exists. Set `NW_KBPS`
   for the target when probing, since Kafka cannot report its network capacity.
3. Select the target's `remote/remote.properties` and its own state files before starting with
   `./remote/remote.sh 1`. The example disables startup recovery. If you enable recovery,
   a checkpoint left over from the previous cluster can trigger an execution on the wrong target.

If the local and remote Cruise Control instances share a build, stop both before rebuilding its jars.
Remote status shows the Git revision recorded in `remote/.running-build` at the last start.
For a UI-only update, copy the built assets into the existing `UI_DIST` directory. The remote
container bind-mounts that directory. If you replace the directory itself, recreate the container
to pick up the new mount.

## Scenarios

`#N` is the fork PR [imans777/cruise-control#N](https://github.com/imans777/cruise-control/pulls); each PR's body
links its upstream twin.

| Dir | PR | What it tests |
|---|---|---|
| `pr1/` | #1 | `destination_broker_ids` scopes a disk rebalance; running it broker by broker |
| `pr2/` | #2 | stopping an intra-broker execution mid-move (rollback), and brokers that do not answer |
| `pr3/` | #3 | disk-level detail in `rebalance_disk` / `remove_disks` results, checked against the cluster |
| `pr4/` | #4 | `destination_broker_ids` honoured by replica swaps |
| `pr5/` | #5 | RF decrease with offline replicas or lagging followers |
| `pr6/` | #6 | `included_topics`, the inverse of `excluded_topics` |
| `pr7/` | #7 | an intra-broker disk balance band of its own |
| `pr8/` | #8 | capacity-config disks Kafka does not have, and a failed disk's capacity |
| `pr9/` | #9 | the throttle-aware movement strategy's idle-side exception |
| `pr10/` | #10 | `IntraBrokerDiskUsageDistributionGoal`'s busy loop and one-way swaps |
| `pr11/` | #11 | `OneReplicaPerPartitionMovementStrategy` |
| `pr13/` | #13 | the concurrency adjuster adjusting the replication throttle |
| `pr13x9/` | #13, #9 | the throttle adjuster and the throttle-aware strategy together |
| `pr15/`, `pr15v2/`, `pr15gaps/` | #15 | persisted execution state: crashes, restarts, resume, recovery |
| `pr15x30/` | #15, #30 | #15 stacked on #30: does anything dangle across restarts? |
| `pr16/` | #16 | `IntraBrokerDiskIORateDistributionGoal` (the lab's first PR; driven by `bench.sh`, `trials.sh`) |
| `pr17/` | #17 | changing a running execution's throttles |
| `pr18/` | #18 | `excluded_topics` on `demote_broker` |
| `pr20/` | #20 | brokers and their disks in one rebalance |
| `pr24/` | #24 | execution-progress and self-healing metrics over JMX |
| `pr25/` | #25 | batching the throttle config RPCs |
| `pr26/` | #26 | intra-broker goal violation detection, self-healing, log-dir throttling |
| `pr29/` | #29 | in-flight movement progress and stalled-movement alerts |
| `pr30/` | #30 | replication throttles that hang the executor or are left behind |
| `pr35/` | #35 | deferring movements that would overflow a log dir (own tmpfs mini cluster: `pr35/mini.sh`) |
| `pr37/` | #37 | `MinTopicLeadersPerBrokerGoal` holds what a request cannot fix |
| `pr38/` | #38 | concurrent partition movements per log dir |
| `pr39/` | #39 | a disk rebalance queued after a rebalance |
| `pr40/` | #40 | `remove_disks` placed by the intra-broker goals |
| `pr41/` | #41 | `topic_configuration` reports the load before the RF change |
| `prdemote/` | #18 | demoting a disk whose leaders have lagging followers |
| `fix1/` | - | Kafka only: can a kept follower that fell out of the ISR catch up under a throttle? |
| `experiment-all/` | all | the integration branch: every PR's scenarios against it (`run.sh`), integration scenarios (`s*.sh`), the final manual pass (`FINAL-SCENARIOS.md`), Kafka 4.2.1 (`k421/`) and min ISR 2 (`minisr/`) reports, and the notes on how the branch was built |

## Layout

```text
README.md  HARNESS.md  AGENTS.md         quick start / reference / brief for AI assistants
setup.sh topics.sh load.sh start-cc.sh   the shared rig (lib.sh holds the common settings)
status.sh diskio.sh disk.sh modelcheck.sh throttle.sh faildisk.sh stop.sh ...
builds.sh builds.tsv patches/            Cruise Control builds (made into builds/)
cc/  config/  plan/                      shared CC config, broker config, scenario planning
prkit.sh                                 helpers the per-PR drivers share
pr<N>/  prdemote/  fix1/  experiment-all/  scenarios, one directory per PR
remote/                                  read-only CC against a real cluster
kver.sh                                  switch the cluster between Kafka versions
engine.sh  limits.sh                     Docker Desktop on macOS: VM control and resource caps
```

Outputs of runs go to `runs/` directories and `logs/`, both gitignored.
