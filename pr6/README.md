# PR #6 on the JBOD lab -- `included_topics`, the inverse of `excluded_topics`

[imans777/cruise-control#6](https://github.com/imans777/cruise-control/pull/6) head `bf58b2c7`, base
`b2bea48e` (`builds/cc-pr10-base`). Run 2026-10-26, 16:55-17:03 (8 min, `./pr6/run.sh all`).

## Drive it

```bash
./pr6/run.sh             # the scenarios
./pr6/run.sh N           # N on the base, then the PR (SIDES="pr" for one side); needs prep once
./pr6/run.sh all         # prep, base 1-8 + 10, S9 on both with one failed disk, PR 1-8 + 10, cleanup
./pr6/run.sh cleanup     # delete lab-pr6-t01..t12, back to START
./pr6/cc.sh base|pr
```

**INTRUSIVE:** S9 fails one log dir with no internal or `big` replicas (here b2/d2: six `hot`
partitions + two scratch) and restores it (restarts that broker). S10 EXECUTES on the PR, scratch
topics only.

## The A/B

On the base any request carrying `included_topics` is a 400 `Unrecognized endpoint parameters`, so
every PR request `included_topics=P` is paired with the base's equivalent
`excluded_topics=^(?!(P)$).*` -- the same set must come out by another road. 12 scratch topics
(`lab-pr6-t01..t12`, RF2 on brokers 1, 2) put broker 3 below the `ReplicaDistributionGoal` band, so
plans have real work in them. `pr6/req.py` sends every request in a fresh HTTP session.

## Results

| # | scenario | PR `bf58b2c7` | base `b2bea48e` |
|---|---|---|---|
| 1 | endpoints | accepted by `proposals`, `rebalance` (incl. `rebalance_disk`), `add_broker`, `remove_broker`, `fix_offline_replicas`, `topic_configuration`; still 400 on `remove_disks`, `demote_broker`, `load` (as is `excluded_topics` on `remove_disks`) | 400 everywhere |
| 2 | validation | with `excluded_topics` (any case, even empty, even `dryrun=false`) -> 400 `mutually exclusive`, executor untouched; empty / bare key -> 400 `cannot be empty`; `(` -> 400 `Unclosed group`; `INCLUDED_TOPICS` accepted (names are case-insensitive); repeated key -> first value wins, silently; `included_topics= ` (a space) -> **200, every topic excluded, empty plan** | -- (the `excluded_topics` analogues: repeated key first-wins, empty = exclude nothing) |
| 3 | regex semantics, 11 patterns | full match (`ho` -> nothing), case-sensitive (`HOT` -> nothing, `(?i)HOT` -> `hot`), alternation, classes, `.*` -> **0 excluded (overrides the `__.*` default)**, `__CruiseControlMetrics` movable | **identical** to the PR for every pattern (same excluded count, same moves) through the workaround |
| 4 | proposal cache | included requests computed fresh; the next plain `/proposals` still excludes only `__.*` | same |
| 5 | CONTROL, no `included_topics` | unchanged | -- |
| 6 | real imbalance, replica AND leadership moves | every proposal inside the pattern (`lab-pr6-t0[1-4]`, `hot`, with `destination_broker_ids=3`, via `add_broker`) | same, via the workaround |
| 7 | JBOD `rebalance_disk=true` | 19 intra moves unrestricted; `big` -> 6; `hot`, `__consumer_offsets` -> 0 | identical |
| 8 | `remove_broker brokerid=3` | every variant 500 `RackAwareGoal` (3 racks, RF3 topics); `RemoveBrokersRunnable` logs the inverted set (16 excluded for `hot`, 0 for `.*`, 17 for a non-match) | identical messages |
| 9 | FAILED b2/d2 | `included_topics=lab-pr6-none` (matches nothing): `fix_offline_replicas` AND a plain `rebalance` **still relocate all 8 offline replicas** (`hot`, `t08`, `t12`) | identical through the workaround (offline replicas ignore topic exclusion) |
| 10 | **EXECUTE** `rebalance?included_topics=lab-pr6-t0[1-6]` | dry run all inside the pattern; executed in 18 s; Kafka: **exactly t01..t06 changed** (6 of 35 snapshotted partitions) | 400; 0 partitions changed |

## Verdict: PASS

`included_topics` is exactly the `excluded_topics=^(?!(P)$).*` workaround made first-class, on
every endpoint that takes `excluded_topics`, and it restricts a real execution in Kafka. Points for
the docs or a follow-up, none blocking:

* **A pattern that matches nothing is silent (S2, S3).** `nosuchtopic`, a typo, or a single space all
  turn the request into an empty plan with HTTP 200. The empty-string check does not trim. A 400 (or a
  WARN) when the pattern matches no topic would catch the typo.
* **"Only these topics move" has two exceptions the docs should name:** offline replicas are always
  relocated (S9 -- as with `excluded_topics`), and on `topic_configuration` the requested topic's RF
  change happens even when it is not included (S1: `included_topics=hot` still adds a replica to
  `lab-pr6-t01`).
* It also overrides the `__.*` default: `included_topics=.*` makes internal topics movable. Intended
  per the javadoc, worth a sentence in REST-APIs.md.

## Lab notes

* macOS `wc -c` pads with spaces: `tail -c "+$(wc -c < f)"` fails (`illegal offset -- +   40545`).
  Fixed in `pr6/run.sh` and `pr20/run.sh` with `| tr -d " "`; `log_offset` in the kit already strips.
* Base and PR plans without the parameter differ in move counts (13 vs 9): two CC processes, a broker
  restart (S9's restore) in between -- model drift, not the PR. Compare within a side.
