# PR #18 on the JBOD lab -- `excluded_topics` on `demote_broker`

[imans777/cruise-control#18](https://github.com/imans777/cruise-control/pull/18) head `15977e0f`, base
`b2bea48e` (`builds/cc-pr10-base`). Run 2026-10-26, 18:12-18:22 (10 min, `./pr18/run.sh all`).

## Drive it

```bash
./pr18/run.sh             # the scenarios
./pr18/run.sh N           # N on the PR, then the base (SIDES="pr" for one side)
./pr18/run.sh all         # PR 1-9, PR two-step 10, base 1-6 + 9, base two-step 10, reset_lab
./pr18/cc.sh pr|base|prtwo|basetwo      # *two = two.step.verification.enabled=true
```

**INTRUSIVE:** S8 EXECUTES a partial demotion of broker 1 (leadership and replica order only, no
data) and restores it exactly (`pr18/snap.py restore`, which also drops the demotion history); S9
briefly reorders `idle-0` and `big-0`. Every dry run is checked by `pr18/expect.py`, which predicts the
plan from a snapshot taken seconds before. `pr18/cc.sh` checks the jar, not the label: the PR's
`PreferredLeaderElectionGoal` has a 4-arg constructor, the base's does not.

## Results

| # | scenario | PR `15977e0f` | base `b2bea48e` |
|---|---|---|---|
| 1 | broker 1 demotion, `excluded_topics=hot` | 7 proposals (10 without), no `hot` partition touched; `expect.py` PASS | 400 `Unrecognized endpoint parameters` |
| 2 | CONTROL without the parameter | 10 proposals, internal topics demoted too (summary still lists them as excluded) | identical |
| 3 | regex: `hot\|__.*`, `hot\|idle\|big`, `ho`, `nosuchtopic`, empty, `.*`, `skip_urp_demotion=false`, `EXCLUDED_TOPICS` | 3 / 4 / 10 / 10 / 10 / **0** / 7 / 7 -- the pattern REPLACES `__.*`, full match, an empty or non-matching pattern demotes everything, name case-insensitive; 8/8 PASS | 400 each |
| 4 | follower reorders (`exclude_follower_demotion=false`) without / with `big` | 11 / 9, PASS | 11 / 400 |
| 5 | DISK demotion (`brokerid_and_logdirs`) d1..d4, each without and with its first topic excluded, + followers | 10/10 PASS (e.g. d2 4 -> 1 with `hot`; d1 1 -> 0 with `big`) | plain ones identical, the rest 400 |
| 6 | errors | bad regex 400 `Unclosed group`; no target 400; bad logdir 500 (pre-existing) | 400 (unknown parameter) / same controls |
| 7 | EXECUTE with `.*` excluded | `Goals ... are already satisfied`; no execution; `recentlyDemotedBrokers` absent | -- |
| 8 | **EXECUTE** partial demotion (`hot\|__.*` excluded, followers on) | dry run PASS; executed in 9 s: exactly `big-0`, `big-2`, `idle-0`, `idle-1` changed, no `hot`, no internal topic, 0 placement changes, no futures; still so after Kafka's 60 s auto leader rebalance; `recentlyDemotedBrokers: [1]` | -- |
| 9 | CONTROL `rebalance?goals=PreferredLeaderElectionGoal&excluded_topics=idle\|big` | still proposes `big-0`, `idle-0` -- excluded_topics ignored there | identical |
| 10 | two-step verification | the purgatory stores `excluded_topics=hot\|__.*`; resubmitted by bare `review_id` after approval -> 3 proposals, PASS; `review_id` + another parameter -> 400 | 400 at submission |

## Verdict: PASS

The parameter does exactly what the PR says on broker and disk demotions, leaders and followers, dry
run and execution, and through two-step verification; without it nothing changes. Notes:

* **A partial demotion is recorded as a full one (S8).** After demoting broker 1 with `hot` excluded,
  broker 1 still leads `hot` but is in `recentlyDemotedBrokers`; a later
  `demote_broker?brokerid=2&exclude_recently_demoted_brokers=true` then refuses to move 4 leaders onto
  broker 1 (they come back as no-op `[2,1] -> [2,1]` proposals). Defensible, but worth a sentence:
  either document it or don't record a demotion that excluded topics.
* **Empty or non-matching pattern demotes everything, internal topics included** (S3) -- because the
  pattern replaces `__.*`. `excluded_topics=` behaves like "no exclusion at all", which is the opposite
  of what a reader of the request might expect.
* `rebalance?goals=PreferredLeaderElectionGoal` still ignores `excluded_topics` (S9, both builds) --
  pre-existing, now inconsistent with `demote_broker`.
* Pre-existing, both builds: the summary's `excludedTopics` lists `__*` on a plain demotion even though
  those partitions ARE demoted (S2).

## Lab notes

* `review_id` must be the ONLY parameter of the resubmission (`ParameterUtils.reviewId`): the stored
  request supplies `dryrun`, `json`, `excluded_topics`.
* Kafka's `auto.leader.rebalance.enable` (60 s) does not undo a demotion: the demoted replica is moved
  to the END of the list, so the new first replica IS the preferred leader.
