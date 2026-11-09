# Plan for experiment-all

The fork's PRs were each tested in this lab and submitted upstream separately; they stay as they are (before using
one, check it is at the latest version of its PR). experiment-all gathers them all on one branch, to run in production
-- "experiment-all" meaning both experimental and experimenting with them all.

The PRs carry integration notes (which PR is soft or hard dependent on which), so the order comes first:

> **Order confirmed 2026-10-30** (#20 dropped; #35 added, then removed again the same day: it has bugs to fix
> first; all decisions settled). Details, the
> integration commits between the PRs, the deferred items and decisions D1-D12 are in [INTEGRATION.md](INTEGRATION.md).
>
> A. disk planning: #3 → #8 → #10 → #7 → #1 → #16
> B. request scoping / placement: #4 → #6 → #12 → #34
> C. inter-broker throttling / scheduling: #25 → #30 → #5 → #13 → #9 → #11
> D. intra-broker execution: #2 → #26 → #17
> E. observability: #24 → #29
> F. recovery: #15
>
> 22 PR commits + 28 integration commits on top of upstream main f63d19c3 (29 notes; (Integration PR#17 -> PR#30)
> is folded into (PR#17)).

Once the order is confirmed, the procedure:

- Take the next PR in the order and commit its change as a single commit onto experiment-all, the message prefixed with
  the PR number, e.g. "(PR#15) Persist ...". Push the branch to the fork after every commit, so progress can be followed
  there.
- Then take that PR's integration notes with the PRs already on the branch. Whatever must be done goes in a new commit
  prefixed "(Integration PR#A -> PR#B) ...", applying what PR#A needs now that it sits on top of PR#B. The PRs need not
  be consecutive, so one PR can bring several such commits, one per earlier PR it integrates with. An integration note
  that is unclear or needs a decision goes to the maintainer. Always check the PRs already merged are fully integrated,
  and keep the integration changes small (an initial analysis up front saves interruptions).
- After each PR is on the branch, the tests must pass and the lab scenarios run against it. Scenarios may need updating,
  and integrations may need new ones: implement them and make them pass. Never remove the PR-alone scenarios, so each PR
  can still be tested alone. Run the tests and the lab in parallel to save time; re-running earlier PRs' scenarios is a
  judgment call.

Continue until every PR is on the branch, locally and on the fork. The branch then looks like this:

```git log
...
(PR#1) Support rebalance ...
(Integration PR#7 -> PR#10) handle that scenario
(Integration PR#7 -> PR#3) fix blah
(PR#7) Add intra.broker.disk.balance.threshold...
(Integration PR#10 -> PR#3) also do blah blah
(PR#10) Fix IntraBrokerDiskUsageDistributionGoal...
(PR#3) Show disk-level details...
main
```

Report progress and timings after every commit, so a divergence can be caught early. A failing CI run may be another
session's to fix: wait for it, and say so if it takes long. All PRs were rebased on main first, so use their latest
versions; some notes in INTEGRATION.md refer to that and are already fixed.

When it is done: put the lab on this branch and prepare final scenarios for a last manual test before production
(FINAL-SCENARIOS.md). Once that passes, `release.sh` packages a tar.gz of the cruise-control directory with its jars
built by `./gradlew jar copyDependantLibs`, without logs/, .git/ or lab files, so only the light tar file has to be
carried. Its files start with the directory `cruise-control-3.1.0-experiment-all-<yyyymmdd>/`.

Feedback from production is fixed here and shipped again. Find the PR closest to the issue. If the fix is scoped to one
PR, make it on that PR first, then update only that commit in experiment-all (locally and on the fork), so the structure
of the commits does not change. If it belongs to one or more integration notes, apply it in those commits; no PR needs
updating then.
