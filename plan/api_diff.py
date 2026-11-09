#!/usr/bin/env python3
"""Which REST APIs does a PR change?

Answered from the repo itself, never from a hand-written list, so it keeps working
for the next PR. Cruise Control's OpenAPI spec is the map:

  yaml/base.yaml                 /remove_disks -> endpoints/removeDisks.yaml
  yaml/endpoints/<stem>.yaml     the method (get:/post:), every query parameter,
                                 which of them are `required: true`, and which
                                 response files the endpoint returns
  yaml/responses/<stem>.yaml     response schemas, which reference each other --
                                 so clusterModelStats.yaml reaches an endpoint
                                 only through optimizationResult.yaml (transitive)

A changed file is attributed to an endpoint by:

  endpoints/<stem>.yaml                  that endpoint, directly
  <X>Parameters.java, <X>Runnable.java   the endpoint whose stem matches <X>
  responses/<stem>.yaml, response/<X>.java
                                         every endpoint that can return it -- SHARED:
                                         a change there reaches endpoints the PR never
                                         mentions (OptimizationResult is returned by 8)

Direct hits are what to test; shared-only hits are regression surface. Changed files
that map to neither are printed as such rather than silently dropped -- a goal or a
model class has no endpoint of its own, and pretending otherwise would hide it.

Usage (normally through ../apis.sh):
    python3 plan/api_diff.py [--tsv] [REPO] [BASE]
"""
import os
import re
import subprocess
import sys

LAB = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
YAML = "cruise-control/src/main/resources/yaml"


def git(repo, *args):
    p = subprocess.run(["git", "-C", repo, *args], capture_output=True, text=True)
    return p.stdout


def base_rev(repo, given=None):
    """The merge base, not `main` itself: the PR branch may carry upstream merges
    (PR #3 does), and diffing against main's tip would then report every file that
    main changed since the branch point as if the PR had touched it."""
    if given:
        return given
    # Take the LATEST of the candidate merge bases, not the first that resolves.
    # The lab's `main` branch is a local pointer that nobody fast-forwards: on
    # 2026-10-23 it sat 19 commits behind origin/main, and preferring it made a
    # 2-commit PR report 11 endpoints and 194 changed files -- a wrong answer
    # that reads exactly like a huge PR. Whichever base is a descendant of the
    # other is the right one; `git merge-base --is-ancestor` decides it.
    best = None
    for ref in ("main", "origin/main", "upstream/main"):
        mb = git(repo, "merge-base", "HEAD", ref).strip()
        if not mb:
            continue
        if best is None:
            best = mb
        elif subprocess.run(["git", "-C", repo, "merge-base", "--is-ancestor", best, mb],
                            capture_output=True).returncode == 0:
            best = mb
    return best or "HEAD~1"


def parse_endpoint(path):
    txt = open(path).read()
    method = "GET" if re.search(r"^\s{2}get:", txt, re.M) else "POST"
    params, order, cur = {}, [], None
    for ln in txt.splitlines():
        m = re.match(r"\s*-\s+name:\s*(\S+)", ln)
        if m:
            cur = m.group(1)
            params[cur] = {"type": None, "required": False}
            order.append(cur)
        elif cur:
            t = re.match(r"\s*type:\s*(\S+)", ln)
            if t and params[cur]["type"] is None:
                params[cur]["type"] = t.group(1)
            if re.match(r"\s*required:\s*true", ln):
                params[cur]["required"] = True
    return method, params, order, set(re.findall(r"responses/([\w.]+\.yaml)", txt))


def catalog(repo):
    y = os.path.join(repo, YAML)
    base = open(os.path.join(y, "base.yaml")).read()
    eps = {}
    for m in re.finditer(r"^\s{2}(/\w+):\s*\n\s+\$ref:\s*'endpoints/([^#']+)#", base, re.M):
        path, stem = m.group(1), m.group(2)
        f = os.path.join(y, "endpoints", stem)
        if not os.path.exists(f):
            continue
        method, params, order, resp = parse_endpoint(f)
        eps[path] = {"stem": stem[:-5], "method": method, "params": params,
                     "order": order, "responses": resp, "why": [], "touched": []}
    # Responses reference other responses; close over that or every stats change
    # looks like it belongs to no endpoint at all.
    rdir = os.path.join(y, "responses")
    refs = {f: set(re.findall(r"responses/([\w.]+\.yaml)", open(os.path.join(rdir, f)).read()))
            for f in os.listdir(rdir) if f.endswith(".yaml")}
    for ep in eps.values():
        seen, stack = set(), list(ep["responses"])
        while stack:
            r = stack.pop()
            if r in seen:
                continue
            seen.add(r)
            stack.extend(refs.get(r, ()))
        ep["responses"] = seen
    return eps


def touched_params(repo, base, stem):
    """Parameters whose yaml changed, and which of them are brand new.

    The diff is walked with the current `- name:` in hand, because a changed
    description is three context lines away from the name it belongs to."""
    d = git(repo, "diff", f"{base}..HEAD", "--", f"{YAML}/endpoints/{stem}.yaml")
    cur, touched, new = None, [], set()
    for ln in d.splitlines():
        if ln.startswith(("+++", "---", "@@", "diff ", "index ")):
            continue
        body = ln[1:] if ln[:1] in "+- " else ln
        m = re.match(r"\s*-\s+name:\s*(\S+)", body)
        if m:
            cur = m.group(1)
            if ln.startswith("+"):
                new.add(cur)
        if ln[:1] in "+-" and cur and cur not in touched:
            touched.append(cur)
    return touched, new


def camel(snake):
    head, *rest = snake.split("_")
    return head + "".join(w[:1].upper() + w[1:] for w in rest)


def params_in_code(diff, params):
    """Parameters a java diff touches, for the case the spec did not change.

    /load is the example that forced this: the PR rewrote how LoadRunnable honours
    populate_disk_info without editing load.yaml, so a spec-only check would have
    generated a bare `/load` -- a command that cannot see the change it is meant
    to test. Hunk lines are matched against each parameter's three spellings:
    populate_disk_info, populateDiskInfo, POPULATE_DISK_INFO."""
    body = "\n".join(ln for ln in diff.splitlines()
                     if ln[:1] in "+-" and not ln.startswith(("+++", "---")))
    hits = []
    for name in params:
        for form in (name, camel(name), name.upper()):
            if re.search(rf"\b{re.escape(form)}\b", body):
                hits.append(name)
                break
    return hits


# Real parameters, but meaningless in a generated probe: a schema dump instead of a
# response, an impersonation that needs a trusted proxy, a review id that does not
# exist yet, or a free-text field.
SKIP_IN_QUERY = {"get_response_schema", "doAs", "review_id", "review", "reason",
                 "json", "stop_ongoing_execution", "skip_hard_goal_check"}


def lab_value(name):
    """Values for the parameters the lab can fill in on its own."""
    if name == "brokerid_and_logdirs":
        import json
        try:
            d = json.load(open(os.path.join(LAB, "reassign/logdirs.json")))
        except Exception:
            return None
        best = None
        for b in d["brokers"]:
            for ld in b["logDirs"]:
                n = len([p for p in ld["partitions"] if not p.get("isFuture")])
                if n and (best is None or n < best[0]):
                    best = (n, f"{b['broker']}-{ld['logDir']}")
        return best[1] if best else None
    if name in ("brokerid", "brokerids"):
        import json
        try:
            d = json.load(open(os.path.join(LAB, "reassign/logdirs.json")))
            return str(min(b["broker"] for b in d["brokers"]))
        except Exception:
            return None
    if name in ("topic", "replication_factor"):
        t, rf = _topic_rf_probe()
        return t if name == "topic" else rf
    if name == "goals":
        try:
            txt = open(os.path.join(LAB, "cc/cruisecontrol-lab.properties")).read()
        except Exception:
            return None
        hits = re.findall(r"^intra\.broker\.goals=(.+)$", txt, re.M)
        if not hits:
            return None
        return hits[-1].split(",")[0].strip().rsplit(".", 1)[-1]
    return None


# Parameters the spec does not mark `required: true` but the endpoint cannot act
# without -- the one place this script has to know something the repo does not say.
ESSENTIAL = {"/topic_configuration": ("topic", "replication_factor")}


_TOPIC_RF = None


def _topic_rf_probe():
    """A (topic, replication_factor) pair that topic_configuration can act on.

    Two dead ends to avoid, both of which answer with an exception and look like a
    broken probe: no topic/replication_factor at all gives "Nothing executable found
    in request", and a topic already at the requested factor gives "All topics
    matching given pattern already have target replication factor". So: take the lab
    topic with the FEWEST replicas and ask for one more, capped at the broker count."""
    global _TOPIC_RF
    if _TOPIC_RF is not None:
        return _TOPIC_RF
    out = subprocess.run([sys.executable, os.path.join(LAB, "plan/placement.py"), "topics"],
                         capture_output=True, text=True).stdout.splitlines()
    brokers = 3
    try:
        import json
        brokers = len(json.load(open(os.path.join(LAB, "reassign/logdirs.json")))["brokers"])
    except Exception:
        pass
    best = None
    for ln in out:
        c = ln.split()
        if len(c) > 3:
            rf = c[3].split(",")[0].count(":") + 1
            if best is None or rf < best[1]:
                best = (c[0], rf)
    _TOPIC_RF = (None, None) if best is None else (best[0], str(min(best[1] + 1, brokers)))
    return _TOPIC_RF


def build_query(path, ep):
    """A command that exercises what the PR changed, and nothing destructive.

    dryrun=true goes first and is never overridden: these are generated commands,
    and a generated execution is not something anyone asked for."""
    q, used = [], set()
    if "dryrun" in ep["params"]:
        q.append("dryrun=true")
        used.add("dryrun")
    needs = []
    # Changed parameters first -- they are the point of the test -- then anything
    # the spec marks required.
    ordered = sorted(ep["touched"], key=lambda n: n != "rebalance_disk")
    needed = [n for n, m in ep["params"].items() if m["required"]] + list(ESSENTIAL.get(path, ()))
    for name in ordered + needed:
        if name in used or name not in ep["params"] or name in SKIP_IN_QUERY:
            continue
        meta = ep["params"][name]
        val = lab_value(name)
        if val is None and meta["type"] == "boolean":
            val = "true"
        if val is None:
            if meta["required"]:
                needs.append(name)
            continue
        if name == "goals" and "rebalance_disk=true" not in q:
            # goals alone would run the inter-broker goals, which is a different
            # endpoint behaviour than the one a disk PR changes.
            continue
        q.append(f"{name}={val}")
        used.add(name)
    if "verbose" in ep["params"] and "verbose" not in used:
        q.append("verbose=true")
    return "&".join(q), needs


def main(argv):
    tsv = "--tsv" in argv
    argv = [a for a in argv if a != "--tsv"]
    repo = argv[1] if len(argv) > 1 else os.environ.get("REPO", "")
    if not repo:
        print("no REPO given", file=sys.stderr)
        return 2
    base = base_rev(repo, argv[2] if len(argv) > 2 else os.environ.get("BASE"))
    head = git(repo, "rev-parse", "--short", "HEAD").strip()
    ncommits = len(git(repo, "log", "--oneline", f"{base}..HEAD").splitlines())
    files = [f for f in git(repo, "diff", "--name-only", f"{base}..HEAD").splitlines() if f]
    eps = catalog(repo)
    unmapped = []

    # Spec files first, in both passes' sense: the code pass asks whether the spec
    # already named the parameters, and "already" has to be true by then.
    for f in sorted(files, key=lambda x: 0 if x.startswith(YAML) else 1):
        name = os.path.basename(f)
        if f.startswith(f"{YAML}/endpoints/"):
            for path, ep in eps.items():
                if ep["stem"] == name[:-5]:
                    t, new = touched_params(repo, base, ep["stem"])
                    ep["touched"] = t
                    ep["why"] += [f"{'NEW param' if p in new else 'param'} {p}" for p in t] or ["spec"]
            continue
        if f.startswith(f"{YAML}/responses/"):
            for ep in eps.values():
                if name in ep["responses"]:
                    ep["why"].append(f"response {name[:-5]}")
            continue
        m = re.match(r"(\w+)(Parameters|Runnable)\.java$", name)
        if m:
            stem = m.group(1)[0].lower() + m.group(1)[1:]
            hit = [ep for ep in eps.values() if ep["stem"] == stem]
            for ep in hit:
                ep["why"].append({"Parameters": "parameter handling", "Runnable": "handler"}[m.group(2)])
                # Only when the spec is silent. A heavily rewritten Parameters
                # class mentions most of its parameter constants, so against a
                # changed yaml this would bury the two names that matter under
                # a dozen it merely recompiled.
                if ep["touched"]:
                    continue
                d = git(repo, "diff", f"{base}..HEAD", "--", f)
                for pname in params_in_code(d, ep["params"]):
                    if pname not in ep["touched"] and pname not in SKIP_IN_QUERY:
                        ep["touched"].append(pname)
                        ep["why"].append(f"param {pname} (code)")
            if hit:
                continue
        if "/servlet/response/" in f and name.endswith(".java"):
            stem = name[0].lower() + name[1:-5] + ".yaml"
            hit = [ep for ep in eps.values() if stem in ep["responses"]]
            for ep in hit:
                ep["why"].append(f"response {stem[:-5]}")
            if hit:
                continue
        unmapped.append(f)

    rows = []
    for path, ep in sorted(eps.items()):
        if not ep["why"]:
            continue
        direct = any(not w.startswith("response ") for w in ep["why"])
        query, needs = build_query(path, ep)
        reasons = list(dict.fromkeys(ep["why"]))
        why = ", ".join(reasons[:4]) + (f", +{len(reasons) - 4} more" if len(reasons) > 4 else "")
        if needs:
            why += f"  [fill in: {', '.join(needs)}]"
        rows.append(("direct" if direct else "shared", ep["method"], path, query, why))
    rows.sort(key=lambda r: (r[0] != "direct", r[2]))

    if tsv:
        for r in rows:
            print("\t".join(r))
        return 0

    print(f"APIs changed by {os.path.basename(repo)}  "
          f"({base[:8]}..{head}, {ncommits} commit{'s' if ncommits != 1 else ''})\n")
    w = max((len(r[2]) for r in rows), default=10)
    seen_shared = False
    for i, (kind, method, path, query, why) in enumerate(rows, 1):
        if kind == "shared" and not seen_shared:
            seen_shared = True
            print("\n  only through a shared response schema -- regression surface:\n")
        print(f"  {i:2d}  {method:<4}  {path:<{w}}  {why}")
    if unmapped:
        print(f"\n  {len(unmapped)} changed file(s) belong to no single endpoint "
              f"(goals, model, monitor):")
        for f in unmapped[:8]:
            print(f"        {os.path.basename(f)}")
        if len(unmapped) > 8:
            print(f"        ... and {len(unmapped) - 8} more")
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv))
