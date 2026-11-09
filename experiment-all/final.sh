#!/usr/bin/env bash
# The final manual pass over experiment-all, as a menu. The scenarios live in FINAL-SCENARIOS.md (one table row each); this reads
# them from there, so there is nothing to keep in sync.
#
#   ./experiment-all/final.sh          the menu
#   ./experiment-all/final.sh A8       show A8 -- and run its script, if it has one (./experiment-all/...)
cd "$(dirname "$0")/.."
python3 - "${1:-}" <<'PY'
import os, re, subprocess, sys
want = sys.argv[1].upper()
rows, phase = [], ""
for line in open("experiment-all/FINAL-SCENARIOS.md"):
    if line.startswith("## Phase"):
        phase = line[3:].strip()
    m = re.match(r"\| ([A-G]\d+b?) \| (.*?) \| (.*?) \| (.*?) \|\s*$", line)
    if m:
        rows.append((phase,) + m.groups())
if not want:
    last = None
    for phase, rid, feature, todo, see in rows:
        if phase != last:
            print(f"\n{phase}"); last = phase
        script = "script" if re.search(r"`\./experiment-all/[^`]+`", todo) else "by hand"
        print(f"  {rid:4} {feature.replace('**', '')[:78]:78}  {script}")
    print("\n  ./experiment-all/final.sh <id>   e.g. ./experiment-all/final.sh F7")
    sys.exit(0)
for phase, rid, feature, todo, see in rows:
    if rid.upper() == want:
        print(f"{rid}  {feature}\n  do : {todo}\n  see: {see}")
        m = re.search(r"`(\./experiment-all/[^`]+)`", todo)
        if m:
            print(f"\nrunning {m.group(1)}\n")
            sys.exit(subprocess.call(m.group(1), shell=True))
        sys.exit(0)
print(f"no scenario {want}"); sys.exit(1)
PY
