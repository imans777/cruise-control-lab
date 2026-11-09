#!/usr/bin/env bash
# Compare one run.sh item's result lines between two logs (e.g. min ISR 1 vs 2), times / ids / pids normalized.
#
#   ./experiment-all/minisr/compare.sh <log A> <log B>
#
# Prints SAME, or the differing result lines (A: / B:). Result lines = PASS / FAIL / VERDICT / HTTP codes / "end:" states /
# "Execution succeeded|failed|stopped" / "expect" verdicts -- what the drivers print as their outcome.
A="$1"; B="$2"
[ -f "$A" ] && [ -f "$B" ] || { echo "usage: $0 <log A> <log B>"; exit 1; }
norm() {
  /usr/bin/grep -E 'PASS|FAIL|VERDICT|HTTP [0-9]{3}|^ *end:|Execution (succeeded|failed|stopped)|expect|verdict|NEITHER|dangling' "$1" \
    | /usr/bin/grep -vE '^\s+\[?20[0-9]{2}-|^\s+[0-9:]{8} (INFO|DEBUG|WARN)' \
    | sed -E 's/20[0-9]{2}-[0-9]{2}-[0-9]{2}[ T]?//g; s/[0-9]{2}:[0-9]{2}:[0-9]{2}([.,][0-9]+)?/T/g;
             s/[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}/UUID/g; s/pid [0-9]+/pid P/g;
             s/[0-9]+ ?ms/N ms/g; s/after [0-9]+ ?s/after N s/g; s/in [0-9.]+ ?s\b/in N s/g; s/(t=|for |in )[0-9.]+ ?s/\1N s/g; s/[[:space:]]+/ /g'
}
if diff <(norm "$A") <(norm "$B") >/dev/null; then
  echo "SAME ($(norm "$A" | wc -l | tr -d ' ') result lines)"
else
  diff <(norm "$A") <(norm "$B") | /usr/bin/grep -E '^[<>]' | sed 's/^</  A:/; s/^>/  B:/' | cut -c1-200 | head -"${MAX:-20}"
fi
