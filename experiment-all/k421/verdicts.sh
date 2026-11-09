#!/usr/bin/env bash
# verdicts.sh N... : VERDICT lines of item N on 4.2.1 vs its newest 3.7.2 log
cd $LAB/experiment-all/runs || exit 1
for n in "$@"; do
  new=$(ls -t ${n}-*-k4.2.1.log 2>/dev/null | head -1); ref=$(ls -t ${n}-*.log 2>/dev/null | grep -v k4 | head -1)
  a=$(/usr/bin/grep -hE 'VERDICT' "$new" 2>/dev/null | sed 's/^ *//' | tr '\n' ' ')
  b=$(/usr/bin/grep -hE 'VERDICT' "$ref" 2>/dev/null | sed 's/^ *//' | tr '\n' ' ')
  s=SAME; [ "$a" = "$b" ] || s=DIFF
  printf '%-3s %-4s 4.2.1: %s\n             3.7.2 (%s): %s\n' "$n" "$s" "${a:0:220}" "${ref##*-}" "${b:0:220}"
done
