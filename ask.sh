#!/usr/bin/env bash
# One Cruise Control request, polled to completion. For poking at endpoints by
# hand without re-learning the async protocol every time.
#
#   ./ask.sh "rebalance?rebalance_disk=true&dryrun=true&verbose=true"
#   ./ask.sh -G "partition_load?populate_disk_info=true"   # GET endpoints
#   ./ask.sh -j "load?populate_disk_info=true"             # add json=true
#   ./ask.sh -o /tmp/r.txt "..."                           # also save the body
#
# Why this exists, three traps paid for in earlier runs:
#
#  * CC answers the first call with "in progress" and a User-Task-ID header, and
#    returns the real result only to the SAME request carrying that header.
#  * A terminal response is decided by the HTTP STATUS, never by grepping the
#    body: a plaintext 4xx (e.g. a goal this build rejects) matches no
#    done-pattern and otherwise polls for the full timeout -- 200 s, once.
#  * `dryrun=false` is refused here. Re-POSTing an execute URL does not fetch
#    the old result, it starts a SECOND execution -- that happened, two tasks of
#    15 moves. Executions go through ./pr3/exec-check.sh, which POSTs once and
#    then watches ExecutorState.
#
# A 500 that reads like a rejected parameter usually means max.active.user.tasks
# is exhausted (the lab overlay raises it to 30); ./ask.sh prints the hint.
. "$(dirname "$0")/lib.sh"

METHOD=POST JSON=0 SAVE=""
while [ $# -gt 0 ]; do
  case "$1" in
    -G) METHOD=GET; shift ;;
    -j) JSON=1; shift ;;
    -o) SAVE="$2"; shift 2 ;;
    -*) echo "unknown flag: $1"; sed -n '3,7p' "$0" | sed 's/^# \{0,1\}//'; exit 1 ;;
    *)  break ;;
  esac
done
Q="${1:-}"
[ -n "$Q" ] || { sed -n '3,7p' "$0" | sed 's/^# \{0,1\}//'; exit 1; }
case "$Q" in
  *dryrun=false*|*dryrun=FALSE*)
    echo "refusing: dryrun=false starts a real execution, and polling it by"
    echo "re-POSTing would start a second one. Use ./pr3/exec-check.sh."
    exit 1 ;;
esac
[ "$JSON" = "1" ] && case "$Q" in *json=*) ;; *) Q="$Q&json=true" ;; esac

URL="$CC/$Q"
HDR=/tmp/cclab-ask.h BODY=/tmp/cclab-ask.out
code=$(curl -sS -m 90 -D "$HDR" -o "$BODY" -X "$METHOD" "$URL" -w '%{http_code}')
id=$(awk 'tolower($1)=="user-task-id:"{print $2}' "$HDR" | tr -d '\r')

# Done when the status is not 200, or when the body is no longer a progress
# report. Both forms of "not finished yet" are covered: the json one carries a
# "progress" array, the text one an "in progress" line.
in_progress() {
  [ "$code" = "200" ] || return 1
  grep -qE '"progress"[[:space:]]*:|in progress' "$BODY"
}
i=0
while in_progress && [ "$i" -lt 60 ]; do
  sleep 3; i=$((i + 1))
  code=$(curl -sS -m 90 -H "User-Task-ID: $id" -o "$BODY" -X "$METHOD" "$URL" -w '%{http_code}')
done

echo "HTTP $code   (task $id, ${i} poll(s))"
[ -n "$SAVE" ] && cp "$BODY" "$SAVE" && echo "saved to $SAVE"
if [ "$code" = "500" ] && grep -qiE 'active user task|parameter' "$BODY"; then
  echo "hint: a 500 here is often max.active.user.tasks exhausted, not a bad parameter."
fi
cat "$BODY"
