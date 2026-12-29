#!/usr/bin/env bash
# Shows the test while it runs, one line for every 10 seconds. Run it on the
# control host in a second window. Ctrl-C ends only this.
#
#   live.sh          from 5 minutes ago on
#   live.sh --once   what there is, and no more
#
# "tick" is the time until the sender knows that a message is saved, "shown" the
# time until it is on the other phone, both for 99 of 100 messages. Lines with !
# say what was decided and what is wrong. While the accounts are made, there is
# nothing yet: test.sh shows how far they are.
set -euo pipefail
[ -x /var/lib/load/runs ] || [ "$(id -u)" = 0 ] || exec sudo "$0" "$@"
cd /var/lib/load

# shellcheck disable=SC2012 # the names of runs have no spaces
run=$(ls -t runs/*/manifest.json 2>/dev/null | head -1) || true # the newest
if [ -z "$run" ]; then
  echo "The load has not begun yet. Making the accounts takes half an hour: sudo journalctl -fu load-test" >&2
  exit 1
fi
run=${run%/manifest.json}
follow=(-n 30 -F)
[ "${1:-}" != --once ] || follow=(-n +1)

echo "$run"
echo "    time  stage              users (planned)    sent/s confirmed/s   tick ms  shown ms  group ms  failed %  calls"
tail -q "${follow[@]}" "$run/run.jsonl" "$run/decisions.jsonl" 2>/dev/null | jq --unbuffered --raw-input --raw-output '
  def right($n): tostring | (" " * ([$n - length, 0] | max)) + .;
  def left($n): tostring | . + (" " * ([$n - length, 0] | max));
  def ms: if . == null then "-" else round end;
  def clock: floor | "\(. / 3600 | floor):\(. % 3600 / 60 | floor | tostring | if length < 2 then "0" + . else . end):\(. % 60 | tostring | if length < 2 then "0" + . else . end)";
  fromjson? # half a line is left out
  | if .what then "\(.elapsed_s | clock | right(8))  ! \(.what)\(if (.why // "") == "" then "" else ": " + .why end)"
    else "\(.elapsed_s | clock | right(8))  \(.stage | left(16)) \(.users | right(7)) \("(\(.planned_users))" | left(10)) \(.send_rps | round | right(7)) \(.ack_rps | round | right(11)) \(.ack_p99_ms | ms | right(9)) \(.direct_p99_ms | ms | right(9)) \(.group_p99_ms | ms | right(9)) \(.failure_pct * 10 | round / 10 | right(9)) \(.audio_calls + .video_calls | round | right(6))"
    end'
