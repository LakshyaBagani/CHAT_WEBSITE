#!/usr/bin/env bash
# What a run costs, from prices.json. Asks nobody and needs no account.
#
#   cost.sh                          all profiles, for the planned hours and the
#                                    half hour in which everything is deleted
#   cost.sh <profile>                every line of one profile
#     --hours <h>                    for exactly this time
#     --bill <file>                  with the machines that Terraform counted
#                                    (output "bill") instead of the profile's
#     --total                        only the sum in USD, with tax
set -euo pipefail
prices=$(dirname "$0")/prices.json

profile='' hours=null bill=null form=lines
while [ $# -gt 0 ]; do
  case $1 in
    --hours) hours=$2 && shift 2 ;;
    --bill) bill=$(cat "$2") && shift 2 ;;
    --total) form=total && shift ;;
    -*) echo "unknown option $1" >&2 && exit 2 ;;
    *) profile=$1 && shift ;;
  esac
done
[ -n "$profile" ] || form=profiles

jq --raw-output --arg profile "$profile" --argjson hours "$hours" --argjson bill "$bill" --arg form "$form" '
  . as $p
  | def round_to($n): pow(10; $n) as $f | . * $f | round / $f;
    def right($width): tostring | (" " * ([$width - length, 0] | max)) + .;
    def left($width): tostring | . + (" " * ([$width - length, 0] | max));
    def money: round_to(2) | tostring | (split(".") + [""])[0:2] | .[0] + "." + (.[1] + "00")[0:2];

    # A planned time does not have the time for the deletion yet.
    def whole: . + $p.hours_to_delete;

    # One line of the bill: how many, and what they cost in $hours.
    def cost($profile; $hours; $bill):
      (if $bill != null and .counted == "fleet" then $bill[.id] // 0 else .quantity[$profile] end) as $n
      | . + { n: $n, usd: ($n * .price * (
          if .per == "hour" then $hours
          elif .per == "started-hour" then ($hours | ceil)
          elif .per == "month" then $hours / 720
          else 1 end)) };

    def bill_of($profile; $hours; $bill):
      ($bill // {} | keys - [$p.lines[].id]) as $unknown
      | if $p.hours[$profile] == null then error("no profile \"\($profile)\", use one of \($p.hours | keys)")
        elif $unknown != [] then error("prices.json has no price for \($unknown | join(", "))")
        else . end
      | [$p.lines[] | cost($profile; $hours; $bill) | select(.n > 0)]
      | { lines: ., net: (map(.usd) | add), logs: (map(select(.id | startswith("logs/")) | .usd) | add) }
      | .factor = 1 + $p.tax.percent / 100
      | .total = .net * .factor;

    if $form == "total" then
      bill_of($profile; $hours // ($p.hours[$profile] | whole); $bill).total | round_to(2)
    elif $form == "lines" then
      ($hours // ($p.hours[$profile] | whole)) as $h
      | bill_of($profile; $h; $bill)
      | "\($profile) for \($h) hours, in \($p.currency), with the prices of \($p.checked)\n",
        (.lines[] | "\(.what | left(43)) \(.n | right(6)) \(.unit | left(16)) x \(.price | right(9)) a \(.per | left(12)) \(.usd | money | right(6))\(if .confirmed then "" else " *" end)"),
        "\n\("Before tax" | left(91)) \(.net | money | right(6))",
        "\("\($p.tax.what), \($p.tax.percent)%" | left(91)) \(.total - .net | money | right(6))",
        "\("Total" | left(91)) \(.total | money | right(6))",
        "\("Of it for collecting all logs" | left(91)) \(.logs * .factor | money | right(6))\n",
        (.lines[] | select(.confirmed | not) | "* \(.what): not confirmed. \(.note)")
    else
      "\("" | left(9))\("an hour" | right(9))\("planned hours" | right(15))\("in all" | right(8))\("of it logs" | right(12))\("for 6 hours" | right(13))",
      ($p.hours | to_entries[] | .key as $name | .value as $h
        | bill_of($name; $h | whole; null) as $all
        | "\($name | left(9))\((bill_of($name; 1; null).lines | map(select(.per != "run") | .usd) | add * $all.factor) | money | right(9))\($h | right(15))\($all.total | money | right(8))\($all.logs * $all.factor | money | right(12))\(bill_of($name; 6 | whole; null).total | money | right(13))"),
      "\nUSD with \($p.tax.percent)% tax, prices of \($p.checked). The sums have \($p.hours_to_delete) hours more, in which everything is deleted."
    end
' "$prices"
