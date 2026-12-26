#!/usr/bin/env bash
# Downloads the logs that no agent can reach: those of PostgreSQL from RDS, and
# what AWS did to both databases. export.sh calls it.
#
#   managed-logs.sh [folder]
#
# Redis has no log here: AWS delivers it only through paid services. Its slow
# commands are collected during the run by "load monitor".
. "$(dirname "$0")/session.sh"
prepared_run
folder=${1:-$here/evidence/$run_id/managed}
postgres=$(stack output -raw postgres_id)
redis=$(stack output -raw redis_id)
[[ $postgres = chat-load-test-* && $redis = chat-load-test-* ]] || die "There are no databases: up.sh makes them."
mkdir -p "$folder"

aws rds describe-db-log-files --db-instance-identifier "$postgres" \
  --query 'DescribeDBLogFiles[].[LogFileName]' --output text >"$notes/log-files"
[ -s "$notes/log-files" ] || die "RDS lists no log files of $postgres."
while read -r file; do
  aws rds download-db-log-file-portion --db-instance-identifier "$postgres" --log-file-name "$file" \
    --starting-token 0 --output text >"$folder/$(basename "$file")" </dev/null
done <"$notes/log-files"
aws rds describe-events --source-type db-instance --source-identifier "$postgres" --duration 1440 >"$folder/postgres-events.json"
aws elasticache describe-events --source-type replication-group --source-identifier "$redis" --duration 1440 >"$folder/redis-events.json"
echo "$(find "$folder" -type f | wc -l | tr -d ' ') files in $folder"
