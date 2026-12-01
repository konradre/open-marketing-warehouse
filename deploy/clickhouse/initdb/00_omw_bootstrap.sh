#!/bin/bash
# Runs once, on first start of the clickhouse container (the image executes /docker-entrypoint-initdb.d/*
# while the server listens on localhost only). Applies sql/00_*.sql in order, substituting the user
# passwords from the environment (escaped for a SQL string literal). Re-run on a live container with `make bootstrap`.
set -euo pipefail

: "${OMW_PIPELINE_PASSWORD:?OMW_PIPELINE_PASSWORD must be set}"
: "${OMW_AGENT_PASSWORD:?OMW_AGENT_PASSWORD must be set}"
SQL_DIR="${OMW_SQL_DIR:-/omw/sql}"
HOST="${OMW_BOOTSTRAP_HOST:-127.0.0.1}"

client=(clickhouse-client --multiquery --host "$HOST" --user "${CLICKHOUSE_USER:-default}" --password "${CLICKHOUSE_PASSWORD:-}")

shopt -s nullglob
files=("$SQL_DIR"/00_*.sql)
if [ "${#files[@]}" -eq 0 ]; then
  echo "omw bootstrap: no $SQL_DIR/00_*.sql files found" >&2
  exit 1
fi

# The placeholders sit inside '...' string literals. Each password is escaped for a ClickHouse string
# (backslash first, then the quote) and substituted by bash, not sed: sed reads & | and \ in a replacement
# as syntax, and an unescaped ' would end the literal and run the rest of the password as SQL.
sql_string() {
  local bs='\' sq="'" value=$1
  value=${value//"$bs"/"$bs$bs"}
  value=${value//"$sq"/"$bs$sq"}
  printf '%s' "$value"
}
pipeline_password=$(sql_string "$OMW_PIPELINE_PASSWORD")
agent_password=$(sql_string "$OMW_AGENT_PASSWORD")

for f in "${files[@]}"; do
  echo "omw bootstrap: applying $f"
  sql=""
  IFS= read -r -d '' sql < "$f" || true
  # A quoted replacement is literal: bash 5.2 patsub_replacement does not expand & inside quotes.
  sql=${sql//__OMW_PIPELINE_PASSWORD__/"$pipeline_password"}
  sql=${sql//__OMW_AGENT_PASSWORD__/"$agent_password"}
  printf '%s' "$sql" | "${client[@]}"
done
echo "omw bootstrap: done"
