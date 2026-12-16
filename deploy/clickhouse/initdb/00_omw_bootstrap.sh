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
# as syntax, and an unescaped ' would end the literal and run the rest of the password as SQL. Results come
# back in a variable, never through $(...): command substitution strips trailing newlines from a password.
sql_escape() {  # sql_escape <value>; sets ESCAPED
  local bs='\' sq="'" value=$1
  value=${value//"$bs"/"$bs$bs"}
  value=${value//"$sq"/"$bs$sq"}
  ESCAPED=$value
}

# One left-to-right pass over the template: text a password brings in is never scanned for a placeholder,
# so a password that holds the other placeholder's text is kept as given.
substitute() {  # substitute <template>; sets SUBSTITUTED
  local rest=$1 before_pipeline before_agent
  SUBSTITUTED=""
  while [[ $rest == *__OMW_PIPELINE_PASSWORD__* || $rest == *__OMW_AGENT_PASSWORD__* ]]; do
    before_pipeline=${rest%%__OMW_PIPELINE_PASSWORD__*}
    before_agent=${rest%%__OMW_AGENT_PASSWORD__*}
    if [ "${#before_pipeline}" -le "${#before_agent}" ]; then
      SUBSTITUTED+=$before_pipeline$PIPELINE_SQL
      rest=${rest#*__OMW_PIPELINE_PASSWORD__}
    else
      SUBSTITUTED+=$before_agent$AGENT_SQL
      rest=${rest#*__OMW_AGENT_PASSWORD__}
    fi
  done
  SUBSTITUTED+=$rest
}

sql_escape "$OMW_PIPELINE_PASSWORD"
PIPELINE_SQL=$ESCAPED
sql_escape "$OMW_AGENT_PASSWORD"
AGENT_SQL=$ESCAPED

for f in "${files[@]}"; do
  echo "omw bootstrap: applying $f"
  sql=""
  IFS= read -r -d '' sql < "$f" || true
  substitute "$sql"
  printf '%s' "$SUBSTITUTED" | "${client[@]}"
done
echo "omw bootstrap: done"
