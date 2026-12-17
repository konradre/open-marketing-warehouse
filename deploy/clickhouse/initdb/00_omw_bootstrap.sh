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

sql_escape "$OMW_PIPELINE_PASSWORD"
PIPELINE_SQL=$ESCAPED
sql_escape "$OMW_AGENT_PASSWORD"
AGENT_SQL=$ESCAPED

# Both placeholders first become markers, and only then the markers become the passwords: a password that
# holds the other placeholder's text (or the first password's) is never rescanned for a placeholder. The
# markers hold a control character, so a password or file that holds it is refused rather than misread.
mark=$'\x01'
MARK_PIPELINE="${mark}pipeline${mark}"
MARK_AGENT="${mark}agent${mark}"
if [[ $OMW_PIPELINE_PASSWORD == *"$mark"* || $OMW_AGENT_PASSWORD == *"$mark"* ]]; then
  echo "omw bootstrap: a password holds the control character U+0001; choose another" >&2
  exit 1
fi

for f in "${files[@]}"; do
  echo "omw bootstrap: applying $f"
  sql=""
  IFS= read -r -d '' sql < "$f" || true
  if [[ $sql == *"$mark"* ]]; then
    echo "omw bootstrap: $f holds the control character U+0001" >&2
    exit 1
  fi
  sql=${sql//__OMW_PIPELINE_PASSWORD__/"$MARK_PIPELINE"}
  sql=${sql//__OMW_AGENT_PASSWORD__/"$MARK_AGENT"}
  # A quoted replacement is literal: bash 5.2 patsub_replacement does not expand & inside quotes.
  sql=${sql//"$MARK_PIPELINE"/"$PIPELINE_SQL"}
  sql=${sql//"$MARK_AGENT"/"$AGENT_SQL"}
  printf '%s' "$sql" | "${client[@]}"
done
echo "omw bootstrap: done"
