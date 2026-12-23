#!/usr/bin/env bash
set -euo pipefail
cli="$(realpath "${1:-build/release/duckdb}")"
tmp="$(mktemp -d)"
trap 'rm -rf "$tmp"' EXIT
cd "$tmp"
cat > input.csv <<'CSV'
id,name,value
bad,short
bad,"multi
line",oops
3,ok,30
4,short
5,ok,50
CSV
for mode in true false; do
  "$cli" -batch <<SQL
.bail on
COPY (SELECT * FROM read_csv('input.csv', auto_detect=false, header=true, delim=',',
columns={'id':'BIGINT','name':'VARCHAR','value':'BIGINT'}, parallel=$mode,
ignore_errors=true,store_rejects=true,rejects_path='errors-$mode.jsonl',rejects_limit=0)
ORDER BY id) TO 'ok-$mode.csv' (HEADER);
SQL
  python3 - "$mode" <<'PY'
import csv,json,sys
m=sys.argv[1]
with open('ok-'+m+'.csv') as f:
    assert list(csv.reader(f))[1:]==[['3','ok','30'],['5','ok','50']]
with open('errors-'+m+'.jsonl') as f:
    e=[json.loads(x) for x in f]
assert len(e)==len({x['line_byte_position'] for x in e})==3,e
assert sorted(x['error_type'] for x in e)==['CAST','CAST','MISSING COLUMNS'],e
print('PASS parallel='+m)
PY
done
