# CSV artifact checks

Run from the repository root with Python 3.10+. The CLI check only uses the standard library.
For a wheel, install it in a separate compatible environment and pass its interpreter.

```bash
python3 scripts/csv_recovery/check.py --cli build/release/duckdb --out /tmp
uv venv --python 3.13 .venv-check
uv pip install --python .venv-check/bin/python /path/to/duckdb.whl
python3 scripts/csv_recovery/check.py --python .venv-check/bin/python --out /tmp
```

Add `--profile /mnt/d/backup_download/file/graphic_profile.csv` to either command to enable the five private integration cases. The file is read locally and checked by SHA-256. Keep the input and result folders outside version control. Rejects can contain sensitive data.

Each run creates an independent csv-check-* directory under the existing output directory. Each test writes SQL, stderr and error details under file/ and table/. Rerun SQL in a fresh directory because a streaming sink requires a new output path. The runner exits nonzero on any failure and runs each query in an isolated process with a 90 second timeout.

The synthetic cases cover CRLF and mixed endings, quoted newlines, malformed quotes, invalid UTF-8, casts, extra and missing fields, limits, buffer boundaries, 3,000 consecutive failures, alternating oversized records, and files with no valid rows. Each case verifies the accepted results and compares error multisets by both byte offsets, error type and preview. Duplicate diagnostics count separately.

With strict_mode, ignore_errors and store_rejects enabled, recoverable row errors reject the row and scanning continues. Explicit strict recovery allows dialect sampling to continue over malformed records. CSV quoting still defines logical boundaries, so a quoted field can span physical lines. File access, invalid configuration and sink failures can still abort the query.

A row can produce multiple diagnostics. Use count(DISTINCT line_byte_position) for rejected records within one file. A positive rejects_limit caps diagnostics. Zero is unlimited. Unlimited table mode retains all diagnostics in memory until the scan finishes. Use rejects_path for large error volumes.

The native regression test runs with the DuckDB test executable.

```bash
build/release/test/unittest test/sql/copy/csv/rejects/strict_recovery.test
```
