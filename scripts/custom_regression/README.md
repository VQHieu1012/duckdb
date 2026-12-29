# Custom DuckDB regression suite

This is the cumulative acceptance suite for this fork. Run from the repository root with Python 3.10+ on Linux. The CLI path needs only the Python standard library. Install a candidate wheel into an isolated virtual environment before passing its Python executable. Use the exact CLI and wheel for the release.

## During development

```bash
python3 scripts/custom_regression/run.py --portable --cli build/release/duckdb --base origin/stable
```

The portable run checks the 15 generated CSV scenarios and every file in native.txt and cases/. It uses isolated directories and starts a new DuckDB process per group. To check a wheel separately replace --cli with --python .venv/bin/python. Supplying both checks both artifacts and rejects mixed engine versions. For a source archive without Git omit --base.

## Before merging or releasing

```bash
python3 scripts/custom_regression/run.py --full \
  --cli build/release/duckdb --python .venv/bin/python \
  --base origin/stable \
  --profile /mnt/d/backup_download/file/graphic_profile.csv \
  --data-dir /mnt/d/backup_download/data_malform
```

Full mode includes all portable checks, five scenarios for the pinned graphic_profile.csv, big_data.csv (5 GiB) and big_data_4gb.jsonl (4 GiB). It requires both builds and private inputs. A missing fixture, process crash, timeout, version mismatch or failed expectation fails the run. Keep outputs private. The script prints a temporary results directory containing report.json, SQL, results and errors. Pass --out pointing to an existing directory outside the checkout to retain logs. A zero exit code and a full report with passed=true are required before release. Run the normal upstream test suite separately.

## Adding a change

1. Reproduce each defect on the previous artifact. Add one or more new, self-contained files under scripts/custom_regression/cases/ with a stable name. Generate minimal, anonymous data. Verify the relevant assertion fails before the fix.
2. Keep all existing cases and expected results. Do not replace an old test with a new one. Optionally register additional native DuckDB tests in native.txt. Keep user files out of Git. Only paths in the two private tests accept the {DATA} placeholder.
3. Run portable mode during development and full mode on the final builds. Save the commit, report and baseline failure. The PR workflow checks portable mode on stable pull requests. The private run is local.
4. The --base guard compares against the supplied pre-change commit. Changes in src/, extension/ or tools/ require a new portable test. The guard protects previously registered tests, generated CSV checks and existing cases from removal or modification. New files run automatically. Include them in Git.

## Coverage

- CSV sniffing over oversized prefixes, explicit header, quoted newlines, mixed CR/LF/CRLF and buffer splits.
- Strict recovery, UTF-8, cast and column count errors, all-invalid inputs, successive bad rows and 1,500 alternating oversized records.
- One MISSING COLUMNS diagnostic for a missing suffix, multiple distinct errors per row, matching file/table details, limits, previews and bounded writes.
- Native JSONL recovery, positions, schema inference, early LIMIT, malformed data, UTF-8, typed casts, oversize-only files, multiple oversized records and API validation.
- Offline lookup of the v2.0.0 extension directory.

## Portable SQL format

Use blank lines between blocks. Start with statement ok, query I (or a string of I, R and T markers) or statement error. End SQL with a semicolon. For queries follow with ---- and exact TSV rows in deterministic order. Avoid embedded tabs, raw newlines and ambiguous NULLs in expected fields. Compare escaped values or aggregates. Use one session per file. Negative cases run independently after all positive blocks, so use files rather than temporary tables in negative cases. Only require json is recognized. Unsupported directives fail. See cases/jsonl_recovery.test.

## Diagnostic outside the acceptance suite

repro/csv_count_projection.sql demonstrates projection pushdown on the original fork. COUNT(*) can skip unreferenced casts. To validate every field use CREATE TEMP TABLE ... AS SELECT * and count the resulting rows. The regression for streaming CAST diagnostics uses that full scan. The standalone demonstration is not a passing test for projection-independent validation.
