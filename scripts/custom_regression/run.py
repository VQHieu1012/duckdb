"""Run the complete custom regression suite against one or both artifacts."""

import argparse
import json
import os
from pathlib import Path
import re
import subprocess
import sys
import tempfile
import time

HERE = Path(__file__).resolve().parent
ROOT = HERE.parents[1]
CSV = ROOT / 'scripts/csv_recovery/check.py'
NATIVE = [ROOT / p for p in (HERE / 'native.txt').read_text().splitlines() if p]


def check(ok, reason):
    if not ok:
        raise RuntimeError(reason)


def invoke(cmd, cwd, sql, log, timeout, expected_error=None):
    (cwd / (log + '.sql')).write_text(sql)
    result = subprocess.run(cmd, cwd=cwd, input=sql.encode(), capture_output=True, timeout=timeout)
    (cwd / (log + '.log')).write_bytes(result.stdout + result.stderr)
    if expected_error is None:
        check(result.returncode == 0, f'query failed, see {log}.log')
    else:
        check(
            result.returncode > 0 and expected_error in result.stderr.decode(errors='replace'),
            f'expected error {expected_error!r}, see {log}.log',
        )


def sql_case(path, folder, cmd, data):
    # Portable subset of DuckDB SQLLogicTest. Fail closed on unsupported directives.
    # Execute in one session so temporary reject tables survive between queries.
    statements, outputs, failures = [], [], []
    text = path.read_text().replace('{TEST_DIR}', '.').replace('{DATA}', str(data).replace("'", "''"))
    for block in re.split(r'\n\s*\n', text.strip()):
        lines = [line for line in block.splitlines() if not line.startswith('#')]
        if not lines or lines == ['require json']:
            continue
        kind = lines.pop(0)
        sql, sep, expected = '\n'.join(lines).partition('\n----\n')
        check(sql.endswith(';'), f'missing semicolon in {kind}')
        if kind == 'statement error':
            check(sep and expected, 'missing error expectation')
            failures.append((sql, expected))
        elif kind == 'statement ok' and not sep:
            check(not failures, 'negative cases must come last')
            statements.append(sql)
        elif re.fullmatch('query [IRT]+', kind) and sep:
            check(not failures, 'negative cases must come last')
            output = f'query-{len(outputs)+1}.tsv'
            statements.append(
                f"""COPY ({sql[:-1]}) TO '{output}' (FORMAT CSV, HEADER false, DELIMITER '\\t', QUOTE '');"""
            )
            outputs.append((output, expected.splitlines()))
        else:
            raise ValueError(f'unsupported test directive {kind!r}')
    check(outputs or failures, 'test has no assertions')
    if statements:
        invoke(cmd, folder, '\n'.join(statements), 'check', 1800 if path.parent.name == 'private' else 180)
    for output, expected in outputs:
        got = (folder / output).read_text().splitlines()
        check(got == expected, f'{output} differs from {path.name}')
    for n, (sql, error) in enumerate(failures):
        invoke(cmd, folder, sql, f'error-{n}', 60, error)
    return len(outputs) + len(failures)


def csv_cases(folder, engine, executable, profile):
    cmd = [sys.executable, str(CSV), '--' + engine, executable, '--out', str(folder)]
    if profile:
        cmd.extend(['--profile', str(profile)])
    proc = subprocess.run(cmd, cwd=folder, capture_output=True, timeout=900)
    (folder / 'csv.log').write_bytes(proc.stdout + proc.stderr)
    summary = re.search(rb'^(\d+)/(\d+) passed$', proc.stdout, re.M)
    count = 20 if profile else 15
    check(
        proc.returncode == 0 and summary and tuple(map(int, summary.groups())) == (count, count),
        'CSV regression failed, see csv.log',
    )
    return count


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--cli', type=os.path.abspath)
    parser.add_argument('--python', type=os.path.abspath, help='Interpreter with the candidate wheel installed')
    parser.add_argument('--out', type=Path, default=Path(tempfile.gettempdir()))
    parser.add_argument('--profile', type=Path)
    parser.add_argument('--data-dir', type=Path)
    parser.add_argument('--base', help='Git ref before the customization')
    mode = parser.add_mutually_exclusive_group(required=True)
    mode.add_argument('--portable', action='store_true')
    mode.add_argument('--full', action='store_true')
    args = parser.parse_args()
    if not (args.cli or args.python):
        parser.error('supply --cli and/or --python')
    if args.full and not (args.profile and args.data_dir and args.cli and args.python):
        parser.error('--full requires both artifacts, --profile and --data-dir')
    if args.portable and (args.profile or args.data_dir):
        parser.error('use --full with private inputs')
    if args.base:
        subprocess.run([sys.executable, HERE / 'guard.py', args.base], cwd=ROOT, check=True)
    os.umask(0o077)
    root = Path(tempfile.mkdtemp(prefix='custom-', dir=args.out)).resolve()
    print('Results', root, flush=True)
    tests = NATIVE + sorted((HERE / 'cases').glob('*.test'))
    if args.full:
        tests += sorted((HERE / 'private').glob('*.test'))
    data = args.data_dir.resolve() if args.full else None
    profile = args.profile.resolve() if args.full else None
    results = []
    versions = {}
    for engine, executable in [('cli', args.cli), ('python', args.python)]:
        if not executable:
            continue
        cmd = (
            [executable, '-no-agent', '-bail', '-list']
            if engine == 'cli'
            else [executable, '-c', 'import duckdb,sys; duckdb.connect().execute(sys.stdin.read())']
        )
        dest = root / engine
        dest.mkdir()
        invoke(
            cmd,
            dest,
            "COPY (SELECT library_version,source_id FROM pragma_version()) TO 'version.csv' (HEADER false);",
            'version',
            60,
        )
        versions[engine] = (dest / 'version.csv').read_text().strip()
        print(engine, versions[engine], flush=True)
        for path in [CSV] + tests:
            case = dest / path.stem
            case.mkdir()
            started = time.monotonic()
            row = dict(engine=engine, case=path.stem, passed=False)
            try:
                row['checks'] = (
                    csv_cases(case, engine, executable, profile) if path == CSV else sql_case(path, case, cmd, data)
                )
                row['passed'] = True
            except Exception as exc:
                row['error'] = str(exc)
            row['seconds'] = round(time.monotonic() - started, 2)
            results.append(row)
            print('PASS' if row['passed'] else 'FAIL', path.stem, row.get('error', row.get('checks')), flush=True)
    passed = all(r['passed'] for r in results) and len(set(versions.values())) == 1
    report = dict(mode='full' if args.full else 'portable', passed=passed, versions=versions, results=results)
    (root / 'report.json').write_text(json.dumps(report, indent=2) + '\n')
    if len(set(versions.values())) > 1:
        print('FAIL CLI and Python builds differ')
    print('PASS' if passed else 'FAIL', report['mode'], sum(r['passed'] for r in results), '/', len(results), 'groups')
    return 0 if passed else 1


if __name__ == '__main__':
    sys.exit(main())
