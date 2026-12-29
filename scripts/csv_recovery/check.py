"""CSV artifact regression tests. Only the Python standard library is needed for CLI tests."""
import argparse
from collections import Counter
import hashlib
import json
import os
from pathlib import Path
import subprocess
import sys
import tempfile


def require(condition, message):
    if not condition:
        raise AssertionError(message)


def literal(value):
    return "'" + str(value).replace("'", "''") + "'"


def execute(folder, sql):
    (folder / 'check.sql').write_text(sql, encoding='utf8')
    if args.cli:
        cmd = [args.cli, '-no-agent', '-bail', '-list']
    else:
        cmd = [args.python, '-c', 'import duckdb,sys; print(duckdb.connect().execute(sys.stdin.read()).fetchone()[0])']
    proc = subprocess.run(cmd, input=sql.encode(), capture_output=True, cwd=folder, timeout=90)
    (folder / 'stderr.log').write_bytes(proc.stderr)
    require(not proc.returncode, f'Query failed ({proc.returncode}), see {folder}/stderr.log')
    return proc.stdout.decode().strip().splitlines()[-1]


def run(name, source, options, expected, rejected, types=None, limit=0, preview=10000, digest=None, dialect=True):
    results = []
    for mode in ['file', 'table']:
        folder = root / name / mode
        folder.mkdir(parents=True)
        output = folder / 'errors.jsonl'
        buffer_size = 8388608 if digest else 128
        sink = f", rejects_path='errors.jsonl', rejects_buffer_size={buffer_size}" if mode == 'file' else ''
        csv_dialect = """delim=',', quote='"', escape='"',""" if dialect else ''
        export = "" if mode == 'file' else """
COPY (SELECT line_byte_position, byte_position, error_type, csv_line AS value
      FROM reject_errors) TO 'errors.jsonl' (FORMAT JSON);"""
        stats = ("coalesce(string_agg(id::VARCHAR, ',' ORDER BY id::BIGINT), 'empty')"
                 if isinstance(expected, str) else "count(*)::VARCHAR || ',' || count(DISTINCT id)::VARCHAR")
        if digest:
            stats += " || ',' || sha256(string_agg(id::VARCHAR, ',' ORDER BY id::BIGINT))"
        sql = f"""CREATE TEMP TABLE good AS SELECT * FROM read_csv({literal(source)},
    {csv_dialect} header=true, null_padding=false,
    ignore_errors=true, store_rejects=true, rejects_limit={limit},
    rejects_line_size_limit={preview}{sink}, {options});
{export}
SELECT {stats} AS result FROM good;
"""
        got = execute(folder, sql)
        target = expected if isinstance(expected, str) else ','.join(map(str, expected))
        if digest:
            target += ',' + digest
        require(got == target, f'Expected {target}, got {got}')
        with output.open(encoding='utf8') as f:
            errors = [json.loads(line) for line in f]
        positions = {e['line_byte_position'] for e in errors}
        counts = Counter(e['error_type'] for e in errors)
        require(len(positions) == rejected, f'{len(positions)} positions, expected {rejected}, {counts}')
        if types is not None:
            require(counts == types, f'Expected {types}, got {counts}')
        if limit:
            require(len(errors) == limit, 'rejects_limit was not respected')
        if preview:
            require(all(len(e['value'].encode()) <= preview for e in errors), 'Preview too large')
        results.append(Counter((e['line_byte_position'], e['byte_position'], e['error_type'], e['value']) for e in errors))
    require(results[0] == results[1], 'File and table error details differ')
    print('PASS', name, 'accepted', got, 'rejected positions', rejected, 'details', dict(counts))


def synthetic(name, data, expected, rejected, *, options='', **kwargs):
    source = root / (name + '.csv')
    source.write_bytes(b'id,a,b\r\n' + data)
    schema = r"auto_detect=false, columns={'id':'INTEGER','a':'INTEGER','b':'VARCHAR'}, new_line='\r\n'"
    run(name, source, schema + ', strict_mode=true, parallel=false' + options, expected, rejected, **kwargs)


def profile(strict, schema, parallel, dialect=True):
    path = Path(args.profile).resolve()
    data = path.read_bytes()
    require(hashlib.sha256(data).hexdigest() == 'e8b1e29a9d77c0af6863ab7dadf5a634f4bf38b661cca9cdba0d2c156dfd7580',
            'The input differs from the reference graphic_profile.csv')
    if schema:
        columns = ','.join(literal(s) + ":'VARCHAR'" for s in data.splitlines()[0].decode('utf-8-sig').split(','))
        opts = "auto_detect=false, columns={" + columns + r"}, new_line='\r\n'"
    else:
        opts = "auto_detect=true"
    opts += f", parallel={parallel}, strict_mode={strict}, normalize_names=false"
    opts += ", auto_type_candidates=['BOOLEAN','BIGINT','DOUBLE','VARCHAR']"
    # Independent oracle for this pinned fixture. Row 4789 and the binary tail
    # are corrupt. Strict parsing also rejects row 4719 (18 fields for 11 columns).
    ids = sorted(int(row.split(b',', 1)[0]) for n, row in enumerate(data.split(b'\r\n')[1:-1], 2)
                 if n != 4789 and (n != 4719 or not strict))
    digest = hashlib.sha256(','.join(map(str, ids)).encode()).hexdigest()
    expected = (len(ids), len(set(ids)))
    types = {'MISSING COLUMNS': 31, 'INVALID ENCODING': 40 if schema else 10}
    if not schema:
        types['CAST'] = 31
    if strict:
        types.update({'TOO MANY COLUMNS': 7, 'INVALID STATE': 29})
    run(f'profile-strict-{strict}-schema-{schema}-parallel-{parallel}-dialect-{dialect}', path, opts, expected,
        32 if strict else 31, types=types, digest=digest, dialect=dialect)


def cases():
    ok = b'1,1,ok\r\n'
    end = b'3,3,last'
    yield 'clean', lambda: synthetic('clean', ok + end, '1,3', 0)
    yield 'mixed', lambda: synthetic('mixed', ok + b'2,2,bad\n' + end, '1,3', 1)
    yield 'quote', lambda: synthetic('quote', ok + b'2,2,"bad"x\r\n' + end, '1,3', 1)
    yield 'multiline', lambda: synthetic('multiline', b'1,1,"a\r\nb"\r\n2,x,bad\r\n' + end, '1,3', 1)
    yield 'invalid_utf8', lambda: synthetic('invalid_utf8', ok + b'2,2,\xff\r\n' + end, '1,3', 1)
    yield 'multiple', lambda: synthetic('multiple', b'x,y\r\n' + end, '3', 1,
                                        types={'CAST': 2, 'MISSING COLUMNS': 1})
    yield 'all_bad', lambda: synthetic('all_bad', b'2,x,bad\r\n', 'empty', 1)
    yield 'many', lambda: synthetic('many', b'2,x,bad\r\n' * 3000 + end, '3', 3000, types={'CAST': 3000})
    yield 'limit', lambda: synthetic('limit', b'2,x,bad\r\n' * 10 + end, '3', 3, limit=3, preview=4)
    yield 'oversize', lambda: synthetic('oversize', ok + b'2,2,' + b'x' * 500 + b'\r\n' + end,
                                        '1,3', 1, options=',max_line_size=64,buffer_size=256', preview=16,
                                        types={'LINE SIZE OVER MAXIMUM': 1})
    yield 'first_middle_last', lambda: synthetic('first_middle_last', b'0,x,bad\r\n' + ok +
                                                 b'2,2,extra,column\r\n' + end + b'\r\n4,x,bad',
                                                 '1,3', 3)
    yield 'bare_cr', lambda: synthetic('bare_cr', ok + b'2,2,bad\r' + end, '1,3', 1)
    yield 'split_crlf', lambda: synthetic('split_crlf', b'1,1,' + b'a' * 51 + b'\r\n' + end,
                                          '1,3', 0, options=',max_line_size=60,buffer_size=64')
    yield 'alternating', lambda: synthetic('alternating', (ok + b'2,2,' + b'x' * 300 + b'\r\n') * 1500,
                                           (1500, 1), 1500, options=',max_line_size=64,buffer_size=256',
                                           types={'LINE SIZE OVER MAXIMUM': 1500}, preview=16)
    yield 'only_oversized', lambda: synthetic('only_oversized', b'1,1,' + b'x' * 300,
                                             'empty', 1, options=',max_line_size=64,buffer_size=256',
                                             types={'LINE SIZE OVER MAXIMUM': 1}, preview=16)
    if args.profile:
        yield 'profile-auto', lambda: profile(True, False, True, False)
        for strict, schema, parallel in [(True, False, True), (True, True, True), (False, False, True),
                                          (True, False, False)]:
            yield 'profile', lambda: profile(strict, schema, parallel)


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    engine = parser.add_mutually_exclusive_group(required=True)
    engine.add_argument('--cli', type=lambda s: str(Path(s).resolve()))
    engine.add_argument('--python', type=os.path.abspath, help='Python with the wheel installed')
    parser.add_argument('--profile', help='Optional original graphic_profile.csv')
    parser.add_argument('--out', default='.')
    args = parser.parse_args()
    os.umask(0o077)
    root = Path(tempfile.mkdtemp(prefix='csv-check-', dir=args.out)).resolve()
    print('Results', root)
    print('Version', execute(root, 'SELECT version() || chr(32) || source_id FROM pragma_version();'))
    total = failed = 0
    for label, case in cases():
        total += 1
        try:
            case()
        except Exception as exc:
            print('FAIL', label, exc)
            failed += 1
    print(f'{total - failed}/{total} passed')
    sys.exit(bool(failed))
