"""Protect the accumulated regression cases against a pre-change Git ref."""

from pathlib import Path
import subprocess
import sys


def git(*args):
    return subprocess.check_output(['git', *args])


def tracked(base, path):
    return git('show', base + ':' + path)


def files(base, folder):
    return set(git('ls-tree', '-r', '--name-only', base, '--', folder).decode().splitlines())


def guard(ref):
    base = git('rev-parse', '--verify', '--end-of-options', ref + '^{commit}').decode().strip()
    prefix = 'scripts/custom_regression/'
    registry = prefix + 'native.txt'
    old = files(base, prefix)
    native = set(Path(registry).read_text().splitlines())
    previous = set(tracked(base, registry).decode().splitlines()) if registry in old else set()
    if not previous <= native:
        sys.exit('Removed registered SQL tests: ' + ', '.join(sorted(previous - native)))
    protected = previous | {p for p in old if p.endswith('.test')}
    csv = 'scripts/csv_recovery/check.py'
    if files(base, csv):
        protected.add(csv)
    # Bootstrap also protects the already existing DuckDB tests.
    for path in native - previous:
        if files(base, path):
            protected.add(path)
    for path in sorted(protected):
        file = Path(path)
        if not file.is_file() or file.read_bytes() != tracked(base, path):
            sys.exit('Keep previous coverage intact. Changed or missing: ' + path)
    sources = git('diff', '--name-only', base, '--', 'src', 'extension', 'tools').decode().splitlines()
    added = {p.as_posix() for p in Path(prefix + 'cases').glob('*.test')} - old
    if sources and not added:
        sys.exit('Custom code changed. Add a portable regression under scripts/custom_regression/cases/.')
    print(f'Protected {len(protected)} previous files. New portable tests: {len(added)}', flush=True)


if __name__ == '__main__':
    guard(sys.argv[1])
