"""Read-only check of the NRT queue for the T09 rollback (PHOMAP 935ed7c1^:docs/NRT_COLLECTION.md, "T09 core rollout", step 6).

    python scripts/nrt_queue_check.py                 # the collectors' queue
    python scripts/nrt_queue_check.py --file <copy>   # any queue file, such as a restored copy

A plain sqlite3.connect(<queue>) creates an empty database when the file is missing, and its
integrity_check then gives ok. This check never creates a queue or writes to one: it requires the file to
exist, opens it read-only (a mode=ro URI) and requires PRAGMA integrity_check = ok and the items and
scopes tables. (SQLite itself leaves the -wal and -shm files of a WAL queue behind a reader, as after any
read.) The NRT root defaults to the one the collectors use (heliodata.roots) and is checked as by
scripts/nrt_queue_migrate.py (E:, legacy spellings and missing roots refused). It prints one JSON summary.
Exit codes: 0 the queue is usable, 1 it is not (a failed integrity check, a missing table, an empty or
damaged file, a SQLite or I/O error), 2 the queue file is missing.
"""
import argparse
import json
import sqlite3
import sys
from contextlib import closing
from pathlib import Path

from heliodata import nrt_queue_maintenance as maintenance
from heliodata.roots import roots

TABLES = ('items', 'scopes')


def check(path):
    """(exit code, summary) for the queue file `path`, opened read-only; a missing file is not created."""
    path = Path(path)
    if not path.is_file():
        return 2, dict(file=str(path), ok=False, error=f'Queue file is missing: {path}')
    with closing(sqlite3.connect(path.absolute().as_uri()+'?mode=ro', uri=True)) as db:
        integrity = [row[0] for row in db.execute('PRAGMA integrity_check')]
        tables = {row[0] for row in db.execute("SELECT name FROM sqlite_master WHERE type = 'table'")}
    missing = [table for table in TABLES if table not in tables]
    ok = integrity == ['ok'] and not missing
    return (0 if ok else 1), dict(file=str(path), ok=ok, integrity_check=integrity, missing_tables=missing)


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument('--root', type=Path, default=None, help='NRT state root (default: the collectors\' root)')
    parser.add_argument('--file', type=Path, default=None, help='check this queue file instead of the root\'s')
    args = parser.parse_args(argv)
    try:
        path = args.file if args.file else maintenance.existing(args.root or roots().collection('nrt'))
        code, result = check(path)
    except maintenance.MaintenanceError as exc:
        code, result = exc.exit_code, dict(ok=False, error=str(exc))
    except (sqlite3.Error, OSError) as exc:
        code, result = 1, dict(file=str(args.file or ''), ok=False, error=f'{type(exc).__name__}: {exc}')
    print(json.dumps(result, indent=2))
    return code


if __name__ == '__main__':
    sys.exit(main())
