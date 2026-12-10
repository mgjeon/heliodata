"""NRT queue maintenance for the T09 core rollout (PHOMAP 935ed7c1^:docs/NRT_COLLECTION.md, "T09 core rollout").

    python scripts/nrt_queue_migrate.py backup --dest tmp/nrt-queue-backup
    python scripts/nrt_queue_migrate.py migrate --dry-run
    python scripts/nrt_queue_migrate.py migrate

The NRT root defaults to the one the collectors use (heliodata.roots, the same rule as
scripts/collection-roots.ps1 Resolve-CollectionRoot). A given --root is normalized; one on E: (also through a
junction or link), a legacy spelling (D:/phomap/nrt) of the root now in use, or a missing directory is
refused. Every step that writes (backup, migrate) first holds the queue alone: no collector lock taken,
no other handle on the queue files, then an exclusive SQLite lock until it ends
(heliodata.nrt_queue_maintenance). Each command prints one JSON summary, also when it fails. Exit codes:
0 done, 1 failed, 2 queue missing, 3 a collector or another queue connection is still open.
"""
import argparse
import json
from pathlib import Path
import sqlite3
import sys

from heliodata import nrt_queue_maintenance as maintenance
from heliodata.roots import roots


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument('--root', type=Path, default=None, help='NRT state root (default: the collectors\' root)')
    commands = parser.add_subparsers(dest='command', required=True)
    copy = commands.add_parser('backup', help='consistent SQLite backup with an integrity check')
    copy.add_argument('--dest', type=Path, required=True, help='folder for the copy: C: tmp/ or F:, never E:')
    copy.add_argument('--allow-open', action='store_true',
                      help='copy one consistent snapshot even though other connections are open (not exclusive)')
    move = commands.add_parser('migrate', help='install queue counts and triggers from this single process')
    move.add_argument('--dry-run', action='store_true', help='only read what the migration would do')
    args = parser.parse_args(argv)
    root = args.root or roots().collection('nrt')
    try:
        if args.command == 'backup':
            result = maintenance.backup(root, args.dest, allow_open=args.allow_open)
        else:
            result = maintenance.migrate(root, dry_run=args.dry_run)
    except maintenance.MaintenanceError as exc:
        print(json.dumps(dict(command=args.command, root=str(root), error=str(exc)), indent=2))
        return exc.exit_code
    except (sqlite3.Error, OSError) as exc:
        print(json.dumps(dict(command=args.command, root=str(root), error=f'{type(exc).__name__}: {exc}'), indent=2))
        return 1
    print(json.dumps(dict(command=args.command, root=str(root), **result), indent=2))
    return 0


if __name__ == '__main__':
    sys.exit(main())
