"""Restore the NRT queue from the step 4 backup in the T09 rollback (PHOMAP 935ed7c1^:docs/NRT_COLLECTION.md, step 6).

    python scripts/nrt_queue_restore.py --backup <backup .sqlite3> --sha256 <its recorded SHA-256>

Run only with every collector and reader stopped, after scripts/nrt_queue_check.py failed. Each step must
succeed before the next, and any failure stops with exit 1 before the backup is copied, or after it with the
copy left in place for inspection; nothing is deleted:

1. the backup's SHA-256 must equal the recorded one;
2. no other handle may hold the queue, its -wal or its -shm (heliodata.nrt_queue_maintenance.busy_files);
3. the queue, -wal, -shm and -journal files that exist are moved together into a new dated folder
   rollback-aside-<UTC time> beside them; a file that cannot be moved (a sharing violation) stops it;
4. none of those four may then remain at the queue path (a sidecar that never existed is fine);
5. the backup is copied to the queue path (a file created there meanwhile stops it), and the copy's SHA-256
   must equal the recorded one;
6. scripts/nrt_queue_check.py must accept the copy (integrity_check ok, items and scopes tables).

The NRT root defaults to the one the collectors use (heliodata.roots) and is checked as by
scripts/nrt_queue_migrate.py, except that the queue may be missing. It prints one JSON summary. Exit codes:
0 restored and checked, 1 failed (see "error" and "stage").
"""
import argparse
import hashlib
import importlib.util
import json
import os
from datetime import datetime, timezone
from pathlib import Path
import sqlite3
import sys

from heliodata import nrt_queue_maintenance as maintenance
from heliodata.nrt_queue import RootMissing, RootRefused, checked_root, queue_path, refused_location
from heliodata.roots import roots

SIDECARS = ('-wal', '-shm', '-journal')

_spec = importlib.util.spec_from_file_location('nrt_queue_check', Path(__file__).with_name('nrt_queue_check.py'))
queue_check = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(queue_check)


class RestoreError(Exception):
    def __init__(self, stage, message):
        super().__init__(message)
        self.stage = stage


def sha256(path):
    digest = hashlib.sha256()
    with open(path, 'rb') as handle:
        for block in iter(lambda: handle.read(1 << 20), b''):
            digest.update(block)
    return digest.hexdigest()


def queue_files(path):
    """The queue and its sidecars, in the order they are moved."""
    return [path]+[path.with_name(path.name+suffix) for suffix in SIDECARS]


def _move(source, target):
    """Moves one file; fails (PermissionError) while another handle holds it without delete sharing."""
    os.rename(source, target)


def _copy(source, target):
    """Copies `source` to the new file `target`; a file already at `target` fails (FileExistsError)."""
    with open(source, 'rb') as reader, open(target, 'xb') as writer:
        for block in iter(lambda: reader.read(1 << 20), b''):
            writer.write(block)
        writer.flush()
        os.fsync(writer.fileno())


def restore(root, backup, expected, summary=None):
    """Restores the queue of the NRT root `root` from `backup` (SHA-256 `expected`) and returns `summary` (a new
    dict if None) with what it did; RestoreError on any failure, with `summary` filled up to that point."""
    expected = expected.strip().lower()
    summary = {} if summary is None else summary
    summary['backup'] = str(backup)
    try:
        root = checked_root(root, new=True)
    except (RootMissing, RootRefused) as exc:
        raise RestoreError('root', str(exc)) from None
    path = queue_path(root)
    summary['queue'] = str(path)
    for file in queue_files(path):
        refused = refused_location(file)
        if refused:
            raise RestoreError('root', f'{file} resolves to {refused}; nothing was moved')
    backup = Path(backup)
    if not backup.is_file():
        raise RestoreError('backup', f'Backup is missing: {backup}; nothing was moved')
    found = sha256(backup)
    if found != expected:
        raise RestoreError('backup', f'Backup SHA-256 is {found}, not the recorded {expected}; nothing was moved')
    busy = maintenance.busy_files(path)  # the queue, and its -wal and -shm that exist
    if busy:
        raise RestoreError('busy', f'Still open by another handle: {", ".join(busy)}; nothing was moved')
    aside = path.parent/('rollback-aside-'+datetime.now(timezone.utc).strftime('%Y%m%dT%H%M%S%fZ'))
    aside.mkdir()
    summary['aside'] = str(aside)
    moved = summary['moved'] = []
    for file in queue_files(path):
        if not os.path.lexists(file):
            continue
        try:
            _move(file, aside/file.name)
        except OSError as exc:
            raise RestoreError('move', f'{file} could not be moved ({type(exc).__name__}: {exc}); moved so far '
                                       f'{", ".join(moved) or "nothing"}; the backup was not copied') from None
        moved.append(str(file))
    left = [str(file) for file in queue_files(path) if os.path.lexists(file)]
    if left:
        raise RestoreError('move', f'Still at the queue path after the move: {", ".join(left)}; '
                                   'the backup was not copied')
    try:
        _copy(backup, path)
    except OSError as exc:
        raise RestoreError('copy', f'Copying the backup failed ({type(exc).__name__}: {exc})') from None
    copied = sha256(path)
    if copied != expected:
        raise RestoreError('copy', f'The copy at {path} has SHA-256 {copied}, not {expected}; left for inspection')
    try:
        code, checked = queue_check.check(path)
    except sqlite3.Error as exc:
        code, checked = 1, dict(file=str(path), ok=False, error=f'{type(exc).__name__}: {exc}')
    summary['check'] = checked
    if code != 0:
        raise RestoreError('check', f'The restored queue fails the check: {checked}; left for inspection')
    summary['sha256'] = copied
    return summary


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument('--root', type=Path, default=None, help='NRT state root (default: the collectors\' root)')
    parser.add_argument('--backup', type=Path, required=True, help='the backup file of step 4')
    parser.add_argument('--sha256', required=True, help='its SHA-256 as recorded in step 4')
    args = parser.parse_args(argv)
    summary = {}
    try:
        restore(args.root or roots().collection('nrt'), args.backup, args.sha256, summary)
        result, code = dict(ok=True, **summary), 0
    except RestoreError as exc:
        result, code = dict(ok=False, stage=exc.stage, error=str(exc), **summary), 1
    except OSError as exc:
        result, code = dict(ok=False, stage='io', error=f'{type(exc).__name__}: {exc}', **summary), 1
    print(json.dumps(result, indent=2))
    return code


if __name__ == '__main__':
    sys.exit(main())
