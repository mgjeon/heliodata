"""T09 core rollout maintenance: backup and single-process migration, the queue counts they install, and the
selection of the processes the rollout stops."""
import hashlib
import importlib.util
import json
import msvcrt
import random
import sqlite3
from contextlib import closing
from pathlib import Path

import pytest

from heliodata import nrt_queue_maintenance as maintenance
from heliodata import nrt_queue_metrics
from heliodata.nrt_queue import queue_path

ROOT = Path(__file__).parents[1]
spec = importlib.util.spec_from_file_location('nrt_queue_migrate', ROOT/'scripts/nrt_queue_migrate.py')
script = importlib.util.module_from_spec(spec)
spec.loader.exec_module(script)
spec = importlib.util.spec_from_file_location('nrt_queue_check', ROOT/'scripts/nrt_queue_check.py')
queue_check = importlib.util.module_from_spec(spec)
spec.loader.exec_module(queue_check)
spec = importlib.util.spec_from_file_location('nrt_queue_restore', ROOT/'scripts/nrt_queue_restore.py')
queue_restore = importlib.util.module_from_spec(spec)
spec.loader.exec_module(queue_restore)
spec = importlib.util.spec_from_file_location('nrt_status_report_for_maintenance', ROOT/'scripts/nrt_status_report.py')
report = importlib.util.module_from_spec(spec)
spec.loader.exec_module(report)


def old_queue(root, items=3):
    """A queue in the pre-T09 format: items and scopes only, in WAL mode, with every connection closed."""
    path = queue_path(root)
    path.parent.mkdir(parents=True)
    with closing(sqlite3.connect(path, isolation_level=None)) as db:
        db.execute('PRAGMA journal_mode=WAL')
        for statement in nrt_queue_metrics.SCHEMA[:3]:
            db.execute(statement)
        db.executemany('INSERT INTO items (product,item,observed,payload,state,updated) VALUES (?,?,?,?,?,?)',
                       [('AIA171', f'i{n}', float(n), '{}', 'done' if n % 2 else 'pending', 1.0) for n in range(items)])
        db.execute("INSERT INTO scopes VALUES ('AIA171','s',1.0,1,?,NULL)", (items,))
    assert maintenance.open_files(path) == [] and maintenance.busy_files(path) == []
    return path


def run(capsys, *argv):
    code = script.main(list(argv))
    return code, json.loads(capsys.readouterr().out)


def test_the_script_offers_only_backup_and_migrate(capsys):
    for command in ('check-aia', 'restore-done'):
        with pytest.raises(SystemExit):
            script.main([command])
    capsys.readouterr()
    assert not hasattr(maintenance, 'check_aia') and not hasattr(maintenance, 'restore_done')


def checked(capsys, *argv):
    code = queue_check.main(list(argv))
    return code, json.loads(capsys.readouterr().out)


def test_rollback_check_accepts_only_an_existing_intact_queue_and_creates_nothing(tmp_path, capsys):
    """The rollback check (PHOMAP 935ed7c1^:docs/NRT_COLLECTION.md step 6) never creates a missing queue, which a plain
    sqlite3.connect would do with an integrity_check of ok, and requires the items and scopes tables."""
    missing = tmp_path/'missing'/'queue.sqlite3'
    missing.parent.mkdir()
    code, result = checked(capsys, '--file', str(missing))
    assert code == 2 and not result['ok'] and not missing.exists() and list(missing.parent.iterdir()) == []
    with closing(sqlite3.connect(tmp_path/'plain.sqlite3')) as db:  # what the plain check would have done
        assert db.execute('PRAGMA integrity_check').fetchall() == [('ok',)]

    empty = tmp_path/'empty.sqlite3'
    empty.write_bytes(b'')
    code, result = checked(capsys, '--file', str(empty))
    assert code == 1 and result['integrity_check'] == ['ok'] and result['missing_tables'] == ['items', 'scopes']
    assert empty.read_bytes() == b''

    queue = old_queue(tmp_path/'root')
    before = queue.read_bytes()
    code, result = checked(capsys, '--root', str(tmp_path/'root'))
    assert code == 0 and result['ok'] and result['file'] == str(queue) and result['missing_tables'] == []
    # SQLite leaves the -wal and -shm of a WAL queue behind a read-only reader; no handle stays open.
    assert queue.read_bytes() == before and maintenance.busy_files(queue) == []

    partial = tmp_path/'partial.sqlite3'
    with closing(sqlite3.connect(partial)) as db:
        db.execute(nrt_queue_metrics.SCHEMA[0])
    code, result = checked(capsys, '--file', str(partial))
    assert code == 1 and result['missing_tables'] == ['scopes']

    damaged = tmp_path/'damaged.sqlite3'
    damaged.write_bytes(b'not a database'*512)
    code, result = checked(capsys, '--file', str(damaged))
    assert code == 1 and not result['ok'] and 'DatabaseError' in result['error']

    (tmp_path/'bare').mkdir()
    code, result = checked(capsys, '--root', str(tmp_path/'bare'))
    assert code == 2 and not result['ok'] and not queue_path(tmp_path/'bare').exists()


def damaged_with_backup(tmp_path):
    """An NRT root whose queue was backed up (step 4) and then damaged, with a -wal, -shm and -journal beside it."""
    root = tmp_path/'root'
    path = old_queue(root)
    saved = maintenance.backup(root, tmp_path/'backups')
    path.write_bytes(b'damaged'*1000)
    for suffix in ('-wal', '-shm', '-journal'):
        path.with_name(path.name+suffix).write_bytes(suffix.encode()*10)
    return root, path, saved


def restored(capsys, root, backup, sha256):
    code = queue_restore.main(['--root', str(root), '--backup', str(backup), '--sha256', sha256])
    return code, json.loads(capsys.readouterr().out)


def test_rollback_restore_moves_every_queue_file_aside_then_checks_the_copy(tmp_path, capsys):
    root, path, saved = damaged_with_backup(tmp_path)
    code, result = restored(capsys, root, saved['backup'], saved['sha256'].upper())
    assert code == 0 and result['ok'] and result['sha256'] == saved['sha256'] and result['check']['ok']
    aside = Path(result['aside'])
    assert aside.parent == path.parent and sorted(item.name for item in aside.iterdir()) == sorted(
        path.name+suffix for suffix in ('', '-journal', '-shm', '-wal'))
    assert (aside/path.name).read_bytes() == b'damaged'*1000
    assert hashlib.sha256(Path(saved['backup']).read_bytes()).hexdigest() == saved['sha256']
    with closing(sqlite3.connect(path.absolute().as_uri()+'?mode=ro', uri=True)) as db:
        assert db.execute('SELECT count(*) FROM items').fetchone() == (3,)


def test_rollback_restore_stops_before_copying_on_any_failure(tmp_path, capsys, monkeypatch):
    root, path, saved = damaged_with_backup(tmp_path)
    wal = path.with_name(path.name+'-wal')
    # A backup whose SHA-256 is not the recorded one: nothing is moved.
    code, result = restored(capsys, root, saved['backup'], '0'*64)
    assert code == 1 and result['stage'] == 'backup' and path.read_bytes() == b'damaged'*1000
    assert not list(path.parent.glob('rollback-aside-*'))
    # Another handle holds the -wal (Python opens without delete sharing): refused before anything is moved.
    with open(wal, 'r+b'):
        code, result = restored(capsys, root, saved['backup'], saved['sha256'])
        assert code == 1 and result['stage'] == 'busy' and str(wal) in result['error']
        assert path.read_bytes() == b'damaged'*1000 and not list(path.parent.glob('rollback-aside-*'))
        # Codex reproduction: the move of the held -wal fails (a sharing violation); without the busy check the
        # restore still stops there and never copies the backup onto the queue path.
        monkeypatch.setattr(maintenance, 'busy_files', lambda queue: [])
        code, result = restored(capsys, root, saved['backup'], saved['sha256'])
        assert code == 1 and result['stage'] == 'move' and 'PermissionError' in result['error']
        assert result['moved'] == [str(path)] and not path.exists() and wal.exists()


def test_rollback_restore_refuses_a_left_sidecar_a_bad_copy_and_a_failed_check(tmp_path, capsys, monkeypatch):
    root, path, saved = damaged_with_backup(tmp_path)
    shm = path.with_name(path.name+'-shm')
    move = queue_restore._move
    # A move that leaves the -shm in place (reported as done): the restore stops before copying.
    monkeypatch.setattr(queue_restore, '_move', lambda source, target: None if source == shm else move(source, target))
    code, result = restored(capsys, root, saved['backup'], saved['sha256'])
    assert code == 1 and result['stage'] == 'move' and str(shm) in result['error'] and not path.exists()
    monkeypatch.setattr(queue_restore, '_move', move)
    # A copy whose bytes differ from the backup: stopped, the copy left for inspection.
    monkeypatch.setattr(queue_restore, '_copy', lambda source, target: Path(target).write_bytes(b'partial'))
    code, result = restored(capsys, root, saved['backup'], saved['sha256'])
    assert code == 1 and result['stage'] == 'copy' and path.read_bytes() == b'partial'
    monkeypatch.undo()
    # A verified backup that is not a queue (no tables) fails the check of the restored copy.
    empty = tmp_path/'not-a-queue.sqlite3'
    with closing(sqlite3.connect(empty)) as db:
        db.execute('CREATE TABLE other (x)')
    digest = hashlib.sha256(empty.read_bytes()).hexdigest()
    code, result = restored(capsys, root, empty, digest)
    assert code == 1 and result['stage'] == 'check' and result['check']['missing_tables'] == ['items', 'scopes']
    # A verified backup that is not a database at all: the check of the copy fails, with a JSON summary.
    garbage = tmp_path/'garbage.sqlite3'
    garbage.write_bytes(b'not a database'*512)
    code, result = restored(capsys, root, garbage, hashlib.sha256(garbage.read_bytes()).hexdigest())
    assert code == 1 and result['stage'] == 'check' and 'DatabaseError' in result['check']['error']


def test_migration_dry_run_only_reads_then_the_migration_counts_every_item(tmp_path, capsys):
    path = old_queue(tmp_path)
    before = path.read_bytes()
    code, preview = run(capsys, '--root', str(tmp_path), 'migrate', '--dry-run')
    assert code == 0 and preview['would_migrate'] and preview['items'] == 3 and not preview['already_migrated']
    assert path.read_bytes() == before and maintenance.open_files(path) == []

    code, done = run(capsys, '--root', str(tmp_path/'manifests'/'..'), 'migrate')  # a root given unnormalized
    assert code == 0 and done['migrated'] and done['counted_items'] == 3 and done['seconds'] >= 0
    assert done['queue'] == str(path) and maintenance.busy_files(path) == []
    with closing(sqlite3.connect(path)) as db:
        assert nrt_queue_metrics.has_counts(db)
        assert dict(db.execute("SELECT state, count FROM queue_item_counts WHERE product='AIA171'")) == {'done': 1, 'pending': 2}

    code, again = run(capsys, '--root', str(tmp_path), 'migrate')
    assert code == 0 and not again['migrated'] and again['already_migrated']


def test_migration_whose_counts_disagree_commits_nothing(tmp_path, capsys, monkeypatch):
    path = old_queue(tmp_path)

    def disagree(db):
        db.execute("UPDATE queue_item_counts SET count=count+1 WHERE state='done'")
        verify(db)

    verify = nrt_queue_metrics.verify
    monkeypatch.setattr(nrt_queue_metrics, 'verify', disagree)
    code, result = run(capsys, '--root', str(tmp_path), 'migrate')
    assert code == 1 and 'not committed' in result['error']
    with closing(sqlite3.connect(path)) as db:
        assert not nrt_queue_metrics.has_counts(db)
    monkeypatch.setattr(nrt_queue_metrics, 'verify', verify)
    code, result = run(capsys, '--root', str(tmp_path), 'migrate')
    assert code == 0 and result['migrated']
    # Counts of an earlier migration that drifted are reported, not trusted.
    with closing(sqlite3.connect(path, isolation_level=None)) as db:
        db.execute("UPDATE queue_item_counts SET count=count+1 WHERE state='pending'")
    code, result = run(capsys, '--root', str(tmp_path), 'migrate')
    assert code == 1 and 'disagree' in result['error']


def test_missing_queue_and_open_connections_stop_every_writing_command(tmp_path, capsys):
    for command in (['migrate'], ['migrate', '--dry-run'], ['backup', '--dest', str(tmp_path/'copy')]):
        code, result = run(capsys, '--root', str(tmp_path/'absent'), *command)
        assert code == 2 and 'missing' in result['error']
    assert not (tmp_path/'absent').exists()
    path = old_queue(tmp_path)
    with closing(sqlite3.connect(path)) as live:
        live.execute("UPDATE items SET updated=2 WHERE item='i0'")
        live.commit()
        code, result = run(capsys, '--root', str(tmp_path), 'migrate')
        assert code == 3 and 'still open' in result['error']
        code, result = run(capsys, '--root', str(tmp_path), 'backup', '--dest', str(tmp_path/'copy'))
        assert code == 3
    with closing(sqlite3.connect(path)) as db:
        assert not nrt_queue_metrics.has_counts(db)


@pytest.mark.parametrize('kind', ('never ran SQL', 'read-only viewer', 'rollback journal', 'WAL read transaction'))
def test_every_kind_of_open_connection_blocks_a_writing_step(tmp_path, capsys, kind):
    """T09 recheck, medium 4: no -wal file is needed to see another connection."""
    path = old_queue(tmp_path)
    if kind == 'rollback journal':
        with closing(sqlite3.connect(path, isolation_level=None)) as db:
            db.execute('PRAGMA journal_mode=DELETE')
    if kind == 'read-only viewer':
        other = sqlite3.connect(path.resolve().as_uri()+'?mode=ro', uri=True)
    else:
        other = sqlite3.connect(path, isolation_level=None)
    with closing(other):
        if kind != 'never ran SQL':
            if kind == 'WAL read transaction':
                other.execute('BEGIN')
            other.execute('SELECT count(*) FROM items').fetchone()
        assert kind != 'never ran SQL' or maintenance.open_files(path) == []
        code, result = run(capsys, '--root', str(tmp_path), 'migrate')
        assert code == 3 and 'still open' in result['error']
        code, preview = run(capsys, '--root', str(tmp_path), 'migrate', '--dry-run')
        assert code == 0 and str(path) in preview['open_files']
    code, result = run(capsys, '--root', str(tmp_path), 'migrate')
    assert code == 0 and result['migrated']


def test_exclusive_step_keeps_late_connections_out_until_it_ends(tmp_path):
    path = old_queue(tmp_path)
    with maintenance.exclusive(tmp_path) as db:
        db.execute('SELECT count(*) FROM items').fetchone()
        with closing(sqlite3.connect(path, timeout=0)) as late:
            with pytest.raises(sqlite3.OperationalError, match='locked'):
                late.execute('SELECT count(*) FROM items').fetchone()
    with closing(sqlite3.connect(path, timeout=0)) as late:
        assert late.execute('SELECT count(*) FROM items').fetchone() == (3,)


def test_a_running_collector_blocks_a_writing_step(tmp_path, capsys):
    path = old_queue(tmp_path)
    lock = path.parent/'aia.lock'
    with lock.open('a+b') as handle:
        handle.write(b'0')
        handle.flush()
        handle.seek(0)
        msvcrt.locking(handle.fileno(), msvcrt.LK_NBLCK, 1)  # as heliodata.nrt_products.main does
        code, result = run(capsys, '--root', str(tmp_path), 'migrate')
        assert code == 3 and 'aia' in result['error']
        handle.seek(0)
        msvcrt.locking(handle.fileno(), msvcrt.LK_UNLCK, 1)
    code, result = run(capsys, '--root', str(tmp_path), 'migrate')
    assert code == 0 and result['migrated']
    with lock.open('a+b') as handle:  # released again after the step
        handle.seek(0)
        msvcrt.locking(handle.fileno(), msvcrt.LK_NBLCK, 1)
        handle.seek(0)
        msvcrt.locking(handle.fileno(), msvcrt.LK_UNLCK, 1)


def test_refused_roots_and_sqlite_failures_still_print_a_summary(tmp_path, capsys, monkeypatch):
    from heliodata import data_roots

    code, result = run(capsys, '--root', 'E:/phomap/nrt', 'migrate', '--dry-run')
    assert code == 1 and 'E:' in result['error']
    legacy, current = tmp_path/'old/nrt', tmp_path/'raw/manifests/phomap/nrt'
    old_queue(current)
    legacy.mkdir(parents=True)
    monkeypatch.setattr(data_roots, 'ALIASES', ((legacy, current),))
    code, result = run(capsys, '--root', str(legacy), 'migrate')
    assert code == 1 and 'legacy spelling' in result['error']
    broken = tmp_path/'broken'
    queue_path(broken).parent.mkdir(parents=True)
    queue_path(broken).write_bytes(b'not a database'*100)
    code, result = run(capsys, '--root', str(broken), 'migrate', '--dry-run')
    assert code == 1 and 'DatabaseError' in result['error'] and result['command'] == 'migrate'


def test_backup_is_a_checked_copy_with_its_hash(tmp_path, capsys):
    path = old_queue(tmp_path, items=5)
    code, result = run(capsys, '--root', str(tmp_path), 'backup', '--dest', str(tmp_path/'backups'))
    assert code == 0 and result['integrity'] == 'ok' and result['items'] == 5 and result['scopes'] == 1
    assert result['exclusive']
    copy = Path(result['backup'])
    assert copy.parent == tmp_path/'backups'
    assert hashlib.sha256(copy.read_bytes()).hexdigest() == result['sha256']
    with closing(sqlite3.connect(copy)) as db:
        assert db.execute("SELECT count(*) FROM items WHERE state='done'").fetchone()[0] == 2
    assert maintenance.open_files(path) == []
    with pytest.raises(maintenance.MaintenanceError, match='E:'):
        maintenance.backup(tmp_path, 'E:/phomap-backup')
    with closing(sqlite3.connect(path)) as live:
        live.execute('SELECT 1').fetchone()
        code, result = run(capsys, '--root', str(tmp_path), 'backup', '--dest', str(tmp_path/'open'), '--allow-open')
        assert code == 0 and not result['exclusive'] and result['items'] == 5


def test_e_refusal_follows_junctions_to_the_refused_drive(tmp_path, capsys, monkeypatch):
    """T09 third recheck, medium 3: a folder that only leads to E: through a junction is E: (a stand-in here)."""
    import _winapi

    from heliodata import nrt_queue

    assert nrt_queue.refused_location('E:/phomap/nrt') == 'E:\\'  # a path written on E: is refused untouched
    assert nrt_queue.refused_location('//?/e:/phomap') == 'E:\\'
    assert nrt_queue.refused_location(tmp_path/'nrt') is None
    aisfm = tmp_path/'aisfm'
    aisfm.mkdir()
    monkeypatch.setattr(nrt_queue, 'REFUSED_ROOTS', (str(aisfm),))
    link = tmp_path/'link'
    _winapi.CreateJunction(str(aisfm), str(link))
    old_queue(aisfm/'nrt')
    code, result = run(capsys, '--root', str(link/'nrt'), 'migrate', '--dry-run')
    assert code == 1 and str(aisfm) in result['error']
    old_queue(tmp_path/'nrt')
    for allow_open in (False, True):
        with pytest.raises(maintenance.MaintenanceError, match='AISFM'):
            # Resolved through the nearest existing folder, the junction.
            maintenance.backup(tmp_path/'nrt', link/'not-yet'/'backups', allow_open=allow_open)
    assert not (aisfm/'not-yet').exists()


@pytest.mark.parametrize('level', ('manifests/operations', 'manifests/operations/nrt-queue'))
def test_a_queue_folder_that_is_a_junction_to_the_refused_drive_is_never_written(tmp_path, capsys, monkeypatch, level):
    """T09 third recheck (core): the NRT root is an ordinary folder, but its queue folder is a real Windows junction
    to a refused drive (a C: stand-in for E:). No step writes the count schema, a backup or a lock there."""
    import _winapi

    from heliodata import nrt_queue

    protected = tmp_path/'protected'
    protected.mkdir()
    monkeypatch.setattr(nrt_queue, 'REFUSED_ROOTS', (str(protected),))
    elsewhere = tmp_path/'elsewhere'
    old_queue(elsewhere)  # the real queue, under the stand-in once moved
    target = protected/'queue-folder'
    (elsewhere/level).rename(target)
    root = tmp_path/'nrt'
    (root/level).parent.mkdir(parents=True)
    _winapi.CreateJunction(str(target), str(root/level))
    assert queue_path(root).is_file()  # the queue is reachable through the junction
    path = queue_path(root)
    real = target/path.relative_to(root/level)
    before = real.read_bytes()
    for command in (['migrate'], ['migrate', '--dry-run'], ['backup', '--dest', str(tmp_path/'backups')]):
        code, result = run(capsys, '--root', str(root), *command)
        assert code == 1 and 'junction or link' in result['error'] and str(protected) in result['error'], result
    assert real.read_bytes() == before
    assert sorted(p.name for p in real.parent.iterdir()) == ['queue.sqlite3']
    with closing(sqlite3.connect(real.resolve().as_uri()+'?mode=ro', uri=True)) as db:
        assert not nrt_queue_metrics.has_counts(db)
    assert not (tmp_path/'backups').exists()
    with pytest.raises(maintenance.MaintenanceError, match='junction'):
        with maintenance.exclusive(root):
            pass


def full_scan_copy(path, copy):
    """The rows of queue `path` in a queue without counts, so its metrics come from the full table scan."""
    copy.unlink(missing_ok=True)
    with closing(sqlite3.connect(path)) as source, closing(sqlite3.connect(copy)) as target:
        for statement in nrt_queue_metrics.SCHEMA[:3]:
            target.execute(statement)
        for table in ('items', 'scopes'):
            rows = source.execute(f'SELECT * FROM {table}').fetchall()
            marks = ','.join('?'*len(rows[0])) if rows else None
            if rows:
                target.executemany(f'INSERT INTO {table} VALUES ({marks})', rows)
        target.commit()
    return copy


def assert_metrics_match(path, scan, now):
    from heliodata.nrt_queue import read_progress

    full_scan_copy(path, scan)
    with closing(sqlite3.connect(scan)) as db:
        assert not nrt_queue_metrics.has_counts(db)
    with closing(sqlite3.connect(path)) as db:
        nrt_queue_metrics.verify(db)
    assert read_progress(path) == read_progress(scan)
    for products in (('HMI',), ('AIA171', 'PHI'), ('none',)):
        assert read_progress(path, products=products) == read_progress(scan, products=products)
    assert report.queue_metrics(path, now) == report.queue_metrics(scan, now)


def test_counts_match_a_full_scan_before_and_after_migration_and_after_random_writes(tmp_path, capsys, monkeypatch):
    """The review's randomized check as a test: 3,000 queue operations of the collectors' API (listing, republishing,
    done to pending relisting, failures with retries, scope listings that fail) keep the counts equal to a full scan."""
    from heliodata import nrt_queue

    rng = random.Random(20261130)
    clock = [1_000_000.0]
    monkeypatch.setattr(nrt_queue.time, 'time', lambda: clock[0])
    products, states = ('HMI', 'AIA171', 'PHI', 'EUI174'), ('pending', 'done', 'absent')
    path = old_queue(tmp_path, items=40)
    with closing(sqlite3.connect(path, isolation_level=None)) as db:
        db.executemany('INSERT INTO items (product,item,observed,payload,state,attempts,updated) VALUES (?,?,?,?,?,?,?)',
                       [(rng.choice(products), f'old{n}', clock[0]-rng.uniform(0, 9e4), '{}',
                         rng.choice(('pending', 'done', 'failed', 'absent')), 0, clock[0]-rng.uniform(0, 9e4))
                        for n in range(200)])
        db.executemany('INSERT INTO scopes VALUES (?,?,?,?,?,?)',
                       [(rng.choice(products), f's{n}', clock[0]-rng.uniform(0, 9e4), 0, 1, rng.choice((None, 'URLError')))
                        for n in range(30)])
    scan = tmp_path/'scan.sqlite3'
    before = report.queue_metrics(path, clock[0])
    assert before == report.queue_metrics(full_scan_copy(path, scan), clock[0])
    code, result = run(capsys, '--root', str(tmp_path), 'migrate')
    assert code == 0 and result['migrated'] and result['counted_items'] == 240
    assert report.queue_metrics(path, clock[0]) == before  # the migration changes no reported metric
    assert_metrics_match(path, scan, clock[0])

    queue = nrt_queue.Queue(path)
    try:
        for step in range(3000):
            clock[0] += rng.uniform(0, 30)
            product = rng.choice(products)
            item = f'i{rng.randrange(150)}'
            choice = rng.random()
            if choice < 0.35:  # a listing, sometimes republishing a known item or relisting a done one as pending
                queue.add_many([(product, f'i{rng.randrange(150)}', clock[0]-rng.uniform(0, 9e4),
                                 {'version': rng.randrange(3)}, rng.choice(states)) for _ in range(rng.randrange(1, 6))])
            elif choice < 0.55:
                queue.finish(product, item, 'failed', 'network')  # a retry backs off; unknown items change nothing
            elif choice < 0.75:
                queue.finish(product, item, rng.choice(('done', 'absent', 'pending')))
            elif choice < 0.95:
                queue.record_scope(product, f's{rng.randrange(40)}', settled=rng.random() < 0.3,
                                   count=rng.randrange(5), error=rng.choice((None, None, 'URLError')))
            else:  # a writer that fails mid-transaction commits nothing
                db = queue.db()
                db.execute('BEGIN IMMEDIATE')
                db.execute('UPDATE items SET state=? WHERE product=?', (rng.choice(states), product))
                db.execute('ROLLBACK')
            if step % 500 == 499:
                assert_metrics_match(path, scan, clock[0])
    finally:
        queue.db().close()
    assert_metrics_match(path, scan, clock[0])
    code, again = run(capsys, '--root', str(tmp_path), 'migrate')  # an earlier migration's counts still match
    assert code == 0 and again['already_migrated']


def test_rollout_stop_selects_only_this_checkouts_queue_processes():
    import shutil
    import subprocess

    shell = shutil.which('powershell') or shutil.which('pwsh')
    if shell is None:
        pytest.skip('PowerShell is unavailable')
    check = ROOT/'tests'/'test-nrt-rollout-stop.ps1'
    result = subprocess.run([shell, '-NoProfile', '-NonInteractive', '-ExecutionPolicy', 'Bypass', '-File', str(check)],
                            capture_output=True, text=True, errors='replace', timeout=120)
    assert result.returncode == 0 and 'ok' in result.stdout, result.stdout+result.stderr


@pytest.mark.parametrize('form', ['file', 'session'])
def test_rollout_stop_reads_every_pid_across_the_shell_boundary(tmp_path, form):
    """Several PIDs reach the stop step whole, through powershell -File and through & in one session.

    The target is an empty checkout under tmp_path whose root rule names a root under tmp_path and whose task list
    is a stand-in, so nothing is selected, no D: path or real scheduled task is read, and the stop refuses
    (stopping nothing) with the PIDs it read in its message."""
    import shutil
    import subprocess

    shell = shutil.which('powershell') or shutil.which('pwsh')
    if shell is None:
        pytest.skip('PowerShell is unavailable')
    checkout = tmp_path/'checkout'
    (checkout/'scripts').mkdir(parents=True)
    # The helper dot-sources this file, so its Get-ScheduledTask stands in for the real one: one registered PHI
    # supervisor of the temporary checkout (its launcher by absolute path), whose process is not running.
    keep = checkout/'scripts'/'keep-nrt-running.ps1'
    launcher = checkout/'.services-runtime'/'task-launcher-0123abcd.exe'
    (checkout/'scripts'/'collection-roots.ps1').write_text(
        "function Resolve-CollectionRoot([string]$Path) { if ($Path) { $Path } else { '"+(tmp_path/'nrt').as_posix()+"' } }\n"
        "function Get-ScheduledTask { [pscustomobject]@{ TaskName = 'PHOMAP NRT 1 PHI-FDT'; Actions = @([pscustomobject]@{\n"
        f"    Execute = '{launcher}'; Arguments = '-NoProfile -File \"{keep}\" -Service phi' }}) }} }}\n")
    (checkout/'scripts'/'keep-nrt-running.ps1').write_text('# placeholder\n')
    helper = ROOT/'scripts'/'stop-nrt-rollout.ps1'
    base = [shell, '-NoProfile', '-NonInteractive', '-ExecutionPolicy', 'Bypass']
    if form == 'file':
        command = base+['-File', str(helper), '-Repo', str(checkout), '-Stop', '-ProcessId', '101,202']
    else:
        command = base+['-Command', f"& '{helper}' -Repo '{checkout}' -Stop -ProcessId @(101,202)"]
    result = subprocess.run(command, capture_output=True, text=True, errors='replace', timeout=120)
    output = ' '.join((result.stdout+result.stderr).split())
    assert result.returncode != 0, output
    assert 'nothing was stopped' in output and '(listed: 101,202)' in output, output
