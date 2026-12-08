import json
import os
import sqlite3
import subprocess
import sys
from concurrent.futures import FIRST_COMPLETED, ThreadPoolExecutor, wait
from contextlib import closing
from threading import Barrier

import pytest

from heliodata import lookup_cache, raw_moves, roots
from heliodata.locking import root_lock
from heliodata.storage import resolve_locator


def receipts(archive, rows):
    log = archive / "manifests" / "moves.jsonl"
    log.parent.mkdir(parents=True, exist_ok=True)
    log.write_text("".join(json.dumps(row) + "\n" for row in rows), encoding="utf-8")


def test_a_moved_original_is_found_from_its_old_relative_or_absolute_path(tmp_path, monkeypatch):
    archive, root = tmp_path / "raw", tmp_path / "sci"
    old = root / "so/phi/raw/2025/04/13/x.fits"
    new = archive / "sci/so/phi/L2/blos/R4/2025/04/13/x.fits"
    receipts(archive, [{"source": str(old), "target": str(new), "outcome": "renamed", "dry_run": False},
                       {"source": str(root / "so/phi/raw/y.fits"), "target": str(archive / "y.fits"), "outcome": "conflict: target holds other bytes"}])
    monkeypatch.setattr(raw_moves, "ARCHIVE", archive)
    monkeypatch.setattr(raw_moves, "RECHECK_SECONDS", 0.0)
    assert raw_moves.moved(old) == new
    assert raw_moves.moved(str(old).replace("\\", "/").upper()) == new  # spelling and case do not matter on Windows
    assert raw_moves.moved(root / "so/phi/raw/y.fits") is None  # a refused move did not move anything
    assert resolve_locator(str(old), root) == str(new)
    assert resolve_locator("so/phi/raw/2025/04/13/x.fits", root) == str(new)


def test_a_target_outside_the_archive_is_ignored(tmp_path, monkeypatch):
    archive = tmp_path / "raw"
    receipts(archive, [{"source": str(tmp_path / "a.fits"), "target": str(tmp_path / "elsewhere/a.fits"), "outcome": "renamed"}])
    monkeypatch.setattr(raw_moves, "ARCHIVE", archive)
    monkeypatch.setattr(raw_moves, "RECHECK_SECONDS", 0.0)
    assert raw_moves.moved(tmp_path / "a.fits") is None


def test_no_receipt_log_means_nothing_moved(tmp_path, monkeypatch):
    monkeypatch.setattr(raw_moves, "ARCHIVE", tmp_path / "raw")
    monkeypatch.setattr(raw_moves, "RECHECK_SECONDS", 0.0)
    assert raw_moves.moved(tmp_path / "a.fits") is None


def test_an_original_in_the_archive_is_contained_from_a_source_root(tmp_path, monkeypatch):
    import pytest

    from heliodata.storage import contained

    archive, root = tmp_path / "raw", tmp_path / "sci"
    root.mkdir()
    monkeypatch.setattr(raw_moves, "ARCHIVE", archive)
    inside = archive / "sci/so/phi/L2/blos/R4/2025/04/13/x.fits"
    assert contained(root, inside) == inside.resolve()
    with pytest.raises(Exception):
        contained(root, tmp_path / "elsewhere/x.fits")


def test_a_folder_is_listed_by_recorded_paths_as_if_nothing_had_moved(tmp_path):
    import json

    from heliodata import raw_moves

    raw_moves._state.update(archive=None)
    folder, archive = tmp_path / "sci/sdo/hmi/raw", tmp_path / "raw"
    stays = folder / "2024/03/02/hmi.M_720s_2.fits"
    stays.parent.mkdir(parents=True)
    stays.write_bytes(b"")
    gone = folder / "2024/03/02/hmi.M_720s_1.fits"
    target = archive / "sci/sdo/hmi/M_720s/jsoc/2024/03/02/hmi.M_720s.1.magnetogram.fits"
    target.parent.mkdir(parents=True)
    target.write_bytes(b"")
    vanished = folder / "2024/03/02/hmi.M_720s_3.fits"
    rows = [{"source": str(gone), "target": str(target), "outcome": "renamed"},
            {"source": str(vanished), "target": str(archive / "missing.fits"), "outcome": "renamed"}]
    (archive / "manifests").mkdir(parents=True)
    (archive / "manifests/moves.jsonl").write_text("".join(json.dumps(row) + chr(10) for row in rows))
    assert raw_moves.held(folder, "hmi.M_720s_*.fits", archive) == [gone, stays]
    raw_moves._state.update(archive=None)
    assert raw_moves.held(folder / "2024/03/02", "*_2.fits", archive) == [stays]


def test_a_grown_receipt_log_is_read_from_where_the_last_read_stopped(tmp_path, monkeypatch):
    import json

    from heliodata import raw_moves

    monkeypatch.setattr(raw_moves, "RECHECK_SECONDS", 0.0)
    raw_moves._state.update(archive=None)
    archive = tmp_path / "raw"
    log = archive / "manifests/moves.jsonl"
    log.parent.mkdir(parents=True)
    first = {"source": str(tmp_path / "a.fits"), "target": str(archive / "a.fits"), "outcome": "renamed"}
    second = {"source": str(tmp_path / "b.fits"), "target": str(archive / "b.fits"), "outcome": "renamed"}
    log.write_text(json.dumps(first) + chr(10) + json.dumps(second)[:20], encoding="utf-8")  # the second line is half written
    assert raw_moves.moved(first["source"], archive) == archive / "a.fits"
    assert raw_moves.moved(second["source"], archive) is None
    with log.open("a", encoding="utf-8") as stream:
        stream.write(json.dumps(second)[20:] + chr(10))
    assert raw_moves.moved(second["source"], archive) == archive / "b.fits"
    log.write_text(json.dumps(second) + chr(10), encoding="utf-8")  # a replaced, shorter log is read again from the start
    assert raw_moves.moved(first["source"], archive) is None


def test_a_file_moved_twice_is_found_at_its_last_place(tmp_path, monkeypatch):
    import json

    from heliodata import raw_moves

    monkeypatch.setattr(raw_moves, "RECHECK_SECONDS", 0.0)
    raw_moves._state.update(archive=None)
    archive = tmp_path / "raw"
    first, last = archive / "nrt/wrong/a.fits", archive / "nrt/right/a.fits"
    last.parent.mkdir(parents=True)
    last.write_bytes(b"x")
    old = tmp_path / "nrt/so/a.fits"
    (archive / "manifests").mkdir(parents=True)
    (archive / "manifests/moves.jsonl").write_text("".join(json.dumps(row) + chr(10) for row in [
        {"source": str(old), "target": str(first), "outcome": "renamed"},
        {"source": str(first), "target": str(last), "outcome": "renamed"}]))
    assert raw_moves.moved(old, archive) == last
    assert raw_moves.held(tmp_path / "nrt/so", "*.fits", archive) == [old]
    assert raw_moves.moved_from(tmp_path / "nrt/so", archive) == [last]


def test_malformed_interleaved_receipt_line_is_skipped(tmp_path, monkeypatch):
    monkeypatch.setattr(raw_moves, "RECHECK_SECONDS", 0.0)
    raw_moves._state.update(archive=None)
    archive = tmp_path / "raw"
    log = archive / "manifests/moves.jsonl"
    log.parent.mkdir(parents=True)
    first = {"source": str(tmp_path / "a.fits"), "target": str(archive / "a.fits"), "outcome": "renamed"}
    second = {"source": str(tmp_path / "b.fits"), "target": str(archive / "b.fits"), "outcome": "renamed"}
    log.write_text(
        json.dumps(first) + "\n" + 'come": "placed", "dry_run": false}\n'
        + '{"outcome":"renamed"}\n{"outcome":[]}\n' + json.dumps(second) + "\n",
        encoding="utf-8",
    )
    assert raw_moves.moved(first["source"], archive) == archive / "a.fits"
    assert raw_moves.moved(second["source"], archive) == archive / "b.fits"


def _move(source, target, **extra):
    return {"source": str(source), "target": str(target), "outcome": "renamed", **extra}


@pytest.mark.parametrize("persistent", [True, False])
def test_log_rewrite_and_replacement_discard_old_moves(tmp_path, monkeypatch, persistent):
    monkeypatch.setattr(raw_moves, "RECHECK_SECONDS", 0)
    if not persistent:
        def missing(*_):
            raise FileNotFoundError("scratch volume is offline")
        monkeypatch.setattr(roots, "lookup_cache_path", missing)
    archive = tmp_path / "raw"
    old, new = tmp_path / "old", tmp_path / "new"
    receipts(archive, [_move(old, archive / "old")])
    assert raw_moves.moved(old, archive) == archive / "old"
    log = archive / "manifests/moves.jsonl"
    first = log.stat()
    receipts(archive, [_move(new, archive / "new")])  # in-place, same size
    os.utime(log, ns=(first.st_atime_ns, first.st_mtime_ns + 1_000_000_000))
    assert log.stat().st_size == first.st_size
    assert raw_moves.moved(old, archive) is None
    assert raw_moves.moved(new, archive) == archive / "new"
    replacement = log.with_suffix(".replacement")
    growing_rewrite = (_move(old, archive / "rewritten"), _move(new, archive / "dry-run", dry_run=True),
                       _move(tmp_path / "intake", archive / "intake", outcome="redundant copy kept",
                             phase="PHOMAP E3 1", verified=True))
    replacement.write_text("".join(json.dumps(row) + "\n" for row in growing_rewrite), encoding="utf-8")
    replacement.replace(log)
    assert raw_moves.moved(new, archive) is None
    assert raw_moves.moved(old, archive) == archive / "rewritten"
    assert raw_moves.moved(tmp_path / "intake", archive) == archive / "intake"


@pytest.mark.parametrize("length_changes", [True, False])
def test_growing_in_place_rewrite_uses_prefix_samples(tmp_path, monkeypatch, length_changes):
    monkeypatch.setattr(raw_moves, "RECHECK_SECONDS", 0)
    archive = tmp_path / "raw"
    source, appended = tmp_path / "first", tmp_path / "appended"
    log = archive / "manifests/moves.jsonl"
    log.parent.mkdir(parents=True)
    padding = b"#" * (raw_moves.SAMPLE_BYTES + 1) + b"\n"

    def line(source, target):
        return (json.dumps(_move(source, target)) + "\n").encode()

    old = archive / "old"
    new = archive / ("longer" if length_changes else "new")
    log.write_bytes(padding + line(source, old) + padding)
    first = log.stat()
    assert raw_moves.moved(source, archive) == old
    with log.open("r+b") as stream:
        stream.seek(len(padding))
        stream.write(line(source, new) + padding + line(appended, archive / "appended"))
    assert log.stat().st_ino == first.st_ino
    assert log.stat().st_size > first.st_size
    assert raw_moves.moved(source, archive) == (new if length_changes else old)
    assert raw_moves.moved(appended, archive) == archive / "appended"


@pytest.mark.parametrize("expected_error", [sqlite3.SQLITE_NOTADB, sqlite3.SQLITE_CORRUPT])
def test_corrupt_move_cache_rebuilds_once_for_fresh_processes(tmp_path, expected_error):
    archive = tmp_path / "raw"
    source, target = tmp_path / "old", archive / "new"
    receipts(archive, [_move(source, target)])
    path = roots.lookup_cache_path("raw-moves-v1", archive)
    if expected_error == sqlite3.SQLITE_NOTADB:
        path.write_bytes(b"not a sqlite database")
    else:
        with closing(sqlite3.connect(path)) as db:
            db.execute("CREATE TABLE sample (value)")
        with path.open("r+b") as stream:
            stream.seek(100)  # first page's B-tree type, after the SQLite header
            stream.write(b"\x00")
    with closing(sqlite3.connect(path)) as db, pytest.raises(sqlite3.DatabaseError) as error:
        db.execute("SELECT name FROM sqlite_master").fetchall()
    assert error.value.sqlite_errorcode & 0xff == expected_error
    for suffix in ("-wal", "-shm"):
        path.with_name(path.name + suffix).write_bytes(b"bad sidecar")
    code = """
import sys
from pathlib import Path
from heliodata import raw_moves
archive, source, target = map(Path, sys.argv[1:4])
def no_fallback(*_):
    raise AssertionError('persistent lookup should succeed')
raw_moves._index = no_fallback
scan = raw_moves._rows
def rows(*args):
    print('scan')
    return scan(*args)
raw_moves._rows = rows
assert raw_moves.moved(source, archive) == target
"""
    for expected in ("scan", "", ""):
        child = subprocess.run([sys.executable, "-c", code, str(archive), str(source), str(target)],
                               capture_output=True, text=True, timeout=15)
        assert child.returncode == 0, child.stderr
        assert child.stdout.strip() == expected
    with closing(sqlite3.connect(path)) as db:
        assert db.execute("PRAGMA quick_check").fetchone() == ("ok",)


@pytest.mark.parametrize("code", [sqlite3.SQLITE_IOERR, sqlite3.SQLITE_BUSY_RECOVERY])
def test_transient_query_error_reopens_persistent_cache_before_fallback(tmp_path, monkeypatch, code, caplog):
    archive = tmp_path / "raw"
    source, target = tmp_path / "old", archive / "new"
    receipts(archive, [_move(source, target)])
    find = raw_moves._find
    calls = []

    def query(path, archive, db, index):
        calls.append(db)
        assert db is not None
        if len(calls) == 1:
            error = sqlite3.OperationalError("transient read failure")
            error.sqlite_errorcode = code
            raise error
        return find(path, archive, db, index)

    monkeypatch.setattr(raw_moves, "_find", query)
    assert raw_moves.moved(source, archive) == target
    assert len(calls) == 2 and calls[0] is not calls[1]
    assert not caplog.records


def test_memory_fallback_warns_once_for_an_unavailable_cache(tmp_path, monkeypatch, caplog):
    archive = tmp_path / "raw"
    source, target = tmp_path / "old", archive / "new"
    receipts(archive, [_move(source, target)])

    def connect(_):
        raise sqlite3.OperationalError("cache unavailable")

    monkeypatch.setattr(raw_moves, "_connect", connect)
    monkeypatch.setattr(raw_moves, "RECHECK_SECONDS", 0)
    assert raw_moves.moved(source, archive) == target
    assert raw_moves.moved(source, archive) == target
    assert len(caplog.records) == 1
    assert "using the in-memory index" in caplog.text


def test_concurrent_first_move_lookups_wait_for_the_cache_open_lock(tmp_path, monkeypatch):
    archive = tmp_path / "raw"
    source, target = tmp_path / "old", archive / "new"
    receipts(archive, [_move(source, target)])
    path = roots.lookup_cache_path("raw-moves-v1", archive)
    workers = 12
    starting = Barrier(workers + 1, timeout=5)

    def no_fallback(*_):
        pytest.fail("cache-open contention should not cause a memory lookup")

    def read():
        starting.wait()
        return raw_moves.moved(source, archive)

    monkeypatch.setattr(raw_moves, "_index", no_fallback)
    with ThreadPoolExecutor(max_workers=workers) as pool:
        # A slow repair can hold this lock while all fresh workers try to open.
        with root_lock(path.parent, path.name):
            futures = [pool.submit(read) for _ in range(workers)]
            starting.wait()
            completed, _ = wait(futures, timeout=0.15, return_when=FIRST_COMPLETED)
            assert not completed
        assert [future.result(timeout=5) for future in futures] == [target] * workers


def test_cache_open_reports_contention_after_its_wait_limit(tmp_path, monkeypatch):
    path = roots.lookup_cache_path("raw-moves-v1", tmp_path / "raw")
    monkeypatch.setattr(lookup_cache, "OPEN_LOCK_TIMEOUT", 0.05)
    with root_lock(path.parent, path.name), pytest.raises(sqlite3.OperationalError, match="worker owns"):
        lookup_cache.connect(path, raw_moves.BUSY_SECONDS)


def test_concurrent_connections_can_repeatedly_open_one_cache(tmp_path):
    path = roots.lookup_cache_path("raw-moves-v1", tmp_path / "raw")
    workers, opens = 8, 50
    starting = Barrier(workers, timeout=5)

    def open_repeatedly():
        starting.wait()
        for _ in range(opens):
            with closing(lookup_cache.connect(path, raw_moves.BUSY_SECONDS)) as db:
                assert db.execute("SELECT 1").fetchone() == (1,)

    with ThreadPoolExecutor(max_workers=workers) as pool:
        futures = [pool.submit(open_repeatedly) for _ in range(workers)]
        for future in futures:
            future.result(timeout=15)


def test_other_process_uses_committed_index_during_update_and_resumes_at_offset(tmp_path, monkeypatch):
    monkeypatch.setattr(raw_moves, "RECHECK_SECONDS", 0)
    archive = tmp_path / "raw"
    old, new = tmp_path / "old", tmp_path / "new"
    receipts(archive, [_move(old, archive / "old")])
    assert raw_moves.moved(old, archive) == archive / "old"
    log = archive / "manifests/moves.jsonl"
    offset = log.stat().st_size
    with log.open("a", encoding="utf-8") as stream:
        stream.write(json.dumps(_move(new, archive / "new")) + "\n")

    def ask_child(expected_offset):
        code = """
import sys
from pathlib import Path
from heliodata import raw_moves
archive, old, new = map(Path, sys.argv[1:4])
offset = int(sys.argv[4])
scan = raw_moves._rows
def rows(stream, start, size):
    assert start == offset and offset > 0
    return scan(stream, start, size)
raw_moves._rows = rows
assert raw_moves.moved(old, archive) == archive / 'old'
assert raw_moves.moved(new, archive) == (archive / 'new' if offset else None)
"""
        return subprocess.run([sys.executable, "-c", code, str(archive), str(old), str(new), str(expected_offset)],
                              env=dict(os.environ, HELIODATA_ROOT_SCRATCH=str(roots.roots().scratch)),
                              capture_output=True, text=True, timeout=15)

    cache = roots.lookup_cache_path("raw-moves-v1", archive)
    with closing(sqlite3.connect(cache)) as writer:
        writer.execute("BEGIN IMMEDIATE")
        writer.execute("DELETE FROM moves")
        during = ask_child(0)
        writer.rollback()
    assert during.returncode == 0, during.stderr
    after = ask_child(offset)
    assert after.returncode == 0, after.stderr
    with closing(sqlite3.connect(cache)) as db:
        assert db.execute("SELECT size,offset FROM progress").fetchone() == (log.stat().st_size,) * 2
