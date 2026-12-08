from concurrent.futures import ProcessPoolExecutor, ThreadPoolExecutor
from datetime import UTC, datetime
import errno
from functools import partial
import hashlib
import json
from multiprocessing import get_context
import os
from types import SimpleNamespace

import pytest

from heliodata import raw_receipts


def write_batch(path, worker, batch):
    raw_receipts.write_receipts(path, [
        {"worker": worker, "batch": batch, "index": index, "payload": "x" * 10_000}
        for index in range(3)
    ])


def write_worker(path, worker):
    with ThreadPoolExecutor(max_workers=4) as threads:
        list(threads.map(partial(write_batch, path, worker), range(16)))


def test_concurrent_appends_keep_every_json_line(tmp_path):
    ledger = tmp_path / "manifests/moves.jsonl"
    with ProcessPoolExecutor(max_workers=4, mp_context=get_context("spawn")) as processes:
        list(processes.map(partial(write_worker, ledger), range(4)))
    data = ledger.read_bytes()
    assert data.endswith(b"\n")
    rows = [json.loads(line) for line in data.splitlines()]
    expected = {(worker, batch, index) for worker in range(4) for batch in range(16) for index in range(3)}
    assert len(rows) == len(expected)
    assert {(row["worker"], row["batch"], row["index"]) for row in rows} == expected
    assert all(row["payload"] == "x" * 10_000 for row in rows)


@pytest.mark.skipif(os.name != "nt", reason="Windows byte-range locks")
def test_lock_retries_past_ten_seconds_and_unlocks_at_offset_zero(tmp_path, monkeypatch, caplog):
    import msvcrt

    clock = 0.0
    slept = []
    calls = []

    def delay(seconds):
        nonlocal clock
        slept.append(seconds)
        clock += seconds

    def locking(fd, mode, length):
        assert os.lseek(fd, 0, os.SEEK_CUR) == 0 and length == 1
        calls.append(mode)
        if mode == msvcrt.LK_NBLCK and clock < 12:
            raise OSError(errno.EDEADLK, "busy")
        # The unlock operation must seek back, even if the file position moved.
        os.lseek(fd, 1, os.SEEK_SET)

    monkeypatch.setattr(raw_receipts, "time", SimpleNamespace(monotonic=lambda: clock, sleep=delay))
    monkeypatch.setattr(msvcrt, "locking", locking)
    ledger = tmp_path / "moves.jsonl"
    ledger.with_suffix(".jsonl.lock").write_bytes(b"hold")
    assert raw_receipts.write_receipts(ledger, [{"ok": True}], timeout=15) == ledger
    assert 12 <= clock < 15
    assert slept[:6] == pytest.approx([0.05, 0.1, 0.2, 0.4, 0.8, 1.0]) and max(slept) == 1
    assert calls[-1] == msvcrt.LK_UNLCK and all(mode == msvcrt.LK_NBLCK for mode in calls[:-1])
    assert caplog.text.count("Waiting for receipt lock") == 1
    assert json.loads(ledger.read_bytes()) == {"ok": True}


def test_lock_timeout_spools_the_complete_batch(tmp_path, monkeypatch, caplog):
    clock = 0.0

    def delay(seconds):
        nonlocal clock
        clock += seconds

    def busy():
        raise BlockingIOError(errno.EACCES, "busy")

    def locked(path, timeout):
        raw_receipts._wait_for_lock(busy, path, timeout)
        pytest.fail("A held lock was incorrectly acquired")

    monkeypatch.setattr(raw_receipts, "time", SimpleNamespace(monotonic=lambda: clock, sleep=delay))
    monkeypatch.setattr(raw_receipts, "_ledger_lock", locked)
    ledger = tmp_path / "moves.jsonl"
    stored = raw_receipts.write_receipts(ledger, [{"n": 1}, {"n": 2}], timeout=0.37)
    folder = tmp_path / "moves.jsonl.spool"
    [saved] = folder.iterdir()
    assert stored == saved
    assert saved.suffix == ".jsonl" and len(saved.stem.rsplit("-", 1)[1]) == 8
    assert saved.read_bytes() == b'{"n": 1}\n{"n": 2}\n'
    assert clock == pytest.approx(0.37) and not ledger.exists()
    assert "Timed out after 0.37s" in caplog.text


def test_spool_filename_and_merge_match_merona(tmp_path, monkeypatch):
    merona = pytest.importorskip("rawarchive.ledger")
    ledger = tmp_path / "moves.jsonl"
    dates = iter(datetime(2026, 12, 1, 7, 33, 0, micros, tzinfo=UTC) for micros in (1, 999_999))
    monkeypatch.setattr(raw_receipts, "datetime", SimpleNamespace(now=lambda tz: next(dates)))
    original_replace = os.replace
    staged = []

    def replace(source, target):
        staged.append(source.name)
        assert source.read_bytes().endswith(b"\n")
        original_replace(source, target)

    monkeypatch.setattr(raw_receipts.os, "replace", replace)
    early, late = (raw_receipts.spool_receipts(ledger, [{"n": n}]) for n in (1, 2))
    assert early.name.startswith("20261201T073300000001Z-")
    assert late.name.startswith("20261201T073300999999Z-")
    assert staged == [f"{path.name}.part" for path in (early, late)]
    assert sorted(early.parent.iterdir()) == [early, late]
    monkeypatch.setattr(merona, "datetime", SimpleNamespace(now=lambda tz: datetime(2026, 12, 1, 7, 33, 0, 500_000, tzinfo=UTC)))
    with raw_receipts._ledger_lock(ledger):
        middle = merona.append_rows(ledger, [{"n": 3}], timeout=0)
    assert early.name < middle.name < late.name
    assert staged[-1] == f"{middle.name}.part"
    assert merona.merge_spool(ledger) == 3
    assert [row["n"] for row in merona.read_rows(ledger)] == [1, 3, 2]
    assert raw_receipts.MOVES_KNOWN_FRAGMENTS == merona.MOVES_KNOWN_FRAGMENTS
    assert raw_receipts.DEFAULT_LOCK_TIMEOUT == merona._LOCK_TIMEOUT == 600
    assert raw_receipts.write_receipts(ledger, []) == ledger


@pytest.mark.parametrize("rollback_fails", [False, True])
def test_short_writes_continue_and_failed_append_rolls_back(tmp_path, monkeypatch, rollback_fails):
    ledger = tmp_path / "moves.jsonl"
    original = b'{"old": true}\n'
    ledger.write_bytes(original)
    open_file = type(ledger).open
    calls = []
    fail = False

    class ShortWriteStream:
        def __init__(self, stream):
            self.stream = stream

        def __enter__(self):
            return self

        def __exit__(self, *args):
            self.stream.close()

        def __getattr__(self, name):
            return getattr(self.stream, name)

        def write(self, data):
            calls.append(bytes(data))
            if fail and len(calls) == 2:
                raise OSError(errno.EIO, "write failed after partial append")
            return self.stream.write(data[:5])

        def truncate(self, size):
            if rollback_fails:
                raise OSError(errno.EIO, "rollback failed")
            return self.stream.truncate(size)

    def open_short(path, mode="r", *args, **kwargs):
        stream = open_file(path, mode, *args, **kwargs)
        return ShortWriteStream(stream) if path == ledger and mode == "ab" else stream

    monkeypatch.setattr(type(ledger), "open", open_short)
    raw_receipts.write_receipts(ledger, [{"n": 1}, {"n": 2}])
    batch = b'{"n": 1}\n{"n": 2}\n'
    assert calls == [batch[index:] for index in range(0, len(batch), 5)]
    assert ledger.read_bytes() == original + batch
    calls.clear()
    fail = True
    if rollback_fails:
        start = len(original + batch)
        with pytest.raises(raw_receipts.LedgerRollbackError, match=f"at byte {start}.*Ledger size: {start + 5}"):
            raw_receipts.write_receipts(ledger, [{"n": 3}, {"n": 4}])
        assert not (tmp_path / "moves.jsonl.spool").exists()
        return
    raw_receipts.write_receipts(ledger, [{"n": 3}, {"n": 4}])
    assert ledger.read_bytes() == original + batch
    [saved] = (tmp_path / "moves.jsonl.spool").glob("*.jsonl")
    assert saved.read_bytes() == b'{"n": 3}\n{"n": 4}\n'


def test_append_preserves_torn_tail_before_extending(tmp_path):
    ledger = tmp_path / "moves.jsonl"
    previous = b'{"old": true}\r\n'
    fragment = b'{"torn": "' + b"a" * 65_536
    ledger.write_bytes(previous + fragment)
    raw_receipts.write_receipts(ledger, [{"ok": True}])
    [saved] = (tmp_path / "moves.jsonl.fragments").iterdir()
    assert saved.read_bytes() == fragment
    assert ledger.read_bytes() == previous + b'{"ok": true}\n'


