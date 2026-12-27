import errno
import hashlib
import io
import json
import multiprocessing
import os
import re
import sys
import time
from concurrent.futures import ThreadPoolExecutor
from contextlib import closing
from pathlib import Path
from threading import Event
from types import SimpleNamespace

import pytest
from rawarchive import ledger
from rawarchive.apply import _receipted
from rawarchive.cli import main
from rawarchive.move import former_location
from rawarchive.relayout import current_places

LATE = "2026-12-01T05:00:00+00:00"
EARLY = "2026-12-01T13:00:00+09:00"  # Legacy offset, one hour earlier than LATE.


def _row(source, timestamp=LATE):
    return {"source": source, "time": timestamp}


def _line(row):
    return (json.dumps(row) + "\n").encode("utf-8")


def _write_batches(path, worker, start):
    assert start.wait(30)
    for batch in range(200):
        rows = [_row(f"{worker}/{batch}/{index}/태양" + "x" * 4096) for index in range(3)]
        assert ledger.append_rows(path, rows) == path


def _hold_phomap_lock(path, ready, release):
    with path.with_name(path.name + ".lock").open("a+b") as stream:
        stream.seek(0)
        if os.name == "nt":
            import msvcrt

            msvcrt.locking(stream.fileno(), msvcrt.LK_LOCK, 1)
        else:
            import fcntl

            fcntl.flock(stream.fileno(), fcntl.LOCK_EX)
        ready.set()
        assert release.wait(30)


def _hold_partial_append(path, ready, release):
    payload = _line(_row("in flight"))
    with ledger._append_lock(path, 5), path.open("ab", buffering=0) as stream:
        stream.write(payload[:10])
        ready.set()
        assert release.wait(30)
        stream.write(payload[10:])
        os.fsync(stream.fileno())


def test_concurrent_append_preserves_every_batch_and_uses_lf(tmp_path):
    path = tmp_path / "moves.jsonl"
    context = multiprocessing.get_context("spawn")
    start = context.Event()
    workers = [context.Process(target=_write_batches, args=(path, worker, start)) for worker in range(8)]
    started = []
    try:
        for worker in workers:
            worker.start()
            started.append(worker)
        start.set()
        deadline = time.monotonic() + 300
        for worker in workers:
            worker.join(max(0, deadline - time.monotonic()))
            assert worker.exitcode == 0
    finally:
        for worker in started:
            if worker.is_alive():
                worker.terminate()
                worker.join(5)
    data = path.read_bytes()
    lines = data.splitlines(keepends=True)
    assert b"\r" not in data
    assert len(lines) == 8 * 200 * 3
    assert {line for line in lines} == {
        _line(_row(f"{worker}/{batch}/{index}/태양" + "x" * 4096))
        for worker in range(8) for batch in range(200) for index in range(3)
    }
    rows = [json.loads(line)["source"].split("/")[:3] for line in lines]
    for first, second, third in zip(rows[0::3], rows[1::3], rows[2::3], strict=True):
        assert first[:2] == second[:2] == third[:2]
        assert (first[2], second[2], third[2]) == ("0", "1", "2")


def test_phomap_lock_timeout_spools_and_then_merges(tmp_path):
    path = tmp_path / "moves.jsonl"
    initial = _row("initial")
    pending = _row("pending")
    path.write_bytes(_line(initial))
    context = multiprocessing.get_context("spawn")
    ready, release = context.Event(), context.Event()
    holder = context.Process(target=_hold_phomap_lock, args=(path, ready, release))
    holder.start()
    try:
        assert ready.wait(15)
        start = time.monotonic()
        spool = ledger.append_rows(path, [pending], timeout=0.5)
        assert 0.49 <= time.monotonic() - start < 1.5
        assert spool.parent == tmp_path / "moves.jsonl.spool"
        assert re.fullmatch(r"\d{8}T\d{12}Z-.+-\d+-[0-9a-f]{8}\.jsonl", spool.name)
        assert spool.read_bytes() == _line(pending)
        assert path.read_bytes() == _line(initial)
        with pytest.raises(TimeoutError):
            list(ledger.read_rows(path, include_spool=True, timeout=0))
    finally:
        release.set()
        holder.join(5)
    assert holder.exitcode == 0
    assert list(ledger.read_rows(path, include_spool=True)) == [initial, pending]
    assert ledger.merge_spool(path) == 1
    assert path.read_bytes() == _line(initial) + _line({**pending, "merged_from_spool": spool.name})
    assert not spool.exists()
    assert (tmp_path / "moves.jsonl.lock").is_file()


@pytest.mark.parametrize("prefix", [b"", _line(_row("old")).replace(b"\n", b"\r\n")])
def test_append_preserves_unfinished_tail_before_truncation(tmp_path, caplog, prefix):
    path = tmp_path / "moves.jsonl"
    tail = b'{"source":"' + b"x" * 70000 + b"\xff"
    path.write_bytes(prefix + tail)
    row = _row("new")
    assert ledger.append_rows(path, [row]) == path
    assert path.read_bytes() == prefix + _line(row)
    fragment, = (tmp_path / "moves.jsonl.fragments").iterdir()
    assert fragment.suffix == ".bin"
    assert hashlib.sha256(fragment.read_bytes()).hexdigest() == hashlib.sha256(tail).hexdigest()
    assert "Preserved unfinished receipt tail" in caplog.text


def test_partial_append_rolls_back_and_spools_complete_batch(tmp_path, monkeypatch, caplog):
    path = tmp_path / "moves.jsonl"
    prefix = _line(_row("previous"))
    rows = [_row("first"), _row("second")]
    path.write_bytes(prefix)
    write_all = ledger._write_all

    def fail_during_ledger_write(stream, payload):
        if os.fspath(stream.name) == os.fspath(path):
            stream.write(payload[: len(_line(rows[0])) + 4])
            raise OSError("simulated disk write error")
        write_all(stream, payload)

    monkeypatch.setattr(ledger, "_write_all", fail_during_ledger_write)
    spool = ledger.append_rows(path, rows)
    assert path.read_bytes() == prefix
    assert spool.read_bytes() == b"".join(map(_line, rows))
    assert "simulated disk write error" in caplog.text

    with pytest.raises(OSError, match="simulated disk write error"):
        ledger.merge_spool(path)
    assert path.read_bytes() == prefix
    assert spool.is_file()


def test_short_write_retries_remaining_bytes():
    class ShortStream(io.BytesIO):
        def write(self, payload):
            return super().write(payload[:3])

    stream = ShortStream()
    ledger._write_all(stream, b"complete payload\n")
    assert stream.getvalue() == b"complete payload\n"


def test_merge_orders_spools_marks_early_rows_and_repairs_tail(tmp_path, caplog):
    path = tmp_path / "moves.jsonl"
    existing, early, late = _row("existing"), _row("early", EARLY), _row("late")
    path.write_bytes(_line(existing) + b"unfinished")
    directory = tmp_path / "moves.jsonl.spool"
    directory.mkdir()
    (directory / "b.jsonl").write_bytes(_line(early))
    (directory / "a.jsonl").write_bytes(_line(late) + _line(early))
    staged = directory / "publishing.jsonl.part"
    staged.write_bytes(b"partial")
    old = time.time() - 3700
    os.utime(staged, (old, old))
    assert ledger.merge_spool(path) == 3
    assert list(ledger.read_rows(path)) == [existing, {**late, "merged_from_spool": "a.jsonl"},
                                           {**early, "merged_from_spool": "a.jsonl", "merged_late": True},
                                           {**early, "merged_from_spool": "b.jsonl", "merged_late": True}]
    assert list(directory.iterdir()) == [staged]
    fragment, = (tmp_path / "moves.jsonl.fragments").iterdir()
    assert fragment.read_bytes() == b"unfinished"
    assert caplog.text.count("Merged 1 receipt row(s) older") == 2
    assert "Unpublished receipt spool file older than one hour" in caplog.text
    assert ledger.merge_spool(path) == 0


def test_read_requires_a_precise_corrupt_line_fingerprint(tmp_path, caplog):
    path = tmp_path / "moves.jsonl"
    initial, final = _row("initial"), _row("final")
    prefix = _line(initial).replace(b"\n", b"\r\n") + b" \t\r\n"
    broken = b"{broken\xff\n"
    path.write_bytes(prefix + broken + _line(final))
    fingerprint = (3, len(prefix), len(broken), hashlib.sha256(broken).hexdigest())
    assert list(ledger.read_rows(path, allowed_fragments=[fingerprint])) == [initial, final]
    assert "Skipped known malformed receipt line 3" in caplog.text
    for index, value in enumerate((2, len(prefix) - 1, len(broken) - 1, "0" * 64)):
        mismatch = list(fingerprint)
        mismatch[index] = value
        with pytest.raises(ValueError, match=f"Malformed receipt line 3 at byte {len(prefix)}"):
            list(ledger.read_rows(path, allowed_fragments=[tuple(mismatch)]))


@pytest.mark.parametrize(("invalid", "message"), [(b"{}", "Unfinished"), (b"[]\n", "Non-object")])
def test_read_rejects_invalid_lines_even_with_a_matching_noncorrupt_fingerprint(tmp_path, invalid, message):
    path = tmp_path / "moves.jsonl"
    path.write_bytes(invalid)
    fingerprints = [(1, 0, len(invalid), hashlib.sha256(invalid).hexdigest())]
    with pytest.raises(ValueError, match=f"{message} receipt line 1 at byte 0"):
        list(ledger.read_rows(path, allowed_fragments=fingerprints))


def test_empty_append_leaves_no_files_and_spool_only_can_be_read(tmp_path):
    path = tmp_path / "archive/moves.jsonl"
    assert ledger.append_rows(path, iter(())) == path
    assert not path.parent.exists()
    directory = path.with_suffix(".jsonl.spool")
    directory.mkdir(parents=True)
    (directory / "z.jsonl").write_bytes(_line(_row("second")))
    (directory / "a.jsonl").write_bytes(_line(_row("first")))
    assert list(ledger.read_rows(path)) == []
    assert list(ledger.read_rows(path, include_spool=True)) == [_row("first"), _row("second")]


def test_reader_waits_for_writer_instead_of_parsing_its_incomplete_tail(tmp_path):
    path = tmp_path / "moves.jsonl"
    initial = _row("initial")
    path.write_bytes(_line(initial))
    context = multiprocessing.get_context("spawn")
    ready, release = context.Event(), context.Event()
    writer = context.Process(target=_hold_partial_append, args=(path, ready, release))
    writer.start()
    try:
        assert ready.wait(15)
        reading = Event()

        def read():
            reading.set()
            return list(ledger.read_rows(path, timeout=5))

        with ThreadPoolExecutor(max_workers=1) as pool:
            reader = pool.submit(read)
            try:
                assert reading.wait(1)
                time.sleep(0.15)
                assert not reader.done()
            finally:
                release.set()
            assert reader.result(timeout=5) == [initial, _row("in flight")]
    finally:
        release.set()
        writer.join(5)
    assert writer.exitcode == 0


def test_reader_streams_pinned_prefix_and_keeps_spool_after_concurrent_merge(tmp_path):
    path = tmp_path / "moves.jsonl"
    one, two, pending, newer = map(_row, ("one", "two", "pending", "newer"))
    path.write_bytes(_line(one) + _line(two))
    spool = tmp_path / "moves.jsonl.spool" / "a.jsonl"
    spool.parent.mkdir()
    spool.write_bytes(_line(pending))
    with closing(ledger.read_rows(path, include_spool=True, timeout=0)) as snapshot:
        assert next(snapshot) == one
        assert ledger.merge_spool(path) == 1
        assert not spool.exists()
        # A later crash and repair must leave the captured prefix intact.
        with ledger._append_lock(path, 0), path.open("ab") as stream:
            stream.write(b"torn")
        assert ledger.append_rows(path, [newer], timeout=0) == path
        assert list(snapshot) == [two, pending]
    assert list(ledger.read_rows(path)) == [one, two, {**pending, "merged_from_spool": spool.name}, newer]


@pytest.mark.parametrize(("timeout", "success"), [(0, False), (0.025, True)])
def test_lock_attempts_once_at_zero_and_retries_after_final_delay(tmp_path, monkeypatch, timeout, success):
    if os.name == "nt":
        import msvcrt as platform

        lock_function, unlock = "locking", platform.LK_UNLCK
    else:
        import fcntl as platform

        lock_function, unlock = "flock", platform.LOCK_UN
    calls = []
    elapsed = 0.0

    def sleep(seconds):
        nonlocal elapsed
        elapsed += seconds

    def lock(_fd, mode, *_args):
        if mode != unlock:
            calls.append(elapsed)
            if len(calls) == 1:
                raise OSError(errno.EAGAIN, "held")

    monkeypatch.setattr(platform, lock_function, lock)
    monkeypatch.setattr(ledger, "time", SimpleNamespace(monotonic=lambda: elapsed, sleep=sleep))
    path = tmp_path / "moves.jsonl"
    if success:
        with ledger._append_lock(path, timeout):
            assert calls == [0.0, timeout]
    else:
        with pytest.raises(TimeoutError), ledger._append_lock(path, timeout):
            pytest.fail("Acquired a held lock")
        assert calls == [0.0]


@pytest.mark.parametrize("committed_count", [1, 3])
def test_merge_retry_appends_only_missing_rows_after_interruption(tmp_path, monkeypatch, committed_count):
    path = tmp_path / "moves.jsonl"
    spool = tmp_path / "moves.jsonl.spool" / "batch.jsonl"
    spool.parent.mkdir()
    initial = _row("initial")
    # Identical rows are intentional. Replay must preserve their multiplicity.
    rows = [_row("early", EARLY), _row("early", EARLY), _row("equal")]
    spool.write_bytes(b"".join(map(_line, rows)))
    path.write_bytes(_line(initial))
    real_append = ledger._append_payload

    class Interrupted(RuntimeError):
        pass

    def interrupted_append(destination, payload):
        if committed_count < len(rows):
            complete_lines = payload.splitlines(keepends=True)
            real_append(destination, complete_lines[0] + complete_lines[1][:12])
            raise Interrupted
        real_append(destination, payload)

    real_unlink = Path.unlink

    def interrupted_unlink(target, *args, **kwargs):
        if target == spool:
            raise Interrupted
        real_unlink(target, *args, **kwargs)

    with monkeypatch.context() as interrupted:
        interrupted.setattr(ledger, "_append_payload", interrupted_append)
        interrupted.setattr(Path, "unlink", interrupted_unlink)
        with pytest.raises(Interrupted):
            ledger.merge_spool(path)
    assert spool.is_file()
    assert ledger.merge_spool(path) == len(rows) - committed_count
    assert not spool.exists()
    assert list(ledger.read_rows(path)) == [initial, *[
        {**row, "merged_from_spool": spool.name, **({"merged_late": True} if row["time"] == EARLY else {})}
        for row in rows
    ]]


def test_failed_truncate_reports_uncertain_ledger_without_spooling(tmp_path, monkeypatch):
    path = tmp_path / "moves.jsonl"
    initial = _line(_row("initial"))
    pending = _row("pending")
    path.write_bytes(initial)
    real_open = Path.open

    class Untruncatable(io.FileIO):
        def truncate(self, size=None):
            raise OSError("simulated truncate failure")

    def open_with_failed_truncate(target, mode="r", *args, **kwargs):
        if target == path and mode == "ab":
            return Untruncatable(target, mode)
        return real_open(target, mode, *args, **kwargs)

    def partial_write(stream, payload):
        stream.write(payload[:10])
        raise OSError("simulated write failure")

    monkeypatch.setattr(Path, "open", open_with_failed_truncate)
    monkeypatch.setattr(ledger, "_write_all", partial_write)
    with pytest.raises(ledger.LedgerRollbackError, match=rf"moves\.jsonl at byte {len(initial)}.*size: {len(initial) + 10}"):
        ledger.append_rows(path, [pending])
    assert path.read_bytes() == initial + _line(pending)[:10]
    assert not (tmp_path / "moves.jsonl.spool").exists()


def test_archive_readers_allow_reviewed_damage_see_spool_and_use_timestamp_order(tmp_path, monkeypatch):
    from rawarchive import apply, move, relayout

    path = tmp_path / "moves.jsonl"
    broken = b"not json\n"
    fingerprint = ((1, 0, len(broken), hashlib.sha256(broken).hexdigest()),)
    for caller in (apply, move, relayout, ledger):
        monkeypatch.setattr(caller, "MOVES_KNOWN_FRAGMENTS", fingerprint)
    older, newest, tied, spool_only = (tmp_path / name for name in ("older", "newest", "tied", "spool-only"))
    for target in (older, newest, tied, spool_only):
        target.touch()
    existing = {**_row("old"), "target": str(newest), "outcome": "renamed"}
    stale = {**existing, "time": EARLY, "target": str(older)}
    tie = {**existing, "target": str(tied)}
    additional = {**existing, "source": "pending", "target": str(spool_only)}
    path.write_bytes(broken + _line(existing))
    spool = tmp_path / "moves.jsonl.spool" / "batch.jsonl"
    spool.parent.mkdir()
    spool.write_bytes(_line(tie) + _line(stale) + _line(additional))

    def check_callers():
        assert _receipted(path) == {"old", "pending"}
        assert former_location(path, "old") == str(tied)
        assert set(current_places(path)) == {str(tied), str(spool_only)}

    check_callers()
    assert ledger.merge_spool(path) == 3
    check_callers()
    with pytest.raises(ValueError, match="Malformed receipt line 1"):
        list(ledger.read_rows(path))


def test_merge_spool_cli_uses_archive_root(tmp_path, monkeypatch, capsys):
    path = tmp_path / "manifests" / "moves.jsonl"
    spool = path.parent / "moves.jsonl.spool" / "batch.jsonl"
    spool.parent.mkdir(parents=True)
    pending = _row("pending")
    spool.write_bytes(_line(pending))
    monkeypatch.setenv("RAWARCHIVE_ROOT", str(tmp_path))
    monkeypatch.setattr(sys, "argv", ["rawarchive", "merge-spool"])
    main()
    assert json.loads(capsys.readouterr().out) == {"merged": 1}
    assert list(ledger.read_rows(path)) == [{**pending, "merged_from_spool": spool.name}]
    assert not spool.exists()
