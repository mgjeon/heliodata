import json
import os

import pytest
from rawarchive import move
from rawarchive.apply import apply
from rawarchive.ledger import LedgerRollbackError


def plan_of(tmp_path, count):
    steps = []
    for number in range(count):
        source = tmp_path / "old" / f"{number}.fits"
        source.parent.mkdir(parents=True, exist_ok=True)
        source.write_bytes(os.urandom(100))
        steps.append({"action": "rename", "from": str(source), "target": str(tmp_path / "raw" / f"{number}.fits"), "sha256": "ab" * 32,
                      "redundant": []})
    return {"steps": steps}


def test_receipts_are_appended_in_batches_and_trusted_renames_are_not_rehashed(tmp_path, monkeypatch):
    receipts = tmp_path / "raw/manifests/moves.jsonl"
    writes = []
    real = move.write_receipts
    monkeypatch.setattr("rawarchive.apply.write_receipts", lambda path, rows: (writes.append(len(rows)), real(path, rows)))
    monkeypatch.setattr(move, "sha256", lambda path: (_ for _ in ()).throw(AssertionError("re-hashed")))
    tally = apply(plan_of(tmp_path, 5), receipts, {"rename"}, None, quiet=(0, 0), progress=lambda line: None, trust_renames=True, batch=2)
    assert tally == {"renamed": 5}
    assert [count for count in writes if count] == [2, 2, 1]
    rows = [json.loads(line) for line in receipts.read_text(encoding="utf-8").splitlines()]
    assert len(rows) == 5 and all(row["verified"] is False and row["sha256"] == "ab" * 32 for row in rows)


def test_a_run_cut_off_before_writing_receipts_has_them_recovered(tmp_path):
    plan = plan_of(tmp_path, 3)
    receipts = tmp_path / "raw/manifests/moves.jsonl"
    first = plan["steps"][0]
    (tmp_path / "raw").mkdir()
    os.rename(first["from"], first["target"])  # moved, but the run stopped before its receipt was written
    tally = apply(plan, receipts, {"rename"}, None, quiet=(0, 0), progress=lambda line: None, trust_renames=True, batch=100)
    assert tally == {"renamed (receipt recovered)": 1, "renamed": 2}
    sources = [json.loads(line)["source"] for line in receipts.read_text(encoding="utf-8").splitlines()]
    assert sorted(sources) == sorted(step["from"] for step in plan["steps"])
    again = apply(plan, receipts, {"rename"}, None, quiet=(0, 0), progress=lambda line: None)
    assert again == {"already done": 3}


def test_a_busy_disk_holds_the_run_until_it_is_calm_for_a_few_readings(tmp_path, monkeypatch):
    from rawarchive import apply as module

    readings = iter([True, False, True, False, False, False] + [False] * 20)
    slept = []
    monkeypatch.setattr(module.time, "sleep", slept.append)
    tally = apply(plan_of(tmp_path, 3), tmp_path / "raw/manifests/moves.jsonl", {"rename"}, None, quiet=(0, 0),
                  progress=lambda line: None, trust_renames=True, busy=lambda: next(readings), check_every=200)
    assert tally == {"renamed": 3}
    assert slept.count(30) == 2  # two busy readings, each followed by a 30 s wait


def test_the_disk_queue_reader_returns_a_number_or_none():
    from rawarchive.apply import disk_queue

    value = disk_queue("C:")
    assert value is None or value >= 0


def test_uncertain_receipt_append_is_not_retried_by_final_flush(tmp_path, monkeypatch):
    receipts = tmp_path / "raw/manifests/moves.jsonl"
    writes = []

    def fail(_path, rows):
        if rows:
            writes.append(list(rows))
            raise LedgerRollbackError("simulated failed rollback")

    monkeypatch.setattr("rawarchive.apply.write_receipts", fail)
    with pytest.raises(LedgerRollbackError):
        apply(plan_of(tmp_path, 1), receipts, {"rename"}, None, quiet=(0, 0), progress=lambda line: None)
    assert len(writes) == 1
