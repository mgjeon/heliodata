import os
from datetime import datetime

from rawarchive.apply import apply, wait_outside
from rawarchive.inventory import sha256


def test_only_chosen_actions_run_and_a_changed_source_is_refused(tmp_path):
    a, b = tmp_path / "a.fits", tmp_path / "b.fits"
    a.write_bytes(os.urandom(5000))
    b.write_bytes(os.urandom(5000))
    plan = {"steps": [
        {"action": "copy", "from": str(a), "target": str(tmp_path / "raw/a.fits"), "sha256": sha256(str(a)), "redundant": []},
        {"action": "copy", "from": str(b), "target": str(tmp_path / "raw/b.fits"), "sha256": "0" * 64, "redundant": []},
        {"action": "rename", "from": str(a), "target": str(tmp_path / "raw/c.fits"), "sha256": "x", "redundant": []}]}
    tally = apply(plan, tmp_path / "raw/moves.jsonl", {"copy"}, rate_bytes=1e9, quiet=(0, 0), progress=lambda line: None)
    assert (tmp_path / "raw/a.fits").exists() and b.exists() and not (tmp_path / "raw/b.fits").exists()
    assert sum(tally.values()) == 2
    again = apply(plan, tmp_path / "raw/moves.jsonl", {"copy"}, rate_bytes=1e9, quiet=(0, 0), progress=lambda line: None)
    assert again["already done"] == 1  # a repeated run resumes


def test_no_step_starts_in_the_quiet_minutes():
    minutes, slept = iter([3, 9, 10]), []
    wait_outside((0, 10), clock=lambda: datetime(2026, 1, 1, 12, next(minutes)), sleep=slept.append)
    assert len(slept) == 2
