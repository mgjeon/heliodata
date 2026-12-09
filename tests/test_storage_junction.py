import subprocess
from pathlib import Path

import pytest

from heliodata import raw_moves, storage


def junction(link: Path, target: Path) -> None:
    target.mkdir(parents=True, exist_ok=True)
    subprocess.run(["cmd", "/c", "mklink", "/J", str(link), str(target)], check=True, capture_output=True)


def test_a_raw_top_behind_a_junction_stays_admissible_under_its_archive_path(tmp_path, monkeypatch):
    archive, ssd = tmp_path / "raw", tmp_path / "ssd"
    root = archive / "manifests" / "phomap" / "nrt"
    root.mkdir(parents=True)
    junction(archive / "nrt", ssd / "nrt")
    (ssd / "outside").mkdir()
    monkeypatch.setattr(raw_moves, "ARCHIVE", archive)
    storage.archive_junctions.cache_clear()
    placed = archive / "nrt" / "sdo" / "a.fits"
    assert storage.contained(root, placed) == archive / "nrt" / "sdo" / "a.fits"
    with pytest.raises(ValueError):
        storage.contained(root, ssd / "outside" / "b.fits")
