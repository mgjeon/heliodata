"""Keep every test away from the real raw archive.

The canonical archive root is heliodata.raw_moves.ARCHIVE (D:/raw). ObservationStore and the
NRT collectors write new originals there, and the raw catalogue records them; tests once left stub FITS files in D:/raw that
way (2026-11-24). Each test now sees an empty temporary archive root instead.
"""
import os

import pytest


@pytest.fixture(autouse=True)
def _isolated_raw_archive(tmp_path_factory, monkeypatch):
    from heliodata import raw_catalog, raw_moves, roots

    root = tmp_path_factory.mktemp("raw-archive")
    monkeypatch.setattr(raw_moves, "ARCHIVE", root)
    monkeypatch.setattr(raw_catalog, "_RELEASES", {})
    monkeypatch.setenv("HELIODATA_ROOT_SCRATCH", str(root / "scratch"))
    roots.roots.cache_clear()
    yield root
    roots.roots.cache_clear()


@pytest.fixture(autouse=True)
def _isolated_request_ledger(tmp_path_factory, monkeypatch):
    """The request guard is installed with heliodata: its machine-wide ledger stays the real collectors' own."""
    monkeypatch.setenv("JSOC_GUARD_LEDGER", str(tmp_path_factory.mktemp("request-guard")/"requests.log"))


@pytest.fixture(autouse=True)
def _isolated_d_drive_mutex(monkeypatch):
    from heliodata import locking

    name = rf"Local\PHOMAP-test-{os.getpid()}"
    monkeypatch.setattr(locking, "D_DRIVE_MUTEX", name)
    # Modules can import the functions before fixtures run. Keep those references isolated too.
    monkeypatch.setattr(locking.d_drive_mutex_exists, "__defaults__", (name,))


@pytest.fixture(autouse=True)
def _offline_series_struct(monkeypatch):
    """Header normalization types keywords by JSOC series_struct; a test sets the structure it needs instead of asking JSOC."""
    from heliodata import jsoc

    known = {}
    monkeypatch.setattr(jsoc, "_SERIES_STRUCT", known)
    real = jsoc.series_struct

    def offline(series):
        if series.lower() not in known:
            pytest.fail(f"test asked JSOC for the series_struct of {series}")
        return real(series)

    monkeypatch.setattr(jsoc, "series_struct", offline)
