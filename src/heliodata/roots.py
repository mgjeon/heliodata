"""Configured storage roots for HELIODATA collection.

The defaults are the roots the collectors used under PHOMAP; an optional
``heliodata.toml`` ``[roots]`` table at the repository root or a
``HELIODATA_ROOT_<NAME>`` environment variable overrides one of them.
"""

import os
import tomllib
from dataclasses import dataclass
from functools import cache
from hashlib import sha256
from pathlib import Path, PureWindowsPath
from typing import Literal


REPOSITORY = Path(__file__).resolve().parents[2]
DEFAULT_ROOTS = {
    "raw": "D:/raw",        # canonical originals and collection state (manifests/phomap/{nrt,sci})
    "prep": "F:/phomap",    # PHOMAP product root; the legacy NRT observation store lives under it
    "scratch": "H:/phomap", # disposable lookup caches
}


def collection_state_root(archive: Path) -> Path:
    """Return the canonical collection state destination for an archive."""
    return archive / "manifests" / "phomap"


@dataclass(frozen=True)
class Roots:
    raw: Path
    prep: Path
    scratch: Path

    @property
    def state(self) -> Path:
        return collection_state_root(self.raw)

    def collection(self, kind: Literal["nrt", "sci"]) -> Path:
        """Select the current state directory for one collection stream."""
        from . import data_roots

        legacy = {"nrt": data_roots.LEGACY_NRT_ROOT, "sci": data_roots.LEGACY_SCIENCE_ROOT}
        return data_roots._current(self.state / kind, legacy[kind])


def roots_from_config(config: dict, base: Path) -> Roots:
    values = DEFAULT_ROOTS | config.get("roots", {})
    paths = {}
    for key in DEFAULT_ROOTS:
        path = Path(os.environ.get(f"HELIODATA_ROOT_{key.upper()}", values[key])).expanduser()
        paths[key] = path if PureWindowsPath(path).is_absolute() else base / path
    return Roots(**paths)


@cache
def roots() -> Roots:
    """Read repository storage configuration once per process."""
    try:
        with (REPOSITORY / "heliodata.toml").open("rb") as config:
            values = tomllib.load(config)
    except FileNotFoundError:
        values = {}
    return roots_from_config(values, REPOSITORY)


def lookup_cache_path(kind: str, owner: Path) -> Path:
    """A disposable, owner-specific SQLite cache on the configured scratch volume."""
    scratch = roots().scratch
    if not scratch.anchor or not Path(scratch.anchor).is_dir():
        raise FileNotFoundError(scratch)
    identity = sha256(os.fsencode(os.path.normcase(os.path.abspath(owner)))).hexdigest()
    folder = scratch / "lookup"
    folder.mkdir(parents=True, exist_ok=True)
    return folder / f"{kind}-{identity}.sqlite3"
