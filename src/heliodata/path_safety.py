"""Conservative host-path safety.

PHOMAP deliberately keeps heavy OFT I/O in the WSL filesystem. Only small
manifests/logs and explicitly published products cross back to the Windows host.
"""
from __future__ import annotations

import os
from pathlib import Path

WINDOWS_SAFE_PATH_LIMIT = 240
WINDOWS_MAX_COMPONENT = 255


class PathSafetyError(ValueError):
    pass


def host_is_windows() -> bool:
    return os.name == "nt"


def _resolved(path: str | Path) -> str:
    p = Path(path).expanduser()
    try:
        return str(p.resolve(strict=False))
    except OSError:
        return os.path.abspath(str(p))


def ensure_host_path_safe(
    path: str | Path,
    *,
    context: str = "path",
    force_windows: bool | None = None,
) -> Path:
    p = Path(path).expanduser()
    is_windows = host_is_windows() if force_windows is None else force_windows
    if not is_windows:
        return p
    text = _resolved(p)
    if len(text) > WINDOWS_SAFE_PATH_LIMIT:
        raise PathSafetyError(
            f"{context} exceeds PHOMAP's conservative Windows path budget "
            f"({len(text)}>{WINDOWS_SAFE_PATH_LIMIT}). Choose a shorter results path. "
            f"Path: {text}"
        )
    for part in Path(text).parts:
        clean = part.rstrip("\\/")
        if clean.endswith(":") or clean in {"\\", "/"}:
            continue
        if len(clean) > WINDOWS_MAX_COMPONENT:
            raise PathSafetyError(f"{context} has an overlong path component")
    return p


def safe_mkdir(path: str | Path, *, context: str = "directory") -> Path:
    p = ensure_host_path_safe(path, context=context)
    p.mkdir(parents=True, exist_ok=True)
    return p


def safe_output_path(path: str | Path, *, context: str = "output") -> Path:
    p = ensure_host_path_safe(path, context=context)
    ensure_host_path_safe(p.with_name(p.name + ".part"), context=f"{context} partial")
    return p
