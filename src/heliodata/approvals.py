"""Only approved provider addresses are reachable, and held originals are not removed or renamed without approval, in a
HELIODATA process (user decision 2026-12-10).

Held originals: os.remove, os.rmdir, os.rename/os.replace and shutil.rmtree/move of a path under D:/raw, E:/raw or F:/raw are
refused unless the path is a download or rewrite in progress (TEMPORARY suffixes) or matches a `[[change]]` glob in
approvals.toml. Writing a new file, and replacing a target with a finished download, stay allowed.

Importing heliodata installs a Python audit hook (it cannot be removed from the process) that refuses, with
`NotApproved`, every urllib request, http.client connection, ftplib connection and curl/wget subprocess whose address does
not start with a prefix in the repository's approvals.toml. http.client connections and ftplib see only the host, so they
pass when an approved prefix names that host; urllib and curl are checked against the full URL. Local and file:// URLs pass.
"""
from __future__ import annotations

import re
import sqlite3
import sys
import tomllib
from pathlib import Path
from urllib.parse import urlsplit

LIST = Path(__file__).resolve().parents[2] / "approvals.toml"
LOCAL_HOSTS = {"localhost", "127.0.0.1", "::1", ""}


class NotApproved(PermissionError):
    """A provider address not in approvals.toml."""


def _load() -> dict:
    with open(LIST, "rb") as stream:
        return tomllib.load(stream)


_LIST = _load()
PREFIXES = tuple(entry["prefix"] for entry in _LIST.get("source", []))
REFRESH = tuple(entry["prefix"] for entry in _LIST.get("source", []) if entry.get("refresh"))
DATA_SUFFIXES = (".fits", ".fts", ".fit", ".fz", ".gz", ".cdf", ".nc", ".zip", ".tar", ".h5", ".sav")
CHANGES = tuple(entry["glob"].replace("\\", "/").lower() for entry in _LIST.get("change", []))
RAW_ROOTS = ("d:/raw/", "e:/raw/", "f:/raw/")
TEMPORARY = (".part", ".tmp", ".keywords", ".incoming", ".partial")
HOSTS = {urlsplit(prefix).hostname for prefix in PREFIXES}


def url_allowed(url: str) -> bool:
    parts = urlsplit(url)
    if parts.scheme not in {"http", "https", "ftp"} or (parts.hostname or "") in LOCAL_HOSTS:
        return True
    return url.startswith(PREFIXES)


def already_held(url: str) -> bool:
    """A provider data file this archive already holds under the same name (catalogue, current rows). JSOC SUMS segments
    have generic names (magnetogram.fits) and are left to the record-level checks and the per-URL limit."""
    parts = urlsplit(url)
    name = parts.path.rsplit("/", 1)[-1]
    if not name.lower().endswith(DATA_SUFFIXES) or "/SUM" in parts.path or url.startswith(REFRESH):
        return False
    try:
        from .raw_catalog import CATALOGUE
        with sqlite3.connect(CATALOGUE.as_uri() + "?mode=ro", uri=True, timeout=5) as db:
            return db.execute("SELECT 1 FROM files WHERE name=? AND status='current' LIMIT 1", (name,)).fetchone() is not None
    except sqlite3.Error:
        return False


def host_allowed(host: str) -> bool:
    return (host or "") in LOCAL_HOSTS or host in HOSTS


def change_allowed(path) -> bool:
    """A held original may be removed or renamed only when approvals.toml names it; temporary files always may."""
    from fnmatch import fnmatch

    text = str(path).replace("\\", "/").lower()
    if not text.startswith(RAW_ROOTS) or "/manifests/" in text:
        return True
    name = text.rsplit("/", 1)[-1]
    if any(part in name for part in TEMPORARY):
        return True
    return any(fnmatch(text, pattern) for pattern in CHANGES)


def _hook(event: str, args: tuple) -> None:
    if event in {"os.remove", "os.rmdir", "os.rename", "shutil.rmtree", "shutil.move"}:
        target = args[0]
        if isinstance(target, (str, Path)) and not change_allowed(target):
            raise NotApproved(f"removing or renaming a held original needs a [[change]] entry in approvals.toml: {target}")
        return
    if event == "urllib.Request":
        if not url_allowed(str(args[0])):
            raise NotApproved(f"not in approvals.toml: {args[0]}")
        if already_held(str(args[0])):
            raise NotApproved(f"already held, not requested again: {args[0]}")
    elif event in {"http.client.connect", "ftplib.connect"}:
        host = str(args[1])
        if not host_allowed(host):
            raise NotApproved(f"host not in approvals.toml: {host}")
    elif event == "subprocess.Popen":
        # (executable, args, cwd, env): on Windows executable is often None and args one command string.
        words = args[1].split() if isinstance(args[1], str) else [str(arg) for arg in args[1] or ()]
        program = Path(str(args[0] or (words[0] if words else ""))).name.lower()
        if program.startswith(("curl", "wget")):
            for text in words:
                text = text.strip("'\"")
                if "://" in text and not url_allowed(text):
                    raise NotApproved(f"not in approvals.toml: {text}")
                if "://" in text and already_held(text):
                    raise NotApproved(f"already held, not requested again: {text}")


_INSTALLED = False


def install() -> None:
    global _INSTALLED
    if not _INSTALLED:
        sys.addaudithook(_hook)
        _INSTALLED = True
