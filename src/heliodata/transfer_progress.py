"""Optional machine-readable progress for a single foreground transfer."""

import json
import threading
from contextlib import contextmanager
from contextvars import ContextVar

_current = ContextVar("transfer_progress", default=None)


def report(phase, **fields):
    if _current.get() is not None:
        print(json.dumps({"phase": phase, **fields}), flush=True)


def receiving(path, headers=None):
    state = _current.get()
    if state is not None:
        length = (headers or {}).get("Content-Length")
        state["file"] = (
            path,
            int(length) if str(length).isdigit() else state.get("total"),
        )


@contextmanager
def monitor(enabled):
    if not enabled:
        yield
        return
    state = {}
    token = _current.set(state)
    stopped = threading.Event()

    def poll():
        previous = None
        while not stopped.wait(0.25):
            watched = state.get("file")
            if not watched:
                continue
            path, total = watched
            try:
                size = path.stat().st_size
            except OSError:
                continue
            if size != previous and state.get("file") is watched:
                print(
                    json.dumps(
                        {"phase": "Downloading", "received": size, "total": total}
                    ),
                    flush=True,
                )
                previous = size

    worker = threading.Thread(target=poll, daemon=True)
    worker.start()
    try:
        report("Checking provider")
        yield state
    finally:
        stopped.set()
        worker.join()
        _current.reset(token)


def phase(name, *, completed_bytes=None):
    state = _current.get()
    if state is not None:
        state.pop("file", None)
        if completed_bytes is not None:
            report(name, received=completed_bytes, total=completed_bytes)
        else:
            report(name)
