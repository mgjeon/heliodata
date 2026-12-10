"""OS-owned locks: a killed worker releases ownership without stale lock repair."""
import os
import time
from contextlib import contextmanager
from pathlib import Path

from .archive import path as archive_path


@contextmanager
def waiting_root_lock(root, name, *, timeout=600, poll_interval=.25):
    """Wait for an existing artifact producer instead of treating it as missing."""
    deadline = time.monotonic()+timeout
    while True:
        lease = root_lock(root, name)
        try:
            lease.__enter__()
            break
        except RuntimeError as exc:
            remaining = deadline - time.monotonic()
            if not str(exc).startswith(f'Another PHOMAP {name} worker owns ') or remaining <= 0:
                raise
            time.sleep(min(poll_interval, remaining))
    try:
        yield
    finally:
        lease.__exit__(None, None, None)


@contextmanager
def root_lock(root, name):
    path = archive_path(Path(root).resolve(), 'runs') / 'locks' / (name + '.lock')
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open('a+b') as stream:
        try:
            if os.fstat(stream.fileno()).st_size == 0:
                stream.write(b'0'); stream.flush()
            stream.seek(0)
            if os.name == 'nt':
                import msvcrt
                msvcrt.locking(stream.fileno(), msvcrt.LK_NBLCK, 1)
            else:
                import fcntl
                fcntl.flock(stream, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except OSError as exc:
            raise RuntimeError(f'Another PHOMAP {name} worker owns {path}') from exc
        try:
            yield
        finally:
            stream.seek(0)
            if os.name == 'nt':
                msvcrt.locking(stream.fileno(), msvcrt.LK_UNLCK, 1)
            else:
                fcntl.flock(stream, fcntl.LOCK_UN)


# The E3 D-drive marker other projects hold while they move D: data (phomap.solres_intake.D_DRIVE_MUTEX).
D_DRIVE_MUTEX = r"Global\PHOMAP-E3-D-drive"


def d_drive_mutex_exists(name=D_DRIVE_MUTEX):
    """Check the E3 marker without creating, acquiring or waiting on the mutex."""
    if os.name != "nt":
        return False
    import ctypes
    from ctypes import wintypes
    kernel = ctypes.WinDLL("kernel32", use_last_error=True)
    kernel.OpenMutexW.argtypes = (wintypes.DWORD, wintypes.BOOL, wintypes.LPCWSTR)
    kernel.OpenMutexW.restype = wintypes.HANDLE
    kernel.CloseHandle.argtypes = (wintypes.HANDLE,)
    handle = kernel.OpenMutexW(0x00100000, False, name)  # SYNCHRONIZE access, no wait
    if not handle:
        error = ctypes.get_last_error()
        if error == 2:  # ERROR_FILE_NOT_FOUND
            return False
        raise ctypes.WinError(error)
    kernel.CloseHandle(handle)
    return True
