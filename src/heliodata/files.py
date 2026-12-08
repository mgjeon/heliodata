"""File checksums for collected originals."""
import hashlib
import os
import time
from pathlib import Path


def sha256_file(path: Path, *, max_rate_mb: float | None = None) -> str:
    """SHA-256 of a file. PHOMAP_HASH_RATE_MB, when set, bounds the read rate in MB/s, so a long bulk verification
    (a resumed download re-checking thousands of held originals) leaves a disk shared with live NRT collectors usable.
    A caller's max_rate_mb also applies when the environment rate is unset and caps any higher setting."""
    path = Path(path)
    digest = hashlib.sha256()
    rate = float(os.environ.get("PHOMAP_HASH_RATE_MB") or 0) * 1e6
    if max_rate_mb is not None:
        ceiling = max_rate_mb * 1e6
        rate = min(rate, ceiling) if rate > 0 else ceiling
    started, read = time.monotonic(), 0
    with path.open("rb") as stream:
        for chunk in iter(lambda: stream.read(1024 * 1024), b""):
            digest.update(chunk)
            if rate:
                read += len(chunk)
                ahead = read / rate - (time.monotonic() - started)
                if ahead > 0:
                    time.sleep(ahead)
    return digest.hexdigest()
