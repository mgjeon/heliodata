"""Check Wind SWE and STEREO-A MAG L1 CDF3 deliveries before placement. Repair only a strict prefix of the same delivery."""

from __future__ import annotations

import hashlib
import re
import time
from contextlib import nullcontext
from pathlib import Path

from . import approvals, collect_runs, on_demand, raw_catalog, series

WIND = re.compile(
    r"https://spdf\.gsfc\.nasa\.gov/pub/data/wind/swe/swe_h1/(202[2-6])/wi_h1_swe_\1\d{4}_v\d+\.cdf"
)
MAX_BYTES = 5_000_000


def expected_size(raw: bytes) -> int:
    """Uncompressed CDF3 with an embedded checksum. Both descriptor offsets are big-endian."""
    if len(raw) < 48 or raw[:8] != bytes.fromhex("cdf300010000ffff"):
        raise ValueError("Not an uncompressed CDF3 file")
    offset = int.from_bytes(raw[20:28], "big")
    if (
        raw[16:20] != b"\x00\x00\x00\x01"
        or offset < 48
        or offset + 44 > len(raw)
        or raw[offset + 8 : offset + 12] != b"\x00\x00\x00\x02"
        or (raw[43] & 12) != 12
    ):
        raise ValueError("Missing descriptor or checksum flags")
    size = int.from_bytes(raw[offset + 36 : offset + 44], "big") + 16
    if not offset + 60 <= size <= MAX_BYTES:
        raise ValueError("Out-of-range Wind SWE end offset")
    return size


def verified(raw: bytes) -> bytes:
    if (
        len(raw) != expected_size(raw)
        or hashlib.md5(raw[:-16], usedforsecurity=False).digest() != raw[-16:]
    ):
        raise ValueError("Truncated or invalid Wind SWE file")
    return raw


def checked_transfer(path: Path, fetch):
    """Keep partial downloads out of the catalogue, even after a premature HTTP EOF."""
    incoming = path.with_name(path.name + ".incoming")
    try:
        fetch(incoming)
        verified(incoming.read_bytes())
        incoming.replace(path)
    finally:
        incoming.unlink(missing_ok=True)


def inspect(path):
    if not path.is_file() or path.stat().st_size > MAX_BYTES:
        raise ValueError("Expected a held Wind SWE file")
    raw = path.read_bytes()
    if len(raw) >= expected_size(raw):
        verified(raw)
        return None
    return raw


def extend(target, prefix, url, validate=verified):
    raw = validate(series.get(url))
    if len(raw) <= len(prefix) or not raw.startswith(prefix):
        raise ValueError("Provider file is not an extension of the held bytes")
    if target.read_bytes() != prefix:
        raise ValueError("Held delivery changed during refresh")
    if series.store(target.parent, target.name, raw) != "replaced":
        raise ValueError("Expected an extension of a held file")
    return len(raw)


def repair(args, progress=print):
    from . import collect
    from .sci_transfer import ByteLimit

    if not 0 < args.rate_mb <= 5 or getattr(args, "single", False):
        raise ValueError("Use 0 < --rate-mb <= 5 without --single")
    # A small, exceptional repair job. No competing bulk transfers or bulk disk reads.
    if not 1 <= len(args.url) <= 6:
        raise ValueError("Use one to six known incomplete SWE files")
    root = collect.sci_archive.archive()
    scope = collect.request_scope(args.by, args) + "-cdf"
    items, _ = collect.file_items(args.url, scope)
    from . import spdf_science

    is_mag = len(args.url) == 1 and spdf_science.MAG_L1.fullmatch(args.url[0])
    check, size, validate = inspect, expected_size, verified
    if is_mag:
        check = spdf_science.inspect_mag
        size = spdf_science.mag_size
        validate = spdf_science.verified_mag
    for row in items:
        url = row["source"]["url"]
        if not (is_mag or WIND.fullmatch(url)) or not url.startswith(approvals.REFRESH):
            raise ValueError("Require refresh-approved Wind SWE URLs or one MAG L1 URL")
    n = len(items)
    counts = dict(files=n, held=0, nofile=0, failed=0, left=n)
    meter = ByteLimit(args.rate_mb)
    log = []
    gate = (
        nullcontext()
        if args.plan or n == 1
        else collect.one_at_a_time("collect", args.by, progress)
    )
    path = on_demand.database(root)
    with gate, collect_runs.track(collect.LOCKS, path, args, scope, 1) as update:
        for item in items:
            filename = root / item["target"]
            url = item["source"]["url"]
            with collect.transfer_lock(item["name"]):
                previous = check(filename)
                if previous is not None:
                    log.append(
                        dict(
                            name=item["name"],
                            held_bytes=len(previous),
                            expected=size(previous),
                            previous_sha256=hashlib.sha256(previous).hexdigest(),
                        )
                    )
                    if args.plan:
                        continue
                    started = time.monotonic()
                    update("fetching", counts=collect_runs.counts(counts))
                    received = extend(filename, previous, url, validate)
                    log[-1]["sha256"] = hashlib.sha256(
                        validate(filename.read_bytes())
                    ).hexdigest()
                    time.sleep(meter.delay(received, started, time.monotonic()))
                kw = {}
                if not args.plan and is_mag and previous is not None:
                    kw = dict(sha256=log[-1]["sha256"], source=url)
                if (
                    not args.plan
                    and (not is_mag or previous is not None)
                    and raw_catalog.register([filename], root, **kw) != 1
                ):
                    raise ValueError("Catalogue registration failed")
                counts["held"] += 1
                counts["left"] -= 1
        update("done", final=True, counts=collect_runs.counts(counts))
    return {
        "request": scope,
        ("plan" if args.plan else "done"): counts,
        "extensions": log,
    }
