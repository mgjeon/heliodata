"""Move E:/sdo (the AISFM Next SDO set) into E:/raw under canonical rawarchive names, then drop the D: copies it duplicates.

User approval 2026-12-09 (board A19): every data drive holds only raw/. E:/sdo is on the same volume as E:/raw, so each file
is renamed, never copied. Its name comes from its own header (DRMS_ID, T_REC, WAVELNTH; CAR_ROT from the CRnnnn folder for
maps), the same rawarchive.layout rules the collectors use:

    E:/sdo/disk/<step>/<aia_171|hmi_*>.fits  ->  E:/raw/sci/sdo/<instrument>/<series>[/<wave>]/jsoc/YYYY/MM/DD/<series>.<recnum>.<segment>.fits
    E:/sdo/map/CRnnnn/<mr|mr_polfil>.fits    ->  E:/raw/map/hmi/<series>/CRnnnn/<series>.<recnum>.<segment>.fits
    E:/sdo/map/**/*.json (AISFM receipts)    ->  E:/raw/manifests/e-sdo/map/... (kept verbatim as provenance)

D: duplicates (H:/heliodata/d-cleanup-20261209/sdo_pairs.tsv, 4,420 D:/raw/sci/sdo files with the same record as an E:/sdo
file) are deleted only after the data units of both files compare equal byte for byte; the E: copy carries the M=1 header.

    python scripts/e_sdo_to_raw.py plan  --out <dir>            # plan.tsv, nothing moved
    python scripts/e_sdo_to_raw.py move  --out <dir> [--limit N] # rename per plan.tsv, moved.tsv
    python scripts/e_sdo_to_raw.py dedupe --out <dir> [--limit N] [--mbps 50]   # compare and delete D: copies, deleted.tsv
"""
from __future__ import annotations

import argparse
import csv
import hashlib
import os
import sys
import time
from pathlib import Path, PurePosixPath

from astropy.io import fits
from rawarchive.layout import jsoc, jsoc_name, map_file

SOURCE, TARGET = Path("E:/sdo"), Path("E:/raw")
PAIRS = Path("H:/heliodata/d-cleanup-20261209/sdo_pairs.tsv")


def identity(path: Path) -> tuple[str, str, int | None]:
    with fits.open(path, memmap=False, lazy_load_hdus=True) as hdus:
        for hdu in hdus:
            header = hdu.header
            if "DRMS_ID" in header:
                wave = header.get("WAVELNTH") if str(header["DRMS_ID"]).startswith("aia.") else None
                return str(header["DRMS_ID"]), str(header.get("T_REC") or ""), int(wave) if wave else None
    raise ValueError(f"no DRMS_ID: {path}")


def target_of(path: Path) -> PurePosixPath:
    relative = path.relative_to(SOURCE)
    if path.suffix == ".json":
        return PurePosixPath("manifests", "e-sdo", *relative.parts)
    drms, t_rec, wave = identity(path)
    if relative.parts[0] == "map":
        series = drms.split(":")[0]
        return map_file("hmi", series.split(".", 1)[1], jsoc_name(drms), rotation=int(relative.parts[1][2:]))
    return jsoc(drms, t_rec, wave)


def plan(out: Path) -> None:
    rows, started = [], time.monotonic()
    for folder, _, names in os.walk(SOURCE):
        for name in sorted(names):
            source = Path(folder, name)
            rows.append((str(source), str(TARGET / target_of(source)), source.stat().st_size))
            if len(rows) % 5000 == 0:
                print(f"{len(rows)} planned, {time.monotonic() - started:.0f} s", flush=True)
    by_target = {}
    for row in rows:
        by_target.setdefault(row[1].lower(), []).append(row)
    clashes = [row for group in by_target.values() if len(group) > 1 for row in group]
    with open(out / "plan.tsv", "w", newline="", encoding="utf-8") as stream:
        csv.writer(stream, delimiter="\t").writerows(rows)
    with open(out / "clashes.tsv", "w", newline="", encoding="utf-8") as stream:
        csv.writer(stream, delimiter="\t").writerows(clashes)
    print(f"plan: {len(rows)} files, {sum(r[2] for r in rows) / 1e9:.1f} GB, {len(clashes)} sharing a target, "
          f"{time.monotonic() - started:.0f} s")


def move(out: Path, limit: int | None) -> None:
    if (out / "clashes.tsv").stat().st_size:
        raise SystemExit("clashes.tsv is not empty: two sources map to one target; resolve them first")
    done = {row[0] for row in csv.reader(open(out / "moved.tsv", encoding="utf-8"), delimiter="\t")} if (out / "moved.tsv").exists() else set()
    moved = 0
    with open(out / "plan.tsv", encoding="utf-8") as stream, open(out / "moved.tsv", "a", newline="", encoding="utf-8") as log:
        writer = csv.writer(log, delimiter="\t")
        for source, target, size in csv.reader(stream, delimiter="\t"):
            if source in done:
                continue
            if limit is not None and moved >= limit:
                break
            source_path, target_path = Path(source), Path(target)
            if target_path.exists():
                raise SystemExit(f"target exists, stopped: {target}")
            if source_path.stat().st_size != int(size):
                raise SystemExit(f"size changed since the plan, stopped: {source}")
            target_path.parent.mkdir(parents=True, exist_ok=True)
            os.rename(source_path, target_path)  # same volume: a rename, no copy
            writer.writerow((source, target, size))
            moved += 1
    print(f"moved {moved}")


def data_unit(path: Path) -> tuple[int, int]:
    """(offset, length) of the data unit of the HDU holding DRMS_ID."""
    with fits.open(path, memmap=False, disable_image_compression=True) as hdus:
        for hdu in hdus:
            if "DRMS_ID" in hdu.header or "ZIMAGE" in hdu.header and hdu.header.get("NAXIS", 0):
                info = hdu.fileinfo()
                return info["datLoc"], info["datSpan"]
    raise ValueError(f"no data unit: {path}")


def same_data(a: Path, b: Path, rate: float) -> bool:
    (oa, la), (ob, lb) = data_unit(a), data_unit(b)
    if la != lb:
        return False
    digests = []
    for path, offset in ((a, oa), (b, ob)):
        digest, left, started, read = hashlib.sha256(), la, time.perf_counter(), 0
        with open(path, "rb") as stream:
            stream.seek(offset)
            while left:
                chunk = stream.read(min(8 << 20, left))
                digest.update(chunk)
                left -= len(chunk)
                read += len(chunk)
                wait = read / rate - (time.perf_counter() - started)
                if wait > 0:
                    time.sleep(wait)
        digests.append(digest.hexdigest())
    return digests[0] == digests[1]


def dedupe(out: Path, limit: int | None, mbps: float) -> None:
    moved = {row[0].lower(): row[1] for row in csv.reader(open(out / "moved.tsv", encoding="utf-8"), delimiter="\t")}
    done = {row[0] for row in csv.reader(open(out / "deleted.tsv", encoding="utf-8"), delimiter="\t")} if (out / "deleted.tsv").exists() else set()
    deleted = kept = 0
    with open(PAIRS, encoding="utf-8") as stream, open(out / "deleted.tsv", "a", newline="", encoding="utf-8") as log:
        writer = csv.writer(log, delimiter="\t")
        for row in csv.DictReader(stream, delimiter="\t"):
            d_path = row["d_path"]
            if d_path in done or not Path(d_path).exists():
                continue
            if limit is not None and deleted + kept >= limit:
                break
            e_now = moved.get(str(Path(row["e_path"])).lower())
            if e_now is None or not Path(e_now).exists():
                kept += 1
                print(f"kept (E: copy not moved yet): {d_path}")
                continue
            if not same_data(Path(d_path), Path(e_now), mbps * 1e6):
                kept += 1
                print(f"kept (data differ): {d_path}")
                continue
            size = Path(d_path).stat().st_size
            os.remove(d_path)
            writer.writerow((d_path, e_now, size))
            deleted += 1
    print(f"deleted {deleted}, kept {kept}")


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("command", choices=["plan", "move", "dedupe"])
    parser.add_argument("--out", type=Path, required=True)
    parser.add_argument("--limit", type=int)
    parser.add_argument("--mbps", type=float, default=50.0)
    args = parser.parse_args()
    args.out.mkdir(parents=True, exist_ok=True)
    {"plan": lambda: plan(args.out), "move": lambda: move(args.out, args.limit),
     "dedupe": lambda: dedupe(args.out, args.limit, args.mbps)}[args.command]()
    return 0


if __name__ == "__main__":
    sys.exit(main())
