"""Rewrite the headers of held JSOC records with M=1 keyword values (user approval 2026-12-10, board A44).

Files written by earlier HELIODATA/PHOMAP code carry keywords listed without M=1 (rounded values). The data units are the
JSOC SUMS bytes and stay as they are; only the header of the HDU holding DRMS_ID is rebuilt by heliodata.jsoc's export rules
(`_normalize_jsoc_fits_headers`, the code that rebuilds the old SOLRES files on E: byte for byte).

    python scripts/reheader_jsoc.py verify --out <dir> <D:/raw/... fits> ...
        For each sample: fetch its SUMS segment, rebuild (a) from the SUMS file and (b) from the held file, and require
        (a) == (b) byte for byte, the held data unit == the SUMS data unit, and every M=1 keyword typed equal in the header.
"""
from __future__ import annotations

import argparse
import hashlib
import io
import json
import os
import re
import sys
import threading
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

from astropy.io import fits

from heliodata import jsoc, sci_fetch


def drms_of(path: Path) -> tuple[str, str, str, int]:
    with fits.open(path, memmap=False, disable_image_compression=True) as hdus:
        for index, hdu in enumerate(hdus):
            if "DRMS_ID" in hdu.header:
                series, recnum, segment = str(hdu.header["DRMS_ID"]).split(":")
                return series, recnum, segment, index
    raise ValueError(f"no DRMS_ID: {path}")


def listing(series: str, recnum: str, segment: str) -> dict:
    payload = jsoc._jsoc_info({"op": "rs_list", "ds": f"{series}[:#{recnum}]", "key": "**ALL**,*recnum*", "seg": segment, "M": "1"})
    rows = jsoc._record_rows_from_payload(payload)
    if len(rows) != 1:
        raise ValueError(f"{series}[:#{recnum}] listed {len(rows)} rows")
    return rows[0]


ALIASES = {"DATE__OBS": "DATE-OBS", "T_REC_epoch": "TRECEPOC", "T_REC_step": "TRECSTEP", "T_REC_unit": "TRECUNIT",
           "NOISEMASK": "NOISEMAS"}
WRITTEN = {"DRMS_ID", "PRIMARYK", "RECNUM", "LONGSTRN", "DATE_OBS", "_BUNIT", "_DATAMIN", "_DATAMAX", "DATAKURT", "DATAMEAN",
           "DATAMEDN", "DATARMS", "DATASKEW", "DATAVALS", "MISSVALS"}


def strip_written(header, keywords: dict) -> None:
    """Remove every card an earlier keyword write added (each listed keyword, its export alias, the DRMS identity cards, and the
    COMMENT/HISTORY lines cut from the record's COMMENT/HISTORY keywords), leaving the SUMS file's own cards, so the held file
    rebuilds exactly as its SUMS file does."""
    names = {ALIASES.get(name, name) for name in keywords} | WRITTEN
    texts = {name: jsoc._fits_printable_ascii(" ".join(str(keywords.get(name) or "").split())) for name in ("COMMENT", "HISTORY")}
    for index in reversed(range(len(header.cards))):
        card = header.cards[index]
        if card.keyword in ("COMMENT", "HISTORY"):
            value = " ".join(str(card.value).split())
            if not value or value in texts[card.keyword]:
                del header[index]
        elif card.keyword in names and card.keyword not in ("SIMPLE", "XTENSION", "BITPIX", "NAXIS", "NAXIS1", "NAXIS2",
                                                              "PCOUNT", "GCOUNT", "EXTEND", "BLANK", "BSCALE", "BZERO"):
            del header[index]


def rebuild(source: Path | bytes, keywords: dict, series: str, segment: str, held: bool = False) -> bytes:
    opened = fits.open(io.BytesIO(source) if isinstance(source, bytes) else source, do_not_scale_image_data=True, memmap=False)
    with opened as hdus:
        index = next(i for i, hdu in enumerate(hdus) if hdu.header.get("NAXIS", 0) >= 2 or hdu.header.get("ZNAXIS", 0) >= 2)
        if held:
            strip_written(hdus[index].header, keywords)
            for hdu in hdus:  # checksum cards the old AISFM writer added (B_720s); export files carry none
                for card in ("CHECKSUM", "DATASUM"):
                    hdu.header.remove(card, ignore_missing=True, remove_all=True)
        jsoc._normalize_jsoc_fits_headers(hdus, keywords, hdu_index=index, series=series, segment=segment,
                                          primary_keys=sci_fetch.primary_keys(series))
        out = io.BytesIO()
        hdus.writeto(out, output_verify="silentfix")
    return out.getvalue()


# Series whose SUMS files carry their own full keyword cards (with JSOC comments, in JSOC order): an earlier write reordered
# them, so the held header cannot be stripped back. For these the SUMS file's headers are read with one HTTP Range request
# (the header blocks only) and joined to the held data units.
SUMS_HEADER_SERIES = ("aia.",)
HEADER_BYTES = 1 << 17


def sums_headers(url: str) -> bytes:
    from urllib.request import Request, urlopen

    with urlopen(Request(url, headers={"User-Agent": "HELIODATA", "Range": f"bytes=0-{HEADER_BYTES - 1}"}), timeout=120) as reply:
        if reply.status != 206:
            raise ValueError(f"no range reply from {url}: {reply.status}")
        return reply.read()


def with_sums_headers(held: bytes, head: bytes) -> bytes:
    """The SUMS file again: its header blocks (from `head`) around the held data units, HDU by HDU."""
    def layout(data: bytes):
        with fits.open(io.BytesIO(data), memmap=False, disable_image_compression=True, lazy_load_hdus=True) as hdus:
            hdus.readall()
            return [(hdu.fileinfo()["hdrLoc"], hdu.fileinfo()["datLoc"], hdu.fileinfo()["datSpan"]) for hdu in hdus]

    held_layout = layout(held)
    out, offset = io.BytesIO(), 0
    for index, (_, data_start, span) in enumerate(held_layout):
        header = _header_block(head, offset)
        out.write(header)
        out.write(held[data_start:data_start + span])
        offset += len(header) + span
    return out.getvalue()


def _header_block(head: bytes, start: int) -> bytes:
    end = start
    while True:
        block = head[end:end + 2880]
        if len(block) < 2880:
            raise ValueError("SUMS header longer than the range read")
        end += 2880
        if any(block[i:i + 8] == b"END     " for i in range(0, 2880, 80)):
            return head[start:end]


def data_units(data: bytes) -> list[bytes]:
    with fits.open(io.BytesIO(data), memmap=False, disable_image_compression=True) as hdus:
        spans = [(hdu.fileinfo()["datLoc"], hdu.fileinfo()["datSpan"]) for hdu in hdus]
    return [data[start:start + span] for start, span in spans]


def verify(path: Path, out: Path) -> dict:
    series, recnum, segment, _ = drms_of(path)
    row = listing(series, recnum, segment)
    keywords = jsoc._keyword_map(row)
    storage = next(s["storage_path"] for s in jsoc._segment_list(row) if s["name"] == segment)
    sums = out / f"{series}.{recnum}.{segment}.sums.fits"
    jsoc._download_atomic(jsoc.jsoc_segment_url(storage), sums)
    from_sums = rebuild(sums, keywords, series, segment)
    if series.startswith(SUMS_HEADER_SERIES):
        from_held = rebuild(with_sums_headers(path.read_bytes(), sums_headers(jsoc.jsoc_segment_url(storage))), keywords, series, segment)
    else:
        from_held = rebuild(path, keywords, series, segment, held=True)
    held = path.read_bytes()
    typed = jsoc.typed_keywords(keywords, series)
    with fits.open(io.BytesIO(from_held), memmap=False) as hdus:
        header = next(hdu.header for hdu in hdus if "DRMS_ID" in hdu.header)
    aliases = {"DATE__OBS": "DATE-OBS", "T_REC_epoch": "TRECEPOC", "T_REC_step": "TRECSTEP", "T_REC_unit": "TRECUNIT",
               "NOISEMASK": "NOISEMAS"}
    mismatched = []
    for name, value in typed.items():
        key = aliases.get(name, name)
        if name in {"*recnum*", "T_REC_roun", "COMMENT", "HISTORY"} or key not in header or isinstance(value, str):
            continue
        if isinstance(value, float) and value != value:  # noqa: PLR0124 (NaN)
            continue
        if header[key] != value and not (isinstance(value, float) and abs(header[key] - value) <= 1e-15 * abs(value)):
            # A FITS card holds 20 characters: a float may lose its 17th significant digit (INVSVDTL 1e-32).
            mismatched.append((key, header[key], value))
    return {"file": str(path), "drms": f"{series}:{recnum}:{segment}",
            "rebuilt_equal": from_sums == from_held, "data_units_equal": data_units(held) == data_units(from_sums),
            "same_length": len(from_held) == len(held), "header_blocks_same": len(from_held) == len(held),
            "keyword_mismatches": mismatched[:10], "sha_before": hashlib.sha256(held).hexdigest(),
            "sha_after": hashlib.sha256(from_held).hexdigest()}


def held_identity(path: Path) -> tuple[str, str, str, str, int | None]:
    """(series, recnum, segment, T_REC as DRMS accepts it in a list, AIA wavelength) from the held header."""
    with fits.open(path, memmap=False, lazy_load_hdus=True) as hdus:
        header = next((hdu.header for hdu in hdus if "DRMS_ID" in hdu.header), None)
        if header is None:  # a SUMS segment stored without its keywords: the identity is in the file name
            match = re.match(r"^([a-z]+\.[A-Za-z0-9_]+)\.(\d+)\.([A-Za-z0-9_]+)\.fits$", path.name)
            if match is None:
                raise ValueError(f"no DRMS_ID and no JSOC name: {path}")
            return match[1], match[2], match[3], "", None
        series, recnum, segment = str(header["DRMS_ID"]).split(":")
        t_rec = str(header["T_REC"])
        wave = int(header["WAVELNTH"]) if series.startswith("aia.") else None
    if wave is not None:
        t_rec = t_rec.split(".")[0].replace("-", ".").replace("T", "_") + "_UTC"
    return series, recnum, segment, t_rec, wave


def listings(series: str, segment: str, t_recs: list[str], wave: int | None, recnums: list[str] = ()) -> dict[str, dict]:
    """recnum -> M=1 listing row of the records at these T_REC values (one JSOC request); records without a known T_REC are
    listed by record number."""
    if not any(t_recs):
        rows = {}
        for recnum in recnums:
            rows.update(listings_ds(f"{series}[:#{recnum}]", segment))
        return rows
    return listings_ds(f"{series}[{','.join(sorted(set(t_recs)))}]" + (f"[{wave}]" if wave is not None else ""), segment)


def listings_ds(ds: str, segment: str) -> dict[str, dict]:
    payload = jsoc._jsoc_info({"op": "rs_list", "ds": ds, "key": "**ALL**,*recnum*", "seg": segment, "M": "1"})
    if int(payload.get("status", 0)):
        raise RuntimeError(f"JSOC list failed for {ds[:120]}: {payload.get('error', payload)}")
    return {jsoc._keyword_map(row).get("*recnum*"): row for row in jsoc._record_rows_from_payload(payload)}


def header_spans(data: bytes) -> list[tuple[int, int]]:
    with fits.open(io.BytesIO(data), memmap=False, disable_image_compression=True, lazy_load_hdus=True) as hdus:
        hdus.readall()
        return [(hdu.fileinfo()["hdrLoc"], hdu.fileinfo()["datLoc"]) for hdu in hdus]


def reheader(path: Path, row: dict, journal) -> str:
    """Rebuild `path`'s header from its M=1 listing row and write only the header bytes in place. Returns the outcome."""
    series, _recnum, segment, *_ = held_identity(path)
    keywords = jsoc._keyword_map(row)
    held = path.read_bytes()
    bare = b"DRMS_ID" not in held[:200_000]
    if series.startswith(SUMS_HEADER_SERIES):
        storage = next(s["storage_path"] for s in jsoc._segment_list(row) if s["name"] == segment)
        new = rebuild(with_sums_headers(held, sums_headers(jsoc.jsoc_segment_url(storage))), keywords, series, segment)
    else:
        new = rebuild(path, keywords, series, segment, held=True)
    if new == held:
        return "unchanged"
    if data_units(new) != data_units(held):
        return "data differs, left as is"
    if len(new) != len(held) or header_spans(new) != header_spans(held):
        if not bare:
            return "layout differs, left as is"
        # Stored without keywords: the full header no longer fits, so the whole file is replaced (same data units).
        entry = json.dumps({"file": str(path), "sha256_before": hashlib.sha256(held).hexdigest(),
                            "sha256_after": hashlib.sha256(new).hexdigest(), "whole_file": True})
        with JOURNAL_LOCK:
            journal.write(entry + "\n")
            journal.flush()
        partial = path.with_name(path.name + ".reheader.part")
        partial.write_bytes(new)
        os.replace(partial, path)
        return "rewritten whole"
    spans = header_spans(held)
    entry = json.dumps({"file": str(path), "sha256_before": hashlib.sha256(held).hexdigest(),
                        "sha256_after": hashlib.sha256(new).hexdigest(), "headers_before": [held[a:b].hex() for a, b in spans]})
    with JOURNAL_LOCK:  # the old header bytes are on record before the file changes
        journal.write(entry + "\n")
        journal.flush()
    with open(path, "r+b") as stream:
        for start, stop in spans:
            if held[start:stop] != new[start:stop]:
                stream.seek(start)
                stream.write(new[start:stop])
    with open(path, "rb") as stream:
        for start, stop in spans:
            stream.seek(start)
            if stream.read(stop - start) != new[start:stop]:
                raise OSError(f"header write did not read back: {path}")
    return "rewritten"


WORKERS = 4  # JSOC Range requests, reads and header writes of one batch overlap
JOURNAL_LOCK = threading.Lock()


def run(paths: list[Path], out: Path, batch: int = 50) -> dict:
    """Rewrite the headers of `paths`, listing each (series, segment, wavelength) group in batches of `batch` records."""
    groups: dict[tuple, list] = {}
    for path in paths:
        try:
            series, recnum, segment, t_rec, wave = held_identity(path)
        except (OSError, ValueError, KeyError, StopIteration):
            continue
        groups.setdefault((series, segment, wave, bool(t_rec)), []).append((path, recnum, t_rec))
    counts: dict[str, int] = {}
    done = {line.split("\t")[0] for line in open(out / "done.tsv", encoding="utf-8")} if (out / "done.tsv").exists() else set()
    with open(out / "journal.jsonl", "a", encoding="utf-8") as journal, open(out / "done.tsv", "a", encoding="utf-8") as log:
        for (series, segment, wave, _), items in groups.items():
            items = [item for item in items if str(item[0]) not in done]
            for start in range(0, len(items), batch):
                chunk = items[start:start + batch]
                rows = listings(series, segment, [t for _, _, t in chunk], wave, [r for _, r, _ in chunk])

                def one(item, rows=rows):
                    path, recnum, _ = item
                    row = rows.get(recnum)
                    try:
                        return path, "not listed" if row is None else reheader(path, row, journal)
                    except (OSError, ValueError) as exc:
                        return path, f"failed: {type(exc).__name__}: {exc}"[:200]

                with ThreadPoolExecutor(WORKERS) as pool:
                    for path, outcome in pool.map(one, chunk):
                        key = outcome.split(":")[0]
                        counts[key] = counts.get(key, 0) + 1
                        log.write(f"{path}\t{outcome}\n")
                log.flush()
                print(json.dumps(counts), flush=True)
    return counts


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    sub = parser.add_subparsers(dest="command", required=True)
    one = sub.add_parser("verify")
    one.add_argument("--out", type=Path, required=True)
    one.add_argument("files", nargs="+", type=Path)
    run_parser = sub.add_parser("run")
    run_parser.add_argument("--out", type=Path, required=True)
    run_parser.add_argument("--list", type=Path, required=True, help="file of absolute paths, one per line")
    run_parser.add_argument("--limit", type=int)
    args = parser.parse_args()
    args.out.mkdir(parents=True, exist_ok=True)
    if args.command == "run":
        paths = [Path(line.strip()) for line in open(args.list, encoding="utf-8") if line.strip()][:args.limit]
        print(json.dumps(run(paths, args.out)))
        return 0
    ok = True
    for path in args.files:
        result = verify(path, args.out)
        ok &= result["rebuilt_equal"] and result["data_units_equal"] and not result["keyword_mismatches"]
        print(json.dumps(result), flush=True)
    return 0 if ok else 1


if __name__ == "__main__":
    sys.exit(main())
