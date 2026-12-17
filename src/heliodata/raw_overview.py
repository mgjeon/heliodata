"""One-look overview of the canonical raw archive (D:/raw) by spacecraft, instrument, observation and stream.

The archive layout (rawarchive.layout, PHOMAP docs/SOURCE_DATA_LAYOUT.md) already encodes every file's kind in its path:

    <stream>/<spacecraft>/<instrument>/<level>/<product>/[<channel>/]<provider or release>/[variants/<hash>/]YYYY/MM/DD/<name>
    superseded/<stream>/...                         a replaced version kept aside
    map/<source>/<product>/{YYYY/MM/DD | CRnnnn}/<name>   full-Sun maps; SCI or NRT follows from the series or file name

`survey` reads the raw catalogue (heliodata.raw_catalog, synced first) and counts, per group (spacecraft, instrument, observation, stream, provider/release), the
observation files, their bytes, first and last UTC day and files per month. It also lists what needs tidying: unfinished
downloads (*.part), observation files too small to hold an image, and file names held more than once in the current tree (the
provider names every file, so a repeated name is a second copy or version of one observation; phomap.raw_tidy moves same-name
variants aside). It reads names and sizes only; it moves and deletes nothing.

    uv run --locked --no-sync python -m heliodata.raw_overview

The scripts/serve-orbits.py page /raw.html shows the result (`/api/raw`).
"""
from __future__ import annotations

import argparse
import json
import re
import time
from collections import defaultdict
from datetime import UTC, date, datetime, timedelta
from pathlib import Path

from .raw_catalog import TINY_BYTES

FIRST_DAY = date(2022, 1, 1)  # the overview spans 2022-01-01 00:00 UTC to now (user decision 2026-11-23)
OUTPUT = Path("manifests/inventory/raw-overview.json")  # below the archive root
SPACECRAFT = {"sdo": "SDO", "so": "Solar Orbiter", "sta": "STEREO-A", "psp": "Parker Solar Probe"}
MAP_SOURCE = {"hmi": ("SDO", "HMI map"), "gong": ("GONG", "GONG map"), "adapt": ("ADAPT", "ADAPT map")}
DAY = re.compile(r"^\d{4}$")
CARRINGTON_EPOCH = date(1853, 11, 9)  # start of CR 1; rotations last 27.2753 days on average
# What each (instrument, observation, stream) is, its cadence and how its SCI and NRT relate (checked on the files 2026-11-23).
NOTES = {
    ("ADAPT map", "gong", "shared"): "ADAPT-GONG, 12개 실현. 2시간마다 동화판(`i`). NSO 운영 계열 하나뿐이라 별도 과학판이 없다. "
                                     "모델 4.04(파일명 044012).",
    ("ADAPT map", "hmi", "shared"): "ADAPT-HMI. 08·20 UTC 동화판(`i`), 2025-11부터 관측 없이 수송만 한 `a`판이 07·19 UTC 등에 더 있다. "
                                    "운영 계열 하나뿐. 모델 4.03 → 4.04(2026-01-23) → 4.05(2026-10-02).",
    ("ADAPT map", "hmi-phi", "sci"): "ADAPT-HMI-PHI 과학판 v3(NSO special/fdt_preliminary_runs/v3/hmi_fdt, 파일명 adapt40c). "
                                     "하루 1장 20 UTC, 2026-08-15에서 끝남. 모델 4.05.",
    ("ADAPT map", "hmi-phi-nrt", "nrt"): "ADAPT-HMI-PHI NRT(NSO hmi-fdtl, 파일명 adapt40i). 08·20 UTC 동화판과 `a`판, 2025-11-28부터. "
                                     "모델 4.04 → 4.05(2026-10-02).",
    ("GONG map", "mrzqs", "shared"): "GONG QR 영점 보정 synoptic, 시간마다 갱신. NSO가 한 계열로 내므로 SCI·NRT 공용.",
    ("GONG map", "mrnqs", "shared"): "GONG QR 영점 보정 Carrington 회전 synoptic. 회전이 끝난 뒤 한 장.",
    ("HMI map", "Synoptic_Mr_720s", "sci"): "HMI Carrington 회전 synoptic(Mr). 회전이 끝나고 수주 뒤 공개.",
    ("HMI map", "synoptic_mr_polfil_720s", "sci"): "HMI 회전 synoptic의 극관 채움판(polfil).",
    ("HMI map", "synoptic_mr_720s_nrt", "nrt"): "진행 중인 회전의 HMI NRT synoptic. 판이 바뀌면 JSOC가 옛 판을 지운다.",
    ("HMI map", "mrdailysynframe_720s", "sci"): "HMI 일일 synchronic frame. 하루 1장(12:00 TAI), 수주 늦게 공개.",
    ("HMI map", "mrdailysynframe_polfil_720s", "sci"): "일일 synchronic frame의 극관 채움판. 하루 1장.",
    ("HMI map", "mrdailysynframe_720s_nrt", "nrt"): "일일 synchronic frame NRT. 거의 매시간 갱신.",
    ("HMI map", "mrdailysynframe_polfil_720s_nrt", "nrt"): "일일 synchronic frame NRT 극관 채움판. 거의 매시간, JSOC는 약 6개월만 파일을 보관.",
    ("HMI map", "polar_db", "sci"): "HMI 극관 자기장 연간 기록(hmi.polar_db). 초기장에 쓴다.",
    ("HMI", "M_720s", "sci"): "HMI 720초 LOS 자기장 과학판. 정시(TAI) 계획분.",
    ("HMI", "M_720s_nrt", "nrt"): "HMI 720초 LOS NRT.",
    ("AIA", "lev1_euv_12s/171", "sci"): "AIA level 1. HMI 정시에 맞춘 일부만 받았다.",
    ("AIA", "lev1_euv_12s/193", "sci"): "AIA level 1. HMI 정시에 맞춘 일부만 받았다.",
    ("AIA", "lev1_euv_12s/304", "sci"): "AIA level 1. HMI 정시에 맞춘 일부만 받았다.",
    ("AIA", "synoptic/171", "nrt"): "AIA NRT synoptic(1024², 12분).",
    ("AIA", "synoptic/193", "nrt"): "AIA NRT synoptic(1024², 12분).",
    ("AIA", "synoptic/304", "nrt"): "AIA NRT synoptic(1024², 12분).",
    ("EUI", "L2/fsi174-image", "sci"): "EUI FSI L2 과학판, SIDC(EUI 팀 보관소)에서만 받는다. 판본은 공식 릴리스 목록(files_L2.txt) "
                                      "대조로 정하고, 폴더 V는 파일 자체의 판 번호다. image-short는 두지 않는다.",
    ("EUI", "L2/fsi304-image", "sci"): "EUI FSI L2 과학판, SIDC에서만 받는다. 판본은 공식 릴리스 목록 대조, 폴더 V는 파일 판 번호. "
                                      "image-short는 두지 않는다.",
    ("EUI", "L2/fsi174-image", "nrt"): "EUI FSI 저지연 L2(V00). SIDC 롤링 목록 lastDayFSI·lastWeekFSI에서 받고, 나중에 다시 나온 판"
                                      "(자세 flown)이 있으면 그것을 둔다.",
    ("EUI", "L2/fsi304-image", "nrt"): "EUI FSI 저지연 L2(V00). SIDC 롤링 목록 lastDayFSI·lastWeekFSI에서 받고, 나중에 다시 나온 판"
                                      "(자세 flown)이 있으면 그것을 둔다.",
    ("PHI", "L2/blos", "sci"): "PHI-FDT L2 LOS. MPS 릴리스 R1–R5를 모두 보존하고, 읽을 때 관측마다 최신 적격판을 고른다.",
    ("PHI", "LL02/blos", "nrt"): "PHI-FDT 저지연 LL02 LOS. 같은 관측을 MPS와 SOAR가 따로 내므로 공급원별로 둔다.",
    ("EUVI", "L0/171", "sci"): "STEREO-A EUVI 과학판(NASA SSC), 결측 블록 없는 전 영상.",
    ("EUVI", "L0/195", "sci"): "STEREO-A EUVI 과학판(NASA SSC), 결측 블록 없는 전 영상.",
    ("EUVI", "L0/304", "sci"): "STEREO-A EUVI 과학판(NASA SSC), 결측 블록 없는 전 영상.",
    ("EUVI", "L0/195", "nrt"): "STEREO-A EUVI Beacon(저해상도 압축 영상).",
    ("EUVI", "L0/304", "nrt"): "STEREO-A EUVI Beacon(저해상도 압축 영상).",
}


def _day(parts: list[str]) -> date | None:
    """The UTC day of a file from its YYYY/MM/DD folders, or the start of its CRnnnn rotation."""
    for index, part in enumerate(parts):
        if DAY.match(part) and index + 2 < len(parts) and parts[index + 1].isdigit() and parts[index + 2].isdigit():
            try:
                return date(int(part), int(parts[index + 1]), int(parts[index + 2]))
            except ValueError:
                return None
        if part.startswith("CR") and part[2:].isdigit():
            return CARRINGTON_EPOCH + timedelta(days=(int(part[2:]) - 1) * 27.2753)
    return None


def _map_stream(source: str, product: str, name: str) -> str:
    """SCI or NRT of a full-Sun map. GONG and the ADAPT GONG/HMI runs publish one stream that both use ("shared")."""
    if source == "hmi":
        return "nrt" if product.endswith("_nrt") else "sci"
    if source == "adapt" and product == "hmi-phi":
        return "sci"  # ADAPT-HMI-PHI science v3 hmi_fdt run
    if source == "adapt" and product == "hmi-phi-nrt":
        return "nrt"  # ADAPT-HMI-PHI NRT hmi-fdtl run (its own folder since 2026-11-24)
    return "shared"


def classify(relative: str) -> dict | None:
    """The group of one archive file from its path relative to the archive root, or None outside the observation folders."""
    parts = relative.replace("\\", "/").split("/")
    name = parts[-1]
    status = "current"
    if parts[0] == "superseded":
        status, parts = "superseded", parts[1:]
    top = parts[0]
    if top in ("sci", "nrt") and len(parts) >= 5:
        folders = parts[2:-1]
        # Four-digit wavelengths (AIA 1600, 1700) are not calendar years.
        dated = next((i for i, p in enumerate(folders) if p == "variants" or
                      (DAY.match(p) and i + 2 < len(folders) and folders[i+1].isdigit() and folders[i+2].isdigit())),
                     len(folders))
        kind = folders[:dated]
        instrument = parts[2].upper()
        # The last folder before the dates is the provider or release (jsoc, ssc, sidc-V00, soar-V03, R5, mps ...).
        provider = kind[-1] if len(kind) >= 3 else ""
        observation = "/".join(kind[1:-1] if provider else kind[1:])
        return {"spacecraft": SPACECRAFT.get(parts[1], parts[1]), "instrument": instrument, "observation": observation,
                "stream": top, "provider": provider, "release": _release(parts[1], kind[1] if len(kind) > 1 else "", provider), "status": status,
                "variant": "variants" in folders, "day": _day(parts), "name": name}
    if top == "map" and len(parts) >= 4:
        source, product = parts[1], parts[2]
        spacecraft, instrument = MAP_SOURCE.get(source, (source, source))
        return {"spacecraft": spacecraft, "instrument": instrument, "observation": product, "stream": _map_stream(source, product, name),
                "provider": "", "release": "", "status": status, "variant": False, "day": _day(parts), "name": name}
    return None


def _release(spacecraft: str, level: str, provider: str) -> str:
    """Solar Orbiter files grouped by release from the path: L2-R1..R5 (PHI MPS releases), LL02-mps and LL02-soar (PHI low
    latency by provider), and for EUI the folder's provider and version until `eui_release` puts the SIDC release. Empty for the
    other spacecraft."""
    if spacecraft != "so" or not provider:
        return ""
    version = re.search(r"(?:^|-)((?:V|R)\d+)$", provider)
    return f"{level}-{version[1] if version else provider}"


EUI_NRT_SOURCE = "sidc-lastDayFSI·lastWeekFSI"


def eui_release(row: dict, releases: dict[str, str]) -> str:
    """EUI's release label: the SIDC data release whose official files_L2.txt lists the name (sidc-R7), `sidc-outside-releases`
    for a SIDC file no release lists (yet), the NRT source feeds for NRT, and the folder's own label for a SOAR copy."""
    if row["stream"] == "nrt":
        return EUI_NRT_SOURCE
    if row["provider"].startswith("sidc"):
        found = releases.get(row["name"])
        return f"sidc-{found}" if found else "sidc-outside-releases"
    return row["provider"]


def _key(row: dict) -> tuple:
    return row["spacecraft"], row["instrument"], row["observation"], row["stream"], row["provider"], row["release"], row["status"]


def survey(root: Path | None = None, progress=print, releases: dict[str, str] | None = None, *, sync_gate=None,
           pending_tops: list[str] | None = None) -> dict:
    """The overview of `root` (see the module docstring), aggregated from the raw catalogue after an incremental sync
    (heliodata.raw_catalog). `releases` replaces the SIDC release index (tests).
    With `sync_gate`, an interrupted scan returns its status instead of an overview. Watch passes a list of pending
    archive tops, which are removed from the list as their individual transactions commit."""
    import sqlite3
    from contextlib import closing

    from . import raw_catalog

    root = raw_catalog._root(root)
    if releases is not None:
        raw_catalog._RELEASES = releases
    started = time.monotonic()
    if pending_tops is None:
        result = raw_catalog.sync(root, progress=progress, gate=sync_gate)
        if result.get("interrupted"):
            return result
    else:
        while pending_tops:
            result = raw_catalog.sync(root, progress=progress, gate=sync_gate, top=pending_tops[0])
            if result.get("interrupted"):
                return result
            pending_tops.pop(0)
    if sync_gate is not None and sync_gate() is False:
        progress("raw overview aggregation interrupted by disk gate")
        return {"interrupted": True}
    first = FIRST_DAY.isoformat()
    with closing(sqlite3.connect(raw_catalog.database(root).as_uri() + "?mode=ro", uri=True)) as db:
        in_span = "kind='observation' AND (day IS NULL OR day >= ?)"
        rows, months = [], defaultdict(dict)
        for *key, month, files in db.execute(
                f"SELECT spacecraft, instrument, observation, stream, provider, release, status, substr(day, 1, 7), COUNT(*) "
                f"FROM files WHERE {in_span} AND day IS NOT NULL GROUP BY 1,2,3,4,5,6,7,8", (first,)):
            months[tuple(key)][month] = files
        for *key, files, size, low, high, variants in db.execute(
                f"SELECT spacecraft, instrument, observation, stream, provider, release, status, COUNT(*), SUM(bytes), MIN(day), "
                f"MAX(day), SUM(variant) FROM files WHERE {in_span} GROUP BY 1,2,3,4,5,6,7 ORDER BY 1,2,3,4,5,6,7", (first,)):
            spacecraft, instrument, observation, stream, provider, release, status = key
            rows.append({"spacecraft": spacecraft, "instrument": instrument, "observation": observation, "stream": stream,
                         "provider": provider, "release": release, "status": status,
                         "note": NOTES.get((instrument, observation, stream), ""), "files": files, "bytes": size,
                         "first": low, "last": high, "variants": variants, "months": dict(sorted(months[tuple(key)].items()))})
        before = db.execute("SELECT COUNT(*), COALESCE(SUM(bytes), 0) FROM files WHERE kind='observation' AND day < ?",
                            (first,)).fetchone()
        unfinished = [{"path": path, "bytes": size, "modified": mtime}
                      for path, size, mtime in db.execute("SELECT path, bytes, mtime FROM files WHERE kind='unfinished'")]
        tiny = [{"path": path, "bytes": size} for path, size in db.execute(
            "SELECT path, bytes FROM files WHERE kind='observation' AND bytes < ?", (TINY_BYTES,))]
        outside = [path for (path,) in db.execute(
            "SELECT path FROM files WHERE release='sidc-outside-releases' AND status='current' AND kind='observation'")]
        repeated = [paths.split("|") for (paths,) in db.execute(
            "SELECT group_concat(path, '|') FROM files WHERE kind='observation' AND status='current' "
            "GROUP BY name HAVING COUNT(*) > 1")]
    return {"root": str(root), "written_utc": datetime.now(UTC).isoformat(timespec="seconds"),
            "seconds": round(time.monotonic() - started, 1), "files": sum(r["files"] for r in rows),
            "bytes": sum(r["bytes"] for r in rows), "first_day": first,
            "before_first_day": {"files": before[0], "bytes": before[1]}, "groups": rows,
            "issues": {"unfinished": unfinished, "tiny": tiny, "eui_outside_releases": outside, "repeated_names": repeated}}


def write(report: dict, output: Path | None = None) -> Path:
    output = output or Path(report["root"]) / OUTPUT
    output.parent.mkdir(parents=True, exist_ok=True)
    pending = output.with_suffix(".pending.json")
    pending.write_text(json.dumps(report, ensure_ascii=False), encoding="utf-8")
    pending.replace(output)
    return output


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--root", type=Path, default=None)
    parser.add_argument("--output", type=Path, default=None)
    args = parser.parse_args()
    report = survey(args.root)
    print(write(report, args.output))
    print(f"{report['files']:,} observation files, {report['bytes'] / 1e12:.2f} TB, {len(report['groups'])} groups, "
          f"{len(report['issues']['unfinished'])} unfinished, {len(report['issues']['tiny'])} tiny, "
          f"{len(report['issues']['repeated_names'])} repeated names")


if __name__ == "__main__":
    main()
