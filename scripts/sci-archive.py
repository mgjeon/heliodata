#!/usr/bin/env python3
"""List the SCI holdings wanted from 2024-01-01 (heliodata.sci_archive), mark what D:/raw already holds, and fetch the rest.

    uv run --locked --no-sync python scripts/sci-archive.py list     # list new and open scopes, mark held files and the hourly choice
    uv run --locked --no-sync python scripts/sci-archive.py fetch    # download what is not held under sci_archive.PLAN_RULE
    uv run --locked --no-sync python scripts/sci-archive.py status   # overall progress, last-hour rate and expected finish
                                                                    # (from the running fetch's minute snapshot, else a listing scan)
    uv run --locked --no-sync python scripts/sci-archive.py search --keys EUI304 --start 2025-01-01T00:00Z --stop 2025-01-02T00:00Z --held no
    uv run --locked --no-sync python scripts/sci-archive.py fetch --keys EUI304 --start 2025-01-01T00:00Z --stop 2025-02-01T00:00Z
    uv run --locked --no-sync python scripts/sci-archive.py coverage # per product: planned and held files, days, years, folders, gaps

The monitoring page (page) and the map coverage audit (local-maps) stay in PHOMAP scripts/sci-archive.py, which reads the
same listing. See PHOMAP 935ed7c1^:docs/SCI_ARCHIVE.md.
"""
from __future__ import annotations

import argparse
import json
import sys
import time
from datetime import datetime, timezone
from pathlib import Path

from heliodata.sci_archive import database, mark_held, mark_hourly, refresh


# The overall progress a running fetch writes every minute (heliodata.sci_fetch.Progress); status reads it while it is this fresh.
SNAPSHOT = "sci-fetch-progress.json"
FRESH_S = 900
QUICK_DB_S = 15.0


def status_text(p: dict) -> str:
    """The Korean progress report: percent, held/total bytes and files, last-hour rate, expected finish (the latest source lane, KST),
    then one line per source lane with bytes left, its rate and finish, slowest first."""
    from datetime import timedelta

    gb = lambda b: f"{b / 1e12:.2f} TB" if b >= 1e12 else f"{b / 1e9:.1f} GB"  # noqa: E731
    line = (f"{p.get('stage', 1)}차{'(AIA)' if p.get('stage', 1) == 2 else '(AIA 제외)'} 전체 {p['percent']:.1f}% ({gb(p['held_bytes'])} / {gb(p['bytes'])}, {p['held']:,} / {p['files']:,}개), "
            f"남은 {gb(p['left_bytes'])} {p['left_files']:,}개, 최근 1시간 {p['rate_bytes_s'] / 1e6:.1f} MB/s ({p['recent']:,}개)")
    kst = lambda t: f"{datetime.fromtimestamp(t, timezone.utc) + timedelta(hours=9):%Y-%m-%d %H:%M}"  # noqa: E731
    line += f", 예상 완료 {kst(p['eta'])} KST" if p.get("eta") else ", 예상 완료 시각 없음(받은 파일이 없는 출처가 있음)"
    line += f", 실패 {p['failed']:,}개(다음 회차에 다시 받음), 자료 없음 {p['nofile']:,}개"
    names = {"jsoc": "JSOC(HMI·AIA·HMI 지도)", "soar": "SOAR(PHI)", "sidc": "SIDC(EUI)", "stereo": "STEREO(EUVI)", "http": "GONG·ADAPT"}
    for name, lane in sorted(p.get("lanes", {}).items(), key=lambda item: -(item[1]["eta"] or float("inf"))):
        if lane["left_bytes"] <= 0:
            continue
        when = f"{kst(lane['eta'])} KST" if lane["eta"] else "속도 없음"
        line += f"\n  {names.get(name, name)}: 남은 {gb(lane['left_bytes'])}, {lane['rate_bytes_s'] / 1e6:.2f} MB/s, 완료 {when}"
    return line


def source_counts(db, rule: str, stage: int) -> dict:
    """Count the selected files by source, without checking archive files or writing the listing."""
    from heliodata.sci_archive import is_eui, kept, phi_flags
    from heliodata.sci_fetch import key_lane

    flags_of = phi_flags(db)
    counts = {}
    for key, observed, held, hourly in db.execute("SELECT key, observed, held, hourly FROM items"):
        if not kept(key, hourly, flags_of(key, observed) if is_eui(key) else {}, rule, stage):
            continue
        lane = counts.setdefault(key_lane(key), {"files": 0, "left_files": 0})
        lane["files"] += 1
        lane["left_files"] += int(not held)
    return counts


def status_db(path: Path, rule: str, stage: int) -> dict:
    """Read one consistent listing view; called in a time-bounded child by quick status."""
    import sqlite3

    with sqlite3.connect(f"file:{path.as_posix()}?mode=ro", uri=True, timeout=1) as db:
        db.execute("BEGIN")
        failed = db.execute("SELECT COUNT(*) FROM items WHERE held=0 AND state='failed'").fetchone()[0]
        nofile = db.execute("SELECT COUNT(*) FROM items WHERE state='nofile'").fetchone()[0]
        counts = source_counts(db, rule, stage)
    return {"failed": failed, "nofile": nofile, "counts": counts, "written": time.time(), "rule": rule, "stage": stage,
            "database": str(path.resolve())}


def quick_db(path: Path, rule: str, stage: int) -> tuple[dict | None, str | None]:
    """Bound even OS disk waits (SQLite's busy_timeout only bounds lock waits)."""
    import subprocess

    cache = path.parent / "sci-status-counts.json"
    try:
        result = subprocess.run(
            [sys.executable, str(Path(__file__).resolve()), "status-db", "--db", str(path), "--rule", rule, "--stage", str(stage)],
            capture_output=True, text=True, encoding="utf-8", check=True, timeout=QUICK_DB_S,
            creationflags=subprocess.CREATE_NO_WINDOW if sys.platform == "win32" else 0)
        data = json.loads(result.stdout)
    except (subprocess.TimeoutExpired, subprocess.CalledProcessError, OSError, ValueError) as exc:
        reason = f"DB 조회 {QUICK_DB_S:g}초 제한 초과" if isinstance(exc, subprocess.TimeoutExpired) else f"DB 조회 실패 ({type(exc).__name__})"
        try:
            data = json.loads(cache.read_text(encoding="utf-8"))
            if data.get("rule") != rule or data.get("stage") != stage or data.get("database") != str(path.resolve()):
                data = None
        except (OSError, ValueError):
            data = None
        return data, reason
    try:
        temp = cache.with_suffix(".json.tmp")
        temp.write_text(json.dumps(data), encoding="utf-8")
        temp.replace(cache)
    except OSError:
        pass  # A cache write failure must not discard a successful read-only count.
    return data, None


def quick_lines(path: Path, saved: Path, now: float) -> list[str]:
    """The lines `status --quick` adds below the report: the snapshot's age, failures and no-data rows counted in the listing
    (read-only), and from fetch.log the source being fetched and the last progress line (WARNING lines left out)."""
    lines = []
    report = None
    if saved.exists():
        report = json.loads(saved.read_text(encoding='utf-8'))
        lines.append(f"스냅샷: {(now - report['written']) / 60:.1f}분 전")
    from heliodata.sci_archive import PLAN_RULE

    data, error = quick_db(path, (report or {}).get("rule", PLAN_RULE), (report or {}).get("stage", 1))
    if error:
        lines.append(f"목록 DB: {error}; " + ("마지막 성공 집계 사용" if data else "최신 개수 확인 불가"))
    if data:
        lines.append(f"DB 집계: {max(0, time.time() - data['written']) / 60:.1f}분 전" + (" (캐시)" if error else ""))
        for name, count in data["counts"].items():
            lines.append(f"출처별 개수 {name}: 남은 {count['left_files']:,} / 총 {count['files']:,}개")
        lines.append(f"목록 DB: 실패 {data['failed']:,}개, 자료 없음 {data['nofile']:,}개")
    log = path.parent / "fetch.log"
    if log.exists():
        with log.open("rb") as handle:
            handle.seek(max(0, log.stat().st_size - 200_000))
            tail = [line for line in handle.read().decode("utf-8", "replace").splitlines() if line and not line.startswith("WARNING")]
        sources = [line for line in tail if " source " in line]
        progress = [line for line in tail if "/" in line and "{" in line]
        if sources:
            lines.append(f"fetch.log 출처: {sources[-1]}")
        if progress:
            lines.append(f"fetch.log 진행: {progress[-1]}")
        rests = [line for line in tail[-40:] if "the lane rests" in line]
        if rests:
            lines.append(f"fetch.log 쉬는 출처: {rests[-1]}")
    return lines


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("command", choices=["list", "fetch", "status", "status-db", "verify-eui", "search", "coverage", "local-euvi304"])
    parser.add_argument("--rule", default=None, help=argparse.SUPPRESS)
    parser.add_argument("--relist", action="store_true", help="List every scope again, finished months too")
    parser.add_argument("--output", type=Path, default=None, help="JSON report path")
    parser.add_argument("--keys", nargs="+", default=None, help="fetch, coverage: only these products (heliodata.sci_archive.KEYS)")
    parser.add_argument("--rate-mb", type=float, default=20.0, help="Average transfer limit in MB/s, all sources together")
    parser.add_argument("--max-queue", type=float, default=2.0,
                        help="Start no download while the D: disk queue is above this, nor during minutes :00-:10 (0: no gate)")
    parser.add_argument("--workers", nargs="+", default=[], metavar="LANE=N",
                        help="Workers per source lane (heliodata.sci_fetch.LANES: jsoc=6 soar=3 stereo=6 http=3)")
    parser.add_argument("--limit", type=int, default=None, help="Fetch at most this many files")
    parser.add_argument("--until-complete", action="store_true",
                        help="Fetch passes until the stage is complete (every file held or kept by no source); exit 3 when "
                             "three passes in a row fetch nothing (sci_fetch.run_until_complete)")
    parser.add_argument("--stage", type=int, choices=[1, 2], default=None,
                        help="1: the plan without sci_archive.DEFERRED (AIA); 2: only those (fetch default 1; status: the running stage)")
    parser.add_argument("--db", type=Path, default=None, help="Listing database (default: the SCI archive's); another one previews a period")
    parser.add_argument("--start", default=None, help="list: first UTC day; local audits: ISO timestamp with timezone")
    parser.add_argument("--stop", default=None, help="stop time, excluded for list and local-euvi304")
    parser.add_argument("--only", nargs="+", default=None, metavar="FAMILY",
                        help="list: only these scope families (sdo eui-sidc eui phi phi-held euvi daily daily-nrt gong adapt-gong adapt-hmi adapt-hmi-phi adapt-hmi-phi-nrt synoptic)")
    parser.add_argument("--no-aia", action="store_true", help="list: SDO without AIA")
    parser.add_argument("--held", choices=["yes", "no"], default=None, help="search: only held (yes) or missing (no) files")
    parser.add_argument("--state", default=None, help="search: only rows in this state (listed, held, downloaded, failed, nofile)")
    parser.add_argument("--quick", action="store_true",
                        help="status: read the progress snapshot whatever its age (no listing scan while D: is busy), then the "
                             "listing's failure and no-data counts and the source and last progress line from fetch.log")
    parser.add_argument("--verify-provider", action="store_true",
                        help="local-euvi304: check empty hours against official SSC Science summaries")
    args = parser.parse_args()
    path = args.db or database()
    if args.command == "status-db":
        from heliodata.sci_archive import PLAN_RULE

        print(json.dumps(status_db(path, args.rule or PLAN_RULE, args.stage or 1)))
        return
    if args.command == "local-euvi304":
        from heliodata.sci_archive import archive, local_euvi304, verify_euvi304_gaps

        if not args.start or not args.stop:
            parser.error("local-euvi304 requires --start and --stop")
        report = local_euvi304(path, archive(), datetime.fromisoformat(args.start), datetime.fromisoformat(args.stop))
        if args.verify_provider:
            verify_euvi304_gaps(report)
        result = json.dumps(report, indent=2)
        if args.output:
            args.output.write_text(result + "\n", encoding="utf-8")
        print(result)
        return
    stamp = lambda: f"{datetime.now(timezone.utc):%H:%M:%S}"  # noqa: E731
    if args.command == "list":
        from heliodata.sci_archive import START

        day = lambda text: datetime.strptime(text, "%Y-%m-%d").replace(tzinfo=timezone.utc)  # noqa: E731
        start, stop = day(args.start) if args.start else START, day(args.stop) if args.stop else None
        print(json.dumps(refresh(path, start=start, stop=stop, progress=lambda line: print(stamp(), line, flush=True), relist=args.relist,
                                 only=set(args.only) if args.only else None, aia=not args.no_aia)))
        print("held changed", mark_held(path))
        print("hourly choice", json.dumps(mark_hourly(path)))  # the whole listing: rows outside --start/--stop keep their choice
        return
    if args.command == "coverage":
        from heliodata.sci_archive import coverage

        data = coverage(path, keys=tuple(args.keys) if args.keys else None)
        (args.output or path.parent / "sci-coverage.json").write_text(json.dumps(data, indent=1), encoding="utf-8")
        print(json.dumps(data, indent=1))
        return
    if args.command == "verify-eui":
        from heliodata.sci_fetch import DiskGate, verify_eui

        result = verify_eui(path, gate=DiskGate(max_queue=args.max_queue or None), progress=lambda line: print(stamp(), line, flush=True),
                            report=path.parent / "eui-verify.jsonl")
        print(json.dumps(result))
        return
    if args.command == "search":
        # The plan (this listing) joined with what D:/raw holds: every planned file of the products and period, held or not.
        import sqlite3

        from heliodata.sci_archive import archive as archive_root

        clauses, values = ["1=1"], []
        if args.keys:
            clauses.append(f"key IN ({','.join('?' * len(args.keys))})")
            values += args.keys
        for bound, op in ((args.start, ">="), (args.stop, "<")):
            if bound:
                clauses.append(f"observed {op} ?")
                values.append(datetime.fromisoformat(bound).timestamp())
        if args.held is not None:
            clauses.append("held=?")
            values.append(int(args.held == "yes"))
        if args.state:
            clauses.append("state=?")
            values.append(args.state)
        query = f"SELECT key, name, observed, target, held, state FROM items WHERE {' AND '.join(clauses)} ORDER BY observed"
        if args.limit:
            query += f" LIMIT {int(args.limit)}"
        with sqlite3.connect(path.as_uri() + "?mode=ro", uri=True) as db:
            for key, name, observed, target, held, state in db.execute(query, values):
                print(json.dumps({"key": key, "name": name, "observed_utc": datetime.fromtimestamp(observed, timezone.utc)
                                  .isoformat(timespec="seconds"), "path": str(archive_root() / target), "held": bool(held),
                                  "state": state}))
        return
    if args.command == "status":
        from heliodata.sci_archive import PLAN_RULE
        from heliodata.sci_fetch import progress_report

        sys.stdout.reconfigure(encoding="utf-8")
        saved = path.parent / SNAPSHOT
        report = json.loads(saved.read_text(encoding="utf-8")) if saved.exists() else None
        fresh = report and report.get("running") and "lanes" in report and time.time() - report["written"] <= FRESH_S
        if args.quick:
            if report and time.time() - report["written"] > FRESH_S:
                print("주의: 오래된 스냅샷입니다. 아래 속도·최근 1시간·완료 예상은 현재 값이 아닙니다.", flush=True)
            print(status_text(report) if report and "lanes" in report else "진행 스냅샷 없음: DB 개수와 로그만 조회합니다.", flush=True)
            print(chr(10).join(quick_lines(path, saved, time.time())))
            return
        if not fresh or args.stage not in (None, report.get("stage", 1)):
            report = progress_report(path, PLAN_RULE, stage=args.stage or 1)  # no running fetch of that stage: scan the listing
        print(status_text(report))
        return
    if args.command == "fetch":
        from heliodata.sci_fetch import DiskGate, run, run_until_complete

        from heliodata.sci_archive import PLAN_RULE

        span = None
        if args.start or args.stop:  # one period only: [start, stop) by observation time
            span = (datetime.fromisoformat(args.start or "1970-01-01T00:00Z").timestamp(),
                    datetime.fromisoformat(args.stop or "2100-01-01T00:00Z").timestamp())
        options = dict(keys=tuple(args.keys) if args.keys else None, rate_mb=args.rate_mb, span=span,
                       workers={k: int(v) for k, v in (item.split("=") for item in args.workers)}, limit=args.limit,
                       progress=lambda line: print(stamp(), line, flush=True),
                       snapshot=None if args.limit else path.parent / SNAPSHOT, stage=args.stage or 1,
                       gate=DiskGate(max_queue=args.max_queue or None))
        if not args.until_complete:
            print(json.dumps(run(path, PLAN_RULE, **options)))
            return
        result = run_until_complete(path, PLAN_RULE, **options)
        print(json.dumps(result))
        sys.exit(0 if result["complete"] else 3)


if __name__ == "__main__":
    main()
