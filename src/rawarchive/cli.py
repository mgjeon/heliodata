"""rawarchive command line."""
from __future__ import annotations

import argparse
import json
import os
from datetime import datetime, timezone
from pathlib import Path

from .inventory import survey, write

def archive_root() -> Path:
    return Path(os.environ.get("RAWARCHIVE_ROOT", "D:/raw")).expanduser()


def _source_path(parser, path, variable, flag):
    if path is not None:
        return path
    if value := os.environ.get(variable):
        return Path(value).expanduser()
    parser.error(f"provide {flag} or set {variable}")


def main() -> None:
    parser = argparse.ArgumentParser(prog="rawarchive")
    commands = parser.add_subparsers(dest="command", required=True)
    inventory = commands.add_parser("inventory", help="Count files and byte-identical copies under the given roots")
    inventory.add_argument("roots", nargs="+", type=Path)
    inventory.add_argument("--depth", type=int, default=3, help="Folder depth below each root for the per-folder table")
    inventory.add_argument("--skip", nargs="*", default=[".venv", "__pycache__", ".git"], help="Folder names not entered")
    inventory.add_argument("--full", action="store_true", help="Confirm every group with a full SHA-256 (reads every duplicate byte)")
    inventory.add_argument("--output", type=Path, default=None)
    phi_plan = commands.add_parser("plan-phi", help="Plan one canonical copy of every held PHI-FDT L2 file; moves nothing")
    phi_plan.add_argument("--catalog", type=Path, help="defaults to manifests/catalog.sqlite3 under the source root")
    phi_plan.add_argument("--science-root", type=Path, help="PHOMAP SCI source root (or PHOMAP_SCI_ROOT)")
    phi_plan.add_argument("--solres", type=Path, help="SOLRES PHI source root (or SOLRES_PHI_ROOT)")
    phi_plan.add_argument("--ll02-only", action="store_true", help="Plan only the SOLRES LL02 folders (LL02-MPS, LL02-SOAR)")
    phi_plan.add_argument("--archived-soar", action="store_true",
                          help="Plan only the archive's soar-V* copies, each onto an MPS release copy with the same bytes")
    phi_plan.add_argument("--output", type=Path, default=None)
    run = commands.add_parser("apply", help="Carry out a plan's steps of the chosen actions, rate-limited, outside the quiet minutes")
    run.add_argument("plan", type=Path)
    run.add_argument("--actions", nargs="+", choices=["rename", "copy"], required=True)
    run.add_argument("--rate-mb", type=float, default=15.0, help="Copy rate limit in MB/s (0 for none)")
    run.add_argument("--quiet", type=int, nargs=2, default=[0, 10], metavar=("FROM", "TO"), help="Minutes of each hour when no step starts")
    run.add_argument("--delete-redundant", action="store_true", help="Delete the other copies once the target holds the verified bytes")
    run.add_argument("--limit", type=int, default=None, help="Stop after this many steps")
    run.add_argument("--trust-renames", action="store_true", help="Do not re-hash a source renamed on its own volume (no byte moves)")
    run.add_argument("--batch", type=int, default=1, help="Append receipts together every this many steps (and at least every minute)")
    run.add_argument("--max-queue", type=float, default=None, help="Wait while the disk's queue length is above this (Windows)")
    run.add_argument("--disk", default="D:", help="Disk whose queue --max-queue watches")
    run.add_argument("--variants", action="store_true", help="Send a source whose target holds other bytes to variants/<sha12>/ beside it")
    sci = commands.add_parser("plan-sci", help="Plan the PHOMAP SCI catalog's SDO, EUVI and EUI originals into the archive; moves nothing")
    sci.add_argument("--catalog", type=Path, help="defaults to manifests/catalog.sqlite3 under the source root")
    sci.add_argument("--science-root", type=Path, help="PHOMAP SCI source root (or PHOMAP_SCI_ROOT)")
    sci.add_argument("--sources", nargs="+", default=["HMI", "AIA", "EUVI", "EUI"])
    sci.add_argument("--output", type=Path, default=None)
    nrt = commands.add_parser("plan-nrt", help="Plan the PHOMAP NRT catalog's originals into nrt/ of the archive; moves nothing")
    nrt.add_argument("--catalog", type=Path, help="defaults to manifests/catalog.sqlite3 under the source root")
    nrt.add_argument("--nrt-root", type=Path, help="PHOMAP NRT source root (or PHOMAP_NRT_ROOT)")
    nrt.add_argument("--sources", nargs="+", default=["AIA", "EUI", "EUVI", "PHI", "HMI"])
    nrt.add_argument("--output", type=Path, default=None)
    fix = commands.add_parser("plan-relayout", help="Plan renames of archived EUI originals that an earlier layout rule misfiled")
    fix.add_argument("--output", type=Path, default=None)
    commands.add_parser("merge-spool", help="Merge pending move receipts into the archive ledger")
    cut = commands.add_parser("truncated", help="List FITS files shorter than their own headers declare (reads headers only)")
    cut.add_argument("roots", nargs="+", type=Path)
    cut.add_argument("--sizes", type=int, nargs="*", default=None, help="Check only files of these byte lengths (from a reader's warning)")
    cut.add_argument("--output", type=Path, default=None)
    args = parser.parse_args()
    archive = archive_root()
    uses_sci = args.command == "plan-sci" or (
        args.command == "plan-phi" and not (args.ll02_only or args.archived_soar)
    )
    if uses_sci:
        args.science_root = _source_path(parser, args.science_root, "PHOMAP_SCI_ROOT", "--science-root")
        args.catalog = args.catalog or args.science_root / "manifests/catalog.sqlite3"
    if args.command == "plan-nrt":
        args.nrt_root = _source_path(parser, args.nrt_root, "PHOMAP_NRT_ROOT", "--nrt-root")
        args.catalog = args.catalog or args.nrt_root / "manifests/catalog.sqlite3"
    if args.command == "plan-phi" and (args.ll02_only or not args.archived_soar):
        args.solres = _source_path(parser, args.solres, "SOLRES_PHI_ROOT", "--solres")
    if args.command == "merge-spool":
        from .ledger import merge_spool

        print(json.dumps({"merged": merge_spool(archive / "manifests" / "moves.jsonl")}))
        return
    if args.command == "plan-relayout":
        from .relayout import plan_relayout

        result = plan_relayout(archive, archive / "manifests" / "moves.jsonl")
        stamp = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")
        output = args.output or archive / "manifests" / "plans" / f"relayout-{stamp}.json"
        write(result, output)
        print(output)
        print(json.dumps({"files": result["files"]}))
        return
    if args.command == "truncated":
        from .identify import cut_off

        found = cut_off(args.roots, set(args.sizes) if args.sizes else None)
        for row in found:
            print(f"{row['size']:>12} {row['declared']:>12} {row['path']}")
        if args.output:
            write({"roots": [str(root) for root in args.roots], "truncated": found}, args.output)
        print(json.dumps({"truncated": len(found)}))
        return
    if args.command == "plan-nrt":
        from .plan import from_phomap_nrt_catalog, plan

        entries, unplaced = from_phomap_nrt_catalog(args.catalog, args.nrt_root, set(args.sources))
        result = plan(entries, archive)
        result["unplaced"] = unplaced
        stamp = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")
        output = args.output or archive / "manifests" / "plans" / f"nrt-{stamp}.json"
        write(result, output)
        print(output)
        print(json.dumps({"held": len(entries), "files": result["files"], "count": result["count"], "conflicts": len(result["conflicts"]),
                          "unplaced": len(unplaced)}))
        return
    if args.command == "plan-sci":
        from .plan import from_phomap_catalog, plan

        entries, unplaced = from_phomap_catalog(args.catalog, args.science_root, set(args.sources))
        result = plan(entries, archive)
        result["unplaced"] = unplaced
        stamp = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")
        output = args.output or archive / "manifests" / "plans" / f"sci-{'-'.join(sorted(args.sources)).lower()}-{stamp}.json"
        write(result, output)
        print(output)
        print(json.dumps({"held": len(entries), "files": result["files"], "count": result["count"], "conflicts": len(result["conflicts"]),
                          "unplaced": len(unplaced)}))
        return
    if args.command == "apply":
        from .apply import apply, disk_queue

        plan = json.loads(args.plan.read_text(encoding="utf-8"))
        tally = apply(plan, archive / "manifests" / "moves.jsonl", set(args.actions), args.rate_mb * 1e6 or None, args.delete_redundant,
                      tuple(args.quiet), limit=args.limit, trust_renames=args.trust_renames, batch=args.batch,
                      busy=None if args.max_queue is None else (lambda: (disk_queue(args.disk) or 0) > args.max_queue), variants=args.variants)
        print(json.dumps(tally))
        return
    if args.command == "plan-phi":
        return plan_phi(args, archive)
    report = survey(args.roots, args.depth, tuple(args.skip), args.full)
    stamp = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")
    output = args.output or archive / "manifests" / "inventory" / f"{stamp}.json"
    write(report, output)
    print(output)
    print(json.dumps({key: report[key] for key in ("files", "bytes", "hard_link_paths", "duplicate_groups", "redundant_bytes")}))
    for folder, row in report["folders"].items():
        if row["bytes"] > 1 << 30 or row["duplicate_bytes"]:
            print(f"{row['bytes'] / 2**30:9.1f} GiB {row['files']:9,d} files  dup {row['duplicate_bytes'] / 2**30:8.1f} GiB  {folder}")


def plan_phi(args, archive: Path) -> None:
    from .plan import as_rows, from_catalog, hashed, plan, unnamed

    if args.ll02_only:
        entries = hashed(args.solres / "LL02-MPS", None, "SOLRES LL02 MPS") + hashed(args.solres / "LL02-SOAR", None, "SOLRES LL02 SOAR")
    elif args.archived_soar:
        # Archived copies of unknown release (soar-V*): one whose bytes an MPS release folder already holds is planned onto that
        # copy, so `apply --delete-redundant` deletes it with a receipt.
        entries = []
        for folder in sorted((archive / "sci/so/phi/L2").glob("*/soar-V*")):
            entries += hashed(folder, None, "archive copy of unknown release")
    else:
        entries = from_catalog(args.catalog, args.science_root, "PHOMAP SCI catalog")
        known = {entry.path for entry in entries}
        entries += hashed(args.science_root / "so/phi/raw", None, "PHOMAP SCI (not catalogued)", known)
        for number in range(1, 10):
            entries += hashed(args.solres / f"L2-release{number}", f"R{number}", f"SOLRES L2 release {number}")
    result = plan(entries, archive)
    result["held"] = as_rows(entries)
    result["unnamed"] = unnamed
    stamp = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")
    output = args.output or archive / "manifests" / "plans" / f"phi-{'ll02' if args.ll02_only else 'l2'}-{stamp}.json"
    write(result, output)
    print(output)
    print(json.dumps({"held": len(entries), "files": result["files"], "count": result["count"], "conflicts": len(result["conflicts"]), "unnamed": len(unnamed)}))


if __name__ == "__main__":
    main()
