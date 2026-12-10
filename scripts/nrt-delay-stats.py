"""NRT chat-report tables from the saved hourly status snapshots (heliodata.nrt_delay_stats); read-only.

    uv run --locked --no-sync python scripts/nrt-delay-stats.py [--since 2026-11-01T00:00 | --days 7]
    uv run --locked --no-sync python scripts/nrt-delay-stats.py --groups [source|download|freshness] --days 7
    uv run --locked --no-sync python scripts/nrt-delay-stats.py --report 2026-11-13T19:00 --days 7

Without options: every delay per product. --groups: the mean and median of one delay (default the source delay) in
the report groups of heliodata.nrt_delay_stats.GROUPS. --report <UTC hour>: the hourly chat report, the grouped
collection state of the snapshot taken at that hour with the mean and median source delay over --days (default 7)
beside the newest observation held.
"""
import argparse
import sys
from datetime import UTC, datetime, timedelta

from heliodata.roots import roots

NRT_ROOT = roots().collection("nrt")
from heliodata.nrt_delay_stats import (
    KINDS,
    at,
    grouped,
    load,
    markdown,
    problems,
    status_table,
    summarize,
)


def utc(text):
    return datetime.fromisoformat(text + ('' if '+' in text or text.endswith('Z') else '+00:00'))


def main():
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument('--root', default=NRT_ROOT)
    parser.add_argument('--since', help='only snapshots at or after this UTC time (ISO)')
    parser.add_argument('--days', type=float, help='only the snapshots of the last DAYS days (before --report time)')
    parser.add_argument('--groups', nargs='?', const='source', choices=KINDS, help='grouped table of one delay')
    parser.add_argument('--report', metavar='UTC', help='hourly chat report for the snapshot of this hour')
    args = parser.parse_args()
    sys.stdout.reconfigure(encoding='utf-8')
    snaps = load(f'{args.root}/manifests/operations/status-reports/nrt-status.jsonl')
    end = utc(args.report) + timedelta(minutes=59) if args.report else datetime.now(UTC)
    days = args.days or 7
    since = utc(args.since) if args.since else end - timedelta(days=days) if (args.days or args.report) else None
    if args.report:
        snap = at(snaps, end)
        if snap is None:
            sys.exit(f'no snapshot at or before {end:%Y-%m-%dT%H:%MZ}')
        if datetime.fromisoformat(snap['utc']).replace(minute=0, second=0, microsecond=0) != utc(args.report).replace(minute=0, second=0, microsecond=0):
            sys.exit(f"requested hour {args.report}: snapshot unavailable; latest saved snapshot {snap['utc']}")
        window = [s for s in snaps if since <= datetime.fromisoformat(s['utc']) <= end]
        print(f"기준 {snap['utc']}")
        print(problems(snap))
        print()
        print(f'출처 지연: 최근 {days:g}일 보고 {len(window)}개')
        print()
        print(status_table(snap, summary=summarize(window), days=days))
        return
    if since:
        snaps = [s for s in snaps if datetime.fromisoformat(s['utc']) >= since]
    print(f'{len(snaps)} snapshots, {snaps[0]["utc"]} .. {snaps[-1]["utc"]}' if snaps else 'no snapshots')
    print(grouped(summarize(snaps), args.groups) if args.groups else markdown(summarize(snaps)))


if __name__ == '__main__':
    main()
