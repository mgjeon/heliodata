"""NRT collection status table, optionally saved for later delay analysis.

Read-only: the shared NRT queue (counts, newest observation, observation-to-
download delay, backlog) and the quick NRT dashboard model (collector liveness
and state, without touching originals). ``--save`` writes the Markdown table to
``<root>/manifests/operations/status-reports/<YYYYMM>/<YYYYMMDDTHHMMZ>.md`` and
appends the same snapshot as one JSON line to ``.../nrt-status.jsonl``. Both
carry the problems found by ``nrt_health.py``. The short table of the hourly chat
report is appended to ``.../nrt-report-table.csv`` for later statistics;
``--rebuild-table`` regenerates that file from the JSON lines.
``--watch`` refreshes a compact read-only terminal view.
"""
import argparse
import csv
import json
import math
import sqlite3
import statistics
import sys
import time
from contextlib import contextmanager, nullcontext
from datetime import UTC, datetime
from pathlib import Path
from unicodedata import east_asian_width

from heliodata.nrt_queue_metrics import (
    item_summaries,
    read_snapshot,
    recent_delays,
    scope_times,
)
from heliodata.roots import roots

NRT_ROOT = roots().collection("nrt")

WINDOW = 3600  # downloads in the last hour give the current delay
REPORT_COLUMNS = ('utc', 'id', 'item', 'done', 'listed', 'percent', 'source_delay_hours', 'status')
REPORT_NAMES = {'SDO · HMI magnetogram': 'SDO · HMI LOS'}


def queue_metrics(path, now):
    """Per queue key: state counts, newest observation, last download, backlog and recent delay."""
    out = {}
    with read_snapshot(path) as db:
        for product, state, count, newest, last, oldest in item_summaries(db):
            value = out.setdefault(product, {})
            value[state] = count
            if state == 'done':
                value.update(newest_observed=newest, last_download=last)
                recent = recent_delays(db, product, now-WINDOW)
                if recent:
                    value.update(recent_downloads=len(recent), recent_delay_median=statistics.median(recent))
            if state in ('done', 'pending', 'failed') and newest is not None:
                value['source_newest'] = max(value.get('source_newest', newest), newest)
            if state in ('pending', 'failed') and oldest is not None:
                value['oldest_waiting'] = min(value.get('oldest_waiting', oldest), oldest)
        # The source side: the newest observation any listing returned (absent slots excluded)
        # and the last successful listing. The source delay is the report time minus that newest
        # observation (PHOMAP 935ed7c1^:docs/NRT_MONITOR.md), so it keeps growing when listings stop succeeding.
        for product, listed in scope_times(db, checked=True):
            out.setdefault(product, {})['source_checked'] = listed
    for value in out.values():
        value['listed'] = sum(value.get(s, 0) for s in ('done', 'pending', 'failed'))
        if value.get('source_newest') is not None:
            value['source_delay'] = now-value['source_newest']
    return out


def ago(seconds):
    if seconds is None:
        return '-'
    seconds = max(seconds, 0)  # a listing recorded while the snapshot was taken
    hours = seconds/3600
    return f'{seconds/60:.0f}분' if hours < 1 else f'{hours:.1f}시간' if hours < 48 else f'{hours/24:.1f}일'


def jsoc_usage(now):
    from heliodata import jsoc_guard
    try:
        return jsoc_guard.usage(now)
    except OSError as error:  # the table is always saved
        return dict(error=str(error)[:200])


def snapshot(root, now, model=None, metrics=None, jsoc=None):
    from heliodata.nrt_dashboard import QUEUE_KEYS
    from heliodata.nrt_dashboard import snapshot as dashboard
    from heliodata.nrt_queue import queue_path
    model = dashboard(Path(root), 'quick') if model is None else model
    metrics = queue_metrics(queue_path(Path(root)), now) if metrics is None else metrics
    rates = model.get('bandwidth', {}).get('rates') or {}
    rows = []
    for row in model['rows']:
        key = QUEUE_KEYS.get(row['id'])
        if key is None:
            continue
        m = metrics.get(key, {})
        rows.append(dict(id=row['id'], queue=key, label=row['label'], state=row['state'], active=bool(row.get('worker_active')),
                         done=m.get('done', 0), listed=m.get('listed', 0), pending=m.get('pending', 0),
                         failed=m.get('failed', 0), absent=m.get('absent', 0),
                         newest_observed=m.get('newest_observed'), last_download=m.get('last_download'),
                         source_newest=m.get('source_newest'), source_checked=m.get('source_checked'),
                         source_delay=m.get('source_delay'),
                         oldest_waiting=m.get('oldest_waiting'), recent_downloads=m.get('recent_downloads', 0),
                         recent_delay_median=m.get('recent_delay_median')))
    jsoc = jsoc_usage(now) if jsoc is None else jsoc
    return dict(utc=datetime.fromtimestamp(now, UTC).isoformat(timespec='seconds'),
                rate_mbps=rates.get('60'), limit_mbps=model.get('bandwidth', {}).get('limit_mbps'), rows=rows,
                jsoc=jsoc)


def health_problems(root, now, model=None):
    """Problems from nrt_health.py; a failing check is itself a problem and never blocks the table."""
    try:
        from nrt_health import inspect_health
        return (inspect_health(root, now, 'quick') if model is None else
                inspect_health(root, now, 'quick', model=model))[1]
    except Exception as error:  # noqa: BLE001 (recorded or retried; one bad item must not stop the cycle)
        return [f'health check failed: {error!r}']


def row_problems(value):
    """A collector in trouble is a problem even when the queue shows nothing waiting."""
    return [f"{row['label']}: {row['state']}" for row in value['rows'] if row['state'] in ('오류', '수집기 중지', '확인 필요')]


def health_lines(problems):
    if problems is None:
        return []
    if not problems:
        return ['점검: ✅ 문제 없음', '']
    return [f'## ⚠️ 점검 문제 {len(problems)}건', '', *[f'- {problem}' for problem in problems], '']


def jsoc_lines(use):
    if not use:
        return []
    from heliodata.jsoc_guard import DAY_LIMIT, HOUR_LIMIT
    if use.get('error'):
        return [f"JSOC 요청 장부를 읽지 못함: {use['error']}"]
    refused = f" · ⚠️ 거부 {use['refused_day']:,}건" if use['refused_day'] else ''
    # Either limit may be None (no cap, user decision 2026-11-14): the count is still shown.
    limit = lambda value: '제한 없음' if value is None else f'{value:,}'
    lines = [f"JSOC 요청(이 PC) 최근 1시간 {use['hour']:,} / {limit(HOUR_LIMIT)} · 최근 하루 {use['day']:,} / {limit(DAY_LIMIT)}{refused}"]
    if use.get('refused_other_day'):
        from heliodata.jsoc_guard import SAME_URL_HOUR
        lines.append(f"⚠️ 다른 제공처 같은 주소 반복 거부(1시간 {SAME_URL_HOUR}회 초과) 최근 하루 {use['refused_other_day']:,}건")
    return lines


def table(value, now):
    lines = [f"기준 {value['utc'][:16].replace('T', ' ')} UTC · 수집기 대역폭 {(value['rate_mbps'] or 0):.2f} / {value['limit_mbps']} Mbps",
             *jsoc_lines(value.get('jsoc')),
             '',
             *health_lines(value.get('problems')),
             ('| 항목 | 받음 / 목록 | 대기 | 실패 | 출처 지연 (출처 최신 관측) | 출처 확인 | 받은 최신 관측 | 최근 1시간 받음 | '
              '관측→수집 지연 (최근 1시간 중앙값) | 가장 오래된 대기 | 수집기 | 상태 |'),
             '|---|---|---|---|---|---|---|---|---|---|---|---|']
    for r in value['rows']:
        lines.append(f"| {r['label']} | {r['done']:,} / {r['listed']:,} | {r['pending']:,} | {r['failed']:,} | "
                     f"{ago(r.get('source_delay'))} | "
                     f"{ago(now-r['source_checked']) + ' 전' if r.get('source_checked') is not None else '-'} | "
                     f"{ago(now-r['newest_observed']) + ' 전' if r['newest_observed'] is not None else '-'} | {r['recent_downloads']:,} | "
                     f"{ago(r['recent_delay_median'])} | {ago(now-r['oldest_waiting']) + ' 전 관측' if r['oldest_waiting'] is not None else '-'} | "
                     f"{'✅' if r['active'] else '❌ 중지'} | {r['state']} |")
    return '\n'.join(lines)+'\n'


def terminal_table(value, now, interval):
    """Fit the live queue and listing ages into a standard terminal width."""
    widths = (14, 13, 4, 4, 8, 8, 8)

    def line(columns, status):
        parts = []
        for text, width in zip(columns, widths, strict=True):
            padding = width - sum(2 if east_asian_width(c) in 'WF' else 1 for c in text)
            parts.append(text + ' ' * padding)
        return ' '.join([*parts, status])

    at = datetime.fromtimestamp(now).astimezone().strftime('%m/%d %H:%M:%S %z')
    rate = value.get('rate_mbps')
    bandwidth = f'{rate:.2f}' if rate is not None else '-'
    lines = [f"NRT 모니터링  {at}  ·  {bandwidth} / {value['limit_mbps']} Mbps",
             line(('제품', '완료/목록', '대기', '실패', '출처최신', '출처확인', '최신수신'), '상태')]
    for row in value['rows']:
        checked, received = row['source_checked'], row['newest_observed']
        cells = (row['queue'], f"{row['done']:,}/{row['listed']:,}", f"{row['pending']:,}", f"{row['failed']:,}",
                 ago(row['source_delay']), ago(now-checked if checked is not None else None),
                 ago(now-received if received is not None else None))
        lines.append(line(cells, row['state']))
    count = len(value['problems'])
    lines.append(f'점검 문제 {count}건  ·  {interval:g}초마다 갱신  ·  Ctrl+C 종료')
    return '\n'.join(lines)


def report_rows(value):
    """The hourly chat report's table: the delay runs from the newest received observation to the table time."""
    now = datetime.fromisoformat(value['utc']).timestamp()
    for r in value['rows']:
        done, listed, newest = r['done'], r['listed'], r.get('newest_observed')
        status = (r['state'] if r['state'] in ('오류', '수집기 중지', '확인 필요') else
                  '제공 없음' if not listed else '수집완료' if done == listed else '수집중')
        yield dict(utc=value['utc'], id=r['id'], item=REPORT_NAMES.get(r['label'], r['label']), done=done, listed=listed,
                   percent=math.floor(done/listed*1000)/10 if listed else '',
                   source_delay_hours=round((now-newest)/3600, 3) if newest is not None else '', status=status)


def report_table_path(root):
    return Path(root)/'manifests/operations/status-reports/nrt-report-table.csv'


def write_report_rows(path, values, mode):
    # utf-8-sig keeps the Korean status readable when the file is opened in Excel.
    new = mode == 'w' or not path.exists() or path.stat().st_size == 0
    with path.open(mode, encoding='utf-8-sig' if new else 'utf-8', newline='') as output:
        writer = csv.DictWriter(output, REPORT_COLUMNS)
        if new:
            writer.writeheader()
        for value in values:
            writer.writerows(report_rows(value))


def rebuild_report_table(root):
    """Regenerate the short table from every saved JSON line, in time order."""
    source = Path(root)/'manifests/operations/status-reports/nrt-status.jsonl'
    values = [json.loads(line) for line in source.read_text(encoding='utf-8').splitlines() if line.strip()]
    target = report_table_path(root)
    temporary = target.with_suffix('.part')
    write_report_rows(temporary, sorted(values, key=lambda v: v['utc']), 'w')
    temporary.replace(target)
    return target, len(values)


def save(root, value, text):
    folder = Path(root)/'manifests/operations/status-reports'
    stamp = value['utc'][:16].replace('-', '').replace(':', '')
    target = folder/stamp[:6]/f'{stamp}Z.md'
    target.parent.mkdir(parents=True, exist_ok=True)
    temporary = target.with_suffix('.part')
    temporary.write_text(text, encoding='utf-8')
    temporary.replace(target)
    with (folder/'nrt-status.jsonl').open('a', encoding='utf-8') as log:
        log.write(json.dumps(value, ensure_ascii=False)+'\n')
    try:
        write_report_rows(report_table_path(root), [value], 'a')
    except PermissionError as error:
        # A spreadsheet holding the file open must not lose the saved table; --rebuild-table restores the row.
        print(f'report table not updated: {error}')
    return target


@contextmanager
def timed(step):
    # Timestamped like the job's own lines: a stage killed at its timeout is the last one that only started.
    def line(text):
        print(f'{datetime.now(UTC).isoformat()} status/{step}: {text}', file=sys.stderr, flush=True)
    start = time.monotonic()
    line('starting')
    try:
        yield
    finally:
        line(f'elapsed={time.monotonic()-start:.3f}s')


def collect_snapshot(root, now, trace=nullcontext, *, include_jsoc=True):
    from heliodata.nrt_dashboard import bandwidth, build_quick
    from heliodata.nrt_queue import queue_path
    with trace('queue'):
        metrics = queue_metrics(queue_path(root), now)
    with trace('bandwidth'):
        bw = bandwidth(root, now)
    with trace('model'):
        model = build_quick(root, now, bw=bw, done={key: (m.get('done', 0), m.get('newest_observed'))
                                                  for key, m in metrics.items()})
    with trace('jsoc'):
        jsoc = jsoc_usage(now) if include_jsoc else {}
    with trace('snapshot'):
        value = snapshot(root, now, model=model, metrics=metrics, jsoc=jsoc)
    with trace('health'):
        value['problems'] = health_problems(root, now, model=model)+row_problems(value)
    return value


def watch_terminal(root, interval):
    frame = 'NRT 상태를 읽는 중입니다.'
    interactive = sys.stdout.isatty()
    try:
        while True:
            now = time.time()
            try:
                frame = terminal_table(collect_snapshot(root, now, include_jsoc=False), now, interval)
                screen = frame
            except (OSError, sqlite3.Error) as exc:
                screen = f'{frame}\n갱신 실패 · 다시 시도합니다 ({type(exc).__name__})'
            print('\x1b[H\x1b[2J' + screen if interactive else screen, end='' if interactive else '\n', flush=True)
            time.sleep(interval)
    except KeyboardInterrupt:
        print('\nNRT 모니터링 종료')


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--root', type=Path, default=NRT_ROOT)
    mode = parser.add_mutually_exclusive_group()
    mode.add_argument('--save', action='store_true', help='also store the table and append the JSON snapshot')
    mode.add_argument('--rebuild-table', action='store_true', help='regenerate the report table CSV from the JSON lines')
    mode.add_argument('--watch', action='store_true', help='refresh the read-only terminal view')
    parser.add_argument('--interval', type=float, default=30, help='seconds between terminal refreshes')
    args = parser.parse_args()
    sys.stdout.reconfigure(encoding='utf-8')
    if args.rebuild_table:
        target, count = rebuild_report_table(args.root)
        print(f'rebuilt {target} from {count} snapshots')
        return
    if args.watch:
        if not math.isfinite(args.interval) or args.interval <= 0:
            parser.error('--interval must be a finite positive number')
        watch_terminal(args.root, args.interval)
        return
    now = time.time()
    value = collect_snapshot(args.root, now, trace=timed)
    with timed('render'):
        text = table(value, now)
        print(text, flush=True)
    if args.save:
        with timed('save'):
            print(f'saved {save(args.root, value, text)}', flush=True)


if __name__ == '__main__':
    main()
