"""Hourly NRT chat-report tables from the saved status snapshots (``nrt-status.jsonl``).

Every delay is taken at one reference time, the snapshot (report) time T, in seconds:
- ``freshness`` (받은 최신 관측): T minus the newest observation we hold (``newest_observed``);
- ``source`` (출처 지연): T minus the newest observation the source holds (``source_newest``, from the last successful
  listing; when that listing is old the value is an upper bound and keeps growing);
- ``collection`` (수집 지연): the source's newest observation minus ours, 0 once caught up;
so freshness = source + collection. ``download`` is the observation-to-download delay, the median over the downloads of
the hour before the snapshot (``recent_delay_median``; only snapshots with a download that hour count).
``summarize`` gives, per product and delay, the number of snapshots, mean and median. ``status_table`` is one
snapshot's collection state, with the mean and median source delay beside it, and ``grouped`` one delay, both laid out
in the report groups (``GROUPS``).
"""
from __future__ import annotations

from datetime import datetime
import json
from pathlib import Path
import statistics

KINDS = ('download', 'freshness', 'source', 'collection')
STALE = 3600  # a source listing older than this at T is shown beside the source delay
# The report groups and their order, as the user asked (2026-11-14).
GROUPS = {
    'Full disk': ('hmi', 'aia171', 'aia193', 'aia304', 'sta195', 'sta304', 'so-phi', 'so-eui174', 'so-eui304'),
    'ADAPT': ('adapt-gong', 'adapt-hmi', 'adapt-hmi-phi'),
    'Updated synoptic': ('gong-zqs', 'hmi-daily', 'hmi-polfil'),
    'Synoptic': ('gong-nqs', 'hmi-synoptic', 'hmi-synoptic-nrt', 'hmi-synoptic-polfil'),
}
# Names snapshots saved before a rename still carry.
RENAMED = {'SDO · HMI magnetogram': 'SDO · HMI LOS'}


def label(row: dict) -> str:
    name = row.get('label', row['id'])
    return RENAMED.get(name, name)


def values(row: dict, utc: float) -> dict[str, float | None]:
    newest, source = row.get('newest_observed'), row.get('source_newest')
    download = row.get('recent_delay_median') if row.get('recent_downloads') else None
    return {'download': download,
            'freshness': None if newest is None else max(utc-newest, 0.0),
            'source': None if source is None else max(utc-source, 0.0),
            'collection': None if source is None or newest is None else max(source-newest, 0.0)}


def summarize(snapshots) -> dict:
    """{id: {'label', 'snapshots', kind: {'n', 'mean', 'median'}}} in the order products first appear."""
    seen: dict[str, dict] = {}
    for snap in snapshots:
        utc = datetime.fromisoformat(snap['utc']).timestamp()
        for row in snap['rows']:
            entry = seen.setdefault(row['id'], {'label': label(row), 'snapshots': 0, **{k: [] for k in KINDS}})
            entry['label'] = label(row)
            entry['snapshots'] += 1
            for kind, value in values(row, utc).items():
                if value is not None:
                    entry[kind].append(float(value))
    out = {}
    for key, entry in seen.items():
        out[key] = {'label': entry['label'], 'snapshots': entry['snapshots']}
        for kind in KINDS:
            data = entry[kind]
            out[key][kind] = {'n': len(data), 'mean': statistics.fmean(data) if data else None,
                              'median': statistics.median(data) if data else None}
    return out


def load(path: Path) -> list[dict]:
    return [json.loads(line) for line in Path(path).read_text(encoding='utf-8').splitlines() if line.strip()]


def at(snapshots: list[dict], when: datetime) -> dict | None:
    """The last snapshot taken at or before ``when``."""
    before = [s for s in snapshots if datetime.fromisoformat(s['utc']) <= when]
    return before[-1] if before else None


def hours(seconds: float | None) -> str:
    if seconds is None:
        return '-'
    h = seconds/3600
    return f'{seconds/60:.0f}분' if h < 1 else f'{h:.1f}시간' if h < 48 else f'{h/24:.1f}일'


def markdown(summary: dict) -> str:
    head = ('| 자료 | 보고 수 | 관측→수집 평균 | 관측→수집 중앙값 | 최신 관측 나이 평균 | 최신 관측 나이 중앙값 '
            '| 출처 지연 평균 | 출처 지연 중앙값 |')
    lines = [head, '|' + '---|'*8]
    for entry in summary.values():
        d, f, s = entry['download'], entry['freshness'], entry['source']
        if not (d['n'] or f['n'] or s['n']):
            continue  # a product the collectors no longer list (STEREO-A EUVI 171)
        lines.append(f"| {entry['label']} | {entry['snapshots']} (수집 {d['n']}) | {hours(d['mean'])} | {hours(d['median'])} "
                     f"| {hours(f['mean'])} | {hours(f['median'])} | {hours(s['mean'])} | {hours(s['median'])} |")
    return '\n'.join(lines)


def _grouped_rows(items: dict, groups: dict):
    for name, ids in groups.items():
        first = True
        for key in ids:
            if key in items:
                yield (name if first else ''), items[key]
                first = False


def grouped(summary: dict, kind: str = 'source', groups: dict = GROUPS) -> str:
    """Mean and median of one delay (default: the source delay) for the products of ``groups``, in their order."""
    lines = ['| 묶음 | 자료 | 평균 | 중앙값 |', '|---|---|---|---|']
    for name, entry in _grouped_rows(summary, groups):
        lines.append(f"| {name} | {entry['label']} | {hours(entry[kind]['mean'])} | {hours(entry[kind]['median'])} |")
    return '\n'.join(lines)


def status_table(snapshot: dict, groups: dict = GROUPS, summary: dict | None = None, days: float = 7) -> str:
    """One snapshot's collection state in the report groups: received / listed, then at the snapshot time the newest
    observation held, the source delay (with the age of the last listing when it is over ``STALE``) and the collection
    delay, then (with ``summary``) the mean and median source delay over the summarised window, waiting · failed, state."""
    utc = datetime.fromisoformat(snapshot['utc']).timestamp()
    rows = {row['id']: row for row in snapshot['rows']}
    delay = f' | 출처 지연 평균 ({days:g}일) | 출처 지연 중앙값 ({days:g}일)' if summary is not None else ''
    lines = [f'| 묶음 | 자료 | 받음 / 목록 | 받은 최신 관측 | 출처 지연 | 수집 지연{delay} | 대기·실패·내려감 | 상태 |',
             '|---|---|---|---|---|---|' + ('---|---|' if summary is not None else '') + '---|---|']
    for name, row in _grouped_rows(rows, groups):
        now = values(row, utc)
        age = '-' if now['freshness'] is None else hours(now['freshness']) + ' 전'
        source = hours(now['source'])
        checked = row.get('source_checked')
        if now['source'] is not None and checked is not None and utc-checked > STALE:
            source += f' (확인 {hours(utc-checked)} 전)'
        age += f" | {source} | {hours(now['collection'])}"
        cells = ''
        if summary is not None:
            source = summary.get(row['id'], {}).get('source', {})
            cells = f" | {hours(source.get('mean'))} | {hours(source.get('median'))}"
        lines.append(f"| {name} | {label(row)} | {row.get('done', 0):,} / {row.get('listed', 0):,} | {age}{cells} "
                     f"| {row.get('pending', 0)}·{row.get('failed', 0)}·{row.get('withdrawn', 0)} | {row.get('state', '-')} |")
    return '\n'.join(lines)


def problems(snapshot: dict) -> str:
    found = snapshot.get('problems') or []
    return '점검: 문제 없음' if not found else f'점검 문제 {len(found)}건: ' + '; '.join(map(str, found))
