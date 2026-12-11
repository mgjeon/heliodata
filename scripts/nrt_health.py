"""Print a compact NRT collection health summary for periodic monitoring.

Read-only: scheduled-task states, the NRT dashboard model and supervisor logs.
Exit code 1 means at least one collector needs attention.
"""
import argparse
import json
import sqlite3
import subprocess
import sys
import time
from datetime import datetime
from pathlib import Path

from heliodata.nrt_dashboard import QUEUE_KEYS, snapshot
from heliodata.nrt_queue import queue_path
from heliodata.nrt_queue_metrics import read_snapshot, scope_times
from heliodata.roots import roots

NRT_ROOT = roots().collection("nrt")

TASKS = ('HELIODATA NRT 1 PHI-FDT', 'HELIODATA NRT 2 EUI-FSI', 'HELIODATA NRT 3 STEREO-A EUVI',
         'HELIODATA NRT 4 SDO HMI', 'HELIODATA NRT 5 SDO AIA', 'HELIODATA NRT 6 HMI maps',
         'HELIODATA NRT 7 GONG maps', 'HELIODATA NRT 8 ADAPT maps')
# A dataset whose newest stored observation is older than this needs a look.
STALE_HOURS = {'phi': 48, 'eui': 24, 'sta': 24, 'hmi': 6, 'aia': 6, 'hmimap': 30, 'gong': 12, 'adapt': 12}
# ADAPT HMI maps arrive in bursts; gaps of 27 h were observed with no fault on either side.
STALE_HOURS_BY_ID = {'adapt-hmi': 30, 'adapt-hmi-phi': 30}
# Rotation maps (HMI synoptic, GONG mrnqs) appear weeks after a rotation ends.
SPARSE = {'hmi-synoptic', 'hmi-synoptic-nrt', 'hmi-synoptic-polfil', 'gong-nqs'}
# Rows the source never provides (the STEREO-A beacon has no EUVI 171, so that row no longer exists).
NOT_PROVIDED = set()
# English names of the dashboard states (from PHOMAP solar_image_viewer, whose viewer stays in PHOMAP).
NRT_STATES = {'수집기 중지': 'Collector stopped', '오류': 'Error', '확인 필요': 'Check needed', '일부 미제공': 'Partly unavailable',
              '오류 기록 있음': 'Errors recorded', '대역폭 대기': 'Waiting for bandwidth', '목록 조회 중': 'Listing',
              '수집 중': 'Downloading', '감시 중': 'Watching', '다음 회차 대기': 'Waiting for next cycle',
              '이전 원본 미확인': 'Old revision unverified', 'MPS 연결 실패': 'MPS connection failed',
              '전송 재시도': 'Retrying transfer', '공식 목록 없음': 'Not in official list'}


def nrt_state(label):
    if label and label.startswith('수집 대기 '):
        return label.split()[-1]+' pending'
    return NRT_STATES.get(label, label)


def nrt_overview(model):
    """Compact the read-only NRT dashboard model to the rows the health check reads."""
    rows = [dict(id=r['id'], label=r['label'], priority=r['priority'], count=r.get('count'), last=r.get('last'),
                 state=nrt_state(r.get('state')), active=bool(r.get('worker_active')))
            for r in model['rows']]
    rates = model.get('bandwidth', {}).get('rates')
    return dict(rate_mbps=rates and rates.get('60'), limit_mbps=model.get('bandwidth', {}).get('limit_mbps'), rows=rows)


def stale_limit(row):
    return STALE_HOURS_BY_ID.get(row['id'], STALE_HOURS[row['priority']])


def task_states():
    """States of the HELIODATA collector tasks (Missing when one is not registered)."""
    script = ("Get-ScheduledTask -TaskName " + ",".join(f"'{t}'" for t in TASKS) +
              " -ErrorAction SilentlyContinue | ForEach-Object { $_.TaskName + '|' + $_.State }")
    output = subprocess.run(['powershell', '-NoProfile', '-Command', script], capture_output=True, text=True, timeout=60).stdout
    states = dict(line.split('|', 1) for line in output.splitlines() if '|' in line)
    return {task: states.get(task, 'Missing') for task in TASKS}


def successful_listings(root):
    try:
        with read_snapshot(queue_path(root), timeout=5) as db:
            return dict(scope_times(db, checked=True))
    except (OSError, sqlite3.Error):
        return {}


def inspect_health(root, now, mode='nrt', model=None):
    """Return the printable per-dataset lines and the list of problems."""
    lines = []
    problems = []
    tasks = task_states()
    problems += [f'task {name}: {state}' for name, state in tasks.items() if state != 'Running']
    model = nrt_overview(snapshot(root, mode) if model is None else model)
    lines.append(f"NRT health {time.strftime('%Y-%m-%d %H:%M', time.gmtime(now))} UT · "
                 f"{(model['rate_mbps'] or 0):.2f}/{model['limit_mbps']} Mbps")
    for row in model['rows']:
        age = (now - row['last']) / 3600 if row['last'] else None
        # A channel the official catalog never lists cannot become stale.
        stale = (row['id'] not in NOT_PROVIDED and row['id'] not in SPARSE
                 and (age is None or age > stale_limit(row)))
        if not row['active']:
            problems.append(f"{row['label']}: no live collector")
        if stale:
            problems.append(f"{row['label']}: newest observation " + ('missing' if age is None else f'{age:.1f} h old'))
        lines.append(f"{row['label']:<28} {row['count'] or 0:>6}  last {'-' if age is None else f'{age:5.1f} h'}  "
                     f"{'live' if row['active'] else 'DOWN'}  {row['state']}")
    checked = None
    for task, service in zip(TASKS, ('phi', 'eui', 'euvi', 'hmi', 'aia', 'hmimap', 'gong', 'adapt'), strict=True):
        log = root / 'manifests/operations/services/solar-raw' / service / 'supervisor.log'
        try:
            failures = [(datetime.fromisoformat(line.split()[0]).timestamp(), line)
                        for line in log.read_text(encoding='utf-8', errors='replace').splitlines()[-50:]
                        if 'exit_code' in line or 'supervisor_error' in line]
        except OSError:
            failures = []
        recent = [(when, line) for when, line in failures if 0 <= now - when < 6 * 3600]
        if len(recent) >= 3:
            last_exit, last_line = recent[-1]
            message = f'{service}: {len(recent)} recent worker exits ({last_line[-80:]})'
            priority = 'sta' if service == 'euvi' else service
            if checked is None:
                checked = successful_listings(root)
            recovered = tasks[task] == 'Running' and any(
                row['priority'] == priority and row['active']
                and max(row['last'] or 0, checked.get(QUEUE_KEYS.get(row['id'])) or 0) > last_exit
                for row in model['rows']
            )
            if recovered:
                lines.append(f'{message}; collection resumed after last exit')
            else:
                problems.append(message)
    return lines, problems


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--root', type=Path, default=NRT_ROOT)
    args = parser.parse_args()
    sys.stdout.reconfigure(encoding='utf-8')
    lines, problems = inspect_health(args.root, time.time())
    print('\n'.join(lines))
    print(json.dumps({'problems': problems}, ensure_ascii=False))
    raise SystemExit(1 if problems else 0)


if __name__ == '__main__':
    main()
