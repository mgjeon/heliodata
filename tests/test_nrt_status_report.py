import importlib.util
import json
import sqlite3
import sys
from datetime import UTC, datetime
from pathlib import Path
from types import SimpleNamespace

SPEC = importlib.util.spec_from_file_location('nrt_status_report', Path(__file__).parents[1]/'scripts/nrt_status_report.py')
report = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(report)


def queue(path, rows, scopes=()):
    db = sqlite3.connect(path)
    db.execute('CREATE TABLE items (product TEXT, item TEXT, observed REAL, payload TEXT, state TEXT, attempts INTEGER, '
               'error TEXT, next_try REAL, updated REAL)')
    db.execute('CREATE TABLE scopes (product TEXT, scope TEXT, listed REAL, settled INTEGER, count INTEGER, error TEXT)')
    db.executemany('INSERT INTO items VALUES (?,?,?,?,?,0,NULL,0,?)', rows)
    db.executemany('INSERT INTO scopes VALUES (?,?,?,0,0,?)', scopes)
    db.commit()
    db.close()


def test_queue_metrics_give_backlog_and_recent_delay(tmp_path):
    now = 100_000.
    path = tmp_path/'queue.sqlite3'
    queue(path, [('HMI', 'a', now-7200, '{}', 'done', now-1800),     # 1.5 h delay, within the hour
                 ('HMI', 'b', now-4000, '{}', 'done', now-600),      # ~0.9 h delay, within the hour
                 ('HMI', 'c', now-90000, '{}', 'done', now-80000),   # older download
                 ('HMI', 'd', now-300, '{}', 'pending', now-300),
                 ('HMI', 'e', now-5000, '{}', 'failed', now-60),
                 ('HMI', 'f', now-50, '{}', 'absent', now-50)],
          [('HMI', 'day', now-120, None), ('HMI', 'failed-day', now-10, 'URLError')])
    m = report.queue_metrics(path, now)['HMI']
    assert (m['done'], m['pending'], m['failed'], m['absent'], m['listed']) == (3, 1, 1, 1, 5)
    assert m['newest_observed'] == now-4000 and m['last_download'] == now-600
    assert m['oldest_waiting'] == now-5000
    # The source listed up to now-300 (absent slots excluded) at the last successful listing; the source
    # delay is taken at report time.
    assert m['source_newest'] == now-300 and m['source_checked'] == now-120 and m['source_delay'] == 300
    assert m['recent_downloads'] == 2 and m['recent_delay_median'] == (5400+3400)/2


def test_existing_queue_upgrades_once_and_keeps_exact_metrics(tmp_path, monkeypatch):
    from concurrent.futures import ThreadPoolExecutor
    from contextlib import closing
    from threading import Barrier

    from heliodata.nrt_queue import Queue, read_progress

    path = tmp_path/'queue.sqlite3'
    old = tmp_path/'full-scan.sqlite3'
    now = 100_000.
    rows = [('A', 'first', 1., '{}', 'done', now-3600), ('A', 'second', 2., '{}', 'done', now-4200),
            ('A', 'third', 3., '{}', 'pending', now-200), ('B', 'absent', 4., '{}', 'absent', now)]
    scopes = [('A', 'old', now-200, None), ('A', 'new', now-100, None), ('C', 'empty', now-10, 'error')]
    queue(path, rows, scopes)
    with closing(sqlite3.connect(path)) as db:
        db.execute('PRAGMA journal_mode=WAL')
        db.execute('CREATE UNIQUE INDEX item_key ON items(product,item)')
        db.execute('CREATE UNIQUE INDEX scope_key ON scopes(product,scope)')
        db.commit()

    def compare_metrics(at=now):
        with closing(sqlite3.connect(path)) as actual, closing(sqlite3.connect(old)) as full:
            for table_name in ('items', 'scopes'):
                full.execute(f'DELETE FROM {table_name}')
                entries = actual.execute(f'SELECT * FROM {table_name}').fetchall()
                slots = ','.join('?' for _ in actual.execute(f'PRAGMA table_info({table_name})'))
                full.executemany(f'INSERT INTO {table_name} VALUES ({slots})', entries)
            full.commit()
        assert report.queue_metrics(path, at) == report.queue_metrics(old, at)
        assert read_progress(path) == read_progress(old)
        assert read_progress(path, products=('A',)) == {'A': read_progress(old)['A']}

    queue(old, [], [])
    compare_metrics()
    barrier = Barrier(4)

    def initialize():
        barrier.wait(timeout=5)
        worker = Queue(path)
        try:
            return worker.progress()
        finally:
            worker.db().close()

    with ThreadPoolExecutor(max_workers=4) as workers:
        assert list(workers.map(lambda _: initialize(), range(4))) == [read_progress(old)] * 4
    compare_metrics()

    monkeypatch.setattr('heliodata.nrt_queue.time.time', lambda: now)
    worker = Queue(path)
    # The newest successful listing can turn into a failure, revealing the earlier listing.
    worker.record_scope('A', 'new', settled=False, error='network')
    worker.finish('A', 'third', 'failed', 'network')
    worker.finish('A', 'third', 'failed', 'retry')
    worker.finish('B', 'absent', 'done')
    worker.add('A', 'first', 1., {'version': 2}, 'pending')
    compare_metrics()
    worker.finish('A', 'first', 'done')
    worker.finish('A', 'third', 'done')
    worker.add('A', 'first', 1., {'version': 2}, 'done')  # same publication
    compare_metrics(now+3601)
    db = worker.db()
    db.execute('BEGIN IMMEDIATE')
    db.execute("DELETE FROM items WHERE product='A'")
    db.execute("DELETE FROM scopes WHERE product='A'")
    assert read_progress(path) == read_progress(old)  # uncommitted trigger updates are invisible
    db.execute('ROLLBACK')
    compare_metrics()
    db.close()


def test_status_traces_stalled_substage_and_reports_elapsed(capsys):
    import pytest

    with pytest.raises(OSError, match='stalled'), report.timed('save'):
        assert 'status/save: starting' in capsys.readouterr().err
        raise OSError('stalled')
    line = capsys.readouterr().err.strip()
    assert 'status/save: elapsed=' in line
    # Child lines carry their own UTC time, like the job's lines around them.
    assert datetime.fromisoformat(line.split(' ', 1)[0]).tzinfo is not None


def test_saved_report_keeps_table_and_json_line(tmp_path):
    value = dict(utc='2026-10-28T01:00:00+00:00', rate_mbps=1.5, limit_mbps=4.0,
                 rows=[dict(id='hmi', queue='HMI', label='SDO · HMI LOS', state='수집 중', active=True, done=3,
                            listed=5, pending=1, failed=1, absent=0, newest_observed=0., last_download=0., oldest_waiting=None,
                            source_newest=3600., source_checked=7080., source_delay=3480.,
                            recent_downloads=2, recent_delay_median=4400.)])
    text = report.table(value, 7200.)
    assert '| SDO · HMI LOS | 3 / 5 | 1 | 1 | 58분 | 2분 전 | 2.0시간 전 | 2 | 1.2시간 | - | ✅ | 수집 중 |' in text
    target = report.save(tmp_path, value, text)
    assert target == tmp_path/'manifests/operations/status-reports/202610/20261028T0100Z.md'
    assert target.read_text(encoding='utf-8') == text
    lines = (tmp_path/'manifests/operations/status-reports/nrt-status.jsonl').read_text(encoding='utf-8').splitlines()
    assert json.loads(lines[-1])['rows'][0]['recent_delay_median'] == 4400.


def test_health_problems_head_the_table_and_reach_the_json_line(tmp_path):
    value = dict(utc='2026-10-28T01:00:00+00:00', rate_mbps=1.5, limit_mbps=4.0, rows=[], problems=['AIA: newest observation 7.0 h old'])
    text = report.table(value, 7200.)
    assert '## ⚠️ 점검 문제 1건\n\n- AIA: newest observation 7.0 h old\n\n| 항목' in text
    report.save(tmp_path, value, text)
    lines = (tmp_path/'manifests/operations/status-reports/nrt-status.jsonl').read_text(encoding='utf-8').splitlines()
    assert json.loads(lines[-1])['problems'] == ['AIA: newest observation 7.0 h old']
    assert '점검: ✅ 문제 없음' in report.table({**value, 'problems': []}, 7200.)


def test_failing_health_check_is_reported_without_blocking_the_table(monkeypatch, tmp_path):
    def fail(*args):
        raise OSError('no powershell')
    monkeypatch.setitem(sys.modules, 'nrt_health', SimpleNamespace(inspect_health=fail))
    assert report.health_problems(tmp_path, 0.) == ["health check failed: OSError('no powershell')"]
    monkeypatch.setitem(sys.modules, 'nrt_health', SimpleNamespace(inspect_health=lambda *args: (['line'], ['x'])))
    assert report.health_problems(tmp_path, 0.) == ['x']


def test_health_reuses_the_already_read_dashboard(monkeypatch, tmp_path):
    model = {'rows': []}
    def inspect(root, now, mode, *, model):
        assert model is expected
        return [], ['existing model checked']
    expected = model
    monkeypatch.setitem(sys.modules, 'nrt_health', SimpleNamespace(inspect_health=inspect))
    assert report.health_problems(tmp_path, 0., model=model) == ['existing model checked']


def test_terminal_watch_retries_with_previous_read_only_frame(monkeypatch, tmp_path, capsys):
    snapshot = dict(limit_mbps=4, rate_mbps=2, problems=['problem'], rows=[dict(
        queue='HMI', done=3, listed=6, pending=2, failed=1, source_checked=None, newest_observed=None,
        source_delay=None, state='오류')])
    frames = iter((snapshot, None))
    sleeps = iter((None, KeyboardInterrupt()))

    def collect(root, now, *, include_jsoc):
        assert root == tmp_path and not include_jsoc
        result = next(frames)
        if result is None:
            raise sqlite3.OperationalError('database is locked')
        return result

    def sleep(interval):
        assert interval == 30
        result = next(sleeps)
        if result is not None:
            raise result

    monkeypatch.setattr(report, 'collect_snapshot', collect)
    monkeypatch.setattr(report.time, 'sleep', sleep)
    assert '12/31 23:59:59 UTC' in report.terminal_table(snapshot, 1735689599, 30)
    report.watch_terminal(tmp_path, 30)
    output = capsys.readouterr().out
    assert output.count('HMI           ') == 2
    assert '점검 문제 1건' in output and '갱신 실패' in output and 'NRT 모니터링 종료' in output
    assert not list(tmp_path.iterdir())


def test_quick_dashboard_does_not_read_queue_when_metrics_supplied(monkeypatch, tmp_path):
    from heliodata import nrt_dashboard as dashboard
    monkeypatch.setattr(dashboard, 'bandwidth', lambda *args: {'clients': []})
    monkeypatch.setattr(dashboard, 'collector_statuses', lambda *args: {})
    def unexpected(*args, **kwargs):
        raise AssertionError('duplicate queue query')
    monkeypatch.setattr(dashboard.sqlite3, 'connect', unexpected)
    value = dashboard.build_quick(tmp_path, 100., done={'HMI': (7, 90.)})
    hmi = next(row for row in value['rows'] if row['id'] == 'hmi')
    assert (hmi['count'], hmi['last']) == (7, 90.)


def test_every_dashboard_map_row_has_a_queue_key():
    from heliodata.nrt_dashboard import QUEUE_KEYS, SPECS
    assert [s[0] for s in SPECS if s[0] not in QUEUE_KEYS] == []


def test_report_table_keeps_the_chat_table_for_statistics(tmp_path):
    import csv
    row = dict(queue='HMI', active=True, absent=0, last_download=0., oldest_waiting=None, source_newest=None, source_checked=None,
               source_delay=None, recent_downloads=0, recent_delay_median=None, pending=0, failed=0)
    value = dict(utc='2026-11-04T08:00:00+00:00', rate_mbps=1., limit_mbps=4., rows=[
        dict(row, id='hmi', label='SDO · HMI LOS', state='수집 중', done=4091, listed=4092,
             newest_observed=datetime(2026, 11, 4, 6, tzinfo=UTC).timestamp()),
        dict(row, id='gong-zqs', label='GONG', state='수집 중', done=7, listed=7,
             newest_observed=datetime(2026, 11, 4, 7, 30, tzinfo=UTC).timestamp()),
        dict(row, id='sta171', label='EUVI 171', state='수집 중', done=0, listed=0, newest_observed=None),
        dict(row, id='aia171', label='AIA 171', state='오류', done=5, listed=5,
             newest_observed=datetime(2026, 11, 4, 8, tzinfo=UTC).timestamp())])
    report.save(tmp_path, value, 'table')
    report.save(tmp_path, dict(value, utc='2026-11-04T09:00:00+00:00'), 'table')
    path = report.report_table_path(tmp_path)
    assert path.read_bytes().startswith(b'\xef\xbb\xbf')
    rows = list(csv.DictReader(path.open(encoding='utf-8-sig', newline='')))
    assert len(rows) == 8 and rows[4]['utc'] == '2026-11-04T09:00:00+00:00'
    first = rows[0]
    assert (first['item'], first['percent'], first['source_delay_hours'], first['status']) == ('SDO · HMI LOS', '99.9', '2.0', '수집중')
    assert (rows[1]['percent'], rows[1]['source_delay_hours'], rows[1]['status']) == ('100.0', '0.5', '수집완료')
    assert (rows[2]['percent'], rows[2]['source_delay_hours'], rows[2]['status']) == ('', '', '제공 없음')
    assert rows[3]['status'] == '오류'
    before = path.read_text(encoding='utf-8-sig')
    target, count = report.rebuild_report_table(tmp_path)
    assert (target, count) == (path, 2) and path.read_text(encoding='utf-8-sig') == before


def test_a_report_table_held_open_does_not_lose_the_saved_table(tmp_path, monkeypatch):
    value = dict(utc='2026-11-04T08:00:00+00:00', rate_mbps=1., limit_mbps=4., rows=[])

    def held(*args):
        raise PermissionError(13, 'in use')

    monkeypatch.setattr(report, 'write_report_rows', held)
    target = report.save(tmp_path, value, 'table')
    assert target.read_text(encoding='utf-8') == 'table'


def test_a_collector_in_trouble_is_a_problem_even_with_an_empty_queue():
    value = dict(rows=[dict(label='SDO AIA 171', state='오류'), dict(label='SO PHI', state='수집 중')])
    assert report.row_problems(value) == ['SDO AIA 171: 오류']


def test_jsoc_line_shows_no_limit_when_the_guard_has_none(monkeypatch):
    from heliodata import request_guard

    monkeypatch.setattr(request_guard, 'HOUR_LIMIT', None)
    monkeypatch.setattr(request_guard, 'DAY_LIMIT', None)
    line, = report.jsoc_lines({'hour': 94, 'day': 2250, 'refused_day': 0})
    assert line == 'JSOC 요청(이 PC) 최근 1시간 94 / 제한 없음 · 최근 하루 2,250 / 제한 없음'
    monkeypatch.setattr(request_guard, 'HOUR_LIMIT', 1800)
    assert '94 / 1,800' in report.jsoc_lines({'hour': 94, 'day': 2250, 'refused_day': 0})[0]
