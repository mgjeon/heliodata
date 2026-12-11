"""Staleness limits follow each product's publication cadence; the checked tasks are the HELIODATA collectors."""
import importlib.util
from datetime import UTC, datetime
from pathlib import Path

spec = importlib.util.spec_from_file_location(
    'nrt_health', Path(__file__).parents[1] / 'scripts/nrt_health.py')
health = importlib.util.module_from_spec(spec)
spec.loader.exec_module(health)


def test_only_twice_daily_adapt_products_get_the_longer_limit():
    assert health.stale_limit({'id': 'adapt-hmi', 'priority': 'adapt'}) == 30
    assert health.stale_limit({'id': 'adapt-hmi-phi', 'priority': 'adapt'}) == 30
    assert health.stale_limit({'id': 'adapt-gong', 'priority': 'adapt'}) == 12
    assert health.stale_limit({'id': 'gong-zqs', 'priority': 'gong'}) == 12


def test_task_states_reads_only_the_heliodata_collectors(monkeypatch):
    class Done:
        stdout = 'HELIODATA NRT 1 PHI-FDT|Running\nPHOMAP NRT 2 EUI-FSI|Disabled\n'

    commands = []
    monkeypatch.setattr(health.subprocess, 'run', lambda command, **kwargs: commands.append(command) or Done())
    states = health.task_states()
    assert set(states) == set(health.TASKS) and len(health.TASKS) == 8
    assert all(task.startswith('HELIODATA NRT ') for task in health.TASKS)
    assert states['HELIODATA NRT 1 PHI-FDT'] == 'Running'
    assert states['HELIODATA NRT 2 EUI-FSI'] == 'Missing'
    assert 'PHOMAP' not in commands[0][-1]


def test_recent_worker_exits_are_history_only_after_verified_recovery(tmp_path, monkeypatch):
    log = tmp_path / 'manifests/operations/services/solar-raw/hmi/supervisor.log'
    log.parent.mkdir(parents=True)
    log.write_text(''.join(
        f'2026-12-09T20:{minute}:00.1234567+09:00 child=10 exit_code=-1; retry_seconds=30\n'
        for minute in ('21', '22', '23')
    ), encoding='utf-8')
    now = datetime(2026, 12, 9, 12, tzinfo=UTC).timestamp()
    tasks = dict.fromkeys(health.TASKS, 'Running')
    monkeypatch.setattr(health, 'task_states', lambda: tasks)
    row = dict(id='hmi', label='HMI', priority='hmi', count=100, last=now - 3600,
               state='수집 중', worker_active=True)
    model = dict(rows=[row], bandwidth=dict(limit_mbps=25))

    _, problems = health.inspect_health(tmp_path, now, model=model)
    assert any('3 recent worker exits' in problem for problem in problems)

    row['last'] = now - 600
    lines, problems = health.inspect_health(tmp_path, now, model=model)
    assert not problems
    assert any('3 recent worker exits' in line and 'collection resumed' in line for line in lines)

    row['last'] = now - 3600  # No new file was due, but the replacement worker listed the source.
    monkeypatch.setattr(health, 'successful_listings', lambda root: {'HMI': now - 600})
    lines, problems = health.inspect_health(tmp_path, now, model=model)
    assert not problems
    assert any('3 recent worker exits' in line and 'collection resumed' in line for line in lines)

    tasks[health.TASKS[3]] = 'Ready'
    _, problems = health.inspect_health(tmp_path, now, model=model)
    assert any('3 recent worker exits' in problem for problem in problems)
