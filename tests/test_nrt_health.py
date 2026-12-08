"""Staleness limits follow each product's publication cadence; the checked tasks are the HELIODATA collectors."""
import importlib.util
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
