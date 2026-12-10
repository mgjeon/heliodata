import importlib.util
import os
import subprocess
import sys
from pathlib import Path

import pytest

SCRIPTS = Path(__file__).parents[1]/'scripts'
spec = importlib.util.spec_from_file_location('nrt_report_job', SCRIPTS/'nrt_report_job.py')
job = importlib.util.module_from_spec(spec)
spec.loader.exec_module(job)


def test_status_failure_is_visible_and_stops_optional_stages(tmp_path, monkeypatch):
    calls = []
    def fail(name, command, log, timeout, **kwargs):
        calls.append(name)
        job.log_line(log, 'status: TIMEOUT')
        return 124
    monkeypatch.setattr(job, 'run_stage', fail)
    monkeypatch.setattr(sys, 'argv', ['report', '--root', str(tmp_path)])
    assert job.main() == 124
    assert calls == ['status']
    assert 'TIMEOUT' in (tmp_path/'manifests/operations/status-reports/last-run.log').read_text()


@pytest.mark.parametrize('html_code', [0, 7, 124])
def test_hourly_report_runs_status_then_html_and_returns_html_code(tmp_path, monkeypatch, html_code):
    calls = []
    html_repo = (tmp_path/'phomap').resolve()

    def stage(name, command, log, timeout, **kwargs):
        calls.append((name, Path(command[1]).name, timeout))
        if name == 'html':
            assert command[0] == str(html_repo/'.venv/Scripts/python.exe')
            assert kwargs['cwd'] == html_repo
        else:
            assert command[0] == sys.executable
        assert command[command.index('--root') + 1] == str(tmp_path)
        return html_code if name == 'html' else 0

    monkeypatch.setattr(job, 'run_stage', stage)
    monkeypatch.setattr(sys, 'argv', ['report', '--root', str(tmp_path), '--html-repo', str(html_repo)])
    assert job.main() == html_code
    assert calls == [('status', 'nrt_status_report.py', 120), ('html', 'nrt_report_page.py', 300)]


def test_hourly_report_without_html_repo_saves_only_the_status_table(tmp_path, monkeypatch):
    calls = []

    def stage(name, command, log, timeout, **kwargs):
        calls.append(name)
        return 0

    monkeypatch.setattr(job, 'run_stage', stage)
    monkeypatch.setattr(sys, 'argv', ['report', '--root', str(tmp_path)])
    assert job.main() == 0
    assert calls == ['status']


def test_stage_preserves_nonzero_exit_and_output(tmp_path):
    path = tmp_path/'run.log'
    with path.open('w', encoding='utf-8') as log:
        assert job.run_stage('test', [sys.executable, '-c', "print('child evidence'); raise SystemExit(7)"], log, 15) == 7
    assert 'child evidence' in path.read_text()
    assert 'exit_code=7' in path.read_text()


@pytest.mark.skipif(os.name != 'nt', reason='Windows process-tree regression')
def test_timeout_reaps_grandchild(tmp_path):
    pid_file = tmp_path/'grandchild.pid'
    code = ("import subprocess,sys,time; from pathlib import Path; "
            "p=subprocess.Popen([sys.executable,'-c','import time; time.sleep(60)']); "
            f"Path({str(pid_file)!r}).write_text(str(p.pid)); time.sleep(60)")
    with (tmp_path/'run.log').open('w', encoding='utf-8') as log:
        assert job.run_stage('hung', [sys.executable, '-c', code], log, 2) == 124
    pid = pid_file.read_text()
    result = subprocess.run(['tasklist', '/FI', f'PID eq {pid}', '/FO', 'CSV'], capture_output=True)
    assert f'"{pid}"'.encode() not in result.stdout


def test_cli_refuses_a_previous_hour(tmp_path):
    folder = tmp_path/'manifests/operations/status-reports'
    folder.mkdir(parents=True)
    (folder/'nrt-status.jsonl').write_text('{"utc":"2026-11-20T21:00:01+00:00","rows":[]}\n')
    result = subprocess.run([sys.executable, str(SCRIPTS/'nrt-delay-stats.py'), '--root', str(tmp_path),
                             '--report', '2026-11-21T01:00'], capture_output=True, text=True)
    assert result.returncode != 0
    assert 'snapshot unavailable' in result.stderr
    assert '2026-11-20T21:00:01' in result.stderr
    assert '| 묶음' not in result.stdout
