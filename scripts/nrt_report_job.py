"""Bounded hourly reporting; never starts or stops a collector.

Each child owns one report stage. Timeout kills that stage's process tree,
including Windows uv/Python launcher descendants, and returns a nonzero code.
The status table is saved before HTML rendering begins. The HTML page is a
consumer view: --html-repo names the checkout that owns it (PHOMAP), whose own
environment runs its scripts/nrt_report_page.py; without it only the status
table is saved.
"""
import argparse
import os
import subprocess
import sys
import time
from datetime import UTC, datetime
from pathlib import Path


def log_line(log, text):
    log.write(f'{datetime.now(UTC).isoformat()} {text}\n')
    log.flush()


def run_stage(name, command, log, timeout, *, env=None, cwd=None):
    start = time.monotonic()
    log_line(log, f'{name}: starting (timeout {timeout}s)')
    flags = subprocess.CREATE_NO_WINDOW if os.name == 'nt' else 0
    with subprocess.Popen(command, stdout=log, stderr=log, env=env, cwd=cwd,
                          creationflags=flags) as child:
        try:
            code = child.wait(timeout=timeout)
        except subprocess.TimeoutExpired:
            log_line(log, f'{name}: TIMEOUT elapsed={time.monotonic()-start:.3f}s; terminating report stage tree pid={child.pid}')
            if os.name == 'nt':
                subprocess.run(['taskkill', '/PID', str(child.pid), '/T', '/F'],
                               stdout=log, stderr=log, timeout=15,
                               creationflags=flags, check=False)
            if child.poll() is None:
                child.kill()
            child.wait(timeout=15)
            return 124
    log_line(log, f'{name}: exit_code={code} elapsed={time.monotonic()-start:.3f}s')
    return code


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--root', type=Path, required=True)
    parser.add_argument('--status-only', action='store_true')
    parser.add_argument('--status-timeout', type=float, default=120)
    parser.add_argument('--html-repo', type=Path, help='checkout that renders the HTML page (C:/codes/phomap)')
    args = parser.parse_args()
    scripts = Path(__file__).resolve().parent
    folder = args.root/'manifests/operations/status-reports'
    folder.mkdir(parents=True, exist_ok=True)
    env = dict(os.environ, PYTHONIOENCODING='utf-8', PYTHONUNBUFFERED='1')
    with (folder/'last-run.log').open('w', encoding='utf-8', buffering=1) as log:
        try:
            code = run_stage('status', [sys.executable, str(scripts/'nrt_status_report.py'),
                             '--save', '--root', str(args.root)], log, args.status_timeout, env=env)
            if code or args.status_only or args.html_repo is None:
                return code
            html = args.html_repo.resolve()
            return run_stage('html', [str(html/'.venv/Scripts/python.exe'), str(html/'scripts/nrt_report_page.py'),
                             '--root', str(args.root), '--latest', str(html/'tmp/nrt-report/index.html')],
                             log, 300, env=env, cwd=html)
        except Exception as error:  # noqa: BLE001 (recorded or retried; one bad item must not stop the cycle)
            log_line(log, f'report job failed: {error!r}')
            return 1


if __name__ == '__main__':
    raise SystemExit(main())
