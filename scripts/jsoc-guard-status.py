"""How much this computer asks of JSOC, and whether anything goes around the limit.

Prints the machine-wide ledger (heliodata.jsoc_guard) against its limits. With ``--watch SECONDS``
it also polls the open TCP connections to JSOC (171.64.103.0/24) per process and compares them
with what the ledger counted: a process with connections while the ledger counted nothing is
going around the guard. Read-only; polling once a second can miss very short connections.
"""
import argparse
import subprocess
import sys
import time

from heliodata import jsoc_guard as guard


def connections():
    """{(pid, local address, remote address)} of connections to JSOC, from netstat."""
    found = set()
    for line in subprocess.run(['netstat', '-ano', '-p', 'tcp'], capture_output=True, text=True, check=True).stdout.splitlines():
        parts = line.split()
        if len(parts) == 5 and parts[2].startswith('171.64.103.') and parts[4] != '0':
            found.add((parts[4], parts[1], parts[2]))
    return found


def command(pid):
    done = subprocess.run(['powershell', '-NoProfile', '-Command',
                           f'(Get-CimInstance Win32_Process -Filter "ProcessId={pid}").CommandLine'],
                          capture_output=True, text=True)
    return ' '.join(done.stdout.split())[:110]


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--watch', type=int, default=0, help='seconds to compare live connections with the ledger')
    args = parser.parse_args()
    sys.stdout.reconfigure(encoding='utf-8')
    use = guard.usage()
    print(f"ledger {guard.ledger_path()}")
    limit = lambda value: 'no limit' if value is None else f'{value:,}'
    print(f"JSOC last hour {use['hour']:,} / {limit(guard.HOUR_LIMIT)} · last day {use['day']:,} / {limit(guard.DAY_LIMIT)} · "
          f"refused last day {use['refused_day']:,} (other providers, same URL over {guard.SAME_URL_HOUR}/h: "
          f"{use['refused_other_day']:,})")
    if not args.watch:
        return
    before, seen = use['day'], set()
    stop = time.monotonic()+args.watch
    while time.monotonic() < stop:
        seen |= connections()
        time.sleep(1)
    counted = guard.usage()['day']-before
    pids = {}
    for pid, *_ in seen:
        pids[pid] = pids.get(pid, 0)+1
    print(f"{args.watch} s: ledger counted {counted}, connections seen {len(seen)}")
    for pid, count in sorted(pids.items(), key=lambda item: -item[1]):
        print(f"{count:5} pid {pid} {command(pid)}")
    if seen and not counted:
        print('Connections without ledger entries: something is going around the guard.')


if __name__ == '__main__':
    main()
