"""Install the Windows executable for NordVPN and verify routing before activation."""

import argparse
import json
import shutil
import subprocess
import sys
from pathlib import Path

from heliodata.approvals import url_allowed
from heliodata.vpn_route import route_directory

PROBE_HOST = 'gong.nso.edu'


def install(directory):
    directory.mkdir(parents=True, exist_ok=True)
    base = Path(sys.base_prefix)
    for path in (base / 'python.exe', *base.glob('python*.dll'), *base.glob('vcruntime*.dll')):
        name = 'heliodata-vpn.exe' if path.name.lower() == 'python.exe' else path.name
        target = directory / name
        if not target.exists():
            shutil.copy2(path, target)
    config = directory / 'pyvenv.cfg'
    if not config.exists():
        config.write_text(f'home = {base}\ninclude-system-site-packages = false\n', encoding='utf-8')


def interface_route(executable):
    # Only establish TLS; no request is sent for a provider file.
    output = subprocess.check_output([str(executable), '-I', '-S', '-c', PROBE_CODE, PROBE_HOST], text=True, timeout=22)
    return json.loads(output)


PROBE_CODE = '''
import json, socket, ssl, sys
host = sys.argv[1]
with socket.create_connection((host, 443), timeout=15) as connection:
    with ssl.create_default_context().wrap_socket(connection, server_hostname=host) as secured:
        print(json.dumps(dict(executable=sys.executable, local_address=secured.getsockname()[0])))
'''


def activate(worker):
    if not url_allowed(f'https://{PROBE_HOST}/'):
        raise PermissionError(f'Provider is not approved: {PROBE_HOST}')
    data = subprocess.check_output([
        'powershell.exe', '-NoProfile', '-NonInteractive', '-Command',
        ('$ErrorActionPreference="Stop"; '
         '[Console]::OutputEncoding=[Text.Encoding]::UTF8; '
         'Get-NetIPAddress | Select-Object IPAddress,InterfaceAlias,InterfaceIndex | ConvertTo-Json -Compress'),
    ], encoding='utf-8', timeout=15)
    interfaces = {row['IPAddress'].split('%')[0]: row for row in json.loads(data)}
    direct, vpn = (interface_route(executable) for executable in (sys.executable, worker))
    direct_iface = interfaces[direct['local_address'].split('%')[0]]
    vpn_iface = interfaces[vpn['local_address'].split('%')[0]]
    print(f"A  {direct_iface['InterfaceAlias']}\nB  {vpn_iface['InterfaceAlias']}")
    if (Path(vpn['executable']) != worker.resolve() or 'nord' not in vpn_iface['InterfaceAlias'].lower()
            or 'nord' in direct_iface['InterfaceAlias'].lower()
            or direct_iface['InterfaceIndex'] == vpn_iface['InterfaceIndex']):
        raise RuntimeError('A non-VPN route and a separate NordVPN route were not verified')
    worker.with_name('enabled').write_text('verified routes\n', encoding='utf-8')


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--enable', action='store_true', help='verify A/B interfaces and enable the fallback')
    args = parser.parse_args()
    directory = route_directory()
    install(directory)
    worker = directory / 'heliodata-vpn.exe'
    print(worker, flush=True)
    if args.enable:
        activate(worker)


if __name__ == '__main__':
    main()
