import threading
from http.server import BaseHTTPRequestHandler, HTTPServer
from urllib.request import urlopen

import pytest
import requests

from heliodata import request_guard as guard


@pytest.fixture(autouse=True)
def ledger(tmp_path, monkeypatch):
    monkeypatch.setenv('JSOC_GUARD_LEDGER', str(tmp_path/'requests.log'))
    monkeypatch.setattr(guard, '_nrt', False)
    guard._memory.clear()
    return tmp_path


def test_same_url_is_refused_past_its_hourly_limit():
    now = 1000000.0
    for index in range(guard.SAME_URL_HOUR):
        guard.admit('jsoc1.stanford.edu/a.fits', now+index*60)
    with pytest.raises(guard.JsocLimitExceeded, match='this URL'):
        guard.admit('jsoc1.stanford.edu/a.fits', now+1200)
    guard.admit('jsoc1.stanford.edu/b.fits', now+1200)  # another file is unaffected
    guard.admit('jsoc1.stanford.edu/a.fits', now+7200)  # and the hour passes


def test_jsoc_requests_are_spaced_across_all_callers_and_other_hosts_are_not():
    assert guard.admit('jsoc1.stanford.edu/a', 1000.0) == 1000.0
    assert guard.admit('jsoc.stanford.edu/b', 1000.0) == 1000.0+guard.MIN_INTERVAL
    assert guard.admit('jsoc1.stanford.edu/c', 1000.0) == 1000.0+2*guard.MIN_INTERVAL
    assert guard.admit('https://gong.nso.edu/x.fits', 1000.0) == 1000.0


def test_a_repeated_url_is_refused_for_any_provider():
    for index in range(guard.SAME_URL_HOUR):
        guard.admit('https://gong.nso.edu/data/a.fits.gz', 5000.0+index)
    with pytest.raises(guard.JsocLimitExceeded, match='this URL'):
        guard.admit('https://gong.nso.edu/data/a.fits.gz', 5100.0)


def test_bulk_stops_first_and_leaves_room_for_collectors(monkeypatch):
    monkeypatch.setattr(guard, 'HOUR_LIMIT', 5)
    monkeypatch.setattr(guard, 'MIN_INTERVAL', 0.0)
    for index in range(4):
        guard.admit(f'jsoc.stanford.edu/{index}', 1000.0)
    with pytest.raises(guard.JsocLimitExceeded, match='last hour'):
        guard.admit('jsoc.stanford.edu/bulk', 1000.0)
    guard.mark_nrt()
    guard.admit('jsoc.stanford.edu/nrt', 1000.0)
    with pytest.raises(guard.JsocLimitExceeded):
        guard.admit('jsoc.stanford.edu/nrt2', 1000.0)


def test_day_limit_holds_when_the_hour_does_not(monkeypatch):
    monkeypatch.setattr(guard, 'DAY_LIMIT', 3)
    monkeypatch.setattr(guard, 'MIN_INTERVAL', 0.0)
    guard.mark_nrt()
    for index in range(3):
        guard.admit(f'jsoc.stanford.edu/{index}', 1000.0+index*3600)
    with pytest.raises(guard.JsocLimitExceeded, match='last day'):
        guard.admit('jsoc.stanford.edu/late', 1000.0+3*3600)


def test_limit_is_not_a_network_error_to_retry():
    from heliodata.network_retry import transient
    assert not transient(guard.JsocLimitExceeded('over'))


class Quiet(BaseHTTPRequestHandler):
    def do_GET(self):
        self.send_response(200)
        self.send_header('Content-Length', '2')
        self.end_headers()
        self.wfile.write(b'ok')

    def log_message(self, *args):
        pass


@pytest.fixture
def server(monkeypatch):
    monkeypatch.setattr(guard, 'JSOC_HOST', __import__('re').compile(r'^127\.0\.0\.1$'))
    monkeypatch.setattr(guard, 'SAME_URL_HOUR', 2)
    monkeypatch.setattr(guard, 'MIN_INTERVAL', 0.0)
    httpd = HTTPServer(('127.0.0.1', 0), Quiet)
    thread = threading.Thread(target=httpd.serve_forever, daemon=True)
    thread.start()
    yield f'http://127.0.0.1:{httpd.server_port}/same.fits'
    httpd.shutdown()


def test_urllib_passes_through_the_guard(server):
    for _ in range(2):
        with urlopen(server) as response:
            assert response.read() == b'ok'
    with pytest.raises(guard.JsocLimitExceeded):
        urlopen(server)


def test_requests_and_a_kept_alive_session_pass_through_the_guard(server):
    with requests.Session() as session:
        for _ in range(2):
            assert session.get(server).text == 'ok'
        with pytest.raises(guard.JsocLimitExceeded):
            session.get(server)


def test_refusals_are_kept_and_reported():
    now = 1000000.0
    for index in range(guard.SAME_URL_HOUR):
        guard.admit('h/a', now+index)
    with pytest.raises(guard.JsocLimitExceeded):
        guard.admit('h/a', now+100)
    use = guard.usage(now+100)
    # Another provider's refusal and requests are not JSOC's.
    assert (use['refused_day'], use['refused_other_day'], use['hour']) == (0, 1, 0)
    for index in range(guard.SAME_URL_HOUR):
        guard.admit('jsoc.stanford.edu/a', now+200+index)
    with pytest.raises(guard.JsocLimitExceeded):
        guard.admit('jsoc.stanford.edu/a', now+300)
    use = guard.usage(now+300)
    assert (use['refused_day'], use['refused_other_day'], use['hour']) == (1, 1, guard.SAME_URL_HOUR)


def test_plain_http_through_a_proxy_is_counted(monkeypatch):
    import http.client
    calls = []
    monkeypatch.setattr(guard, 'admit', calls.append)
    monkeypatch.setattr(guard, '_ORIGINAL', lambda *a, **k: None)
    connection = http.client.HTTPConnection('127.0.0.1', 8888)
    guard._putrequest(connection, 'GET', 'http://jsoc.stanford.edu/cgi-bin/ajax/jsoc_info?op=x')
    assert calls and 'jsoc.stanford.edu' in calls[0]


def test_a_connection_outside_http_client_is_counted(monkeypatch):
    calls = []
    monkeypatch.setattr(guard, '_RESOLVE', lambda *a, **k: [])
    monkeypatch.setattr(guard, 'admit', lambda url, **k: calls.append((url, k)))
    import socket
    socket.getaddrinfo('jsoc1.stanford.edu', 443)
    socket.getaddrinfo(b'jsoc1.stanford.edu', 443)
    socket.getaddrinfo('www2.mps.mpg.de', 443)
    assert calls == [('connection:jsoc1.stanford.edu', dict(same_url=False))]*2


def test_aiohttp_is_stopped_at_the_limit(monkeypatch):
    aiohttp = pytest.importorskip('aiohttp')
    import asyncio
    monkeypatch.setattr(guard, 'HOUR_LIMIT', 0)

    async def fetch():
        async with aiohttp.ClientSession() as session:
            await session.get('https://jsoc1.stanford.edu/x.fits')
    with pytest.raises(guard.JsocLimitExceeded):
        asyncio.run(fetch())


def test_a_request_is_not_counted_twice_through_its_lookup(server, monkeypatch):
    calls = []
    original = guard.admit
    monkeypatch.setattr(guard, 'admit', lambda url, **k: (calls.append(url), original(url, **k))[1])
    monkeypatch.setattr(guard, 'JSOC_HOST', __import__('re').compile(r'^(127\.0\.0\.1|localhost)$'))
    url = server.replace('127.0.0.1', 'localhost')
    assert requests.get(url).text == 'ok'
    with urlopen(url.replace('same', 'other')) as response:
        assert response.read() == b'ok'
    assert len(calls) == 2 and not any(call.startswith('connection:') for call in calls)


def test_other_hosts_are_not_counted():
    assert not guard.JSOC_HOST.search('www2.mps.mpg.de')
    assert guard.JSOC_HOST.search('jsoc1.stanford.edu') and guard.JSOC_HOST.search('JSOC.stanford.edu')


WRITER = """
import sys
from heliodata import request_guard as g
g.MIN_INTERVAL = 0.0
g.HOUR_LIMIT = g.DAY_LIMIT = 10**9
g.SAME_URL_HOUR = 10**9
for index in range(int(sys.argv[1])):
    g.admit(f'stress/{sys.argv[2]}/{index}', now=1000000.0+index)
"""


def test_many_processes_lose_nothing_and_never_fall_back(tmp_path):
    import os
    import subprocess
    import sys
    env = {**os.environ, 'JSOC_GUARD_LEDGER': str(tmp_path/'requests.log')}
    workers = [subprocess.Popen([sys.executable, '-c', WRITER, '100', str(n)], env=env, stderr=subprocess.PIPE, text=True)
               for n in range(8)]
    errors = [worker.communicate()[1] for worker in workers]
    assert all(worker.returncode == 0 for worker in workers) and not any('unavailable' in e for e in errors)
    assert len(guard._read(tmp_path/'requests.log')) == 800


def test_a_killed_writer_leaves_the_ledger_usable(tmp_path):
    (tmp_path/'requests.log').write_text('1000000.0 abc\n1000001.0 torn-line-without-newline-and-not-a-numb', encoding='ascii')
    bad = tmp_path/'requests.log'
    bad.write_text('not-a-number abc\n1000000.0 jsoc:good\n1000', encoding='ascii')
    assert guard._read(bad) == [(1000000.0, 'jsoc:good')]
    guard.admit('jsoc.stanford.edu/next', 1000002.0)
    assert guard.usage(1000002.0)['hour'] >= 2


def test_an_unusable_ledger_keeps_the_limits_in_this_process(tmp_path, monkeypatch, capsys):
    monkeypatch.setenv('JSOC_GUARD_LEDGER', str(tmp_path/'requests.log'))

    def broken():
        raise OSError('disk gone')
    monkeypatch.setattr(guard, '_ledger', broken)
    monkeypatch.setattr(guard, '_warned', False)
    for index in range(guard.SAME_URL_HOUR):
        guard.admit('h/same', 1000000.0+index)
    with pytest.raises(guard.JsocLimitExceeded):
        guard.admit('h/same', 1000100.0)
    assert 'unavailable' in capsys.readouterr().err


def test_old_rows_are_pruned(tmp_path):
    path = tmp_path/'requests.log'
    path.write_text(''.join(f'{1000.0+i} old\n' for i in range(1500)), encoding='ascii')
    guard.admit('h/new', 1000000.0)
    assert len(guard._read(path)) == 1


def test_no_day_limit_by_default(monkeypatch):
    assert guard.DAY_LIMIT is None
    monkeypatch.setattr(guard, 'MIN_INTERVAL', 0.0)
    monkeypatch.setattr(guard, 'HOUR_LIMIT', 2)
    guard.mark_nrt()
    for index in range(30):  # two an hour for 15 hours: only the hourly limit applies
        guard.admit(f'h/{index}', 1000.0+(index//2)*3600+index%2)


def test_no_hour_limit_by_default(monkeypatch):
    assert guard.HOUR_LIMIT is None
    monkeypatch.setattr(guard, 'MIN_INTERVAL', 0.0)
    for index in range(3000):  # far past the old 1,440 an hour for bulk work, within one hour
        guard.admit(f'jsoc.stanford.edu/{index}', 1000.0+index)


def test_default_ledger_is_under_the_heliodata_raw_archive(monkeypatch):
    from pathlib import Path

    from heliodata import request_guard as guard

    monkeypatch.delenv('JSOC_GUARD_LEDGER', raising=False)
    monkeypatch.setenv('HELIODATA_ROOT_RAW', 'E:/raw')
    assert guard.ledger_path() == Path('E:/raw/manifests/jsoc-guard/requests.log')
    monkeypatch.delenv('HELIODATA_ROOT_RAW')
    assert guard.ledger_path() == Path('D:/raw/manifests/jsoc-guard/requests.log')


def test_a_host_with_too_many_polled_urls_is_refused_more():
    """2026-12-11: every PHI_LL date directory since 2026-10-01 was relisted each cycle (73 URLs polled ~8 times an
    hour). A host may have POLLED_URLS_PER_HOST polled URLs; a further URL is refused once it is polled too."""
    now = 1000000.0
    step = (guard.POLL_SECONDS-600)/guard.POLL_COUNT
    for index in range(guard.POLLED_URLS_PER_HOST+1):
        for poll in range(guard.POLL_COUNT):
            guard.admit(f'archive.example/day-{index}/', now+poll*step+index)
    later = now+guard.POLL_SECONDS-300
    with pytest.raises(guard.RequestLimitExceeded, match='polled'):
        guard.admit(f'archive.example/day-{guard.POLLED_URLS_PER_HOST}/', later)
    guard.admit('archive.example/new-file.fits', later)  # a URL asked for the first time passes
    guard.admit('archive.example/day-0/', later)  # the URLs polled longest keep going
    guard.admit('other.example/day-0/', later)  # and other hosts are unaffected
    guard.admit(f'archive.example/day-{guard.POLLED_URLS_PER_HOST}/', now+2*guard.POLL_SECONDS)  # polling stopped


def test_one_host_is_capped_per_hour_but_jsoc_is_not(monkeypatch):
    monkeypatch.setattr(guard, 'HOST_HOUR_LIMIT', 5)
    monkeypatch.setattr(guard, 'MIN_INTERVAL', 0.0)
    guard.mark_nrt()
    for index in range(5):
        guard.admit(f'files.example/{index}.fits', 1000.0+index)
        guard.admit(f'jsoc1.stanford.edu/{index}.fits', 1000.0+index)
    with pytest.raises(guard.RequestLimitExceeded, match='requests to files.example in the last hour'):
        guard.admit('files.example/5.fits', 1010.0)
    guard.admit('jsoc1.stanford.edu/5.fits', 1010.0)
    guard.admit('files.example/5.fits', 1010.0+3600)


def test_the_guard_is_installed_with_heliodata_and_keeps_its_first_name():
    import http.client

    import heliodata.jsoc_guard as former
    assert former is guard and guard.JsocLimitExceeded is guard.RequestLimitExceeded
    assert http.client.HTTPConnection.putrequest is guard._putrequest
