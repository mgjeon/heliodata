"""Listing requests go before every download and each has a whole-request limit (2026-11-30 starvation fix)."""
import io
import json
import socket
import sqlite3
import ssl
import threading
import time
import urllib.request
from datetime import UTC, datetime, timedelta
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

import pytest

import heliodata.nrt_bandwidth as bandwidth
from heliodata.network_retry import retry_network, transient
from heliodata.nrt_bandwidth import (
    LISTING_PRIORITY,
    PRIORITIES,
    Budget,
    ListingAbandoned,
    RequestDeadline,
    listing_requests,
    priority_for,
    transfer_priority,
)
from heliodata.nrt_queue import PartialListing, Product, Queue, Runner

NOW = datetime.now(UTC).replace(microsecond=0)


class Remote:
    is_loopback = False


class RecordingBudget:
    """Stand-in for Budget: records the priority and deadline every paced read asks with."""
    waits = []

    def connection(self):
        class Db:
            def execute(self, *args):
                return None
        return Db()

    def wait(self, source, size, deadline=None):
        self.waits.append(dict(source=source, priority=getattr(bandwidth._thread, 'priority', None), deadline=deadline,
                               thread=threading.current_thread().name))

    def record(self, source, size):
        pass

    def start_usage_writer(self):
        pass


@pytest.fixture
def installed(monkeypatch):
    """install('eui') over a recording budget, with every socket as remote; the wrappers are undone afterwards."""
    for owner, name in ((socket.socket, 'recv'), (socket.socket, 'recv_into'), (socket.socket, 'send'),
                        (socket.socket, 'sendall'), (ssl.SSLSocket, 'read'), (ssl.SSLSocket, 'write'),
                        (ssl.SSLSocket, 'send'), (urllib.request.AbstractHTTPHandler, 'do_open')):
        monkeypatch.setattr(owner, name, getattr(owner, name))
    monkeypatch.setattr(bandwidth, '_installed', None)
    monkeypatch.setattr(bandwidth, 'Budget', RecordingBudget)
    monkeypatch.setattr(bandwidth.ipaddress, 'ip_address', lambda address: Remote)
    RecordingBudget.waits = []
    bandwidth.install('eui')
    return RecordingBudget.waits


def exchange(payload=b'reply'):
    """A connected pair with `payload` already sent; the caller reads the right end and closes both."""
    left, right = socket.socketpair()
    left.sendall(payload)
    return left, right


def request(slow, gap=0.15):
    """One request: read a byte (the clock starts), optionally stall `gap` s, read the next byte."""
    left, right = exchange(b'ab')
    try:
        assert right.recv(1) == b'a'
        if slow:
            time.sleep(gap)
        return right.recv(1)
    finally:
        left.close(); right.close()


def test_listing_reads_wait_first_and_download_reads_keep_their_priority(installed):
    assert LISTING_PRIORITY < min(priority_for(source, recent) for source in PRIORITIES for recent in (True, False))
    left, right = exchange()
    try:
        with listing_requests():
            assert right.recv(2) == b're'
        def download():
            with transfer_priority(priority_for('eui', True)):
                assert right.recv(3) == b'ply'
        worker = threading.Thread(target=download, name='download')
        worker.start(); worker.join()
    finally:
        left.close(); right.close()
    listing, fetch = installed
    assert listing['priority'] == LISTING_PRIORITY and listing['deadline'] is not None
    assert fetch == dict(source='eui', priority=PRIORITIES['eui'], deadline=None, thread='download')
    assert getattr(bandwidth._thread, 'priority', None) is None
    assert getattr(bandwidth._thread, 'listing', None) is None


class Recorder(Product):
    keys = ('EUI174',)
    source = 'eui'
    settle = 3600

    def __init__(self, fail=()):
        self.seen, self.fail, self.contexts = [], set(fail), []

    def scopes(self, start, now):
        return [('recent', now-timedelta(hours=1), now), ('older', now-timedelta(hours=2), now-timedelta(hours=1))]

    def list(self, scope, first, last, now):
        other = []
        thread = threading.Thread(target=lambda: other.append(getattr(bandwidth._thread, 'priority', None)))
        thread.start(); thread.join()
        self.contexts.append(bandwidth._thread.listing)
        self.seen.append(('list', scope, bandwidth._thread.priority, bandwidth._thread.listing.seconds, other[0]))
        if scope in self.fail:
            raise RequestDeadline('listing request timed out after 180 s (LISTING_REQUEST_SECONDS)')
        return [('EUI174', scope, (now-timedelta(minutes=10)).timestamp(), {}, False)]

    def done(self, key, item, payload):
        return False

    def download(self, key, item, payload):
        self.seen.append(('download', item, bandwidth._thread.priority, getattr(bandwidth._thread, 'listing', None)))


def test_runner_lists_at_listing_priority_and_downloads_at_source_priority(tmp_path, monkeypatch):
    import heliodata.nrt_queue as module
    monkeypatch.setattr(module, 'utc_now', lambda: NOW)
    product = Recorder()
    run = Runner(product, NOW-timedelta(days=1), queue=Queue(tmp_path/'queue.sqlite3'), status=tmp_path/'status.json')
    run.list_once()
    assert run.download_once()
    # The listing thread's own threads (none in the collectors today) would not inherit the listing priority.
    assert product.seen[:2] == [('list', 'recent', LISTING_PRIORITY, bandwidth.LISTING_REQUEST_SECONDS, None),
                                ('list', 'older', LISTING_PRIORITY, bandwidth.LISTING_REQUEST_SECONDS, None)]
    # Every scope has its own allowance of cut requests.
    assert product.contexts[0] is not product.contexts[1]
    assert product.seen[2][0] == 'download' and product.seen[2][2:] == (priority_for('eui', True), None)


def test_a_timed_out_listing_is_a_status_error_and_the_pass_continues(tmp_path, monkeypatch):
    import heliodata.nrt_queue as module
    from heliodata.nrt_dashboard import retry_error
    monkeypatch.setattr(module, 'utc_now', lambda: NOW)
    product = Recorder(fail={'recent'})
    queue = Queue(tmp_path/'queue.sqlite3')
    run = Runner(product, NOW-timedelta(days=1), queue=queue, status=tmp_path/'status.json')
    run.list_once()
    assert [entry[1] for entry in product.seen] == ['recent', 'older']
    errors = json.loads((tmp_path/'status.json').read_text())['errors']
    assert [(e['stage'], e['scope']) for e in errors] == [('listing', 'recent')]
    assert 'timed out' in errors[0]['error'] and retry_error(errors[0]['error'])
    assert queue.listed_at('EUI174').keys() == {'older'}
    assert issubclass(RequestDeadline, TimeoutError) and transient(RequestDeadline('x'))


def test_a_listing_request_is_cut_at_its_limit_and_retried_on_a_new_request(installed):
    attempts = []

    def operation():
        attempts.append(1)
        return request(slow=len(attempts) == 1)

    with listing_requests(seconds=0.1):
        assert request(slow=False) == b'b'
        with pytest.raises(RequestDeadline, match='timed out'):
            request(slow=True)
    with listing_requests(seconds=0.1):
        assert retry_network(operation, delay=0) == b'b'
    assert len(attempts) == 2
    # Without listing_requests (downloads) the same slow read is never cut.
    assert request(slow=True) == b'b'


def test_a_scope_with_too_many_cut_requests_stops_asking_and_is_not_retried(installed):
    """Review 4: retries of a stalled listing are bounded by LISTING_CUTS_PER_SCOPE, not 4 x 180 s per URL."""
    attempts = []

    def operation():
        attempts.append(1)
        return request(slow=False)

    with listing_requests(seconds=0.1, cuts=2) as state:
        for _ in range(2):
            with pytest.raises(RequestDeadline):
                request(slow=True)
        assert state.count == 2
        with pytest.raises(ListingAbandoned, match='timed out'):
            retry_network(operation, delay=0)
    assert len(attempts) == 1 and not transient(ListingAbandoned('x'))
    with listing_requests(seconds=0.1):
        assert request(slow=False) == b'b'  # the next scope starts with a fresh allowance
    from heliodata.nrt_dashboard import retry_error
    assert retry_error(str(ListingAbandoned('listing scope abandoned after 2 timed out requests')))


def test_a_read_blocked_past_the_deadline_is_cut_at_the_deadline(installed):
    """Review 2: the read's socket timeout is shortened to the time left, so a late reply is not a success."""
    left, right = exchange(b'a')
    right.settimeout(5)  # urlopen's per-read timeout is longer than the time left
    late = threading.Timer(0.4, lambda: left.sendall(b'bcde'))
    try:
        with listing_requests(seconds=0.2):
            started = time.monotonic()
            assert right.recv(1) == b'a'
            late.start()
            with pytest.raises(RequestDeadline):
                right.recv(4)
            elapsed = time.monotonic()-started
        assert 0.15 < elapsed < 0.35
        assert right.gettimeout() == 5
    finally:
        late.join(); left.close(); right.close()


def test_listing_context_cannot_be_reentered_and_nested_contexts_restore(installed):
    """Review 5."""
    context = listing_requests(seconds=7)
    with context as outer:
        with listing_requests(seconds=3) as inner:
            assert bandwidth._thread.listing is inner and inner is not outer
        assert bandwidth._thread.listing is outer and bandwidth._thread.priority == LISTING_PRIORITY
    with pytest.raises((RuntimeError, AttributeError, TypeError)), context:
        pass
    assert getattr(bandwidth._thread, 'listing', None) is None
    assert getattr(bandwidth._thread, 'priority', None) is None


def test_urllib_listing_read_past_its_limit_raises_a_transient_error(installed):
    from urllib.request import urlopen

    class Slow(BaseHTTPRequestHandler):
        def do_GET(self):
            self.send_response(200)
            self.send_header('Content-Length', '20000')
            self.end_headers()
            self.wfile.write(b'x'*10000); self.wfile.flush()
            time.sleep(0.4)
            try:
                self.wfile.write(b'x'*10000)
            except OSError:
                pass

        def log_message(self, *args):
            pass

    server = ThreadingHTTPServer(('127.0.0.1', 0), Slow)
    serving = threading.Thread(target=server.serve_forever, daemon=True)
    serving.start()
    url = f'http://127.0.0.1:{server.server_address[1]}/'
    try:
        with listing_requests(seconds=0.2):
            started = time.monotonic()
            with pytest.raises(Exception) as caught:
                with urlopen(url, timeout=5) as response:
                    response.read()
            assert time.monotonic()-started < 0.38
        assert transient(caught.value) and 'timed out' in str(caught.value)
        with urlopen(url, timeout=5) as response:
            assert len(response.read()) == 20000
    finally:
        server.shutdown(); server.server_close()


def test_budget_wait_gives_up_at_the_deadline_and_leaves_no_waiter(tmp_path):
    budget = Budget(tmp_path/'budget.sqlite3', rate=100)
    # Clock held for 2 s (try_reserve treats more than 3 s ahead as a clock from before a reboot).
    assert budget.try_reserve('backlog', PRIORITIES['eui'], 200, time.monotonic())
    started = time.monotonic()
    with pytest.raises(RequestDeadline):
        budget.wait('aia', 10, deadline=started+0.1)
    assert time.monotonic()-started < 1
    assert budget.connection().execute('SELECT count(*) FROM waiters').fetchone()[0] == 0


def test_a_busy_pacing_database_does_not_hold_a_listing_past_its_deadline(tmp_path):
    """Review 3: the writer-lock wait of a listing is bounded by its time left; downloads keep the 60 s wait."""
    budget = Budget(tmp_path/'budget.sqlite3', rate=10**9)
    holder = sqlite3.connect(budget.path, isolation_level=None, check_same_thread=False)
    holder.execute('BEGIN IMMEDIATE')
    try:
        started = time.monotonic()
        with pytest.raises(RequestDeadline):
            budget.wait('aia', 10, deadline=started+0.1)
        assert time.monotonic()-started < 0.6
        assert budget.connection().execute('PRAGMA busy_timeout').fetchone()[0] == 60000
        # Granted only after the lock is free, a reservation re-checks the deadline under the lock.
        with pytest.raises(RequestDeadline):
            threading.Timer(0.2, lambda: holder.execute('ROLLBACK')).start()
            budget.lock_wait(1)
            budget.try_reserve('late', LISTING_PRIORITY, 10, time.monotonic(), deadline=time.monotonic()+0.1)
        budget.lock_wait()
    finally:
        if holder.in_transaction:
            holder.execute('ROLLBACK')
        holder.close()
    assert budget.connection().execute("SELECT count(*) FROM waiters WHERE token='late'").fetchone()[0] == 0
    budget.wait('aia', 10)  # a download still reserves normally


def test_queued_listing_is_served_before_an_earlier_queued_eui_download(tmp_path):
    budget = Budget(tmp_path/'budget.sqlite3', rate=100)
    assert budget.try_reserve('busy', PRIORITIES['eui'], 100, 10)  # the clock is held until 11
    assert not budget.try_reserve('eui-download', priority_for('eui', True), 10, 10.1)
    assert not budget.try_reserve('listing', LISTING_PRIORITY, 10, 10.2)
    assert not budget.try_reserve('eui-download', priority_for('eui', True), 10, 11)
    assert budget.try_reserve('listing', LISTING_PRIORITY, 10, 11)
    assert budget.try_reserve('eui-download', priority_for('eui', True), 10, 11.2)


def test_waiting_listing_thread_overtakes_waiting_download_thread(tmp_path):
    budget = Budget(tmp_path/'budget.sqlite3', rate=100_000)
    granted, lock = [], threading.Lock()
    assert budget.try_reserve('busy', PRIORITIES['eui'], 50_000, time.monotonic())  # clock held for 0.5 s

    def download():
        with transfer_priority(priority_for('eui', True)):
            budget.wait('eui', 1000)
        with lock:
            granted.append('download')

    def listing():
        with listing_requests():
            budget.wait('aia', 1000, deadline=time.monotonic()+30)
        with lock:
            granted.append('listing')

    first = threading.Thread(target=download); first.start()
    time.sleep(0.1)  # the download waits in the queue before the listing arrives
    second = threading.Thread(target=listing); second.start()
    first.join(10); second.join(10)
    assert granted == ['listing', 'download']


# Review 1: an EUVI day whose monthly catalog cannot be read must not settle empty.
BEACON_ROW = ('20261001_003500_n7euA.fts | 2026/10/01 00:35:00 | EUVI |   8.0|  512 |  512 |    S1 |   195 | Norm | 1644 |'
              '   SW | ON  |   None | ICER10 |    1')


def beacon_server(monkeypatch, catalog_failure):
    from heliodata import beacon_catalog as catalog
    monkeypatch.setattr('heliodata.nrt_bandwidth.install', lambda source: None)
    monkeypatch.setattr('heliodata.network_retry.time.sleep', lambda seconds: None)
    header = ('       FileName                  DateObs          Tel  Exptime Xsize  Ysize  Filter  Polar   Prog   OSnum   '
              'Dest   FPS    LED     CMPRS   NMISS\n'+'='*143+'\n')
    month = catalog.SUMMARY+'sccA202610.img.eu'
    bodies = {catalog.SUMMARY: '<html><a href="sccA202610.img.eu">October</a></html>', month: header+BEACON_ROW+'\n',
              catalog.IMAGES+'20261001/': '<html><a href="20261001_003500_n7euA.fts">original</a></html>'}
    calls = []

    def open_url(url, **kwargs):
        calls.append(url)
        if url == month and catalog_failure is not None:
            raise catalog_failure
        return io.BytesIO(bodies[url].encode('ascii'))
    monkeypatch.setattr(catalog, 'urlopen', open_url)
    return calls, month


@pytest.mark.parametrize('failure', [RequestDeadline('listing request timed out after 180 s'),
                                     ConnectionResetError(10054, 'reset')])
def test_euvi_day_without_its_catalog_stays_unsettled_with_a_listing_error(tmp_path, monkeypatch, failure):
    import heliodata.nrt_queue as module
    from heliodata import nrt_products
    calls, month = beacon_server(monkeypatch, failure)
    monkeypatch.setattr(nrt_products, 'catalogued', lambda instrument: set())
    monkeypatch.setattr(module, 'utc_now', lambda: datetime(2026, 11, 30, tzinfo=UTC))
    product = nrt_products.EUVI(tmp_path)
    day = datetime(2026, 10, 1, tzinfo=UTC)
    product.scopes = lambda start, now: [('20261001', day, day+timedelta(days=1))]
    queue = Queue(tmp_path/'queue.sqlite3')
    run = Runner(product, day, queue=queue, status=tmp_path/'status.json')
    run.list_once()
    assert calls.count(month) == 4  # retried per URL before failing
    errors = json.loads((tmp_path/'status.json').read_text())['errors']
    assert [(e['stage'], e['scope']) for e in errors] == [('listing', '20261001')]
    assert 'catalog' in errors[0]['error']
    for key in product.keys:
        assert '20261001' not in queue.settled(key) and '20261001' not in queue.listed_at(key)


def test_euvi_day_with_its_catalog_settles_with_its_candidates(tmp_path, monkeypatch):
    import heliodata.nrt_queue as module
    from heliodata import nrt_products
    beacon_server(monkeypatch, None)
    monkeypatch.setattr(nrt_products, 'catalogued', lambda instrument: set())
    monkeypatch.setattr(module, 'utc_now', lambda: datetime(2026, 11, 30, tzinfo=UTC))
    product = nrt_products.EUVI(tmp_path)
    day = datetime(2026, 10, 1, tzinfo=UTC)
    product.scopes = lambda start, now: [('20261001', day, day+timedelta(days=1))]
    queue = Queue(tmp_path/'queue.sqlite3')
    Runner(product, day, queue=queue, status=tmp_path/'status.json').list_once()
    assert '20261001' in queue.settled('EUVI195')
    assert queue.progress(['EUVI195'])['EUVI195']['total'] == 1


def test_phi_partial_discovery_keeps_candidates_and_reports_failed_directories(tmp_path, monkeypatch):
    """Review 4: date directories that failed after their retries are listing errors; found files are queued."""
    import heliodata.nrt_queue as module
    from heliodata import nrt_products, phi_ll
    monkeypatch.setattr(nrt_products, 'catalogued', lambda instrument: set())
    monkeypatch.setattr(module, 'utc_now', lambda: NOW)
    name = 'solo_L2_phi-fdt-blos_20261129T000000_V01_0000000001.fits'
    failed = {'phase': 'listing', 'url': phi_ll.ARCHIVE_URL+'2026-11-28/', 'status': 'query_failed',
              'error': 'RequestDeadline: listing request timed out after 180 s'}
    monkeypatch.setattr(phi_ll, 'discover_phi_ll', lambda start, end, defer=(), first=(): {
        'status': 'partial_query_failed', 'errors': [failed],
        'records': [{'filename': name, 'nominal_time': (NOW-timedelta(hours=2)).isoformat(), 'url': 'https://x/'+name}]})
    product = nrt_products.PHI(tmp_path, start=NOW-timedelta(days=2))
    product.scopes = lambda start, now: [('mps', start, now)]
    queue = Queue(tmp_path/'queue.sqlite3')
    run = Runner(product, NOW-timedelta(days=2), queue=queue, status=tmp_path/'status.json')
    run.list_once()
    assert queue.progress(['PHI'])['PHI']['total'] == 1
    errors = json.loads((tmp_path/'status.json').read_text())['errors']
    assert [(e['stage'], e['scope'], e.get('partial')) for e in errors] == [('listing', 'mps', True)]
    assert '2026-11-28' in errors[0]['error'] and 'timed out' in errors[0]['error']
    assert 'mps' not in queue.listed_at('PHI') and run.state['listed_scopes'] == 0
    with pytest.raises(PartialListing) as caught:
        product.list('mps', NOW-timedelta(days=2), NOW, NOW)
    assert [row[1] for row in caught.value.rows] == [name]


class Archive:
    """Local HTTP server: path -> body; paths in ``stall`` send their headers, then hold the body past the limit;
    ``redirect(path)`` may return a path to answer with 302 instead."""
    def __init__(self, bodies, stall=(), hold=1.0, redirect=None):
        self.bodies, self.stall, self.hold, self.hits = bodies, set(stall), hold, []
        archive = self

        class Handler(BaseHTTPRequestHandler):
            def do_GET(self):
                archive.hits.append(self.path)
                target = redirect(self.path) if redirect else None
                if target is not None:
                    self.send_response(302)
                    self.send_header('Location', target)
                    self.send_header('Content-Length', '0')
                    self.end_headers()
                    return
                body = archive.bodies.get(self.path)
                if body is None:
                    self.send_error(404)
                    return
                data = body.encode('utf-8')
                self.send_response(200)
                self.send_header('Content-Length', str(len(data)))
                self.end_headers(); self.wfile.flush()
                if self.path in archive.stall:
                    threading.Event().wait(archive.hold)  # time.sleep may be patched out for retry_network
                try:
                    self.wfile.write(data)
                except OSError:
                    pass

            def log_message(self, *args):
                pass

        self.server = ThreadingHTTPServer(('127.0.0.1', 0), Handler)
        threading.Thread(target=self.server.serve_forever, daemon=True).start()
        self.base = f'http://127.0.0.1:{self.server.server_address[1]}'

    def close(self):
        self.server.shutdown(); self.server.server_close()


def test_a_url_or_scope_out_of_allowance_is_refused_before_the_request_is_sent(installed):
    """Review 3-2: ListingAbandoned is raised before DNS, connect and the GET, so the server never sees it."""
    from urllib.request import urlopen
    archive = Archive({'/slow': 'x'*100, '/fast': 'y'}, stall={'/slow'})
    try:
        with listing_requests(seconds=0.1, cuts=3, per_url=1) as state:
            with pytest.raises(Exception) as caught:
                with urlopen(archive.base+'/slow', timeout=5) as response:
                    response.read()
            assert transient(caught.value) and state.count == 1
            with pytest.raises(ListingAbandoned, match='/slow'):
                urlopen(archive.base+'/slow', timeout=5)
            with urlopen(archive.base+'/fast', timeout=5) as response:  # another URL keeps its own allowance
                assert response.read() == b'y'
        with listing_requests(seconds=0.1, cuts=1) as state:
            with pytest.raises(Exception):
                with urlopen(archive.base+'/slow', timeout=5) as response:
                    response.read()
            with pytest.raises(ListingAbandoned, match='scope'):
                urlopen(archive.base+'/fast', timeout=5)
        assert archive.hits == ['/slow', '/fast', '/slow']
    finally:
        archive.close()


def test_a_stalling_old_phi_date_never_starves_the_newer_dates(tmp_path, monkeypatch, installed):
    """Review 3-1: one old MPS date directory that always times out costs its own allowance only; the other dates'
    candidates arrive in every pass and the stalled directory is read last next pass, at most twice per pass."""
    from urllib.parse import urlsplit
    from urllib.request import urlopen

    import heliodata.nrt_queue as module
    from heliodata import nrt_products, phi_ll
    days = ['2026-11-26', '2026-11-27', '2026-11-28', '2026-11-29']
    prefix = urlsplit(phi_ll.ARCHIVE_URL).path

    def name(day):
        return f'solo_LL02_phi-fdt-blos_{day.replace("-", "")}T060000_V01_0000000001.fits'
    bodies = {prefix: ''.join(f'<a href="{day}/">{day}</a>' for day in days)}
    bodies.update({f'{prefix}{day}/': f'<a href="{name(day)}">fits</a>' for day in days})
    stalled = f'{prefix}{days[0]}/'
    archive = Archive(bodies, stall={stalled}, hold=1.0)

    class Mapped:
        def __init__(self, url, timeout):
            self.url, self.response = url, urlopen(archive.base+urlsplit(url).path, timeout=timeout)

        def __enter__(self):
            return self

        def __exit__(self, *exc):
            self.response.close()

        def geturl(self):
            return self.url

        def read(self):
            return self.response.read()

    monkeypatch.setattr(phi_ll, 'urlopen', lambda url, *, timeout=30: Mapped(url, timeout))
    monkeypatch.setattr(bandwidth, 'LISTING_REQUEST_SECONDS', 0.2)
    monkeypatch.setattr('heliodata.network_retry.time.sleep', lambda seconds: None)
    monkeypatch.setattr(nrt_products, 'catalogued', lambda instrument: set())
    now = datetime(2026, 11, 29, 12, tzinfo=UTC)
    start = datetime(2026, 11, 26, tzinfo=UTC)
    monkeypatch.setattr(module, 'utc_now', lambda: now)
    product = nrt_products.PHI(tmp_path, start=start)
    product.scopes = lambda first, last: [('mps', first, last)]
    queue = Queue(tmp_path/'queue.sqlite3')
    run = Runner(product, start, queue=queue, status=tmp_path/'status.json')
    try:
        for listing in (1, 2):
            archive.hits.clear()
            run.list_once()
            items = {item for item, in queue.db().execute("SELECT item FROM items WHERE product='PHI'")}
            assert items == {name(day) for day in days[1:]}
            directories = [hit for hit in archive.hits if hit != prefix]
            # Newest first; the stalled directory last, sent twice (one retry), never a third time.
            assert directories == [f'{prefix}{day}/' for day in reversed(days[1:])]+[stalled, stalled]
            assert product.deferred == {phi_ll.ARCHIVE_URL+days[0]+'/'}
        errors = json.loads((tmp_path/'status.json').read_text())['errors']
        assert len(errors) == 2 and all(e['partial'] and days[0] in e['error'] for e in errors)
        assert 'mps' not in queue.listed_at('PHI')
    finally:
        archive.close()


def test_phi_reads_deferred_directories_after_the_others():
    import io

    from heliodata import phi_ll
    order = []
    index = ''.join(f'<a href="2026-11-2{d}/">x</a>' for d in (6, 7, 8))

    def fake(url, *, timeout=30):
        order.append(url)
        return io.BytesIO((index if url == phi_ll.ARCHIVE_URL else '').encode())
    original = phi_ll.urlopen
    phi_ll.urlopen = fake
    try:
        phi_ll.discover_phi_ll('2026-11-26T00:00:00Z', '2026-11-28T23:59:59Z', defer={phi_ll.ARCHIVE_URL+'2026-11-28/'})
    finally:
        phi_ll.urlopen = original
    assert [url.rsplit('/', 2)[-2] for url in order[1:]] == ['2026-11-27', '2026-11-26', '2026-11-28']


def phi_name(day):
    return f'solo_LL02_phi-fdt-blos_{day.replace("-", "")}T060000_V01_0000000001.fits'


def phi_ll_url(day):
    from heliodata import phi_ll
    return phi_ll.ARCHIVE_URL+day+'/'


def phi_archive(monkeypatch, days, stalled, hold):
    """A local MPS archive with these date directories (one FITS each) behind phi_ll.urlopen; ``stalled`` hold."""
    from urllib.parse import urlsplit
    from urllib.request import urlopen

    from heliodata import phi_ll
    prefix = urlsplit(phi_ll.ARCHIVE_URL).path
    bodies = {prefix: ''.join(f'<a href="{day}/">{day}</a>' for day in days)}
    bodies.update({f'{prefix}{day}/': f'<a href="{phi_name(day)}">fits</a>' for day in days})
    archive = Archive(bodies, stall={f'{prefix}{day}/' for day in stalled}, hold=hold)

    class Mapped:
        def __init__(self, url, timeout):
            self.url, self.response = url, urlopen(archive.base+urlsplit(url).path, timeout=timeout)

        def __enter__(self):
            return self

        def __exit__(self, *exc):
            self.response.close()

        def geturl(self):
            return self.url

        def read(self):
            return self.response.read()

    monkeypatch.setattr(phi_ll, 'urlopen', lambda url, *, timeout=30: Mapped(url, timeout))
    monkeypatch.setattr('heliodata.network_retry.time.sleep', lambda seconds: None)
    return archive, prefix


def phi_runner(tmp_path, monkeypatch, start, now):
    import heliodata.nrt_queue as module
    from heliodata import nrt_products
    monkeypatch.setattr(nrt_products, 'catalogued', lambda instrument: set())
    monkeypatch.setattr(module, 'utc_now', lambda: now)
    product = nrt_products.PHI(tmp_path, start=start)
    product.scopes = lambda first, last: [('mps', first, last)]
    queue = Queue(tmp_path/'queue.sqlite3')
    return product, queue, Runner(product, start, queue=queue, status=tmp_path/'status.json')


def test_a_normal_phi_date_behind_two_stalling_newer_dates_is_listed_within_two_passes(tmp_path, monkeypatch, installed):
    """Review 3-3 (high): 10-03 and 10-02 stall, 10-01 is normal. The scope allowance (4 cuts) refuses 10-01 without
    a request in the first pass; it waits first in the next pass and its candidate arrives."""
    days = ['2026-10-01', '2026-10-02', '2026-10-03']
    archive, prefix = phi_archive(monkeypatch, days, stalled=days[1:], hold=0.6)
    monkeypatch.setattr(bandwidth, 'LISTING_REQUEST_SECONDS', 0.1)
    product, queue, run = phi_runner(tmp_path, monkeypatch, datetime(2026, 10, 1, tzinfo=UTC),
                                     datetime(2026, 10, 3, 12, tzinfo=UTC))
    try:
        run.list_once()
        assert [hit for hit in archive.hits if hit != prefix] == [f'{prefix}2026-10-03/']*2+[f'{prefix}2026-10-02/']*2
        assert list(product.unsent) == [phi_ll_url('2026-10-01')]
        assert product.deferred == {phi_ll_url('2026-10-03'), phi_ll_url('2026-10-02')}
        archive.hits.clear()
        run.list_once()
        assert next(hit for hit in archive.hits if hit != prefix) == f'{prefix}2026-10-01/'
        items = {item for item, in queue.db().execute("SELECT item FROM items WHERE product='PHI'")}
        assert items == {phi_name('2026-10-01')}
    finally:
        archive.close()


def test_phi_lists_mps_one_day_at_a_time_and_settled_days_are_not_read_again(tmp_path, monkeypatch, installed):
    """2026-12-12: one MPS scope over the whole period reread every date directory since START each cycle. Day scopes
    read the index once per pass and each date directory until its day settles."""
    from heliodata import nrt_products
    days = ['2026-10-01', '2026-10-02', '2026-10-03']
    archive, prefix = phi_archive(monkeypatch, days, stalled=(), hold=0)
    start, now = datetime(2026, 10, 1, tzinfo=UTC), datetime(2026, 10, 3, 12, tzinfo=UTC)
    product, queue, run = phi_runner(tmp_path, monkeypatch, start, now)
    product.scopes = lambda first, last: [s for s in nrt_products.PHI.scopes(product, first, last) if s[0].startswith('mps-')]
    try:
        run.list_once()
        assert sorted(archive.hits) == sorted([prefix]+[f'{prefix}{day}/' for day in days])
        items = {item for item, in queue.db().execute("SELECT item FROM items WHERE product='PHI'")}
        assert items == {phi_name(day) for day in days}
        # Three days later 10-01 and 10-02 are listed once more and settle (settle = 3 days); 10-03 stays open.
        clock = [now+timedelta(days=3)]
        monkeypatch.setattr('heliodata.nrt_queue.utc_now', lambda: clock[0])
        for expected in ([prefix]+[f'{prefix}{day}/' for day in days], [prefix, f'{prefix}2026-10-03/']):
            archive.hits.clear()
            run.list_once()
            assert sorted(archive.hits) == sorted(expected)
        clock[0] += timedelta(days=1)
        run.list_once()
        archive.hits.clear()
        run.list_once()
        # 10-01..10-03 settled; only the index is read, for the open days after them that have no directory yet.
        assert archive.hits == [prefix]
    finally:
        archive.close()


def test_an_unreachable_soar_is_asked_once_per_pass_not_once_per_day(tmp_path, monkeypatch):
    import heliodata.nrt_queue as module
    from heliodata import nrt_products, remote_products
    from heliodata.approvals import NotApproved
    monkeypatch.setattr(nrt_products, 'catalogued', lambda instrument: set())
    monkeypatch.setattr(module, 'utc_now', lambda: NOW)
    calls = []

    def down(url):
        calls.append(url)
        raise NotApproved('not in approvals.toml: http://soar.esac.esa.int/downtime_page.html')

    monkeypatch.setattr(remote_products, '_read_json', down)
    product = nrt_products.PHI(tmp_path, start=NOW-timedelta(days=5))
    product.scopes = lambda first, last: [s for s in nrt_products.PHI.scopes(product, first, last) if s[0].startswith('soar-')]
    run = Runner(product, NOW-timedelta(days=5), queue=Queue(tmp_path/'queue.sqlite3'), status=tmp_path/'status.json')
    for passes in (1, 2):
        run.list_once()
        assert len(calls) == passes
    errors = json.loads((tmp_path/'status.json').read_text())['errors']
    assert len(errors) == 2*len(product.scopes(NOW-timedelta(days=5), NOW))  # every day stays an open listing error


def test_a_refusal_by_the_approval_list_is_not_retried():
    from heliodata.approvals import NotApproved
    calls = []

    def refused():
        calls.append(1)
        raise NotApproved('not in approvals.toml: http://soar.esac.esa.int/downtime_page.html')

    assert not transient(NotApproved('x'))
    with pytest.raises(NotApproved):
        retry_network(refused)
    assert len(calls) == 1


def test_every_phi_date_is_requested_within_finite_passes_when_all_stall(tmp_path, monkeypatch, installed):
    """The unsent directories form a queue: with every directory stalling and no redirects (this archive), each pass
    requests two from its head, so here each of 6 directories is requested within 3 passes."""
    days = [f'2026-10-0{d}' for d in range(1, 7)]
    archive, prefix = phi_archive(monkeypatch, days, stalled=days, hold=0.3)
    monkeypatch.setattr(bandwidth, 'LISTING_REQUEST_SECONDS', 0.05)
    _product, _queue, run = phi_runner(tmp_path, monkeypatch, datetime(2026, 10, 1, tzinfo=UTC),
                                     datetime(2026, 10, 6, 12, tzinfo=UTC))
    try:
        requested = []
        for _ in range(3):
            archive.hits.clear()
            run.list_once()
            passed = {hit for hit in archive.hits if hit != prefix}
            assert len(passed) >= 2
            requested.append(passed)
        assert set().union(*requested) == {f'{prefix}{day}/' for day in days}
    finally:
        archive.close()


def test_an_index_failure_keeps_the_waiting_and_deferred_directories(tmp_path, monkeypatch):
    from heliodata import nrt_products, phi_ll
    product = nrt_products.PHI(tmp_path)
    product.unsent, product.deferred, product.passes = {'u': 1}, {'d'}, 1
    monkeypatch.setattr(phi_ll, 'discover_phi_ll', lambda start, end, defer=(), first=(): {
        'status': 'query_failed', 'records': [], 'errors': [{'phase': 'index', 'url': phi_ll.ARCHIVE_URL, 'error': 'x'}]})
    with pytest.raises(ValueError):
        product.list('mps', NOW-timedelta(days=1), NOW, NOW)
    assert product.unsent == {'u': 1} and product.deferred == {'d'} and product.passes == 1


def test_every_socket_of_one_request_shares_its_clock_and_cut():
    """Review 3-3 (medium): a proxy CONNECT socket and the TLS socket over it are one request."""
    state = bandwidth._Listing(10, 4, 2)
    tunnel, tls = socket.socketpair()
    other_a, other_b = socket.socketpair()
    try:
        state.open('https://example.test/list/')
        assert state.deadline(tunnel, 100) == 110
        assert state.deadline(tls, 105) == 110
        state.record_cut(tunnel); state.record_cut(tls)
        assert state.count == 1 and state.url_cuts['https://example.test/list/'] == 1
        state.current = None
        assert state.deadline(other_a, 200) == 210 and state.deadline(other_b, 205) == 215  # not urllib: one per socket
    finally:
        for sock in (tunnel, tls, other_a, other_b):
            sock.close()


def test_concurrent_installs_wrap_the_sockets_once(monkeypatch):
    """Review 3-3 (low)."""
    for owner, name in ((socket.socket, 'recv'), (socket.socket, 'recv_into'), (socket.socket, 'send'),
                        (socket.socket, 'sendall'), (ssl.SSLSocket, 'read'), (ssl.SSLSocket, 'write'),
                        (ssl.SSLSocket, 'send'), (urllib.request.AbstractHTTPHandler, 'do_open')):
        monkeypatch.setattr(owner, name, getattr(owner, name))
    monkeypatch.setattr(bandwidth, '_installed', None)
    built = []

    class Slow(RecordingBudget):
        def __init__(self, *args):
            built.append(1)
            time.sleep(0.05)  # widen the window between the check and the wrapping

    monkeypatch.setattr(bandwidth, 'Budget', Slow)
    monkeypatch.setattr(bandwidth.ipaddress, 'ip_address', lambda address: Remote)
    RecordingBudget.waits = []
    barrier = threading.Barrier(8)

    def install():
        barrier.wait()
        bandwidth.install('eui')
    threads = [threading.Thread(target=install) for _ in range(8)]
    for thread in threads:
        thread.start()
    for thread in threads:
        thread.join()
    assert len(built) == 1
    left, right = exchange(b'x')
    try:
        assert right.recv(1) == b'x'
    finally:
        left.close(); right.close()
    assert len(RecordingBudget.waits) == 1


def test_a_redirected_index_using_three_cuts_still_leaves_one_date_per_pass(tmp_path, monkeypatch, installed):
    """Review 4: each redirect hop is its own request, so an index redirected to a new, stalling destination on each
    attempt uses 3 of the scope's 4 cuts and still succeeds on its 4th attempt. The head of the queue is then the
    only date requested: every pass whose index succeeds requests at least one date (k passes at worst)."""
    from urllib.parse import urlsplit
    from urllib.request import urlopen

    from heliodata import phi_ll
    days = ['2026-10-01', '2026-10-02', '2026-10-03']
    prefix = urlsplit(phi_ll.ARCHIVE_URL).path
    index = ''.join(f'<a href="{day}/">{day}</a>' for day in days)
    bodies = {f'{prefix}{day}/': f'<a href="{phi_name(day)}">fits</a>' for day in days}
    hops = [0]

    def redirect(path):
        if path != prefix:
            return None
        hops[0] += 1
        target = f'/index-hop/{hops[0]}'
        bodies[target] = index
        if hops[0] % 4:  # three stalling destinations, then one that answers, in every pass
            archive.stall.add(target)
        return target
    archive = Archive(bodies, stall={f'{prefix}{day}/' for day in days}, hold=0.3, redirect=redirect)

    class Mapped:
        def __init__(self, url, timeout):
            self.url, self.response = url, urlopen(archive.base+urlsplit(url).path, timeout=timeout)

        def __enter__(self):
            return self

        def __exit__(self, *exc):
            self.response.close()

        def geturl(self):
            return self.url

        def read(self):
            return self.response.read()

    monkeypatch.setattr(phi_ll, 'urlopen', lambda url, *, timeout=30: Mapped(url, timeout))
    monkeypatch.setattr('heliodata.network_retry.time.sleep', lambda seconds: None)
    monkeypatch.setattr(bandwidth, 'LISTING_REQUEST_SECONDS', 0.05)
    _product, _queue, run = phi_runner(tmp_path, monkeypatch, datetime(2026, 10, 1, tzinfo=UTC),
                                     datetime(2026, 10, 3, 12, tzinfo=UTC))
    try:
        requested = []
        for _ in range(3):
            archive.hits.clear()
            run.list_once()
            assert sum(hit.startswith('/index-hop/') for hit in archive.hits) == 4
            passed = {hit for hit in archive.hits if hit.startswith(prefix) and hit != prefix}
            assert len(passed) == 1  # the bound is tight: one date per pass
            requested.append(passed)
        assert set().union(*requested) == {f'{prefix}{day}/' for day in days}
    finally:
        archive.close()
