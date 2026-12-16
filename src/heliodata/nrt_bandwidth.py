"""One fail-closed, cross-process NRT transfer budget and priority arbiter.

Socket reads are paced before I/O, including HTTP metadata. Requests are counted
but never queued, because a request waiting behind higher priorities times out at
the server (HTTP 408). Listing requests (``listing_requests``) get a head start
and each is cut after LISTING_REQUEST_SECONDS: a listing starved
behind downloads for tens of minutes had its connection dropped by the server
(10054, IncompleteRead; py-spy diagnosis 2026-11-30). TLS control packets and
kernel buffering are outside Python: this is application transport shaping, not
an assertion about instantaneous physical NIC packet rates.
"""
import atexit
import ipaddress
import logging
import os
import socket
import sqlite3
import ssl
import threading
import time
import urllib.request
import uuid
import weakref
from collections import Counter
from contextlib import contextmanager
from pathlib import Path

from .roots import roots

NRT_ROOT = roots().collection("nrt")

# Waiting requests are served disk images before maps: Solar Orbiter PHI-FDT > Solar Orbiter EUI-FSI >
# STEREO-A/EUVI > SDO/HMI > SDO/AIA, then HMI maps > GONG maps > ADAPT maps.
PRIORITIES = {'phi': 0, 'eui': 1, 'sta': 2, 'hmi': 3, 'aia': 4, 'hmimap': 5, 'gong': 6, 'adapt': 7}
RATE = 500_000  # 4 decimal Mbps, shared by all clients and both directions.
CHUNK = 8192
OLD_TIER = 10
LISTING_PRIORITY = -1
# A new high-priority read must not indefinitely preempt an open transfer.
# Rank costs 8 ms per step (roughly half a chunk); listings get a 150 ms lead.
# Keep the same order in the read-only poll and the atomic reservation.
WAITER_ORDER = "created + CASE WHEN priority < 0 THEN -0.150 ELSE priority * 0.008 END, priority, created, token"
# Whole-request limit of one listing request (one HTTP request per redirect hop: every socket of the hop, a proxy
# CONNECT tunnel and the TLS socket over it included, shares its clock; different redirect hops are separate requests
# with their own clocks and cuts), counted from its first paced read: connecting, the TLS handshake and sending the
# request are not included (urlopen's timeout bounds those).
# urlopen's timeout bounds a single read only, so a listing paced behind downloads had no end. Listing replies are at
# most a few MB: at the full RATE (500 kB/s) one takes seconds, and 180 s still carries ~11 MB at an eighth of it (all
# eight collectors listing at once), while it ends a stalled request well before the server drops it (tens of minutes
# on 2026-11-30). Each read's socket timeout is shortened to the time left, so a cut is not later than the limit.
LISTING_REQUEST_SECONDS = 180
# Cut requests allowed per request URL and per listing_requests context (Runner: one listing scope). A URL or scope
# that used its allowance is refused before its next request is sent (ListingAbandoned, which no retry loop repeats).
# Per URL, one retry covers a passing stall; repeating a 3-minute stall only delays the rest (retry_network asks 4
# times, JSOC 3, PHI_LL 4 per date directory: up to 12 minutes per URL). Counting per URL keeps one stalled URL (an old
# PHI date directory, one JSOC series) from refusing the scope's other URLs; the scope total bounds a scope's stalls
# near 4 x 180 s when the source itself stalls. A refused scope is unsettled and listed again next cycle (300 s).
LISTING_CUTS_PER_URL = 2
LISTING_CUTS_PER_SCOPE = 4
# Writer-lock wait when removing a listing waiter after its deadline; past it the waiter's 3 s lease ends it.
LISTING_RELEASE_SECONDS = 0.25
USAGE_FLUSH_SECONDS = 1
USAGE_RETRY_SECONDS = 300  # the dashboard's longest usage window
_logger = logging.getLogger(__name__)
_installed = None
_thread = threading.local()


def database_path(root):
    return root / "manifests/operations/bandwidth/budget.sqlite3"


DATABASE = database_path(NRT_ROOT)


def priority_for(source, recent=True):
    """Prefer recent data, then source rank, among reads arriving together."""
    return PRIORITIES[source] + (0 if recent else OLD_TIER)


class transfer_priority:
    """Context manager setting this thread's arbiter priority for its next transfers."""
    def __init__(self, value):
        self.value = value

    def __enter__(self):
        self.previous = getattr(_thread, 'priority', None)
        _thread.priority = self.value

    def __exit__(self, *exc):
        _thread.priority = self.previous


class RequestDeadline(TimeoutError):
    """A listing request ran past its whole-request limit; transient for heliodata.network_retry."""


class ListingAbandoned(RuntimeError):
    """A request URL or listing scope used its cut allowance; not transient, so no retry loop repeats it."""
    unsent = False  # the URL itself was requested before (and cut)


class ScopeAbandoned(ListingAbandoned):
    """The listing scope used its cut allowance; this URL was not requested (``unsent``), so a collector may ask
    for it first next pass."""
    unsent = True


class _Request:
    """One logical listing request: its URL (None when not opened through urllib), clock and whether it was cut."""
    __slots__ = ('__weakref__', 'cut', 'start', 'url')

    def __init__(self, url):
        self.url, self.start, self.cut = url, None, False


class _Listing:
    """One listing_requests context: the request limit, each request's start and URL, and the requests cut so far."""
    def __init__(self, seconds, cuts, per_url):
        self.seconds, self.cuts, self.per_url = seconds, cuts, per_url
        self.started = weakref.WeakKeyDictionary()  # socket -> _Request
        self.count = 0
        self.url_cuts = Counter()
        self.requested = set()  # URLs opened through urllib in this context
        self.current = None  # the request being opened on this thread (urllib), else None

    def refuse(self, url=None):
        """ListingAbandoned when ``url`` or the scope already used its allowance, else None; ScopeAbandoned (unsent)
        only for a URL not requested before in this context."""
        if url is not None and self.url_cuts[url] >= self.per_url:
            return ListingAbandoned(f'listing request abandoned after {self.url_cuts[url]} timed out requests '
                                    f'(LISTING_CUTS_PER_URL): {url}')
        if self.count >= self.cuts:
            kind = ListingAbandoned if url in self.requested else ScopeAbandoned
            return kind(f'listing scope abandoned after {self.count} timed out requests (LISTING_CUTS_PER_SCOPE)')
        return None

    def open(self, url):
        """Before a request to ``url`` is sent: refuse it without network once its allowance is used."""
        refused = self.refuse(url)
        if refused:
            raise refused
        self.requested.add(url)
        self.current = _Request(url)

    def deadline(self, sock, now):
        if sock not in self.started:
            # Every socket of one urllib request (also a proxy CONNECT socket and the TLS socket over it) shares the
            # request's clock. Requests not opened through urllib are checked here, at their first read.
            request = self.current
            if request is None:
                refused = self.refuse()
                if refused:
                    raise refused
                request = _Request(None)
            if request.start is None:
                request.start = now
            self.started[sock] = request
        return self.started[sock].start+self.seconds

    def timed_out(self):
        return RequestDeadline(f'listing request timed out after {self.seconds:g} s (LISTING_REQUEST_SECONDS)')

    def record_cut(self, sock):
        request = self.started.get(sock)
        if request is not None and not request.cut:
            request.cut = True
            self.count += 1
            if request.url is not None:
                self.url_cuts[request.url] += 1


@contextmanager
def listing_requests(seconds=None, cuts=None, per_url=None):
    """Mark this thread's transfers as listing requests: priority LISTING_PRIORITY, every request (socket) cut with
    RequestDeadline ``seconds`` after its first paced read, a URL refused with ListingAbandoned after ``per_url`` cut
    requests to it and every request after ``cuts`` in the context. Every call is its own context (a generator cannot
    be entered twice); an inner one replaces the outer one until it exits."""
    state = _Listing(LISTING_REQUEST_SECONDS if seconds is None else seconds,
                     LISTING_CUTS_PER_SCOPE if cuts is None else cuts,
                     LISTING_CUTS_PER_URL if per_url is None else per_url)
    previous = getattr(_thread, 'priority', None), getattr(_thread, 'listing', None)
    _thread.priority, _thread.listing = LISTING_PRIORITY, state
    try:
        yield state
    finally:
        _thread.priority, _thread.listing = previous


def request_deadline(sock, now=None):
    """Monotonic deadline of this thread's request on ``sock``, None outside listing_requests; RequestDeadline once past."""
    state = getattr(_thread, 'listing', None)
    if state is None:
        return None
    now = time.monotonic() if now is None else now
    deadline = state.deadline(sock, now)
    if now >= deadline:
        raise state.timed_out()
    return deadline


def read_by(sock, deadline, read):
    """``read()`` with the socket timeout shortened to the time left before ``deadline``, then restored; RequestDeadline
    when the deadline passes before, during or by the end of the read (a reply finished late is not used)."""
    state = _thread.listing
    remaining = deadline-time.monotonic()
    if remaining <= 0:
        raise state.timed_out()
    previous = sock.gettimeout()
    shortened = previous is None or remaining < previous
    sock.settimeout(remaining if shortened else previous)
    try:
        value = read()
    except TimeoutError as exc:
        if shortened or time.monotonic() >= deadline:
            raise state.timed_out() from exc
        raise
    finally:
        sock.settimeout(previous)
    if time.monotonic() >= deadline:
        raise state.timed_out()
    return value


class Budget:
    def __init__(self, path=DATABASE, rate=RATE):
        self.path=Path(path)
        self.rate=rate
        self.path.parent.mkdir(parents=True,exist_ok=True)
        self.local=threading.local()
        self.usage=Counter()
        self.usage_second=None
        self.usage_lock=threading.Lock()
        db=self.connection()
        tables={r[0] for r in db.execute("SELECT name FROM sqlite_master WHERE type='table'")}
        if not {'clock','waiters','usage','clients'} <= tables:
            for attempt in range(100):
                try:
                    db.executescript('''
                CREATE TABLE IF NOT EXISTS clock (id INTEGER PRIMARY KEY, next REAL);
                INSERT OR IGNORE INTO clock VALUES (1,0);
                CREATE TABLE IF NOT EXISTS waiters
                  (token TEXT PRIMARY KEY, priority INTEGER, created REAL, heartbeat REAL);
                CREATE TABLE IF NOT EXISTS usage
                  (second INTEGER, source TEXT, bytes INTEGER,
                   PRIMARY KEY(second,source));
                CREATE TABLE IF NOT EXISTS clients
                  (pid INTEGER PRIMARY KEY, source TEXT, installed REAL, heartbeat REAL);
                    ''')
                    break
                except sqlite3.OperationalError as exc:
                    if 'locked' not in str(exc) or attempt==99:raise
                    time.sleep(0.02)

    def connection(self, *, timeout=60):
        if not hasattr(self.local,'db'):
            db=sqlite3.connect(self.path,timeout=timeout,isolation_level=None)
            try:
                for attempt in range(100):
                    try:
                        if db.execute('PRAGMA journal_mode').fetchone()[0].lower()!='wal':
                            db.execute('PRAGMA journal_mode=WAL')
                        break
                    except sqlite3.OperationalError as exc:
                        if 'locked' not in str(exc) or attempt==99:raise
                        time.sleep(0.02)
                # Pacing state is rebuilt within seconds, so it never waits for the USB disk to sync.
                db.execute('PRAGMA synchronous=OFF')
            except BaseException:
                db.close()
                raise
            self.local.db=db
            self.local.busy_ms=int(timeout*1000)
        return self.local.db

    def lock_wait(self, seconds=None):
        """Set how long this thread's connection waits for the writer lock; None restores the connection's own."""
        self.connection().execute(f'PRAGMA busy_timeout={self.local.busy_ms if seconds is None else max(1,int(seconds*1000))}')

    def discard_connection(self):
        """Close this thread's connection, so the next connection() opens a new one."""
        self.local.__dict__.pop('busy_ms',None)
        db=self.local.__dict__.pop('db',None)
        if db is not None:
            try:db.close()
            except sqlite3.Error:pass

    def try_reserve(self, token, priority, size, now, deadline=None):
        db=self.connection()
        db.execute('BEGIN IMMEDIATE')
        try:
            # A listing read may have waited for the writer lock: past its deadline it reserves nothing.
            if deadline is not None and time.monotonic()>=deadline:
                raise RequestDeadline('listing request timed out while waiting for the bandwidth budget')
            # The lease is time.monotonic(), which a reboot resets: a heartbeat in the future is a waiter from before
            # the reboot and, at the head of the queue, would block every lower priority forever.
            db.execute('DELETE FROM waiters WHERE heartbeat<? OR heartbeat>?',(now-3,now+3))
            db.execute('INSERT INTO waiters VALUES (?,?,?,?) ON CONFLICT(token) DO UPDATE SET heartbeat=excluded.heartbeat',
                       (token,priority,now,now))
            next_at=db.execute('SELECT next FROM clock WHERE id=1').fetchone()[0]
            # A reboot resets the shared monotonic clock. At most one tiny read
            # is reserved ahead, so a multi-second future clock cannot be valid.
            if next_at>now+3:next_at=now
            first=db.execute(f'SELECT token FROM waiters ORDER BY {WAITER_ORDER} LIMIT 1').fetchone()[0]
            granted=first==token and next_at<=now
            if granted:
                db.execute('UPDATE clock SET next=? WHERE id=1',(now+size/self.rate,))
                db.execute('DELETE FROM waiters WHERE token=?',(token,))
            db.execute('COMMIT')
            return granted
        except BaseException:
            db.execute('ROLLBACK')
            raise

    def wait(self, source, size, deadline=None):
        """Block until this read owns the next slot; RequestDeadline at the monotonic ``deadline`` (listing requests).

        With a deadline every wait for the writer lock is bounded by the time left, so a busy pacing database cannot
        hold a listing past it; downloads keep the connection's own lock wait (60 s)."""
        token=uuid.uuid4().hex
        last_touch=0
        try:
            while True:
                now=time.monotonic()
                if deadline is not None:
                    if now>=deadline:
                        raise RequestDeadline('listing request timed out while waiting for the bandwidth budget')
                    self.lock_wait(deadline-now)
                try:
                    # Poll read-only while another request owns the next slot.
                    # Refresh the queue lease twice per second, rather than issuing
                    # hundreds of competing write transactions per second.
                    if now-last_touch<0.5:
                        db=self.connection()
                        next_at=db.execute('SELECT next FROM clock WHERE id=1').fetchone()[0]
                        first=db.execute(f'SELECT token FROM waiters WHERE heartbeat BETWEEN ? AND ? ORDER BY {WAITER_ORDER} LIMIT 1',(now-3,now+3)).fetchone()
                        if next_at>now or (first and first[0]!=token):
                            time.sleep(0.01)
                            continue
                    last_touch=now
                    priority=getattr(_thread,'priority',None)
                    if self.try_reserve(token,PRIORITIES[source] if priority is None else priority,size,now,deadline):break
                except sqlite3.OperationalError as exc:
                    # A busy pacing database delays a transfer; it must not fail the download.
                    if 'locked' not in str(exc):raise
                time.sleep(0.01)
        finally:
            try:
                if deadline is not None:self.lock_wait(LISTING_RELEASE_SECONDS)
                try:self.connection().execute('DELETE FROM waiters WHERE token=?',(token,))
                except sqlite3.OperationalError as exc:
                    # The lease expires by itself within three seconds.
                    if 'locked' not in str(exc):raise
            finally:
                if deadline is not None:self.lock_wait()

    def record(self, source, size):
        """Record traffic in memory on both the listing and download threads."""
        if size:
            second=int(time.time())
            with self.usage_lock:
                self.usage[second, source] += size
                if second!=self.usage_second:
                    self.usage_second=second
                    # Buckets older than the dashboard's longest window are never shown; without a working
                    # writer they would otherwise grow by one per second for the life of the process.
                    for bucket in [b for b in self.usage if b[0] < second-USAGE_RETRY_SECONDS]:
                        del self.usage[bucket]

    def flush_usage(self, db):
        """Write the buffered usage in one transaction; False when the database is busy (the same connection tries
        again next flush). Any other SQLite error keeps the buffer and is raised, so the writer drops the connection
        and opens a new one rather than reusing a broken one."""
        with self.usage_lock:
            batch = self.usage
            self.usage = Counter()
        if not batch:
            return True
        now = time.time()
        try:
            with db:
                db.execute('BEGIN IMMEDIATE')
                db.executemany('INSERT INTO usage VALUES (?,?,?) ON CONFLICT(second,source) DO UPDATE SET bytes=bytes+excluded.bytes',
                               ((second, source, size) for (second, source), size in batch.items()))
                db.execute('UPDATE clients SET heartbeat=? WHERE pid=?',(now,os.getpid()))
        except sqlite3.Error as error:
            with self.usage_lock:
                self.usage.update({bucket: size for bucket, size in batch.items()
                                   if bucket[0] >= int(now)-USAGE_RETRY_SECONDS})
            if not getattr(self.local, 'usage_error', False):
                _logger.warning('NRT bandwidth usage flush failed: %s', error)
            self.local.usage_error = True
            if isinstance(error, sqlite3.OperationalError) and any(word in str(error).lower() for word in ('locked', 'busy')):
                return False
            raise
        self.local.usage_error = False
        return True

    def start_usage_writer(self):
        stop = threading.Event()

        def write_usage():
            # Give pacing writers priority over telemetry under lock contention (short timeout). No failure may end
            # this thread, or the display would read zero: a connection that cannot open is retried every flush.
            stopping=False
            while not stopping:
                stopping=stop.wait(USAGE_FLUSH_SECONDS)
                try:
                    self.flush_usage(self.connection(timeout=0.25))
                except Exception as error:  # noqa: BLE001
                    self.discard_connection()
                    if not getattr(self.local,'usage_error',False):
                        _logger.warning('NRT bandwidth usage writer failed: %s',error)
                    self.local.usage_error=True
            self.discard_connection()

        writer = threading.Thread(target=write_usage, name='nrt-bandwidth-usage', daemon=True)

        def finish():
            stop.set()
            writer.join(timeout=2)

        writer.start()
        atexit.register(finish)
        return finish


_install_lock = threading.Lock()


def install(source, *, path=None):
    """Install once, before the canonical collector starts any network work. Concurrent calls install once: a
    second wrapping would pace and count every read twice."""
    global _installed
    if source not in PRIORITIES:raise ValueError('Unknown NRT bandwidth priority')
    with _install_lock:
        if _installed:
            if _installed!=source:raise RuntimeError('A process cannot own two NRT priority classes')
            return
        _wrap(source, path)
        _installed=source


def _wrap(source, path):
    budget=Budget() if path is None else Budget(path)
    budget.connection().execute('INSERT OR REPLACE INTO clients VALUES (?,?,?,?)',
                                (os.getpid(),source,time.time(),time.time()))
    budget.start_usage_writer()
    from .vpn_route import is_relay_socket

    def remote(sock):
        try:
            address=sock.getpeername()[0]
            return not ipaddress.ip_address(address.split('%')[0]).is_loopback or is_relay_socket(sock)
        except (OSError,ValueError,TypeError):return False
    def paced(sock, requested, read):
        """read(size) after the budget grants size; a listing request's read is also bound by its deadline."""
        if not remote(sock):return read(requested)
        size=min(requested,CHUNK) if requested>0 else CHUNK
        # Keep TCP receive buffering small so sender flow control follows pacing.
        sock.setsockopt(socket.SOL_SOCKET,socket.SO_RCVBUF,CHUNK)
        try:
            deadline=request_deadline(sock)
            budget.wait(source,size,deadline=deadline)
            return read(size) if deadline is None else read_by(sock,deadline,lambda:read(size))
        except RequestDeadline:
            _thread.listing.record_cut(sock)
            raise
    original_recv=socket.socket.recv
    original_into=socket.socket.recv_into
    original_send=socket.socket.send
    original_sendall=socket.socket.sendall
    original_read=ssl.SSLSocket.read
    original_write=ssl.SSLSocket.write
    original_ssl_send=ssl.SSLSocket.send
    def recv(sock,size,flags=0):
        value=paced(sock,size,lambda n:original_recv(sock,n,flags))
        if remote(sock):budget.record(source,len(value))
        return value
    def recv_into(sock,buffer,nbytes=0,flags=0):
        value=paced(sock,nbytes or len(buffer),lambda n:original_into(sock,buffer,n,flags))
        if remote(sock):budget.record(source,value)
        return value
    def read(sock,size=1024,buffer=None):
        value=paced(sock,size,lambda n:original_read(sock,n,buffer))
        if remote(sock):budget.record(source,value if isinstance(value,int) else len(value))
        return value
    def send(sock,data,flags=0):
        value=original_send(sock,data,flags)
        if remote(sock):budget.record(source,value)
        return value
    def sendall(sock,data,flags=0):
        original_sendall(sock,data,flags)
        if remote(sock):budget.record(source,len(data))
    def write(sock,data):
        value=original_write(sock,data)
        if remote(sock):budget.record(source,value)
        return value
    def ssl_send(sock,data,flags=0):
        value=original_ssl_send(sock,data,flags)
        if remote(sock):budget.record(source,value)
        return value
    socket.socket.recv=recv
    socket.socket.recv_into=recv_into
    socket.socket.send=send
    socket.socket.sendall=sendall
    ssl.SSLSocket.read=read
    ssl.SSLSocket.write=write
    ssl.SSLSocket.send=ssl_send
    original_do_open=urllib.request.AbstractHTTPHandler.do_open
    def do_open(handler,http_class,request,**options):
        # Every urlopen (HTTP and HTTPS) of a listing is checked here, before DNS, connect, TLS or sending: a URL or
        # scope that used its cut allowance is refused without network, and the request's sockets share its clock.
        state=getattr(_thread,'listing',None)
        if state is None:return original_do_open(handler,http_class,request,**options)
        previous=state.current
        state.open(request.full_url)
        try:return original_do_open(handler,http_class,request,**options)
        finally:state.current=previous
    urllib.request.AbstractHTTPHandler.do_open=do_open
