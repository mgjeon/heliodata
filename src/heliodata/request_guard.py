"""Machine-wide guard on requests to every provider, so a mistake in any collector or project cannot flood one.

Installed when ``heliodata`` is imported. First named ``jsoc_guard`` when it guarded JSOC alone; that name stays an alias
(2026-12-12). Every request from a HELIODATA process is counted
by host and URL in one ledger shared by all processes on this computer, and refused (``RequestLimitExceeded``) when it
looks like a runaway rather than collection:

- the same URL more than ``SAME_URL_HOUR`` times an hour (a retry or relisting loop);
- a URL already requested ``POLL_COUNT`` times in ``POLL_SECONDS`` (polled about hourly or more) when
  ``POLLED_URLS_PER_HOST`` such URLs of its host were first asked for before it, so the steady listings keep going
  (relisting a whole archive every cycle, e.g. every PHI_LL date directory since 2026-10-01 at ~600 requests an hour on
  2026-12-11; a near-real-time collector polls a handful of open listings);
- more than ``HOST_HOUR_LIMIT`` requests to one host (other than JSOC) in an hour.

JSOC blocked our range for repeating downloads and will block it again if the load stays high, so JSOC requests are
also spaced at least ``MIN_INTERVAL`` seconds apart (waits, never fails) and, when set, capped at ``HOUR_LIMIT`` per hour
and ``DAY_LIMIT`` per 24 hours (neither since 2026-11-14, user decision). Other work stops at ``BULK_SHARE`` of these
limits, so a bulk download leaves room for the collectors that called ``mark_nrt``.

Importing this module hooks ``http.client``, which ``urllib``, ``requests`` and ``drms`` all pass through, and
``socket.getaddrinfo``, which catches JSOC connections that do not (``aiohttp``, so ``parfive`` and sunpy's ``Fido``,
one count per new connection); ``heliodata.direct_fetch`` admits each curl transfer itself. ``RequestLimitExceeded``
(also ``JsocLimitExceeded``) is a RuntimeError: callers treat it as a failure, not as a network problem to retry at once.
Refusals are appended to ``requests.log.refused`` beside the ledger.

The ledger is a plain text file of "time key" lines, guarded by an OS file lock that a killed
process releases. (A shared SQLite WAL ledger lost rows and answered "database disk image is
malformed" under these processes, which stopped collection on 2026-11-09.) If the ledger cannot
be used, the same limits apply to this process alone, from memory: the guard neither stops
collection nor lets requests through unlimited.

This file uses only the standard library. Since 2026-12-08 the HELIODATA copy keeps its ledger at
D:/raw/manifests/jsoc-guard/requests.log; copies in other repositories that still use
%LOCALAPPDATA%/jsoc-guard count separately unless JSOC_GUARD_LEDGER points them here.
"""
import hashlib
import http.client
import os
import re
import socket
import sys
import threading
import time
from collections import Counter
from contextlib import contextmanager
from pathlib import Path
from urllib.parse import urlsplit

MIN_INTERVAL = 1.0
SAME_URL_HOUR = 20
POLL_SECONDS = 6*3600
POLL_COUNT = 6  # a URL requested this often in POLL_SECONDS (about hourly or more) is polled
POLLED_URLS_PER_HOST = 50  # polled URLs one host may have: GONG NRT peaked at 34 on 2026-12-11 (listings and retried
# downloads), the MPS relisting loop had 73 and the SIDC re-issue download loop 118
HOST_HOUR_LIMIT = 3000  # requests an hour to one host other than JSOC; the largest bulk download seen was 1,921 (GONG)
HOUR_LIMIT = None  # no hourly cap since 2026-11-14 (user decision); MIN_INTERVAL still spaces requests
DAY_LIMIT = None  # no daily cap since 2026-11-14 (user decision)
BULK_SHARE = 0.8
LOCK_SECONDS = 20

JSOC_HOST = re.compile(r'(^|\.)jsoc\d*\.stanford\.edu$', re.IGNORECASE)
_ORIGINAL = http.client.HTTPConnection.putrequest
_RESOLVE = socket.getaddrinfo
_thread_lock = threading.Lock()
_memory = []
_warned = False
_nrt = False


class RequestLimitExceeded(RuntimeError):
    """This request would exceed a machine-wide request limit."""


JsocLimitExceeded = RequestLimitExceeded  # the first name, when only JSOC was guarded


def ledger_path():
    override = os.environ.get('JSOC_GUARD_LEDGER')
    if override:
        return Path(override)
    # HELIODATA keeps its ledger with the collection state under the raw archive.
    return Path(os.environ.get('HELIODATA_ROOT_RAW') or 'D:/raw')/'manifests'/'jsoc-guard'/'requests.log'


def mark_nrt():
    """This process collects near-real-time data: it may use the share bulk work leaves free."""
    global _nrt
    _nrt = True


def _lock_byte(handle):
    if os.name == 'nt':
        import msvcrt
        msvcrt.locking(handle, msvcrt.LK_NBLCK, 1)
    else:
        import fcntl
        fcntl.flock(handle, fcntl.LOCK_EX | fcntl.LOCK_NB)


def _unlock_byte(handle):
    if os.name == 'nt':
        import msvcrt
        os.lseek(handle, 0, os.SEEK_SET)
        msvcrt.locking(handle, msvcrt.LK_UNLCK, 1)
    else:
        import fcntl
        fcntl.flock(handle, fcntl.LOCK_UN)


@contextmanager
def _ledger():
    """Hold the machine-wide lock; yields the ledger path. Raises OSError when it cannot be had."""
    path = ledger_path()
    with _thread_lock:
        path.parent.mkdir(parents=True, exist_ok=True)
        handle = os.open(path.with_name(path.name+'.lock'), os.O_RDWR | os.O_CREAT)
        try:
            deadline = time.monotonic()+LOCK_SECONDS
            while True:
                try:
                    os.lseek(handle, 0, os.SEEK_SET)
                    _lock_byte(handle)
                    break
                except OSError:
                    if time.monotonic() > deadline:
                        raise
                    time.sleep(0.02)
            try:
                yield path
            finally:
                _unlock_byte(handle)
        finally:
            os.close(handle)


def _read(path):
    """(time, key) rows of a ledger file; a torn line from a killed process is skipped."""
    try:
        text = path.read_text(encoding='ascii', errors='ignore')
    except FileNotFoundError:
        return []
    rows = []
    for line in text.splitlines():
        parts = line.split(' ', 1)
        try:
            rows.append((float(parts[0]), parts[1]))
        except (ValueError, IndexError):
            continue
    return rows


def _decide(rows, key, clock, same_url, url):
    """The slot this request may use among ``rows`` (the last 24 hours), or RequestLimitExceeded. Keys are
    '<host bucket>:<url hash>' (JSOC hosts share the bucket 'jsoc'); every limit but the per-URL one counts only the rows
    of the same bucket."""
    share = 1.0 if _nrt else BULK_SHARE
    bucket = key.split(':', 1)[0]
    rows = [row for row in rows if row[1].split(':', 1)[0] == bucket]
    same = sum(1 for at, k in rows if k == key and at > clock-3600)
    hour = sum(1 for at, _ in rows if at > clock-3600)
    day = sum(1 for at, _ in rows if at > clock-86400)
    if same_url and same >= SAME_URL_HOUR:
        raise RequestLimitExceeded(f'{same} requests for this URL in the last hour: {url}')
    if same_url and POLLED_URLS_PER_HOST is not None:
        counts, first = Counter(), {}
        for at, k in rows:
            if at > clock-POLL_SECONDS:
                counts[k] += 1
                first[k] = min(first.get(k, at), at)
        if counts[key] >= POLL_COUNT:
            # The URLs polled longest keep going (a collector's steady listings); those that joined last are refused.
            polled = sorted((first[k], k) for k, count in counts.items() if count >= POLL_COUNT)
            rank = next(index for index, (_, k) in enumerate(polled) if k == key)
            if rank >= POLLED_URLS_PER_HOST:
                raise RequestLimitExceeded(f'{len(polled)} URLs of {bucket} polled {POLL_COUNT} or more times in the last '
                                           f'{POLL_SECONDS/3600:g} hours; this one {counts[key]} times: {url}')
    if bucket != 'jsoc':
        if HOST_HOUR_LIMIT is not None and hour >= HOST_HOUR_LIMIT*share:
            raise RequestLimitExceeded(f'{hour} requests to {bucket} in the last hour: {url}')
        return clock  # other providers: their spacing is each collector's own
    if (HOUR_LIMIT is not None and hour >= HOUR_LIMIT*share) or (DAY_LIMIT is not None and day >= DAY_LIMIT*share):
        raise RequestLimitExceeded(f'{hour} JSOC requests in the last hour and {day} in the last day: {url}')
    return max(clock, max((at for at, _ in rows), default=0)+MIN_INTERVAL)


def _in_memory(key, clock, same_url, url):
    """The ledger cannot be used: keep the same limits for this process alone."""
    global _warned
    if not _warned:
        _warned = True
        print('request_guard: ledger unavailable, limiting this process only', file=sys.stderr)
    with _thread_lock:
        _memory[:] = [row for row in _memory if row[0] > clock-86400]
        slot = _decide(_memory, key, clock, same_url, url)
        _memory.append((slot, key))
    return slot


def admit(url, now=None, same_url=True):
    """Count one request for ``url``; returns once it may go, or raises RequestLimitExceeded.

    ``same_url=False`` skips the per-URL limit, for a connection whose URL is not known.
    """
    host = (urlsplit(url if '://' in url else 'http://'+url.split('connection:')[-1]).hostname or '').lower()
    bucket = 'jsoc' if JSOC_HOST.search(host) else host
    key = f"{bucket}:{hashlib.sha256(url.encode()).hexdigest()[:32]}"
    clock = time.time() if now is None else now
    try:
        with _ledger() as path:
            everything = _read(path)
            rows = [row for row in everything if row[0] > clock-86400]
            try:
                slot = _decide(rows, key, clock, same_url, url)
            except RequestLimitExceeded as error:
                with path.with_name(path.name+'.refused').open('a', encoding='utf-8') as refused:
                    refused.write(f"{clock} {url[:200]} | {str(error)[:200]}\n")
                raise
            if len(everything) > len(rows)+1000:
                temporary = path.with_name(path.name+'.part')
                temporary.write_text(''.join(f'{at} {k}\n' for at, k in rows), encoding='ascii')
                temporary.replace(path)
            with path.open('a', encoding='ascii') as ledger:
                ledger.write(f'{slot} {key}\n')
    except OSError:
        slot = _in_memory(key, clock, same_url, url)
    if now is None and slot > clock:
        time.sleep(slot-clock)
    return slot


def usage(now=None):
    """JSOC requests counted in the last hour and day, and refusals in the last day: ``refused_day`` for JSOC URLs,
    ``refused_other_day`` for every other provider (the per-URL limit). Raises OSError without a ledger."""
    clock = time.time() if now is None else now
    with _ledger() as path:
        rows = _read(path)
        try:
            refused = path.with_name(path.name+'.refused').read_text(encoding='utf-8', errors='ignore').splitlines()
        except FileNotFoundError:
            refused = []
    jsoc = other = 0
    for line in refused:
        at, _, text = line.partition(' ')
        try:
            if float(at) <= clock-86400:
                continue
        except ValueError:
            continue
        url = text.split(' | ', 1)[0]
        host = urlsplit(url if '://' in url else 'http://'+url).hostname or ''
        if JSOC_HOST.search(host):
            jsoc += 1
        else:
            other += 1
    jsoc_rows = [at for at, key in rows if key.split(':', 1)[0] == 'jsoc']
    return dict(hour=sum(1 for at in jsoc_rows if at > clock-3600), day=sum(1 for at in jsoc_rows if at > clock-86400),
                refused_day=jsoc, refused_other_day=other)


def _putrequest(self, method, url, *args, **kwargs):
    # HTTPS through a proxy names the host in the tunnel, plain HTTP through a proxy in the URL.
    host = getattr(self, '_tunnel_host', None) or (urlsplit(url).hostname if url.startswith('http') else None) or self.host
    # Every provider: one machine-wide count per URL; JSOC also spaced and capped. The local machine is not a provider.
    if host and (JSOC_HOST.search(host) or host not in ('localhost', '127.0.0.1', '::1')):
        admit(f'{host}{url}' if not url.startswith('http') else url)
    return _ORIGINAL(self, method, url, *args, **kwargs)


def _counted_per_request():
    """True when this lookup comes from http.client or urllib3, whose requests _putrequest counts."""
    frame = sys._getframe(2)
    while frame:
        if frame.f_globals.get('__name__', '').startswith(('http.client', 'urllib3')):
            return True
        frame = frame.f_back
    return False


def _getaddrinfo(host, *args, **kwargs):
    name = host.decode() if isinstance(host, bytes) else host
    if isinstance(name, str) and JSOC_HOST.search(name) and not _counted_per_request():
        admit(f'connection:{name}', same_url=False)
    return _RESOLVE(host, *args, **kwargs)


def install():
    http.client.HTTPConnection.putrequest = _putrequest
    socket.getaddrinfo = _getaddrinfo


install()
