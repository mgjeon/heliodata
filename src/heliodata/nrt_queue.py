"""Separate NRT listing from prioritized downloading through one shared queue.

Listing runs per product and independently builds the complete candidate list
from the collection start to now, one scope (UTC hour or day, or a rolling
feed) at a time. A scope listed once well after it ended is settled and never
listed again; newer scopes are relisted every cycle.

Downloading takes each product's pending candidates newest first. Every
transfer runs at arbiter priority ``priority_for(source, recent)`` so, across
all collector processes, observations within one day of now come first in
product order (PHI-FDT > EUI-FSI > EUVI > HMI > AIA), then all older ones in
the same order. Progress per product is done / listed (absent and withdrawn excluded).
A listed file the provider then no longer serves (HTTP 404/410, JSOC NoDataDirectory: found, then
inaccessible) is withdrawn: it can no longer be fetched, so like an empty slot (absent) it leaves the
list, and is pending again only when a current listing shows it, not from a discovery history (payload
``in_feed`` false). Among older candidates, files still in a feed come first, oldest first,
as they leave the feed soonest.
Listing requests go before every download (``listing_requests``), so a
collector's listing is not starved by another collector's backlog, and each
listing request has a whole-request time limit.
"""
import json
import os
import re
import sqlite3
import threading
import time
import traceback
from datetime import UTC, datetime
from pathlib import Path

from . import nrt_queue_metrics
from .roots import roots


def queue_path(root):
    return root / "manifests/operations/nrt-queue/queue.sqlite3"


class RootRefused(ValueError):
    """An NRT state root that must not be used; nothing was created under it."""


class RootMissing(RootRefused):
    """The NRT state root is not an existing directory."""


REFUSED_ROOTS = ('E:\\',)  # AISFM training data and checkpoint copy only (user instruction Q96)


def _within(path, root):
    path, root = (os.path.normcase(re.sub(r'^[/\\]{2}[?.][/\\]', '', str(value))).rstrip('\\/') for value in (path, root))
    return path == root or path.startswith(root+os.sep)


def refused_location(path):
    """The refused root (E:) that `path` lies on, as written or as the file system resolves it, else None.

    The nearest existing ancestor (a junction or symbolic link included, also a dangling one) is resolved, so a
    folder that only leads to E: counts as E:. A path written on E: is refused without touching it."""
    path = Path(os.path.abspath(os.fspath(path)))
    for root in REFUSED_ROOTS:
        if _within(path, root):
            return root
    existing = path
    while not os.path.lexists(existing):
        if existing.parent == existing:
            return None
        existing = existing.parent
    resolved = Path(os.path.realpath(existing)).joinpath(path.relative_to(existing))
    for root in REFUSED_ROOTS:
        if _within(resolved, root):
            return root
    return None


def checked_root(root, *, new=False):
    """`root` made absolute and normalized, or RootRefused before any queue, lock or status folder is created.

    Used by the queue maintenance steps (heliodata.nrt_queue_maintenance). Refused: a root on E: (AISFM training data
    only, user instruction Q96), also through a junction or link (refused_location); a legacy spelling
    (D:/phomap/nrt) of a state root that now lives elsewhere (heliodata.data_roots.resolve); a root that is not an
    existing directory; and, unless `new`, a root without a queue."""
    from . import data_roots

    path = Path(os.path.abspath(os.fspath(root)))
    refused = refused_location(path)
    if refused:
        raise RootRefused(f'NRT root {path} is on {refused}, which holds only the AISFM training data and checkpoint copy')
    resolved = Path(os.path.abspath(data_roots.resolve(path)))
    if os.path.normcase(str(resolved)) != os.path.normcase(str(path)):
        raise RootRefused(f'NRT root {path} is the legacy spelling of {resolved}, the state root now in use; use that')
    if not path.is_dir():
        raise RootMissing(f'NRT root {path} is missing (not an existing directory); it is not created')
    if not new and not queue_path(path).is_file():
        raise RootRefused(f'NRT root {path} has no queue ({queue_path(path)}); pass the existing state root')
    return path


QUEUE = queue_path(roots().collection("nrt"))
RECENT_SECONDS = 86400
STATES = ('pending', 'done', 'failed', 'absent', 'withdrawn')
IN_FEED_SECONDS = 6*3600  # a payload last_listed this recently is still in its rolling feed
STATUS_RETRY_SECONDS = (0.05, 0.1, 0.2, 0.5, 1, 2)


def utc_now():
    return datetime.now(UTC)


class Queue:
    """SQLite queue shared by all collector processes (WAL, short transactions)."""
    def __init__(self, path=QUEUE):
        self.path = Path(path)
        self.path.parent.mkdir(parents=True, exist_ok=True)
        self.local = threading.local()
        nrt_queue_metrics.initialize(self.db())

    def db(self):
        if not hasattr(self.local, 'db'):
            db = sqlite3.connect(self.path, timeout=120, isolation_level=None)
            db.execute('PRAGMA busy_timeout=120000')
            if db.execute('PRAGMA journal_mode').fetchone()[0].lower() != 'wal':
                db.execute('PRAGMA journal_mode=WAL')
            # WAL stays consistent without a sync per commit; the next listing restores a lost update.
            db.execute('PRAGMA synchronous=NORMAL')
            self.local.db = db
        return self.local.db

    def settled(self, product):
        return {scope for scope, in self.db().execute('SELECT scope FROM scopes WHERE product=? AND settled=1', (product,))}

    def listed_at(self, product):
        return dict(self.db().execute('SELECT scope, listed FROM scopes WHERE product=? AND error IS NULL', (product,)))

    def record_scope(self, product, scope, *, settled, count=None, error=None):
        self.db().execute('INSERT OR REPLACE INTO scopes VALUES (?,?,?,?,?,?)',
                          (product, scope, time.time(), int(settled), count, error))

    def add(self, product, item, observed, payload, state):
        self.add_many([(product, item, observed, payload, state)])

    def add_many(self, rows, *, listing_started=None):
        """Insert listed candidates in one transaction; keep progress of known items, refresh payloads."""
        db = self.db()
        db.execute('BEGIN IMMEDIATE')
        try:
            for product, item, observed, payload, state in rows:
                row = db.execute('SELECT state, coalesce(updated, 0) FROM items WHERE product=? AND item=?', (product, item)).fetchone()
                if row is None:
                    db.execute('INSERT INTO items (product,item,observed,payload,state,updated) VALUES (?,?,?,?,?,?)',
                               (product, item, observed, json.dumps(payload), state, time.time()))
                elif row[0] != 'done':
                    # A later listing may promote an absent slot or settle a pending one as done; a withdrawn file
                    # is pending again only when a current feed lists it (not from the discovery history).
                    new = (state if state == 'done' or row[0] == 'absent' else
                           state if row[0] == 'withdrawn' and state == 'pending' and (payload or {}).get('in_feed', True)
                           else row[0])
                    db.execute('UPDATE items SET observed=?, payload=?, state=?, updated=? WHERE product=? AND item=?',
                               (observed, json.dumps(payload), new, time.time(), product, item))
                elif state == 'pending' and (listing_started is None or row[1] < listing_started):
                    # A listing can see that an older download is gone. It cannot invalidate a download that
                    # finished after the listing started and was missing from its retained-file snapshot.
                    db.execute("UPDATE items SET observed=?, payload=?, state='pending', attempts=0, next_try=0, error=NULL, "
                               "updated=? WHERE product=? AND item=?", (observed, json.dumps(payload), time.time(), product, item))
            db.execute('COMMIT')
        except BaseException:
            db.execute('ROLLBACK')
            raise

    def next(self, products, now):
        """Next due candidate of these products: within one day first (newest first), then files still in a rolling
        feed (oldest first: they leave it soonest), then the rest newest first."""
        marks = ','.join('?'*len(products))
        feed = "coalesce(json_extract(payload,'$.last_listed'),0)>=?"
        row = self.db().execute(
            f"SELECT product, item, observed, payload FROM items WHERE product IN ({marks}) AND state IN ('pending','failed') "
            f"AND next_try<=? ORDER BY (observed>=?) DESC, ({feed}) DESC, "
            f"CASE WHEN observed<? AND {feed} THEN observed ELSE -observed END LIMIT 1",
            (*products, now, now-RECENT_SECONDS, now-IN_FEED_SECONDS, now-RECENT_SECONDS, now-IN_FEED_SECONDS)).fetchone()
        return row and (row[0], row[1], row[2], json.loads(row[3]))

    def finish(self, product, item, state, error=None):
        db = self.db()
        if state == 'failed':
            attempts = (db.execute('SELECT attempts FROM items WHERE product=? AND item=?', (product, item)).fetchone() or [0])[0]+1
            # Back off failed transfers: 1, 2, 4 ... minutes, at most six hours.
            db.execute('UPDATE items SET state=?, attempts=?, error=?, next_try=?, updated=? WHERE product=? AND item=?',
                       (state, attempts, error, time.time()+min(21600, 60*2**min(attempts-1, 20)), time.time(), product, item))
        else:
            db.execute('UPDATE items SET state=?, error=?, updated=? WHERE product=? AND item=?',
                       (state, error, time.time(), product, item))

    def progress(self, products=None):
        return read_progress(self.path, products=products)


def read_progress(path=QUEUE, *, products=None):
    """Per-product progress for viewers, from a read-only connection; {} before the first listing."""
    if not Path(path).exists():
        return {}
    with nrt_queue_metrics.read_snapshot(path, timeout=10) as db:
        return nrt_queue_metrics.progress(db, products)


class PartialListing(Exception):
    """Raised by Product.list when only some of a scope's queries succeeded: the rows found are queued, the scope
    stays unsettled (listed again next cycle) and the errors are listing errors in the status."""
    def __init__(self, rows, errors):
        super().__init__('; '.join(map(str, errors)) or 'partial listing')
        self.rows, self.errors = rows, errors


class Product:
    """One collector's listing and download contract; subclasses own provider details."""
    keys = ()          # viewer product keys this adapter lists
    source = None      # bandwidth class in heliodata.nrt_bandwidth.PRIORITIES
    settle = 86400     # a scope listed this long after it ended is final

    def scopes(self, start, now):
        """[(scope id, scope start, scope end)] newest first."""
        raise NotImplementedError

    def list(self, scope, start, end, now):
        """[(product key, item id, observed epoch, payload, absent)]; raise on query failure, PartialListing when
        only some queries failed."""
        raise NotImplementedError

    def relist_seconds(self, scope, first, last, now):
        """Minimum seconds between listings of an open scope; 0 lists it every cycle."""
        return 0

    def refresh(self):
        """Reload local retention state before a listing pass."""

    def done(self, key, item, payload):
        raise NotImplementedError

    def download(self, key, item, payload):
        """Fetch, validate and register one candidate; raise on failure."""
        raise NotImplementedError

    def unavailable(self, error):
        """True when a download error proves the source has no such file."""
        return False


class Runner:
    def __init__(self, product, start, *, queue=None, interval=300, status=None, state_root=None):
        self.product, self.start, self.interval = product, start, interval
        self.queue = queue or (Queue(queue_path(state_root)) if state_root is not None else Queue())
        self.state_root = state_root
        self.status = Path(status) if status else None
        self.state = dict(status='running', phase='starting', errors=[], downloaded=0, listed_scopes=0)
        self.lock = threading.Lock()

    def report(self, **values):
        with self.lock:
            self.state.update(values, utc=utc_now().isoformat(), updated_utc=utc_now().isoformat())
            self.state['errors'] = self.state['errors'][-50:]
            if self.status:
                self.status.parent.mkdir(parents=True, exist_ok=True)
                temporary = self.status.with_suffix('.tmp')
                temporary.write_text(json.dumps(self.state, indent=2, default=str), encoding='utf-8')
                self.publish_status(temporary)

    def publish_status(self, temporary):
        # Another process holding status.json open makes Windows refuse the replace. The next
        # report rewrites the file, so a status write never stops listing or downloading.
        for delay in STATUS_RETRY_SECONDS:
            try:
                temporary.replace(self.status)
                return
            except PermissionError as exc:
                failure = exc
            time.sleep(delay)
        self.state['errors'].append(dict(stage='status', error=str(failure), at=utc_now().isoformat()))

    def error(self, stage, error, **detail):
        with self.lock:
            self.state['errors'].append(dict(stage=stage, error=str(error), at=utc_now().isoformat(), **detail))

    def list_once(self):
        from .nrt_bandwidth import listing_requests
        from .vpn_route import with_vpn_fallback
        now = utc_now()
        listing_started = time.time()
        product = self.product
        settled = set.intersection(*(self.queue.settled(key) for key in product.keys)) if product.keys else set()
        product.refresh()
        listed = 0
        # A scope counts as listed only when every key of the product has a clean listing.
        checked = [self.queue.listed_at(key) for key in product.keys]
        # Only this (listing) thread: the download thread keeps priority_for(source, recent).
        with listing_requests():
            for scope, first, last in product.scopes(self.start, now):
                if scope in settled:
                    continue
                wait = product.relist_seconds(scope, first, last, now)
                if wait and all(scope in seen and time.time()-seen[scope] < wait for seen in checked):
                    continue
                self.report(phase='listing', activity=dict(stage='listing', scope=scope))
                final = (now-last).total_seconds() >= product.settle
                partial = None
                try:
                    # Each scope has its own allowance of cut requests (LISTING_CUTS_PER_SCOPE).
                    with listing_requests():
                        rows = with_vpn_fallback(product.list, scope, first, last, now)
                except PartialListing as exc:
                    rows, partial = exc.rows, exc
                except Exception as exc:  # noqa: BLE001 (recorded or retried; one bad item must not stop the cycle)
                    self.error('listing', exc, scope=scope)
                    for key in product.keys:
                        self.queue.record_scope(key, scope, settled=False, error=str(exc))
                    continue
                self.queue.add_many([(key, item, observed, payload,
                                      'absent' if absent else 'done' if product.done(key, item, payload) else 'pending')
                                     for key, item, observed, payload, absent in rows], listing_started=listing_started)
                if partial is not None:
                    self.error('listing', partial, scope=scope, partial=True)
                for key in product.keys:
                    self.queue.record_scope(key, scope, settled=final and partial is None, count=sum(r[0] == key for r in rows),
                                            error=None if partial is None else str(partial))
                listed += partial is None
        self.report(listed_scopes=self.state['listed_scopes']+listed, last_listing=utc_now().isoformat())

    def download_once(self):
        """Download the next due candidate; False when nothing is due."""
        from .nrt_bandwidth import priority_for, transfer_priority
        from .vpn_route import with_vpn_fallback
        now = time.time()
        chosen = self.queue.next(self.product.keys, now)
        if not chosen:
            return False
        key, item, observed, payload = chosen
        recent = observed >= now-RECENT_SECONDS
        try:
            if self.product.done(key, item, payload):
                self.queue.finish(key, item, 'done')
                return True
            self.report(phase='download', activity=dict(stage='download', product=key, item=item))
            with transfer_priority(priority_for(self.product.source, recent)):
                with_vpn_fallback(self.product.download, key, item, payload)
            self.queue.finish(key, item, 'done')
            with self.lock:
                self.state['downloaded'] += 1
            self.report(phase='collecting', activity=None, last_download=utc_now().isoformat())
        except Exception as exc:  # noqa: BLE001 (recorded or retried; one bad item must not stop the cycle)
            state = 'withdrawn' if self.product.unavailable(exc) else 'failed'
            self.queue.finish(key, item, state, f'{type(exc).__name__}: {exc}')
            if state == 'failed':
                self.error('download', exc, product=key, candidate=item)
            self.report(phase='collecting', activity=None)
        return True

    def download_loop(self, stop):
        # One downloader per collector keeps archive registration serial, as before.
        while not stop.is_set():
            try:
                if not self.download_once():
                    stop.wait(30)
            except Exception as exc:  # noqa: BLE001 (recorded or retried; one bad item must not stop the cycle)
                self.error('download', exc, trace=traceback.format_exc()[-800:])
                stop.wait(30)

    def run(self, watch=True):
        from .nrt_bandwidth import database_path, install
        install(self.product.source, path=database_path(self.state_root) if self.state_root is not None else None)
        # Know what is already retained before any download starts.
        self.product.refresh()
        if not watch:
            self.list_once()
            while self.download_once():
                pass
            return self.state
        stop = threading.Event()
        worker = threading.Thread(target=self.download_loop, args=(stop,), daemon=True, name='download')
        worker.start()
        try:
            while True:
                try:
                    self.list_once()
                except Exception as exc:  # noqa: BLE001 (recorded or retried; one bad item must not stop the cycle)
                    self.error('listing', exc, trace=traceback.format_exc()[-800:])
                self.report(phase='collecting', progress=self.queue.progress(self.product.keys))
                time.sleep(self.interval)
        finally:
            stop.set()
