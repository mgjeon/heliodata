from datetime import UTC, datetime, timedelta

from heliodata.nrt_queue import Product, Queue, Runner

NOW = datetime(2026, 10, 26, 12, tzinfo=UTC)


class Fake(Product):
    keys = ('A', 'B')
    source = 'aia'
    settle = 3600

    def __init__(self, fail=()):
        self.listed, self.fetched, self.retained, self.fail = [], [], {'A:old-kept'}, set(fail)

    def scopes(self, start, now):
        return [('recent', now-timedelta(hours=1), now), ('old', start, start+timedelta(hours=1))]

    def list(self, scope, first, last, now):
        self.listed.append(scope)
        if scope == 'recent':
            return [('A', 'recent-1', (now-timedelta(minutes=30)).timestamp(), {}, False),
                    ('B', 'recent-2', (now-timedelta(minutes=10)).timestamp(), {}, False)]
        return [('A', 'old-kept', first.timestamp(), {}, False), ('A', 'old-new', (first+timedelta(minutes=5)).timestamp(), {}, False),
                ('B', 'old-gone', first.timestamp(), {}, True)]

    def done(self, key, item, payload):
        return f'{key}:{item}' in self.retained

    def download(self, key, item, payload):
        if item in self.fail:
            raise OSError('timed out')
        self.fetched.append(item); self.retained.add(f'{key}:{item}')


def runner(tmp_path, product):
    return Runner(product, NOW-timedelta(days=5), queue=Queue(tmp_path/'queue.sqlite3'), status=tmp_path/'status.json')


def test_runner_keeps_queue_and_bandwidth_under_explicit_state_root(tmp_path, monkeypatch):
    from heliodata import nrt_bandwidth, nrt_queue

    installed = []
    monkeypatch.setattr(nrt_bandwidth, 'install', lambda source, *, path: installed.append((source, path)))
    monkeypatch.setattr(nrt_queue, 'utc_now', lambda: NOW)
    worker = Runner(Fake(), NOW-timedelta(days=5), state_root=tmp_path)

    worker.run(watch=False)

    assert nrt_queue.queue_path(tmp_path).is_file()
    assert installed == [('aia', nrt_bandwidth.database_path(tmp_path))]


def test_listing_records_done_absent_and_settles_old_scopes(tmp_path, monkeypatch):
    import heliodata.nrt_queue as module
    monkeypatch.setattr(module, 'utc_now', lambda: NOW)
    product = Fake(); run = runner(tmp_path, product)
    run.list_once(); run.list_once()
    # The old scope ended long ago, so it is listed once; the recent one every pass.
    assert product.listed == ['recent', 'old', 'recent']
    progress = run.queue.progress()
    assert progress['A'] == {**progress['A'], 'done': 1, 'total': 3, 'absent': 0}
    assert (progress['B']['total'], progress['B']['absent']) == (1, 1)


def test_downloads_recent_first_then_newest_and_back_off_failures(tmp_path, monkeypatch):
    import heliodata.nrt_queue as module
    monkeypatch.setattr(module, 'utc_now', lambda: NOW)
    monkeypatch.setattr(module.time, 'time', lambda: NOW.timestamp())
    product = Fake(fail={'old-new'}); run = runner(tmp_path, product)
    run.list_once()
    while run.download_once():
        pass
    # Within one day first (newest first across both products), then older data.
    assert product.fetched == ['recent-2', 'recent-1']
    failed = run.queue.db().execute("SELECT state, attempts, next_try FROM items WHERE item='old-new'").fetchone()
    assert failed[0] == 'failed' and failed[1] == 1 and failed[2] > NOW.timestamp()
    assert run.queue.progress()['A']['done'] == 2 and run.state['errors'][-1]['candidate'] == 'old-new'


def test_relisting_keeps_progress_and_promotes_absent(tmp_path):
    queue = Queue(tmp_path/'queue.sqlite3')
    queue.add('A', 'x', 1.0, {'v': 1}, 'pending'); queue.finish('A', 'x', 'done')
    queue.add('A', 'x', 1.0, {'v': 2}, 'done')  # still held: progress kept
    queue.add('A', 'w', 1.0, {}, 'pending'); queue.finish('A', 'w', 'done')
    queue.add('A', 'w', 1.0, {}, 'pending')  # no longer held (moved aside, deleted): fetched again (2026-11-24)
    queue.add('A', 'y', 2.0, {}, 'absent'); queue.add('A', 'y', 2.0, {}, 'pending')
    states = dict(queue.db().execute('SELECT item, state FROM items').fetchall())
    assert states == {'x': 'done', 'w': 'pending', 'y': 'pending'}


def test_listing_cannot_reopen_an_item_downloaded_during_the_pass(tmp_path, monkeypatch):
    import heliodata.nrt_queue as module

    clock = [NOW.timestamp()]
    monkeypatch.setattr(module, 'utc_now', lambda: NOW)
    monkeypatch.setattr(module.time, 'time', lambda: clock[0])
    product = Fake()
    run = runner(tmp_path, product)
    run.queue.add('A', 'recent-1', clock[0], {}, 'pending')
    list_scope = product.list

    def list_while_item_finishes(scope, first, last, now):
        clock[0] += 1
        run.queue.finish('A', 'recent-1', 'done')
        return list_scope(scope, first, last, now)

    monkeypatch.setattr(product, 'list', list_while_item_finishes)
    run.list_once()
    state = run.queue.db().execute("SELECT state FROM items WHERE product='A' AND item='recent-1'").fetchone()
    assert state == ('done',)


def test_listed_product_without_candidates_reports_zero(tmp_path):
    queue = Queue(tmp_path/'queue.sqlite3')
    queue.record_scope('EUVI171', '20261026', settled=False, count=0)
    assert queue.progress()['EUVI171']['total'] == 0


def test_refused_status_replace_is_retried_without_stopping_collection(tmp_path, monkeypatch):
    import heliodata.nrt_queue as module
    monkeypatch.setattr(module, 'STATUS_RETRY_SECONDS', (0, 0, 0))
    replace, calls = module.Path.replace, []

    def refused_twice(self, target):
        calls.append(target)
        if len(calls) < 3:
            raise PermissionError(5, 'access denied')
        return replace(self, target)

    monkeypatch.setattr(module.Path, 'replace', refused_twice)
    run = runner(tmp_path, Fake())
    run.report(phase='listing')
    assert len(calls) == 3 and run.state['errors'] == []
    assert '"listing"' in run.status.read_text(encoding='utf-8')


def test_status_replace_that_stays_refused_is_recorded_and_not_raised(tmp_path, monkeypatch):
    import heliodata.nrt_queue as module
    monkeypatch.setattr(module, 'STATUS_RETRY_SECONDS', (0, 0))

    def refused(self, target):
        raise PermissionError(5, 'access denied')

    monkeypatch.setattr(module.Path, 'replace', refused)
    run = runner(tmp_path, Fake())
    run.report(phase='listing')
    assert [error['stage'] for error in run.state['errors']] == ['status']


def test_queue_waits_longer_and_syncs_less_on_the_usb_disk(tmp_path):
    db = Queue(tmp_path/'queue.sqlite3').db()
    assert db.execute('PRAGMA busy_timeout').fetchone()[0] == 120000
    assert db.execute('PRAGMA synchronous').fetchone()[0] == 1


def test_open_scope_is_not_relisted_before_its_wait(tmp_path):
    class Waiting(Fake):
        def relist_seconds(self, scope, first, last, now):
            return 3600 if scope == 'recent' else 0
    product = Waiting()
    run = runner(tmp_path, product)
    run.list_once()
    run.list_once()
    assert product.listed.count('recent') == 1


def test_a_withdrawn_feed_file_leaves_the_list_and_returns_only_from_a_current_feed(tmp_path, monkeypatch):
    from urllib.error import HTTPError

    import heliodata.nrt_queue as module
    monkeypatch.setattr(module.time, 'time', lambda: NOW.timestamp())

    class Feed(Fake):
        def unavailable(self, error):
            return getattr(error, 'code', None) == 404
        def download(self, key, item, payload):
            raise HTTPError(item, 404, 'Not Found', {}, None)

    run = runner(tmp_path, Feed())
    run.queue.add('A', 'gone', NOW.timestamp()-3*86400, {}, 'pending')
    run.download_once()
    assert run.queue.progress()['A'] == {**run.queue.progress()['A'], 'withdrawn': 1, 'total': 0, 'failed': 0}
    run.queue.add('A', 'gone', NOW.timestamp()-3*86400, {'in_feed': False}, 'pending')  # the discovery history: no retry
    run.queue.add('A', 'gone', NOW.timestamp()-3*86400, {}, 'absent')  # stays withdrawn
    assert run.queue.next(('A',), NOW.timestamp()) is None
    run.queue.add('A', 'gone', NOW.timestamp()-3*86400, {'in_feed': True}, 'pending')  # listed again by a feed
    assert run.queue.next(('A',), NOW.timestamp())[1] == 'gone'


def test_older_files_still_in_a_feed_come_first_oldest_first(tmp_path):
    queue, now = Queue(tmp_path/'queue.sqlite3'), NOW.timestamp()
    queue.add('A', 'recent', now-3600, {}, 'pending')
    queue.add('A', 'history', now-2*86400, {}, 'pending')
    queue.add('A', 'feed-young', now-3*86400, {'last_listed': now-60}, 'pending')
    queue.add('A', 'feed-old', now-6*86400, {'last_listed': now-60}, 'pending')
    order = []
    while (row := queue.next(('A',), now)):
        order.append(row[1]); queue.finish('A', row[1], 'done')
    assert order == ['recent', 'feed-old', 'feed-young', 'history']
