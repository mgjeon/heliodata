from concurrent.futures import ThreadPoolExecutor

from heliodata.nrt_bandwidth import Budget


def test_budget_is_shared_across_clients_and_priorities(tmp_path):
    first=Budget(tmp_path/'shared.sqlite3',rate=100)
    second=Budget(tmp_path/'shared.sqlite3',rate=100)
    assert first.try_reserve('a',3,50,100)
    assert not second.try_reserve('b',0,50,100.1)
    assert second.try_reserve('b',0,50,100.5)
    assert not first.try_reserve('c',3,50,100.6)


def test_continuous_eui_cannot_starve_open_jsoc_transfers(tmp_path):
    from heliodata.nrt_bandwidth import CHUNK, PRIORITIES

    budget = Budget(tmp_path/'budget.sqlite3')
    assert budget.try_reserve('init', 0, CHUNK, 100)
    served = dict.fromkeys(('eui', 'hmi', 'hmimap'), 0)
    for tick in range(51):
        now = 100 + tick * 0.02
        for source in served:
            rank = PRIORITIES[source]
            if budget.try_reserve(source, rank, CHUNK, now):
                served[source] += 1
                assert not budget.try_reserve(source, rank, CHUNK, now + 0.001)
    assert sum(served.values()) == 50
    assert min(served.values()) >= 8


def test_priority_waiters_preempt_low_priority_but_expire_on_crash(tmp_path):
    budget=Budget(tmp_path/'budget.sqlite3',rate=100)
    assert budget.try_reserve('busy',4,100,10)
    assert not budget.try_reserve('phi',0,10,10.1)
    assert not budget.try_reserve('eui',1,10,11)
    assert not budget.try_reserve('sta',2,10,11)
    assert not budget.try_reserve('hmi',3,10,11)
    assert not budget.try_reserve('aia',4,10,11)
    assert budget.try_reserve('phi',0,10,11)
    assert budget.try_reserve('eui',1,10,11.2)
    assert budget.try_reserve('sta',2,10,11.4)
    assert budget.try_reserve('aia',4,10,15)


def test_reboot_monotonic_clock_does_not_block_forever(tmp_path):
    budget=Budget(tmp_path/'budget.sqlite3')
    budget.connection().execute('UPDATE clock SET next=999999')
    assert budget.try_reserve('new-boot',0,8192,1)


def test_a_waiter_left_from_before_a_reboot_does_not_hold_the_queue(tmp_path):
    budget=Budget(tmp_path/'budget.sqlite3',rate=100)
    # Monotonic time before the reboot (19 days of uptime) is far ahead of the new boot's clock.
    budget.connection().execute("INSERT INTO waiters VALUES ('old-boot',0,1.67e6,1.67e6)")
    assert budget.try_reserve('aia',4,10,7000)
    assert budget.connection().execute("SELECT count(*) FROM waiters").fetchone()[0]==0


def test_simultaneous_database_creation_is_serialized(tmp_path):
    with ThreadPoolExecutor(4) as pool:
        budgets=list(pool.map(lambda _:Budget(tmp_path/'shared.sqlite3'),range(4)))
    assert len(budgets)==4


def test_existing_schema_can_open_while_another_process_holds_writer(tmp_path):
    first=Budget(tmp_path/'shared.sqlite3')
    first.connection().execute('BEGIN IMMEDIATE')
    try:
        with ThreadPoolExecutor(1) as pool:
            second=pool.submit(Budget,tmp_path/'shared.sqlite3').result(timeout=2)
        assert second.path==first.path
    finally:first.connection().execute('ROLLBACK')


def test_priority_order_matches_operations_policy():
    from heliodata.nrt_bandwidth import PRIORITIES
    # Disk images before maps; maps HMI > GONG > ADAPT.
    assert sorted(PRIORITIES,key=PRIORITIES.get)==['phi','eui','sta','hmi','aia','hmimap','gong','adapt']


def test_recent_maps_follow_recent_disks_and_precede_old_disks():
    from heliodata.nrt_bandwidth import priority_for
    assert priority_for('aia',True) < priority_for('hmimap',True) < priority_for('adapt',True) < priority_for('phi',False)
    assert priority_for('aia',False) < priority_for('hmimap',False)


def test_recent_transfers_of_any_source_precede_older_ones():
    from heliodata.nrt_bandwidth import _thread, priority_for, transfer_priority
    order = sorted([('aia', True), ('phi', False), ('eui', True), ('hmi', False)], key=lambda x: priority_for(*x))
    assert order == [('eui', True), ('aia', True), ('phi', False), ('hmi', False)]
    with transfer_priority(7):
        assert _thread.priority == 7
    assert getattr(_thread, 'priority', None) is None


def test_locked_pacing_database_delays_and_never_fails_a_transfer(tmp_path):
    import sqlite3
    budget=Budget(tmp_path/'budget.sqlite3',rate=10**9)
    reserve,calls=budget.try_reserve,[]
    def busy_once(*args):
        calls.append(args)
        if len(calls)==1:raise sqlite3.OperationalError('database is locked')
        return reserve(*args)
    budget.try_reserve=busy_once
    budget.wait('aia',10)
    assert len(calls)==2


def test_usage_batches_both_threads_by_wall_clock_second(tmp_path, monkeypatch):
    import os

    from heliodata import nrt_bandwidth

    budget = Budget(tmp_path/'budget.sqlite3')
    db = budget.connection()
    db.execute('INSERT INTO clients VALUES (?,?,?,?)', (os.getpid(), 'aia', 10, 10))
    now = [10.1]
    monkeypatch.setattr(nrt_bandwidth.time, 'time', lambda: now[0])
    trace = []
    db.set_trace_callback(trace.append)
    with ThreadPoolExecutor(2) as pool:
        list(pool.map(lambda _: budget.record('aia', 8), range(100)))
    now[0] = 11.1
    budget.record('aia', 10)
    assert db.execute('SELECT * FROM usage').fetchall() == []
    assert budget.flush_usage(db)
    assert db.execute('SELECT * FROM usage ORDER BY second').fetchall() == [(10, 'aia', 800), (11, 'aia', 10)]
    assert db.execute('SELECT heartbeat FROM clients').fetchone() == (11.1,)
    assert budget.flush_usage(db)
    assert trace.count('BEGIN IMMEDIATE') == trace.count('COMMIT') == 1


def test_busy_usage_flush_retries_without_losing_or_duplicating_bytes(tmp_path):
    import sqlite3
    from contextlib import closing

    budget = Budget(tmp_path/'budget.sqlite3')
    db = budget.connection()
    budget.record('aia', 10)
    with closing(sqlite3.connect(budget.path, isolation_level=None, timeout=0)) as telemetry:
        db.execute('BEGIN IMMEDIATE')
        try:
            assert not budget.flush_usage(telemetry)
        finally:
            db.execute('ROLLBACK')
        budget.record('aia', 20)
        assert budget.flush_usage(telemetry)
        assert budget.flush_usage(telemetry)
    assert db.execute('SELECT sum(bytes) FROM usage').fetchone() == (30,)
    assert budget.try_reserve('next', 0, 8192, 100)


def test_idle_usage_writer_flushes_periodically_and_on_normal_exit(tmp_path):
    import subprocess
    import sys

    path = tmp_path/'budget.sqlite3'
    subprocess.run([sys.executable, '-c', """
import sys
import time
from heliodata import nrt_bandwidth
nrt_bandwidth.USAGE_FLUSH_SECONDS = 0.05
budget = nrt_bandwidth.Budget(sys.argv[1])
budget.start_usage_writer()
budget.record('aia', 10)
deadline = time.monotonic() + 3
while budget.connection().execute('SELECT sum(bytes) FROM usage').fetchone() != (10,):
    assert time.monotonic() < deadline, 'idle usage was not flushed'
    time.sleep(0.02)
budget.record('aia', 20)
""", str(path)], check=True, timeout=10)
    assert Budget(path).connection().execute('SELECT sum(bytes) FROM usage').fetchone() == (30,)


def test_usage_writer_survives_a_connection_that_cannot_open_at_first(tmp_path, monkeypatch):
    import sqlite3
    import time

    from heliodata import nrt_bandwidth

    monkeypatch.setattr(nrt_bandwidth, 'USAGE_FLUSH_SECONDS', 0.01)
    budget = Budget(tmp_path/'budget.sqlite3')
    opened = budget.connection
    failures = [3]

    def connection(**options):
        if failures[0]:
            failures[0] -= 1
            raise sqlite3.OperationalError('database is locked')
        return opened(**options)

    monkeypatch.setattr(budget, 'connection', connection)
    budget.record('aia', 10)
    finish = budget.start_usage_writer()
    deadline = time.monotonic() + 5
    while opened().execute('SELECT sum(bytes) FROM usage').fetchone() != (10,):
        assert time.monotonic() < deadline, 'the usage writer stopped after failing to connect'
        time.sleep(0.01)
    finish()
    assert failures == [0]


def test_usage_writer_replaces_a_broken_connection_and_keeps_its_bytes(tmp_path, monkeypatch):
    """T09 recheck, medium 5: only a busy database keeps the connection; any other SQLite error replaces it."""
    import sqlite3
    import time

    import pytest

    from heliodata import nrt_bandwidth

    monkeypatch.setattr(nrt_bandwidth, 'USAGE_FLUSH_SECONDS', 0.01)
    budget = Budget(tmp_path/'budget.sqlite3')
    broken = sqlite3.connect(budget.path, isolation_level=None)
    broken.close()
    budget.record('aia', 10)
    with pytest.raises(sqlite3.ProgrammingError):
        budget.flush_usage(broken)
    assert sum(budget.usage.values()) == 10
    opened, handed, dropped = budget.connection, [], []
    discard = budget.discard_connection

    def connection(**options):
        handed.append(len(dropped))
        return broken if not dropped else opened(**options)

    def discard_connection():
        dropped.append(True)
        discard()

    monkeypatch.setattr(budget, 'connection', connection)
    monkeypatch.setattr(budget, 'discard_connection', discard_connection)
    finish = budget.start_usage_writer()
    deadline = time.monotonic()+5
    while opened().execute('SELECT sum(bytes) FROM usage').fetchone() != (10,):
        assert time.monotonic() < deadline, 'the usage writer kept the broken connection'
        time.sleep(0.01)
    finish()
    assert handed[0] == 0 and dropped


def test_unflushed_usage_older_than_the_display_window_is_dropped(tmp_path, monkeypatch):
    from heliodata import nrt_bandwidth

    budget = Budget(tmp_path/'budget.sqlite3')
    now = [1000.0]
    monkeypatch.setattr(nrt_bandwidth.time, 'time', lambda: now[0])
    for _ in range(2*nrt_bandwidth.USAGE_RETRY_SECONDS):
        budget.record('aia', 5)
        budget.record('aia', 5)
        now[0] += 1
    seconds = sorted(second for second, _ in budget.usage)
    assert len(seconds) == nrt_bandwidth.USAGE_RETRY_SECONDS+1
    assert seconds[0] == int(now[0])-1-nrt_bandwidth.USAGE_RETRY_SECONDS
    assert set(budget.usage.values()) == {10}


def test_pacing_database_does_not_sync_every_reservation(tmp_path):
    assert Budget(tmp_path/'budget.sqlite3').connection().execute('PRAGMA synchronous').fetchone()[0]==0


def test_requests_are_counted_but_never_wait_behind_higher_priorities(monkeypatch):
    import socket
    import ssl

    import heliodata.nrt_bandwidth as module

    class Fake:
        waits, records = [], []
        def connection(self):
            class Db:
                def execute(self,*args):return None
            return Db()
        def wait(self,source,size,deadline=None):self.waits.append(size)
        def record(self,source,size):self.records.append(size)
        def start_usage_writer(self):pass

    class Remote:
        is_loopback=False

    for owner,name in ((socket.socket,'recv'),(socket.socket,'recv_into'),(socket.socket,'send'),(socket.socket,'sendall'),
                       (ssl.SSLSocket,'read'),(ssl.SSLSocket,'write'),(ssl.SSLSocket,'send'),
                       (module.urllib.request.AbstractHTTPHandler,'do_open')):
        monkeypatch.setattr(owner,name,getattr(owner,name))
    monkeypatch.setattr(module,'_installed',None)
    monkeypatch.setattr(module,'Budget',Fake)
    monkeypatch.setattr(module.ipaddress,'ip_address',lambda address:Remote)
    module.install('adapt')
    left,right=socket.socketpair()
    try:
        left.sendall(b'request')
        assert left.send(b'!')==1
        assert Fake.waits==[] and Fake.records==[7,1]
        assert right.recv(8)==b'request!'
        assert len(Fake.waits)==1
    finally:
        left.close();right.close()
