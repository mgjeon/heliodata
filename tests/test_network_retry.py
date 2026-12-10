from urllib.error import HTTPError

import pytest

from heliodata.network_retry import retry_network


def test_sqlite_busy_retries_without_retrying_other_sql_errors(monkeypatch):
    import sqlite3
    monkeypatch.setattr('heliodata.network_retry.time.sleep',lambda seconds:None)
    calls=[]
    def write():
        calls.append(1)
        if len(calls)<3:raise sqlite3.OperationalError('database is locked')
        return 'saved'
    assert retry_network(write)=='saved' and len(calls)==3
    with pytest.raises(sqlite3.OperationalError,match='no such table'):
        retry_network(lambda:(_ for _ in ()).throw(sqlite3.OperationalError('no such table')))


def test_busy_preparation_is_retried_but_other_runtime_errors_are_not(monkeypatch):
    monkeypatch.setattr('heliodata.network_retry.time.sleep',lambda seconds:None)
    calls=[]
    def prepare():
        calls.append(1)
        if len(calls)<3:raise RuntimeError('Another PHOMAP prepare-abc worker owns lock')
        return 'prepared'
    assert retry_network(prepare)=='prepared' and len(calls)==3
    with pytest.raises(RuntimeError,match='invalid image'):
        retry_network(lambda:(_ for _ in ()).throw(RuntimeError('invalid image')))


def test_transient_connections_retry_until_success(monkeypatch):
    sleeps=[];calls=[]
    monkeypatch.setattr('heliodata.network_retry.time.sleep',sleeps.append)
    def operation():
        calls.append(1)
        if len(calls)<4:raise ConnectionResetError('remote disconnected')
        return 'received'
    assert retry_network(operation)=='received'
    assert len(calls)==4 and sleeps==[1,2,4]


def test_not_found_is_not_misrepresented_as_transient(monkeypatch):
    monkeypatch.setattr('heliodata.network_retry.time.sleep',lambda seconds:pytest.fail('retrying definitive HTTP 404'))
    with pytest.raises(HTTPError):retry_network(lambda:(_ for _ in ()).throw(HTTPError('url',404,'missing',{},None)))


def test_failed_immediate_attempts_return_error_for_persistent_owner_queue(monkeypatch):
    calls=[];monkeypatch.setattr('heliodata.network_retry.time.sleep',lambda seconds:None)
    def broken():calls.append(1);raise TimeoutError('timed out')
    with pytest.raises(TimeoutError):retry_network(broken)
    assert len(calls)==4
