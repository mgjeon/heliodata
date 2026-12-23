"""A long collection lets a waiting request go first, between two of its files."""
import functools
import json
import threading
import time

import pytest

from heliodata import collect, raw_catalog, sci_fetch

BASE = "https://spdf.gsfc.nasa.gov/pub/data/omni/"


@pytest.fixture(autouse=True)
def quick_locks(monkeypatch, tmp_path):
    monkeypatch.setattr(collect, "LOCKS", tmp_path / "locks")
    monkeypatch.setattr(collect, "TURN_S", 0.3)
    monkeypatch.setattr(collect, "one_at_a_time", functools.partial(collect.one_at_a_time, poll=0.02))


def until(condition):
    end = time.monotonic() + 10
    while not condition():
        assert time.monotonic() < end
        time.sleep(0.01)


def test_the_waiting_caller_goes_first_once_the_turn_is_over():
    events = []
    turn = ["waits", "long: waiting", "starts", "ends", "long: fetching"]

    def short():
        with collect.one_at_a_time("collect", "short", lambda _: events.append("waits")):
            events.append("starts")
            time.sleep(0.1)
            events.append("ends")

    with collect.one_at_a_time("collect", "long", lambda _: None) as let_others:
        def between_files():
            let_others(lambda phase: events.append(f"long: {phase}"))

        time.sleep(0.3)
        between_files()  # nobody waits: the long one keeps the lock
        assert events == []
        first = threading.Thread(target=short)
        first.start()
        until(lambda: events)
        between_files()
        assert events == turn
        assert json.loads((collect.LOCKS / "collect.holder.json").read_text("utf-8"))["by"] == "long"

        second = threading.Thread(target=short)
        second.start()
        until(lambda: len(events) > len(turn))
        between_files()  # its new turn has just begun
        assert events == [*turn, "waits"]
    second.join(5)
    assert events == [*turn, "waits", "starts", "ends"]


def test_a_request_gets_in_between_the_files_of_a_long_one(monkeypatch, _isolated_raw_archive):
    raw_catalog.connect(raw_catalog.database(_isolated_raw_archive)).close()
    fetched, codes = [], {}

    def fetch(kind, url, target):
        time.sleep(0.1)
        target.parent.mkdir(parents=True, exist_ok=True)
        target.write_text("sample")
        fetched.append(url.rsplit("/", 1)[1])

    monkeypatch.setattr(sci_fetch, "fetch_http", fetch)
    long = [f"long{n:02}.dat" for n in range(30)]

    def run(by, names):
        codes[by] = collect.main(["--by", by, "files", *(BASE + name for name in names)])

    first = threading.Thread(target=run, args=("phomap", long))
    first.start()
    until(lambda: fetched)
    second = threading.Thread(target=run, args=("merona", ["short.dat"]))
    second.start()
    second.join(20)
    assert codes == {"merona": 0} and len(fetched) < 31
    first.join(20)
    assert codes == {"merona": 0, "phomap": 0} and sorted(fetched) == [*long, "short.dat"]
