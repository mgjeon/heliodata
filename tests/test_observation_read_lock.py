import sqlite3
import threading
import time

from heliodata.observation_store import ObservationStore


def test_readonly_catalog_waits_for_short_exclusive_writer(tmp_path):
    store = ObservationStore(tmp_path)
    store.catalog.parent.mkdir(parents=True, exist_ok=True)
    writer = sqlite3.connect(store.catalog, check_same_thread=False)
    writer.execute('CREATE TABLE evidence(value TEXT)')
    writer.execute("INSERT INTO evidence VALUES ('exact payload')")
    writer.commit()
    writer.execute('BEGIN EXCLUSIVE')
    def release():
        time.sleep(2.3)
        writer.commit()
    thread = threading.Thread(target=release)
    thread.start()
    try:
        with store._connect(readonly=True) as reader:
            assert reader.execute('SELECT value FROM evidence').fetchone() == ('exact payload',)
            assert reader.execute('PRAGMA busy_timeout').fetchone()[0] == 120000
    finally:
        thread.join()
        writer.close()
