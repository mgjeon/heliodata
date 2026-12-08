import time
from concurrent.futures import ThreadPoolExecutor

import pytest

from heliodata.locking import root_lock, waiting_root_lock


def test_artifact_consumer_waits_for_existing_producer(tmp_path):
    def consume():
        with waiting_root_lock(tmp_path, 'download', timeout=3):
            return (tmp_path/'receipt').read_text()
    with ThreadPoolExecutor(max_workers=1) as pool:
        with root_lock(tmp_path, 'download'):
            future = pool.submit(consume)
            time.sleep(.1)
            assert not future.done()
            (tmp_path/'receipt').write_text('verified')
        assert future.result(timeout=3) == 'verified'


def test_wait_timeout_does_not_steal_lock_and_body_errors_release_it(tmp_path):
    with (root_lock(tmp_path, 'download'), pytest.raises(RuntimeError, match='worker owns'),
          waiting_root_lock(tmp_path, 'download', timeout=0)):
        pytest.fail('stole the producer lock')
    with pytest.raises(ValueError, match='body failed'), waiting_root_lock(tmp_path, 'download'):
        raise ValueError('body failed')
    with root_lock(tmp_path, 'download'):
        pass
