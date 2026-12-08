import gzip
import io
import json
import tarfile
from datetime import datetime, timezone
from pathlib import Path
from types import SimpleNamespace

import pytest
from astropy.io import fits

from heliodata import remote_products as remote
from heliodata.network_retry import transient


def test_short_http_fits_is_retryable_before_parsing(monkeypatch, tmp_path):
    response = io.BytesIO(b'truncated FITS')
    response.headers = {'Content-Length': '100'}
    monkeypatch.setattr(remote, 'urlopen', lambda *args, **kwargs: response)
    monkeypatch.setattr(fits, 'open', lambda *args, **kwargs: pytest.fail('parsed a short HTTP body'))
    path = tmp_path / 'map.fits.gz.incoming.part'

    with pytest.raises(remote.DownloadIntegrityError, match='expected 100, received 14') as error:
        remote._fetch_fits('https://example.test/map.fits.gz', path)

    assert transient(error.value)
    assert not list(tmp_path.iterdir())


@pytest.mark.parametrize('transport, headers', [
    ('http', None),
    ('http', {}),
    ('http', {'Content-Length': ' '}),
    ('http', {'Content-Length': 'not a number'}),
    ('http', {'Content-Length': '1_000'}),
    ('http', {'Content-Length': '1', 'Transfer-Encoding': 'gzip, Chunked'}),
    ('ftp', None),
])
def test_fits_retries_a_sharing_violation_after_closing_gzip(monkeypatch, tmp_path, transport, headers):
    fits_bytes = io.BytesIO()
    fits.PrimaryHDU(data=[[1.0, -1.0]]).writeto(fits_bytes)
    payload = gzip.compress(fits_bytes.getvalue())
    if transport == 'http':
        response = io.BytesIO(payload)
        response.headers = {'Content-Length': str(len(payload))} if headers is None else headers
        monkeypatch.setattr(remote, 'urlopen', lambda *args, **kwargs: response)
    else:
        client = SimpleNamespace(login=lambda: None, cwd=lambda folder: None, quit=lambda: None,
                                 retrbinary=lambda command, receive, blocksize: receive(payload))
        monkeypatch.setattr(remote.ftplib, 'FTP', lambda host, timeout: client)
    path = tmp_path / 'map.fits.gz.incoming.part'
    partial = path.with_name(path.name + '.part')
    partial.write_bytes(b'x' * (len(payload) + 100))
    opened, attempts, delays = [], [], []
    open_fits = fits.open
    replace = Path.replace

    def track_stream(stream, **kwargs):
        opened.append(stream)
        assert kwargs['memmap'] is False
        return open_fits(stream, **kwargs)

    def briefly_locked(source, target):
        assert source == partial and target == path
        assert opened and all(stream.closed for stream in opened)
        attempts.append(source)
        if len(attempts) <= 2:
            error = PermissionError('sharing violation')
            error.winerror = 32
            raise error
        return replace(source, target)

    monkeypatch.setattr(fits, 'open', track_stream)
    monkeypatch.setattr(Path, 'replace', briefly_locked)
    monkeypatch.setattr(remote.time, 'sleep', delays.append)

    scheme = 'https' if transport == 'http' else 'ftp'
    result = remote._fetch_ftp_fits(f'{scheme}://example.test/map.fits.gz', path)

    assert result['status'] == 'downloaded'
    assert path.read_bytes() == payload
    assert not partial.exists()
    assert len(attempts) == 3 and delays == [0.05, 0.1]


@pytest.mark.parametrize('winerror,expected_delays', [(32, [0.05, 0.1, 0.2]), (5, [])])
def test_replace_fits_propagates_the_last_permission_error(monkeypatch, tmp_path, winerror, expected_delays):
    errors, delays = [], []

    def denied(source, target):
        error = PermissionError(f'attempt {len(errors) + 1}')
        error.winerror = winerror
        errors.append(error)
        raise error

    monkeypatch.setattr(Path, 'replace', denied)
    monkeypatch.setattr(remote.time, 'sleep', delays.append)

    with pytest.raises(PermissionError) as failure:
        remote._replace_fits(tmp_path / 'map.fits.part', tmp_path / 'map.fits')

    assert delays == expected_delays
    assert len(errors) == len(expected_delays) + 1
    assert failure.value is errors[-1]


def test_phi_search_selects_nearest_active_latest_record(monkeypatch):
    payload = {
        "metadata": [{"name": name} for name in ("data_item_id", "begin_time", "end_time", "filename")],
        "data": [
            ["later", "2022-03-08T07:10:00", "2022-03-08T07:11:00", "later.fits"],
            ["nearest", "2022-03-08T07:00:09", "2022-03-08T07:01:00", "nearest.fits"],
        ],
    }
    monkeypatch.setattr(remote, "_read_json", lambda _: payload)
    result = remote.search_phi_disk(datetime(2022, 3, 8, 7, tzinfo=timezone.utc))
    assert result["selected"]["data_item_id"] == "nearest"
    assert result["candidate_count"] == 2
    assert "is_active%3D%27True%27" in result["query_url"]


def test_soar_tar_extracts_only_requested_fits(monkeypatch, tmp_path):
    fits_bytes = io.BytesIO()
    fits.PrimaryHDU(data=[[1.0, -1.0]]).writeto(fits_bytes)
    archive_bytes = io.BytesIO()
    with tarfile.open(fileobj=archive_bytes, mode="w") as archive:
        for name, content in (("unexpected.txt", b"ignored"), ("nested/target.fits", fits_bytes.getvalue())):
            info = tarfile.TarInfo(name)
            info.size = len(content)
            archive.addfile(info, io.BytesIO(content))
    monkeypatch.setattr(remote, "urlopen", lambda *_args, **_kwargs: io.BytesIO(archive_bytes.getvalue()))
    destination = tmp_path / "target.fits"
    result = remote._fetch_soar_fits("https://example.test", destination)
    assert result["status"] == "downloaded"
    with fits.open(destination) as hdus:
        assert hdus[0].data.shape == (1, 2)
    assert not (tmp_path / "unexpected.txt").exists()


def test_gong_synoptic_selects_mqs_for_requested_rotation(monkeypatch):
    page = b'<a href="/data/magmap/QR/mqs/202203/mrmqs220321t0344c2255_000.fits.gz">x</a>'
    monkeypatch.setattr(remote, "urlopen", lambda *_args, **_kwargs: io.BytesIO(page))
    result = remote.search_gong_synoptic(2255)
    assert result["candidate_count"] == 1
    assert result["selected_url"].endswith("c2255_000.fits.gz")


def test_gong_hourly_family_selects_nearest_archive_record(monkeypatch):
    page = b"""
    <a href="mrzqs220308t0604c2255_290.fits.gz">old</a>
    <a href="mrzqs220308t0704c2255_290.fits.gz">near</a>
    """
    monkeypatch.setattr(remote, "urlopen", lambda *_args, **_kwargs: io.BytesIO(page))
    result = remote.search_gong_synoptic_family("gong-zqs", datetime(2022, 3, 8, 7, tzinfo=timezone.utc))
    assert result["selected"]["name"] == "mrzqs220308t0704c2255_290.fits.gz"
    assert result["selected"]["cr"] == 2255


def test_gong_disk_selects_nearest_nso_direct_mrbzi(monkeypatch):
    page = b"""
    <a href="mrbzi220308t0659.fits.gz">near</a>
    <a href="mrbzi220308t0714.fits.gz">far</a>
    """
    monkeypatch.setattr(remote, "urlopen", lambda *_args, **_kwargs: io.BytesIO(page))
    result = remote.search_gong_disk(datetime(2022, 3, 8, 7, tzinfo=timezone.utc))
    assert result["provider"] == "NSO/GONG"
    assert result["selected"]["name"] == "mrbzi220308t0659.fits.gz"
    assert result["selected"]["url"].endswith("/oDM/bzi/202203/mrbzi220308/mrbzi220308t0659.fits.gz")
    assert "VSO" not in json.dumps(result)


def test_gong_integral_zpc_rewrites_standard_cr_url_to_ftp_archive(monkeypatch):
    monkeypatch.setattr(
        remote,
        "search_gong_synoptic",
        lambda cr: {"cr": cr, "selected_url": "https://gong.nso.edu/data/magmap/QR/mqs/202203/mrmqs220321/mrmqs220321t0344c2255_000.fits.gz"},
    )
    result = remote.search_gong_integral_zpc(2255)
    assert result["product"] == "mrnqs"
    assert result["selected_url"].startswith("ftp://gong2.nso.edu/mnt/oQR/nqs/")
    assert result["selected_url"].endswith("mrnqs220321t0344c2255_000.fits.gz")


def test_partial_held_by_a_rejected_fits_does_not_replace_the_download_error(tmp_path, monkeypatch):
    import gc
    from pathlib import Path
    import heliodata.remote_products as module
    partial, calls, collected = tmp_path/'map.fits.part', [], []
    partial.write_bytes(b'x')
    unlink = Path.unlink

    def held_once(self, missing_ok=False):
        calls.append(self)
        if len(calls) == 1:
            raise PermissionError(32, 'in use')
        return unlink(self, missing_ok=missing_ok)

    monkeypatch.setattr(module.Path, 'unlink', held_once)
    monkeypatch.setattr(gc, 'collect', lambda: collected.append(1))
    module._discard_partial(partial)
    assert len(calls) == 2 and collected == [1] and not partial.exists()


def test_partial_that_stays_held_is_left_for_the_next_attempt(tmp_path, monkeypatch):
    from pathlib import Path
    import heliodata.remote_products as module

    def held(self, missing_ok=False):
        raise PermissionError(32, 'in use')

    monkeypatch.setattr(module.Path, 'unlink', held)
    module._discard_partial(tmp_path/'map.fits.part')
