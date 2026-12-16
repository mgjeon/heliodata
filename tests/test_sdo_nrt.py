"""Raw archive validation must decode FITS and detect changed bytes."""

import numpy as np
import pytest
from astropy.io import fits

from heliodata import sdo_nrt as collector


def test_raw_validation_preserves_bytes_and_detects_change(tmp_path):
    path = tmp_path / 'raw.fits'
    fits.HDUList([fits.PrimaryHDU(), fits.CompImageHDU(np.ones((16, 16)))]).writeto(path)
    original = path.read_bytes()
    result = collector.validate(path)
    assert path.read_bytes() == original
    assert result['bytes'] == len(original)
    with fits.open(path, mode='update') as hdus:
        hdus[1].data[0, 0] = 2
    assert collector.validate(path)['sha256'] != result['sha256']


def test_non_fits_is_rejected(tmp_path):
    path = tmp_path / 'error.fits'
    path.write_text('<html>server error</html>')
    with pytest.raises(OSError):
        collector.validate(path)


def test_utc_start_converts_to_tai():
    assert collector.jsoc._utc_iso_to_jsoc_tai('2026-10-01T00:00:00+00:00') == '2026.10.01_00:00:37_TAI'




def test_medoc_requires_same_storage_unit(monkeypatch):
    class Response:
        url = 'https://idoc-medoc.ias.u-psud.fr/query'
        def raise_for_status(self):
            pass
        def json(self):
            return {'success': True, 'total': 1, 'data': [{
                'series_name': 'hmi.m_720s_nrt', 't_rec_index': '1479121',
                'sunum': '999', 'ias_location': '/SUM26/D999/S00000'}]}
    monkeypatch.setattr(collector.requests, 'get', lambda *a, **k: Response())
    item = {'series': collector.SERIES[0], 'keywords': {'T_REC_index': '1479121'},
            'segment': {'name': 'magnetogram', 'storage_path': '/SUM8/D2043109902/S00000/magnetogram.fits'}}
    with pytest.raises(ValueError, match='identity mismatch'):
        collector.medoc_source(item)


def test_medoc_ranges_reassemble_every_byte(tmp_path):
    import threading
    from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
    payload = bytes(range(256)) * 129
    class Handler(BaseHTTPRequestHandler):
        def do_GET(self):
            start, end = map(int, self.headers['Range'].removeprefix('bytes=').split('-'))
            self.send_response(206)
            self.send_header('Content-Range', f'bytes {start}-{end}/{len(payload)}')
            self.send_header('Last-Modified', 'Thu, 01 Oct 2026 02:00:15 GMT')
            self.send_header('Content-Length', str(end - start + 1))
            self.end_headers()
            self.wfile.write(payload[start:end + 1])
        def log_message(self, *args):
            pass
    server = ThreadingHTTPServer(('127.0.0.1', 0), Handler)
    thread = threading.Thread(target=server.serve_forever)
    thread.start()
    path = tmp_path / 'native.part'
    try:
        collector.download_medoc(f'http://127.0.0.1:{server.server_port}/native', path, chunk_bytes=4096)
        assert path.read_bytes() == payload
    finally:
        server.shutdown()
        thread.join()
        server.server_close()




def test_auto_uses_medoc_only_after_jsoc_transport_failure(tmp_path, monkeypatch):
    from urllib.error import URLError
    monkeypatch.setattr(collector.time, 'sleep', lambda _: None)
    calls = []
    def offline(*args, **kwargs):
        calls.append('JSOC')
        raise URLError('offline')
    def mirror(item):
        calls.append('MEDOC')
        return 'https://mirror/native', {'provider': 'MEDOC'}
    monkeypatch.setattr(collector, 'urlopen', offline)
    monkeypatch.setattr(collector, 'medoc_source', mirror)
    monkeypatch.setattr(collector, 'download_medoc', lambda u, p: fits.PrimaryHDU(np.ones((8, 8))).writeto(p))
    item = {'series': collector.SERIES[0], 'segment': {'storage_path': '/SUM/native.fits'}}
    _result, _url, source = collector.acquire(item, tmp_path / 'raw.part', 'auto', 'https://jsoc1.stanford.edu')
    assert calls == ['JSOC'] * 3 + ['MEDOC']
    assert source['provider'] == 'MEDOC'
    assert len(source['fallback_from_jsoc']) == 3


def test_short_jsoc_response_reports_transfer_sizes_and_time(tmp_path, monkeypatch):
    import io
    response = io.BytesIO(b'abc')
    response.headers = {'Content-Length': '10'}
    monkeypatch.setattr(collector, 'urlopen', lambda *a, **k: response)
    with pytest.raises(ValueError, match='Incomplete JSOC segment.*received=3 expected=10 elapsed='):
        collector.acquire({'segment': {'storage_path': '/SUM/raw'}}, tmp_path / 'raw.part', 'jsoc', 'https://jsoc1.stanford.edu')


def test_auto_does_not_mask_corrupt_jsoc_fits(tmp_path, monkeypatch):
    import io
    monkeypatch.setattr(collector, 'urlopen', lambda *a, **k: io.BytesIO(b'corrupt'))
    monkeypatch.setattr(collector, 'medoc_source', lambda _: pytest.fail('Must not mask corrupt source'))
    with pytest.raises(OSError):
        collector.acquire({'series': collector.SERIES[0], 'segment': {'storage_path': '/SUM/raw'}},
                          tmp_path / 'raw.part', 'auto', 'https://jsoc1.stanford.edu')


def test_auto_uses_jsoc_without_contacting_medoc(tmp_path, monkeypatch):
    import io
    data = io.BytesIO()
    fits.PrimaryHDU(np.ones((8, 8))).writeto(data)
    monkeypatch.setattr(collector, 'urlopen', lambda *a, **k: io.BytesIO(data.getvalue()))
    monkeypatch.setattr(collector, 'medoc_source', lambda _: pytest.fail('JSOC is healthy'))
    _result, _url, source = collector.acquire(
        {'series': collector.SERIES[0], 'segment': {'storage_path': '/SUM/raw'}},
        tmp_path / 'raw.part', 'auto', 'https://jsoc1.stanford.edu')
    assert source['provider'] == 'JSOC'


def test_auto_does_not_substitute_unsupported_map_series(tmp_path, monkeypatch):
    from urllib.error import URLError
    monkeypatch.setattr(collector.time, 'sleep', lambda _: None)
    def offline(*args, **kwargs):
        raise URLError('offline')
    monkeypatch.setattr(collector, 'urlopen', offline)
    monkeypatch.setattr(collector, 'medoc_source', lambda _: pytest.fail('Unsupported mirror series'))
    with pytest.raises(URLError):
        collector.acquire({'series': collector.SERIES[1], 'segment': {'storage_path': '/SUM/raw'}},
                          tmp_path / 'raw.part', 'auto', 'https://jsoc1.stanford.edu')


def test_jsoc_provider_stays_on_jsoc_during_an_outage(tmp_path, monkeypatch):
    from urllib.error import URLError
    monkeypatch.setattr(collector.time, 'sleep', lambda _: None)
    def offline(*args, **kwargs):
        raise URLError('offline')
    monkeypatch.setattr(collector, 'urlopen', offline)
    monkeypatch.setattr(collector, 'medoc_source', lambda _: pytest.fail('MEDOC is opt-in'))
    with pytest.raises(URLError):
        collector.acquire({'series': collector.SERIES[0], 'segment': {'storage_path': '/SUM/raw'}},
                          tmp_path / 'raw.part', 'jsoc', 'https://jsoc1.stanford.edu')


def test_hmi_collector_defaults_to_jsoc(tmp_path):
    from heliodata.nrt_products import HMI
    assert HMI(tmp_path).provider == 'jsoc'
    assert HMI(tmp_path, provider='auto').provider == 'auto'


def test_segments_are_stored_with_their_drms_keywords(monkeypatch, tmp_path):
    """A SUMS segment holds only the array; the stored file carries the record's keywords like a JSOC export."""
    types = {'T_REC': 'time', 'T_OBS': 'time', 'CRPIX1': 'float', 'CDELT1': 'float', 'CTYPE1': 'string', 'QUALITY': 'int',
             'BUNIT': 'string', 'CAR_ROT': 'int', 'DATE': 'time'}
    struct = {'keywords': [{'name': k, 'type': t} for k, t in types.items()], 'segments': []}
    monkeypatch.setitem(collector.jsoc._SERIES_STRUCT, 'hmi.m_720s_nrt', struct)
    monkeypatch.setitem(collector.jsoc._SERIES_STRUCT, 'hmi.synoptic_mr_720s_nrt', struct)
    data = np.arange(256, dtype=np.float32).reshape(16, 16)
    compressed = tmp_path / 'magnetogram.fits'
    fits.HDUList([fits.PrimaryHDU(), fits.CompImageHDU(data)]).writeto(compressed)
    raw_sha = collector.jsoc._sha256_file(compressed)
    item = {'series': 'hmi.m_720s_nrt', 'segment': {'name': 'magnetogram'},
            'keywords': {'T_REC': '2026.11.11_15:00:00_TAI', 'T_OBS': '2026.11.11_14:59:18.02_TAI', 'CRPIX1': '8.5',
                         'CDELT1': '0.504', 'CTYPE1': 'HPLN-TAN', 'QUALITY': '0x00000000', 'BUNIT': 'Gauss', 'T_REC_index': '1234'}}
    result = collector.attach_keywords(compressed, item, 'T_REC, CAMERA', recnum=695570, series='hmi.M_720s_nrt')
    with fits.open(compressed) as hdus:
        header = hdus[1].header
        assert np.array_equal(hdus[1].data, data)
    assert header['T_OBS'] == '2026.11.11_14:59:18.020_TAI' and header['CRPIX1'] == 8.5 and header['CTYPE1'] == 'HPLN-TAN'
    assert header['DRMS_ID'] == 'hmi.M_720s_nrt:695570:magnetogram' and header['RECNUM'] == 695570 and 'T_REC_index' not in header
    assert result['raw_sha256'] == raw_sha and result['sha256'] == collector.jsoc._sha256_file(compressed) != raw_sha
    assert result['header_keywords'] == 'jsoc-export-v2'

    plain = tmp_path / 'synopMr.fits'
    fits.PrimaryHDU(data).writeto(plain)
    item = {'series': 'hmi.synoptic_mr_720s_nrt', 'segment': {'name': 'synopMr'},
            'keywords': {'CAR_ROT': '2317', 'CTYPE1': 'CRLN-CEA', 'DATE': '2026-11-10T00:00:00Z'}}
    result = collector.attach_keywords(plain, item, 'CAR_ROT')
    with fits.open(plain) as hdus:
        assert hdus[0].header['CAR_ROT'] == 2317 and hdus[0].header['CTYPE1'] == 'CRLN-CEA' and 'DRMS_ID' not in hdus[0].header
        assert np.array_equal(hdus[0].data, data)
    assert result['header_keywords'] == 'jsoc-keywords-no-recnum-v2'
    assert not (tmp_path / 'synopMr.fits.keywords').exists()
