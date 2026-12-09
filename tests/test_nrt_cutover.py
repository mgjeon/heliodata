"""New NRT originals land at their rawarchive.layout path under the archive and are found there again (the cutover of
2026-11-11, without a switch since 2026-11-24)."""
from datetime import datetime, timezone
import gzip
import io
import json
from pathlib import Path

from astropy.io import fits
import numpy as np
import pytest

from heliodata import nrt_cutover, raw_moves
from heliodata.archive import initialize
from heliodata.data_roots import initialize_source
from heliodata.nrt_archive import RawNRTArchive

OBSERVED = datetime(2026, 10, 1, 0, 15, 1, tzinfo=timezone.utc)
EUI = 'solo_L2_eui-fsi174-image_20261001T001501_V00.fits'
PHI = 'solo_LL02_phi-fdt-blos_20261001T001501_V202610011029C_0610017621.fits'
EUVI = '20261001_001501_n7euA.fts'


@pytest.fixture
def roots(tmp_path, monkeypatch):
    archive = tmp_path / 'raw'
    monkeypatch.setattr(raw_moves, 'ARCHIVE', archive)
    monkeypatch.setattr(raw_moves, 'RECHECK_SECONDS', 0.0)
    product = initialize(tmp_path / 'products')
    nrt = initialize_source(tmp_path / 'nrt', 'nrt', product)
    return archive, nrt


def switch_on(archive):
    """The archive's manifests folder; the cutover needs no switch file any more."""
    archive.joinpath('manifests').mkdir(parents=True, exist_ok=True)


def native(path, source, wave, value=1.0):
    path.parent.mkdir(parents=True, exist_ok=True)
    epoch = OBSERVED.strftime('%Y-%m-%dT%H:%M:%S')
    header = fits.Header({'INSTRUME': {'EUVI': 'SECCHI'}.get(source, source),
                          'DETECTOR': {'EUVI': 'EUVI', 'EUI': 'FSI', 'PHI': 'FDT'}[source], 'WAVELNTH': wave,
                          'DATE-OBS': epoch, 'DATE-AVG': epoch, 'LEVEL': 'LL02' if source == 'PHI' else '',
                          'CTYPE1': 'HPLN-TAN', 'CTYPE2': 'HPLT-TAN', 'CUNIT1': 'arcsec', 'CUNIT2': 'arcsec'})
    fits.PrimaryHDU(np.full((32, 32), value, dtype=np.float32), header).writeto(path)
    return path


def imports(archive_root, staging):
    """Import one EUI, PHI and EUVI original the way the three collectors do."""
    store = RawNRTArchive(archive_root, min_time='2026-10-01T00:00:00Z')
    out = {}
    out['EUI'] = store.import_file(native(staging / EUI, 'EUI', 174), source='EUI', channel='174', observed_at=OBSERVED,
                                   url='https://data.observatory.be/science/solo/eui/lastDayFSI/' + EUI, stream='eui-lastday', filename=EUI)
    out['PHI'] = store.import_file(native(staging / PHI, 'PHI', 6173), source='PHI', channel='los', observed_at=OBSERVED,
                                   url='https://soar.esac.esa.int/soar-sl-tap/data?product_type=LOW_LATENCY&data_item_id=x',
                                   stream='low-latency', filename=PHI)
    out['EUVI'] = store.import_file(native(staging / EUVI, 'EUVI', 195), source='EUVI', channel='195', observed_at=OBSERVED,
                                    url='https://stereo-ssc.nascom.nasa.gov/pub/beacon/ahead/secchi/img/euvi/20261001/' + EUVI,
                                    stream='beacon', filename=EUVI)
    return store, out




def test_with_the_switch_new_catalogued_originals_land_at_the_layout_path_and_are_found(roots, tmp_path):
    archive, nrt = roots
    switch_on(archive)
    store, out = imports(nrt, tmp_path / 'staging')
    expected = {'EUI': archive / 'nrt/so/eui/L2/fsi174-image/sidc-V00/2026/10/01' / EUI,
                'PHI': archive / 'nrt/so/phi/LL02/blos/mps/2026/10/01' / PHI,
                'EUVI': archive / 'nrt/sta/euvi/L0/195/ssc/2026/10/01' / EUVI}
    for source, path in expected.items():
        assert Path(out[source]['file']) == path and path.is_file()
    assert not any((nrt / 'so').rglob('*.fits')) and not any((nrt / 'sta').rglob('*.fts'))
    # The catalog still records them, and the collectors' retained sets (EUI by existing file, PHI and EUVI by name/URL) see them.
    rows = {r['source']: r for r in store.query(OBSERVED, OBSERVED)}
    assert {s: Path(r['file']) for s, r in rows.items()} == expected
    assert all(Path(r['file']).is_file() for r in rows.values())
    # Importing the same bytes again (the other EUI feed) keeps one copy.
    again = store.import_file(native(tmp_path / 'again' / EUI, 'EUI', 174), source='EUI', channel='174', observed_at=OBSERVED,
                              url='https://data.observatory.be/science/solo/eui/lastWeekFSI/' + EUI, stream='eui-lastweek', filename=EUI)
    assert Path(again['file']) == expected['EUI'] and len(list(archive.rglob('*.fits'))) == 2


class FakeRaw:
    """The HMI owner's transfer: writes the bytes and saves receipts, as heliodata.sdo_nrt does."""
    def acquire(self, payload, partial, provider, base):
        partial.write_bytes(b'hmi')
        return {'sha256': 'x', 'bytes': 3}, 'https://jsoc1.stanford.edu' + payload['segment']['storage_path'], {'provider': provider}

    def attach_keywords(self, path, payload, primary, recnum, series):
        self.attached = (series, primary, recnum)
        return {'sha256': 'x', 'bytes': 3, 'raw_sha256': 'x'}

    def save(self, path, value):
        path.write_text(json.dumps(value), encoding='utf-8')

    def now(self):
        return '2026-10-07T02:00:00+00:00'


def hmi_payload(series, segment, keywords, rotation=None):
    payload = {'series': series, 'keywords': keywords, 'observed_utc': '2026-10-07T01:35:59+00:00',
               'segment': {'name': segment, 'storage_path': f'/SUM8/D2045190911/S00000/{segment}.fits'}}
    if rotation is not None:
        payload['carrington_rotation'] = rotation
    return payload


@pytest.mark.parametrize('kind,series,segment,keywords,rotation,relative', [
    ('HMI', 'hmi.m_720s_nrt', 'magnetogram', {'T_REC': '2026.10.07_01:36:00.000000_TAI'}, None,
     'nrt/sdo/hmi/M_720s_nrt/jsoc/2026/10/07/hmi.M_720s_nrt.691305.magnetogram.fits'),
    ('HMIMap', 'hmi.synoptic_mr_720s_nrt', 'synopMr', {'CAR_ROT': '2313'}, 2313,
     'map/hmi/synoptic_mr_720s_nrt/CR2313/hmi.synoptic_mr_720s_nrt.691305.synopMr.fits'),
    ('HMIMap', 'hmi.mrdailysynframe_720s_nrt', 'data', {'T_REC': '2026.10.22_20:24:00.000000_TAI'}, None,
     'map/hmi/mrdailysynframe_720s_nrt/2026/10/22/hmi.mrdailysynframe_720s_nrt.691305.data.fits'),
])
def test_hmi_originals_go_to_the_archive_and_their_receipts_stay(roots, tmp_path, monkeypatch, kind, series, segment, keywords,
                                                                  rotation, relative):
    from heliodata import nrt_products
    archive, nrt = roots
    product = getattr(nrt_products, kind)(nrt / 'sdo')
    product.raw = FakeRaw()
    monkeypatch.setattr(product, 'recnum', lambda payload: 691305)
    monkeypatch.setattr(product, 'structure', lambda series: ([segment], 'T_REC'))
    payload, item2 = hmi_payload(series, segment, keywords, rotation), 'cd' + '0' * 62
    switch_on(archive)
    assert not product.done('HMI', item2, payload)
    product.download('HMI', item2, payload)
    canonical, receipt = archive / relative, product.path(payload, item2).with_suffix('.fits.json')
    assert canonical.read_bytes() == b'hmi' and not product.path(payload, item2).exists()
    assert json.loads(receipt.read_text())['file'] == str(canonical)
    assert product.done('HMI', item2, payload)


def test_an_hmi_record_jsoc_no_longer_lists_keeps_the_old_path(roots, monkeypatch):
    from heliodata.nrt_products import HMI
    archive, nrt = roots
    switch_on(archive)
    product = HMI(nrt / 'sdo')
    product.raw = FakeRaw()
    monkeypatch.setattr(product, 'recnum', lambda payload: None)
    monkeypatch.setattr(product, 'structure', lambda series: (['magnetogram'], 'T_REC, CAMERA'))
    payload, item = hmi_payload('hmi.m_720s_nrt', 'magnetogram', {'T_REC': '2026.10.07_01:36:00.000000_TAI'}), 'ef' + '0' * 62
    product.download('HMI', item, payload)
    assert product.path(payload, item).is_file() and product.done('HMI', item, payload)
    assert product.raw.attached == ('hmi.M_720s_nrt', 'T_REC, CAMERA', None)  # keywords are attached even without DRMS_ID


def compressed_map(header=None):
    fits_bytes = io.BytesIO()
    fits.PrimaryHDU(np.zeros((4, 8), np.float32), header).writeto(fits_bytes)
    return gzip.compress(fits_bytes.getvalue())


def test_gong_and_adapt_maps_go_to_the_archive(roots, monkeypatch):
    from heliodata import remote_products
    from heliodata.nrt_products import ADAPT, GONG
    archive, nrt = roots

    def fetch(url, path):
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_bytes(compressed_map(fits.Header({'CTYPE1': 'CRLN-CEA'})))
        return {'sha256': 'x', 'size_bytes': path.stat().st_size}

    monkeypatch.setattr(remote_products, '_fetch_ftp_fits', fetch)
    switch_on(archive)
    cases = [(GONG(nrt), 'gong-zqs', 'mrzqs261026t0944c2317_259.fits.gz', 'map/gong/mrzqs/2026/10/26'),
             (ADAPT(nrt), 'adapt-hmi', 'adapt40311_03k012_202610260000_i00005600n1.fts.gz', 'map/adapt/hmi/2026/10/26')]
    for product, key, name, folder in cases:
        payload = {'urls': ['https://example.invalid/' + name], 'observed_utc': '2026-10-26T09:44:00+00:00'}
        assert not product.done(key, name, payload)
        product.download(key, name, payload)
        legacy = product.path(key, name)
        assert (archive / folder / name).is_file() and not legacy.exists()
        assert json.loads(legacy.with_name(name + '.json').read_text())['file'] == str(archive / folder / name)
        assert product.done(key, name, payload)


@pytest.mark.parametrize('canonical_exists', [False, True])
def test_adapt_hmi_phi_cleans_staging_with_or_without_a_canonical_map(roots, monkeypatch, canonical_exists):
    from heliodata import remote_products
    from heliodata.nrt_products import ADAPT

    archive, nrt = roots
    switch_on(archive)
    product = ADAPT(nrt)
    key, name = 'adapt-hmi-phi', 'adapt40i11_045012_202611270800_i00010000n1.fts.gz'
    path = archive / 'map/adapt/hmi-phi-nrt/2026/11/27' / name
    incoming = path.with_name(name + '.incoming.part')
    partial = incoming.with_name(incoming.name + '.part')
    path.parent.mkdir(parents=True)
    payload = compressed_map()
    if canonical_exists:
        path.write_bytes(payload)
        incoming.write_bytes(b'old staging file')
    else:
        incoming.write_bytes(payload)
    partial.write_bytes(b'old interrupted transfer')
    monkeypatch.setattr(remote_products, 'urlopen', lambda *a, **kw: pytest.fail('redownloaded staged FITS'))

    product.download(key, name, {'urls': ['https://example.invalid/' + name],
                                 'observed_utc': '2026-11-27T08:00:00+00:00'})

    assert path.read_bytes() == payload and product.done(key, name, {})
    assert not incoming.exists() and not partial.exists()


def test_aia_retained_minutes_find_originals_at_the_layout_path(roots):
    from heliodata.aia_hmi_retention import retained_minutes
    archive, nrt = roots
    root = nrt / 'sdo/aia/hmi-matched'
    name = 'AIA20261001_001200_0171.fits'
    receipt = root / 'matched/171' / (name + '.json')
    receipt.parent.mkdir(parents=True)
    receipt.write_text('{}', encoding='utf-8')
    canonical = archive / 'nrt/sdo/aia/synoptic/171/jsoc/2026/10/01' / name
    canonical.parent.mkdir(parents=True)
    canonical.write_bytes(b'aia')
    minute = int(datetime(2026, 10, 1, 0, 12, tzinfo=timezone.utc).timestamp() // 60)
    switch_on(archive)
    assert nrt_cutover.aia(name) == canonical
    assert minute in retained_minutes(root)['171']


def test_an_original_rawarchive_moved_is_held(roots):
    archive, nrt = roots
    old = nrt / 'map/gong/gong-zqs/20261026/x.fits.gz'
    new = archive / 'map/gong/mrzqs/2026/10/26/x.fits.gz'
    new.parent.mkdir(parents=True)
    new.write_bytes(b'x')
    log = archive / 'manifests/moves.jsonl'
    log.parent.mkdir(parents=True)
    log.write_text(json.dumps({'source': str(old), 'target': str(new), 'outcome': 'renamed', 'dry_run': False}) + '\n', encoding='utf-8')
    assert nrt_cutover.held(old) and not nrt_cutover.held(nrt / 'elsewhere.fits')


def test_new_nrt_originals_go_under_f_nrt_and_held_ones_stay_on_d(tmp_path, monkeypatch):
    archive = tmp_path / 'raw'
    monkeypatch.setattr(raw_moves, 'ARCHIVE', archive)
    relative = 'nrt/sdo/aia/synoptic/171/jsoc/2026/12/09/AIA20261209_101200_0171.fits'
    on_d = archive.joinpath(*relative.split('/'))
    assert nrt_cutover.place(relative) == on_d  # no f-nrt junction: everything stays on D:
    (archive / nrt_cutover.F_NRT).mkdir(parents=True)
    assert nrt_cutover.place(relative) == archive / nrt_cutover.F_NRT / Path(*relative.split('/'))
    on_d.parent.mkdir(parents=True)
    on_d.write_bytes(b'held')
    assert nrt_cutover.place(relative) == on_d
    assert nrt_cutover.place('sci/sdo/x.fits') == archive / 'sci/sdo/x.fits'
