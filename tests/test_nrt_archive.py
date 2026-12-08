from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timezone
import json
from pathlib import Path
from unittest.mock import Mock

from astropy.io import fits
import numpy as np
import pytest

from heliodata.nrt_archive import RawNRTArchive
from heliodata.files import sha256_file


OBSERVED = datetime(2026, 10, 1, 0, 15, 1, tzinfo=timezone.utc)


def test_default_archive_uses_configured_root_and_explicit_root_wins(tmp_path, monkeypatch):
    from heliodata import roots

    monkeypatch.setenv('HELIODATA_ROOT_RAW', str(tmp_path/'raw'))
    roots.roots.cache_clear()
    state = (tmp_path/'raw/manifests/phomap/nrt').resolve()
    assert RawNRTArchive().base in (state, state/'nrt')
    assert RawNRTArchive(tmp_path/'explicit').base == (tmp_path/'explicit').resolve()


def native(path, source='EUI', wave=174, *, value=1., epoch='2026-10-01T00:15:01', series='hmi.M_720s_nrt'):
    path.parent.mkdir(parents=True, exist_ok=True)
    header = fits.Header({'INSTRUME': 'HMI_COMBINED' if source == 'HMI' else 'SECCHI' if source == 'EUVI' else source,
        'DETECTOR': 'EUVI' if source == 'EUVI' else 'FSI' if source == 'EUI' else 'FDT' if source == 'PHI' else '',
        'WAVELNTH': wave, 'DATE-OBS': epoch, 'DATE-AVG': epoch, 'LEVEL':'LL02' if source=='PHI' else '',
        'CTYPE1': 'HPLN-TAN', 'CTYPE2': 'HPLT-TAN', 'CUNIT1': 'arcsec', 'CUNIT2': 'arcsec',
        'T_OBS': '2026.10.01_00:15:38_TAI', 'T_REC': '2026.10.01_00:15:00_TAI',
        'DRMS_ID': series+':123:magnetogram', 'QUALITY': 0x400})
    fits.PrimaryHDU(np.full((32, 32), value, dtype=np.float32), header).writeto(path)
    return sha256_file(path)


def eui_url(name, feed='lastDayFSI'):
    return f'https://data.observatory.be/science/solo/eui/{feed}/{name}'


def test_exact_directory_contract_and_invalid_channel(tmp_path):
    archive = RawNRTArchive(tmp_path)
    assert archive.channel_path('HMI', 'los') == tmp_path/'nrt/sdo/hmi/los'
    assert archive.channel_path('EUVI', '195') == tmp_path/'nrt/stereo-a/euvi/195'
    assert archive.channel_path('EUI', '304') == tmp_path/'nrt/solar-orbiter/eui/304'
    assert archive.channel_path('PHI', 'los') == tmp_path/'nrt/solar-orbiter/phi/los'
    with pytest.raises(ValueError):
        archive.channel_path('EUVI', '../171')


def test_import_preserves_source_and_original_filename_and_queries_inclusively(tmp_path):
    source = tmp_path/'legacy/solo_L2_eui-fsi174-image_20261001T001501_V00.fits'
    digest = native(source)
    archive = RawNRTArchive(tmp_path/'canonical')
    result = archive.import_file(source, source='EUI', channel='174', observed_at=OBSERVED,
        url=eui_url(source.name), sha256=digest, stream='eui-lastday')
    canonical = Path(result['canonical_file'])
    assert canonical.name == source.name
    assert canonical.parent == archive.channel_path('EUI', '174')
    assert source.is_file() and sha256_file(source) == sha256_file(canonical) == digest
    assert result['collected_at'] is None
    assert result['archived_at'] != result['observed_at']
    assert archive.query(OBSERVED, OBSERVED)[0]['sha256'] == digest
    receipt = json.loads(canonical.with_name(canonical.name+'.json').read_text())
    assert receipt['acquisition']['source_file'] == str(source)
    assert receipt['acquisition']['validated_native'] is True


def test_duplicate_sha_merges_day_week_provenance_without_extra_copy(tmp_path):
    source = tmp_path/'legacy/solo_L2_eui-fsi174-image_20261001T001501_V00.fits'
    digest = native(source)
    archive = RawNRTArchive(tmp_path/'canonical')
    first = archive.import_file(source, source='EUI', channel='174', observed_at=OBSERVED,
        url=eui_url(source.name), stream='eui-lastday')
    second = archive.import_file(source, source='EUI', channel='174', observed_at=OBSERVED,
        url=eui_url(source.name, 'lastWeekFSI'), stream='eui-lastweek')
    assert first['id'] == second['id']
    assert len(second['urls']) == len(second['acquisition_receipts']) == 2
    assert set(second['streams']) == {'eui-lastday', 'eui-lastweek'}
    assert len(list(archive.channel_path('EUI', '174').glob('*.fits'))) == 1
    assert len(archive.query(OBSERVED, OBSERVED)) == 1
    assert sha256_file(source) == digest


@pytest.mark.parametrize('canonical', [False, True])
def test_query_filters_source_before_decoding_observation_metadata(tmp_path, monkeypatch, canonical):
    archive = RawNRTArchive(tmp_path/'archive', canonical=canonical)
    eui = tmp_path/'solo_L2_eui-fsi174-image_20261001T001501_V00.fits'
    euvi = tmp_path/'20261001_001501_n7euA.fts'
    native(eui)
    native(euvi, source='EUVI', wave=195)
    archive.import_file(eui, source='EUI', channel='174', observed_at=OBSERVED,
        url=eui_url(eui.name), stream='eui-lastday')
    archive.import_file(euvi, source='EUVI', channel='195', observed_at=OBSERVED,
        url=f'https://stereo-ssc.nascom.nasa.gov/beacon/{euvi.name}', stream='beacon',
        metadata={'original_download_sha256': 'a'*64, 'transformation': 'lossless test'})

    owner, method = (archive.store, '_record_view') if canonical else (archive, '_decode')
    decode = Mock(wraps=getattr(owner, method))
    monkeypatch.setattr(owner, method, decode)
    assert [row['source'] for row in archive.query(OBSERVED, OBSERVED, source='euvi')] == ['EUVI']
    decode.assert_called_once()


def test_name_collision_keeps_both_immutable_versions(tmp_path):
    name = 'solo_L2_eui-fsi174-image_20261001T001501_V00.fits'
    a, b = tmp_path/'one'/name, tmp_path/'two'/name
    a_digest, b_digest = native(a, value=1.), native(b, value=2.)
    archive = RawNRTArchive(tmp_path/'canonical')
    first = archive.import_file(a, source='EUI', channel='174', observed_at=OBSERVED,
        url=eui_url(name), stream='eui-lastday')
    second = archive.import_file(b, source='EUI', channel='174', observed_at=OBSERVED,
        url=eui_url(name), stream='eui-lastday')
    assert second['name_collision'] is True
    assert first['file'] != second['file']
    assert sha256_file(Path(first['file'])) == a_digest
    assert sha256_file(Path(second['file'])) == b_digest
    assert len(archive.query(OBSERVED, OBSERVED)) == 2


def test_hmi_stable_filename_native_normalization_provenance_and_no_science(tmp_path):
    source = tmp_path/'legacy/magnetogram.fits'
    digest = native(source, source='HMI', wave=6173)
    archive = RawNRTArchive(tmp_path/'canonical')
    record = archive.import_file(source, source='HMI', channel='los', observed_at=OBSERVED,
        url='http://jsoc.stanford.edu/SUM8/D1/S00000/magnetogram.fits', stream='nrt', sha256=digest,
        metadata={'transformation': 'JSOC header normalization only', 'original_download_sha256': '1'*64})
    assert record['filename'] == 'hmi.M_720s_nrt_20261001T001501000000Z_123.fits'
    assert record['stored_representation'] == 'JSOC header normalization only'
    assert record['original_download_sha256'] != record['sha256']
    assert record['series'] == 'hmi.M_720s_nrt'
    assert source.is_file()
    with pytest.raises(ValueError, match='quality-valid'):
        archive.import_file(source, source='HMI', channel='los', observed_at=OBSERVED,
            url=None, stream='science')


def test_bad_sha_epoch_or_derived_cea_rejected_before_publication(tmp_path):
    source = tmp_path/'legacy/solo_L2_eui-fsi174-image_20261001T001501_V00.fits'
    native(source)
    archive = RawNRTArchive(tmp_path/'canonical')
    kwargs = dict(source='EUI', channel='174', observed_at=OBSERVED,
                  url=eui_url(source.name), stream='eui-lastday')
    with pytest.raises(ValueError, match='SHA'):
        archive.import_file(source, sha256='0'*64, **kwargs)
    with pytest.raises(ValueError, match='epoch'):
        archive.import_file(source, **dict(kwargs, observed_at='2026-10-01T01:15:01Z'))
    with fits.open(source, mode='update') as hdus:
        hdus[0].header['CTYPE1'] = 'CRLN-CEA'
    with pytest.raises(ValueError, match='helioprojective'):
        archive.import_file(source, **kwargs)
    assert not archive.catalog.exists()


def test_pre_october_original_remains_legacy_and_is_not_archived(tmp_path):
    source = tmp_path/'legacy/solo_L2_eui-fsi174-image_20260930T001501_V00.fits'
    native(source, epoch='2026-09-30T00:15:01')
    archive = RawNRTArchive(tmp_path/'canonical')
    with pytest.raises(ValueError, match='precedes'):
        archive.import_file(source, source='EUI', channel='174', observed_at='2026-09-30T00:15:01Z',
            url=eui_url(source.name), stream='eui-lastday')
    assert source.is_file()
    assert not archive.catalog.exists()


def test_concurrent_same_source_has_one_atomic_original_and_catalog_record(tmp_path):
    source = tmp_path/'legacy/solo_L2_eui-fsi174-image_20261001T001501_V00.fits'
    digest = native(source)
    archive = RawNRTArchive(tmp_path/'canonical')
    def publish(_):
        return archive.import_file(source, source='EUI', channel='174', observed_at=OBSERVED,
            url=eui_url(source.name), stream='eui-lastday')
    with ThreadPoolExecutor(max_workers=3) as pool:
        records = list(pool.map(publish, range(6)))
    assert len({row['id'] for row in records}) == 1
    assert len(archive.query(OBSERVED, OBSERVED)) == 1
    assert sha256_file(Path(records[0]['file'])) == digest
    assert not list(archive.directory.rglob('*.part'))


def test_phi_soar_exact_ll_repository_query_is_admitted_and_other_queries_rejected(tmp_path):
    from urllib.parse import urlencode
    name='solo_LL02_phi-fdt-blos_20261001T001501_V01C_0610017621.fits'
    source=tmp_path/name
    native(source,source='PHI',wave=6173)
    with fits.open(source,mode='update') as hdus:
        hdus[0].header['LEVEL']='LL02'
    archive=RawNRTArchive(tmp_path/'canonical')
    def url(table='v_ll_repository_file',filename=name):
        return 'https://soar.esac.esa.int/soar-sl-tap/data?'+urlencode({
            'retrieval_type':'PRODUCT','QUERY':f"SELECT filepath,filename FROM {table} WHERE filename='{filename}'"})
    archive.import_file(source,source='PHI',channel='los',observed_at=OBSERVED,url=url(),stream='low-latency')
    for invalid in [url('v_sc_repository_file'),url(filename='other.fits'),url().replace('soar.esac.esa.int','example.org')]:
        with pytest.raises(ValueError,match='PHI NRT requires'):
            archive.import_file(source,source='PHI',channel='los',observed_at=OBSERVED,url=invalid,stream='low-latency')


def test_mps_phi_ll_original_is_archived_and_old_soar_provenance_remains_immutable(tmp_path):
    name='solo_LL02_phi-fdt-blos_20261001T001501_V202610010837C_0610017621.fits'
    source=tmp_path/'legacy'/name
    digest=native(source,source='PHI',wave=6173)
    archive=RawNRTArchive(tmp_path/'canonical')
    soar='https://soar.esac.esa.int/soar-sl-tap/data?product_type=LOW_LATENCY&data_item_id=one'
    old=archive.import_file(source,source='PHI',channel='los',observed_at=OBSERVED,url=soar,stream='low-latency')
    mps='https://www2.mps.mpg.de/data/outgoing/valori/PHI_LL/2026-10-01/'+name
    direct=archive.import_file(source,source='PHI',channel='los',observed_at=OBSERVED,url=mps,
        stream='low-latency',sha256=digest,metadata={'provider':'MPS PHI_LL'})
    assert direct['id']==old['id']
    assert direct['urls']==[soar,mps]
    assert len(direct['acquisition_receipts'])==2
    assert archive.query(OBSERVED,OBSERVED)[0]['urls']==[soar,mps]
    assert source.is_file() and sha256_file(source)==sha256_file(Path(direct['file']))==digest


@pytest.mark.parametrize('detector,level',[('HRT','LL02'),('FDT','L2')])
def test_mps_phi_ll_requires_actual_fdt_ll02_header(tmp_path,detector,level):
    name='solo_LL02_phi-fdt-blos_20261001T001501_V202610010837C_0610017621.fits'
    source=tmp_path/'legacy'/name
    native(source,source='PHI',wave=6173)
    with fits.open(source,mode='update') as hdus:
        hdus[0].header['DETECTOR']=detector
        hdus[0].header['LEVEL']=level
    archive=RawNRTArchive(tmp_path/'canonical')
    mps='https://www2.mps.mpg.de/data/outgoing/valori/PHI_LL/2026-10-01/'+name
    with pytest.raises(ValueError,match='PHI_LL requires actual'):
        archive.import_file(source,source='PHI',channel='los',observed_at=OBSERVED,url=mps,stream='low-latency')
    assert not archive.catalog.exists()
