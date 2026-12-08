from datetime import datetime, timezone
from hashlib import sha256
import io

import pytest

from heliodata import phi_ll


BASE = phi_ll.ARCHIVE_URL
DAY = BASE+'2026-10-01/'
NAME = 'solo_LL02_phi-fdt-blos_20261001T064503_V202610010837C_0610017621.fits'


def test_legacy_fdt_magnetogram_requires_matching_independent_headers():
    header={'DETECTOR':'FDT Magnetogram','INSTRUME':'PHI',
            'TELESCOP':'SOLO/PHI/FDT','LEVEL':'LL02'}
    assert phi_ll.native_phi_detector(header)=='FDT'
    for key,value in [('INSTRUME','EUI'),('TELESCOP','SOLO/PHI/HRT'),('LEVEL','L2')]:
        assert phi_ll.native_phi_detector({**header,key:value})!='FDT'
    assert phi_ll.native_phi_detector({'DETECTOR':'FDT'})=='FDT'


def server(monkeypatch, *, index=None, listing=None):
    bodies = {BASE: index or '<a href="2026-09-30/">old</a><a href="2026-10-01/">day</a><a href="2026-10-06/">future</a>',
              DAY: listing or '<a href="'+NAME+'">original</a>'}
    calls = []
    def open_url(url, **kwargs):
        calls.append(url)
        value = bodies[url]
        if isinstance(value, Exception):
            raise value
        return io.BytesIO(value.encode('utf-8'))
    monkeypatch.setattr(phi_ll, 'urlopen', open_url)
    return calls, bodies


def discover():
    return phi_ll.discover_phi_ll('2026-10-01T00:00:00Z', '2026-10-01T23:59:59Z')


def test_actual_href_date_and_native_fdt_only_with_raw_index_hash_receipts(monkeypatch):
    excluded = NAME.replace('-blos_', '-icnt_')
    hrt = NAME.replace('-fdt-', '-hrt-')
    # Verbatim filename shape observed on MPS' 2026-10-04 directory.
    calls, bodies = server(monkeypatch, listing=''.join(f'<a href="{name}">{name}</a>' for name in (NAME, excluded, hrt)))
    result = discover()
    assert result['status'] == 'completed'
    assert calls == [BASE, DAY]
    assert len(result['records']) == 1
    row = result['records'][0]
    assert row['url'] == DAY+NAME
    assert row['nominal_time'] == '2026-10-01T06:45:03+00:00'
    assert row['detector'] == 'FDT' and row['level'] == 'LL02'
    assert row['identifier'] == '0610017621'
    assert row['listing_sha256'] == sha256(bodies[DAY].encode()).hexdigest()
    assert row['index_sha256'] == sha256(bodies[BASE].encode()).hexdigest()
    assert result['sources'][0]['raw_text'] == bodies[BASE]
    assert result['sources'][1]['raw_text'] == bodies[DAY]
    assert result['data_absence_verified'] is False
    assert 'nominal' in result['time_reference'] and 'DATE-AVG' in result['time_reference']


def test_inclusive_filename_time_bounds_and_all_versions_remain(monkeypatch):
    old = NAME.replace('V202610010837C', 'V202610010830C')
    future = NAME.replace('T064503', 'T064504')
    server(monkeypatch, listing=''.join(f'<a href="{name}">{name}</a>' for name in (NAME, old, future, NAME)))
    result = phi_ll.discover_phi_ll('2026-10-01T06:45:03Z', '2026-10-01T06:45:03Z')
    assert len(result['records']) == 2
    assert [row['revision'] for row in result['records']] == ['202610010830C', '202610010837C']
    assert [row['latest_revision'] for row in result['records']] == [False, True]
    assert all(row['identifier'] == '0610017621' for row in result['records'])


@pytest.mark.parametrize('href', [
    'https://evil.example/'+NAME,
    'http://www2.mps.mpg.de/data/outgoing/valori/PHI_LL/2026-10-01/'+NAME,
    '../'+NAME, '%2e%2e/'+NAME, DAY+NAME+'?redirect=bad', DAY+NAME+'#bad',
    BASE+'2026-10-02/'+NAME, 'https://www2.mps.mpg.de/other/'+NAME,
])
def test_unsafe_fits_href_is_never_returned_or_requested(monkeypatch, href):
    calls, _ = server(monkeypatch, listing=f'<a href="{href}">bad</a>')
    result = discover()
    assert result['status'] == 'query_failed'
    assert not result['records']
    assert result['errors'][0]['phase'] == 'fits_href'
    assert calls == [BASE, DAY]
    assert not result['data_absence_verified']


@pytest.mark.parametrize('href', ['https://evil.example/2026-10-01/', '../PHI_LL/2026-10-01/',
                                    '%2e%2e/2026-10-01/', '2026-10-01/?bad=true'])
def test_unsafe_date_href_is_never_requested(monkeypatch, href):
    calls, _ = server(monkeypatch, index=f'<a href="{href}">bad day</a>')
    result = discover()
    assert result['status'] == 'query_failed' and not result['records']
    assert calls == [BASE]
    assert result['errors'][0]['phase'] == 'date_href'


def test_day_failure_keeps_other_real_records_without_claiming_absence(monkeypatch):
    second = BASE+'2026-10-02/'
    calls, bodies = server(monkeypatch, index='<a href="2026-10-01/">one</a><a href="2026-10-02/">two</a>')
    bodies[second] = TimeoutError('publication index timed out')
    result = phi_ll.discover_phi_ll('2026-10-01T00:00:00Z', '2026-10-02T23:59:59Z')
    assert result['status'] == 'partial_query_failed'
    assert len(result['records']) == 1
    assert result['errors'][0]['url'] == second
    assert result['errors'][0]['data_absence_verified'] is False
    # Date directories are read newest first (a stalling old directory cannot hold up newer ones).
    assert calls == [BASE, second, second, second, second, DAY]


def test_index_failure_is_query_failure_not_empty_source(monkeypatch):
    _, bodies = server(monkeypatch)
    bodies[BASE] = OSError('offline')
    result = discover()
    assert result['status'] == 'query_failed'
    assert result['errors'][0]['phase'] == 'index'
    assert result['record_count'] == 0 and not result['data_absence_verified']


def test_unlinked_dates_are_not_guessed_and_future_filenames_are_not_claimed(monkeypatch):
    calls, _ = server(monkeypatch, index='<a href="2026-10-01/">only linked day</a>')
    result = phi_ll.discover_phi_ll('2026-10-01T00:00:00Z', '2026-10-05T00:00:00Z')
    assert calls == [BASE, DAY]
    assert len(result['records']) == 1


def test_url_helper_requires_exact_official_native_fdt_blos_path():
    assert phi_ll.is_phi_ll_url(DAY+NAME)
    for bad in [DAY+NAME.replace('-fdt-', '-hrt-'), DAY+NAME.replace('-blos_', '-icnt_'),
                BASE+NAME, DAY+NAME+'?x=1', DAY+NAME+'#x',
                'https://soar.esac.esa.int/soar-sl-tap/data?product_type=LOW_LATENCY',
                'https://user@www2.mps.mpg.de'+DAY.split('www2.mps.mpg.de')[1]+NAME]:
        assert not phi_ll.is_phi_ll_url(bad), bad


def test_timezone_aware_bounds_and_reversed_window_are_rejected():
    with pytest.raises(ValueError, match='timezone-aware'):
        phi_ll.discover_phi_ll(datetime(2026, 10, 1), datetime(2026, 10, 2, tzinfo=timezone.utc))
    with pytest.raises(ValueError, match='start exceeds'):
        phi_ll.discover_phi_ll('2026-10-02T00:00:00Z', '2026-10-01T00:00:00Z')
