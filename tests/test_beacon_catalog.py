"""Copied NASA ASCII rows and actual href provenance, without a remote FITS fetch."""
from datetime import datetime, timezone
from hashlib import sha256
import io

import pytest

from heliodata import beacon_catalog as catalog


HEADER='       FileName                  DateObs          Tel  Exptime Xsize  Ysize  Filter  Polar   Prog   OSnum   Dest   FPS    LED     CMPRS   NMISS\n'+'='*143+'\n'
# Copied verbatim from NASA's linked sccA202610.img.eu snapshot (2026-10-04).
ROWS=[
    '20261001_003500_n7euA.fts | 2026/10/01 00:35:00 | EUVI |   8.0|  512 |  512 |    S1 |   195 | Norm | 1644 |   SW | ON  |   None | ICER10 |    1',
    '20261001_004545_n7euA.fts | 2026/10/01 00:45:45 | EUVI |   4.0|  512 |  512 |    S1 |   304 | Norm | 2151 |   SW | ON  |   None | ICER10 |    0',
    '20261002_004545_n7euA.fts | 2026/10/02 00:45:45 | EUVI |   4.0|  512 |  512 |    S1 |   304 | Norm | 2151 |   SW | ON  |   None | ICER10 |    0',
]
TEXT=HEADER+'\n'.join(ROWS)+'\n'
MONTH=catalog.SUMMARY+'sccA202610.img.eu'
DAY=catalog.IMAGES+'20261001/'


def test_284_is_not_a_discovered_collection_candidate(monkeypatch):
    _, bodies = server(monkeypatch)
    bodies[MONTH] = TEXT.replace('|   195 |', '|   284 |')
    result = catalog.discover_beacon('2026-10-01')
    assert [row['wavelength'] for row in result['records']] == [304]
    assert set(result['catalog_wavelength_counts']) == {'171', '195', '304'}


def server(monkeypatch, *, text=TEXT, hrefs=None, index=None):
    # Fake HTTP responses do not need a live collector's bandwidth database.
    monkeypatch.setattr("heliodata.nrt_bandwidth.install", lambda source: None)
    # Each URL is retried (heliodata.network_retry) without waiting.
    monkeypatch.setattr("heliodata.network_retry.time.sleep", lambda seconds: None)
    calls=[]
    if hrefs is None:hrefs=[row.split(' | ')[0] for row in ROWS[:2]]
    bodies={catalog.SUMMARY:index or '<html><a href="sccA202610.img.eu">October text</a></html>',
            MONTH:text,DAY:'<html>'+''.join(f'<a href="{href}">original</a>' for href in hrefs)+'</html>'}
    def open_url(url,**kwargs):
        calls.append(url)
        value=bodies[url]
        if isinstance(value,Exception):raise value
        return io.BytesIO(value.encode('ascii'))
    monkeypatch.setattr(catalog,'urlopen',open_url)
    return calls,bodies


def test_real_rows_use_euvi_polar_column_as_wavelength_and_keep_missing_blocks():
    rows=catalog.parse_beacon_catalog(TEXT,day='2026-10-01')
    assert len(rows)==2
    assert [row['wavelength'] for row in rows]==[195,304]
    assert rows[0]['filter_catalog']=='S1'
    assert rows[0]['missing_blocks_catalog']==1
    assert rows[0]['observed_at']=='2026-10-01T00:35:00+00:00'
    assert rows[0]['shape_catalog']==[512,512]
    assert 'DATE-AVG remains authoritative' in rows[0]['time_reference']


def test_real_truncated_dateobs_can_precede_the_rounded_filename_by_one_second():
    # Copied NASA row 180 of sccA202610.img.eu: keep both source timestamps.
    row='20261003_015500_n7euA.fts | 2026/10/03 01:54:59 | EUVI |   8.0|  512 |  512 |    S1 |   195 | Norm | 1644 |   SW | ON  |   None | ICER10 |    0'
    parsed=catalog.parse_beacon_catalog(HEADER+row,day='2026-10-03')[0]
    assert parsed['observed_at']=='2026-10-03T01:54:59+00:00'
    assert parsed['filename_time_utc']=='2026-10-03T01:55:00+00:00'
    assert parsed['filename_dateobs_offset_seconds']==1
    with pytest.raises(catalog.CatalogError):
        catalog.parse_beacon_catalog(HEADER+row.replace('01:54:59','01:54:58'))


def test_discovers_linked_month_and_fits_hrefs_with_exact_text_hash(monkeypatch):
    calls,_=server(monkeypatch)
    result=catalog.discover_beacon('20261001')
    assert result['status']=='completed'
    assert result['catalog_url']==MONTH
    assert result['source_sha256']==sha256(TEXT.encode('ascii')).hexdigest()
    assert result['raw_text']==TEXT
    assert result['catalog_wavelength_counts']=={'171':0,'195':1,'304':1}
    assert [row['url'] for row in result['records']]==[DAY+'20261001_003500_n7euA.fts',DAY+'20261001_004545_n7euA.fts']
    assert all(row['catalog_match'] for row in result['records'])
    assert calls==[catalog.SUMMARY,MONTH,DAY]
    assert result['data_absence_verified'] is False


def test_unlisted_catalog_filename_never_generates_a_guessed_fits_url(monkeypatch):
    server(monkeypatch,hrefs=['20261001_003500_n7euA.fts'])
    result=catalog.discover_beacon('2026-10-01')
    assert result['status']=='catalog_listing_mismatch'
    assert len(result['records'])==1
    assert result['catalog_only'][0]['filename']=='20261001_004545_n7euA.fts'
    assert not any(row['filename']=='20261001_004545_n7euA.fts' for row in result['records'])


def test_new_daily_href_missing_from_monthly_catalog_keeps_unknown_physical_metadata(monkeypatch):
    server(monkeypatch,hrefs=['20261001_003500_n7euA.fts','20261001_004545_n7euA.fts','20261001_005500_n7euA.fts'])
    result=catalog.discover_beacon('2026-10-01')
    extra=result['records'][-1]
    assert extra['url']==DAY+'20261001_005500_n7euA.fts'
    assert extra['wavelength'] is None and extra['observed_at'] is None
    assert not extra['catalog_match']
    assert extra['filename_time_utc']=='2026-10-01T00:55:00+00:00'


@pytest.mark.parametrize('href',[
    'https://evil.example/20261001_003500_n7euA.fts',
    'http://stereo-ssc.nascom.nasa.gov/pub/beacon/ahead/secchi/img/euvi/20261001/20261001_003500_n7euA.fts',
    '../20261001_003500_n7euA.fts',
    '%2e%2e/20261001_003500_n7euA.fts',
    'https://stereo-ssc.nascom.nasa.gov/data/ins_data/secchi/L0/a/img/euvi/20261001/20261001_003500_n7euA.fts',
    '20261001_003500_n7euA.fts?redirect=evil',
])
def test_unsafe_or_science_fits_href_is_not_returned(monkeypatch,href):
    server(monkeypatch,hrefs=[href])
    result=catalog.discover_beacon('2026-10-01')
    assert result['status']=='listing_query_failed' and not result['records']
    assert result['errors'][-1]['data_absence_verified'] is False


@pytest.mark.parametrize('changed',[
    ROWS[0].replace('n7euA','n4euA'), ROWS[0].replace('EUVI','COR2'),
    ROWS[0].replace('SW','RT'), ROWS[0].replace('00:35:00 |','00:36:00 |'),
    ROWS[0].replace('195','200'), ROWS[0].rsplit('|',1)[0],
])
def test_bad_catalog_row_cannot_be_called_an_empty_catalog(changed):
    with pytest.raises(catalog.CatalogError):catalog.parse_beacon_catalog(HEADER+changed)


def test_conflicting_duplicate_is_rejected_but_exact_duplicate_is_deduplicated():
    assert len(catalog.parse_beacon_catalog(HEADER+ROWS[0]+'\n'+ROWS[0]))==1
    with pytest.raises(catalog.CatalogError,match='Conflicting duplicate'):
        catalog.parse_beacon_catalog(HEADER+ROWS[0]+'\n'+ROWS[0].replace('195','304'))


def test_catalog_network_failure_keeps_real_linked_files_unclassified_and_never_claims_absence(monkeypatch):
    _,bodies=server(monkeypatch)
    bodies[MONTH]=TimeoutError('metadata timed out')
    result=catalog.discover_beacon('2026-10-01')
    assert result['status']=='catalog_query_failed' and len(result['records'])==2
    assert all(row['wavelength'] is None for row in result['records'])
    assert result['data_absence_verified'] is False and 'timed out' in result['errors'][0]['error']


def test_not_yet_listed_month_still_preserves_verified_daily_links(monkeypatch):
    calls,_=server(monkeypatch,index='<html><a href="sccA202609.img.eu">previous month</a></html>')
    result=catalog.discover_beacon('2026-10-01')
    assert result['status']=='catalog_not_listed' and len(result['records'])==2
    assert MONTH not in calls and result['catalog_url'] is None
    assert all(row['wavelength'] is None for row in result['records'])
    assert result['data_absence_verified'] is False


def test_external_month_catalog_link_is_rejected_before_any_external_request(monkeypatch):
    calls,_=server(monkeypatch,index='<html><a href="https://evil.example/sccA202610.img.eu">catalog</a></html>')
    result=catalog.discover_beacon('2026-10-01')
    assert result['status']=='catalog_malformed'
    assert all('evil.example' not in url for url in calls)
    assert len(result['records'])==2 and all(row['wavelength'] is None for row in result['records'])


def test_month_cache_is_reused_only_when_the_caller_supplies_the_cycle_cache(monkeypatch):
    calls,bodies=server(monkeypatch)
    second=catalog.IMAGES+'20261002/'
    bodies[second]='<html><a href="20261002_004545_n7euA.fts">original</a></html>'
    cache={}
    catalog.discover_beacon('2026-10-01',cache=cache)
    result=catalog.discover_beacon('2026-10-02',cache=cache)
    assert result['status']=='completed' and result['catalog_record_count']==1
    assert calls.count(MONTH)==1 and calls.count(catalog.SUMMARY)==1
    assert calls[-1]==second


def test_datetime_selects_utc_day_and_naive_datetime_is_rejected():
    value=datetime.fromisoformat('2026-10-02T01:00:00+09:00')
    assert len(catalog.parse_beacon_catalog(TEXT,day=value))==2
    with pytest.raises(ValueError,match='timezone-aware'):
        catalog.parse_beacon_catalog(TEXT,day=datetime(2026,10,1))


def test_missing_block_delivery_revision_keeps_both_catalog_receipts():
    first=ROWS[0]
    fields=first.split('|');fields[-1]=str(int(fields[-1])+1)
    updated='|'.join(fields)
    rows=catalog.parse_beacon_catalog(HEADER+first+'\n'+updated)
    assert len(rows)==1
    assert len(rows[0]['catalog_revisions'])==2
