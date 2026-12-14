from datetime import UTC, datetime
from pathlib import Path

from heliodata.nrt_products import ADAPT_NAME, GONG, map_time

NOW = datetime(2026, 10, 26, 23, 30, tzinfo=UTC)


def test_gong_feeds_give_time_and_rotation():
    gong = GONG(Path('root'))
    _key, item, observed, payload, absent = gong.row('gong-zqs', 'mrzqs261026t0944c2317_259.fits.gz', 'u', NOW)
    assert (item, payload['carrington_rotation'], absent) == ('mrzqs261026t0944c2317_259.fits.gz', 2317, False)
    assert observed == datetime(2026, 10, 26, 9, 44, tzinfo=UTC).timestamp()
    nqs = gong.row('gong-nqs', 'mrnqs261009t1200c2316_000.fits.gz', 'u', NOW)
    assert (nqs[2], nqs[3]['carrington_rotation']) == (datetime(2026, 10, 9, 12, tzinfo=UTC).timestamp(), 2316)
    assert gong.row('gong-zqs', 'mrzqs260930t2304c2315_100.fits.gz', 'u', NOW) is None  # before the period
    # Rotation maps are kept from CR 2310 on, before the period.
    assert gong.row('gong-nqs', 'mrnqs260429t0000c2310_000.fits.gz', 'u', NOW)[3]['carrington_rotation'] == 2310
    assert gong.row('gong-nqs', 'mrnqs260402t0000c2309_000.fits.gz', 'u', NOW) is None
    assert gong.row('gong-zqs', 'mrnqs261026t0944c2317_259.fits.gz', 'u', NOW) is None  # another feed's file
    assert gong.path('gong-zqs', 'mrzqs261026t0944c2317_259.fits.gz') == Path('root/map/gong/gong-zqs/20261026/mrzqs261026t0944c2317_259.fits.gz')


def test_nrt_collectors_list_only_six_disk_and_three_map_products():
    from heliodata.nrt_dashboard import QUEUE_KEYS, SPECS
    from heliodata.nrt_products import PRODUCTS, HMIMap

    expected = {'PHI', 'EUI304', 'EUI174', 'EUVI304', 'EUVI195', 'HMI', 'daily', 'polfil', 'gong-zqs'}
    assert set(PRODUCTS) == {'phi', 'eui', 'euvi', 'hmi', 'hmimap', 'gong'}
    assert {k for cls, _ in PRODUCTS.values() for k in cls.keys} == expected
    assert {QUEUE_KEYS[spec[0]] for spec in SPECS} == expected
    start = datetime(2026, 10, 25, tzinfo=UTC)
    scopes = GONG('unused').scopes(start, NOW)
    assert [s[0] for s in scopes] == ['zqs', 'zqs-20261026', 'zqs-20261025']
    assert scopes[0][2].year == 9999
    hmi = HMIMap('unused')
    assert [s[0] for s in hmi.scopes(start, NOW)] == ['20261026', '20261025']
    assert set(hmi.series.values()) == {'hmi.mrdailysynframe_720s_nrt', 'hmi.mrdailysynframe_polfil_720s_nrt'}


def test_gong_hourly_maps_come_from_nso_day_folders():
    from urllib.error import HTTPError
    day = 'https://gong.nso.edu/data/magmap/QR/zqs/202610/mrzqs261005/'
    pages = {day: [day+'mrzqs261005t0014c2316_123.fits.gz', day+'mrzqs261006t0014c2316_110.fits.gz']}

    class Listed(GONG):
        def links(self, url):
            if url not in pages:
                raise HTTPError(url, 404, 'Not Found', None, None)
            return pages[url]

    first = datetime(2026, 10, 5, tzinfo=UTC)
    rows = Listed(Path('root')).list('zqs-20261005', first, datetime(2026, 10, 6, tzinfo=UTC), NOW)
    assert [(r[0], r[1], r[3]['urls']) for r in rows] == [('gong-zqs', 'mrzqs261005t0014c2316_123.fits.gz', [day+'mrzqs261005t0014c2316_123.fits.gz'])]
    assert Listed(Path('root')).list('zqs-20261004', first, first, NOW) == []  # missing day folder


def test_gong_rotation_maps_come_from_nso_month_folders():
    from urllib.error import HTTPError
    root = 'https://gong.nso.edu/data/magmap/QR/nqs/'
    pages = {root+'202610/': [root+'202610/mrnqs261009/'],
             root+'202610/mrnqs261009/': [root+'202610/mrnqs261009/mrnqs261009t1200c2316_000.fits.gz']}

    class Listed(GONG):
        def links(self, url):
            if url not in pages:
                raise HTTPError(url, 404, 'Not Found', None, None)
            return pages[url]

    first = datetime(2026, 10, 1, tzinfo=UTC)
    rows = Listed(Path('root')).list('nqs-202610', first, NOW, NOW)
    assert [(r[0], r[1], r[3]['carrington_rotation']) for r in rows] == [('gong-nqs', 'mrnqs261009t1200c2316_000.fits.gz', 2316)]
    assert Listed(Path('root')).list('nqs-202611', first, NOW, NOW) == []  # month not written yet


def test_adapt_keeps_only_the_carrington_frame():
    assert ADAPT_NAME.fullmatch('adapt40311_03k012_202610260000_i00005600n1.fts.gz')['frame'] == '0'
    assert ADAPT_NAME.fullmatch('adapt41311_03k012_202610260000_i00005600n1.fts.gz')['frame'] == '1'


def test_synoptic_map_time_is_its_newest_data_not_its_midpoint():
    keywords = {'T_OBS': '2026.11.05_23:13:00_TAI', 'T_STOP': '2026.11.19_14:53:57_TAI', 'DATE': '2026-10-26T00:00:00Z'}
    assert map_time(keywords, NOW) == datetime(2026, 10, 26, tzinfo=UTC)
    keywords = {'T_STOP': '2026.10.23_07:37:08_TAI', 'DATE': '2026-12-01T00:00:00Z'}
    assert map_time(keywords, NOW).date().isoformat() == '2026-10-23'


def test_adapt_lists_maps_at_the_product_root_and_in_year_folders():
    from urllib.error import HTTPError

    from heliodata.nrt_products import ADAPT
    base = 'https://gong.nso.edu/adapt/maps/'
    pages = {
        base+'gong/2026/': [base+'gong/2026/adapt40311_03k012_202610261200_i00005600n1.fts.gz'],
        base+'hmi-los/': [base+'hmi-los/2021/', base+'hmi-los/adapt40411_045012_202610261900_a00000000n1.fts.gz',
                          base+'hmi-los/adapt41411_045012_202610261900_a00000000n1.fts.gz'],
        base+'hmi-fdtl/': [base+'hmi-fdtl/adapt40i11_044012_202610260800_i00010000n1.fts.gz'],
    }

    class Listed(ADAPT):
        def links(self, url):
            if url not in pages:
                raise HTTPError(url, 404, 'Not Found', None, None)
            return pages[url]

    first = datetime(2026, 10, 26, tzinfo=UTC)
    rows = Listed(Path('root')).list(first, first, datetime(2026, 10, 27, tzinfo=UTC), NOW)
    assert sorted((key, name[:7]) for key, name, *_ in rows) == [
        ('adapt-gong', 'adapt40'), ('adapt-hmi', 'adapt40'), ('adapt-hmi-phi', 'adapt40')]


def test_adapt_listing_failure_other_than_404_is_retried():
    import pytest

    from heliodata.nrt_products import ADAPT

    class Down(ADAPT):
        def links(self, url):
            raise TimeoutError('timed out')

    first = datetime(2026, 10, 26, tzinfo=UTC)
    with pytest.raises(TimeoutError):
        Down(Path('root')).list(first, first, datetime(2026, 10, 27, tzinfo=UTC), NOW)


def test_adapt_reuses_missing_year_directory_results_across_days(monkeypatch):
    from urllib.error import HTTPError

    from heliodata import remote_products
    from heliodata.nrt_products import ADAPT

    calls = []

    def links(url):
        calls.append(url)
        if url.endswith('/2026/'):
            raise HTTPError(url, 404, 'Not Found', None, None)
        return [url+'adapt40411_045012_202610261900_a00000000n1.fts.gz']

    monkeypatch.setattr(remote_products, '_archive_links', links)
    start = datetime(2026, 10, 25, tzinfo=UTC)
    adapt = ADAPT(Path('root'), start)
    recent, previous = adapt.scopes(start, NOW)
    assert len(adapt.list(*recent, NOW)) == 3
    assert adapt.list(*previous, NOW) == []
    assert len(calls) == len(set(calls)) == 6


def test_a_timed_out_listing_is_retried_before_it_becomes_an_error(monkeypatch):
    from urllib.error import HTTPError

    import heliodata.network_retry as retry
    import heliodata.remote_products as remote
    calls = []

    def flaky(url):
        calls.append(url)
        if len(calls) == 1:
            raise HTTPError(url, 408, 'Request Time-out', {}, None)
        return ['listed']

    monkeypatch.setattr(remote, '_archive_links', flaky)
    monkeypatch.setattr(retry.time, 'sleep', lambda seconds: None)
    assert GONG(Path('root')).links('https://example.test/') == ['listed']
    assert len(calls) == 2


def test_forbidden_listing_is_not_hidden_by_retries(monkeypatch):
    from urllib.error import HTTPError

    import pytest

    import heliodata.remote_products as remote
    calls = []

    def forbidden(url):
        calls.append(url)
        raise HTTPError(url, 403, 'Forbidden', {}, None)

    monkeypatch.setattr(remote, '_archive_links', forbidden)
    with pytest.raises(HTTPError):
        GONG(Path('root')).links('https://example.test/')
    assert len(calls) == 1


def test_beacon_day_without_a_folder_is_empty_until_it_settles(tmp_path, monkeypatch):
    from datetime import timedelta

    import pytest

    import heliodata.beacon_catalog as catalog
    from heliodata.nrt_products import EUVI
    missing = {'status': 'listing_query_failed', 'records': [],
               'errors': [{'phase': 'listing', 'error': 'HTTPError: HTTP Error 404: Not Found'}]}
    monkeypatch.setattr(catalog, 'discover_beacon', lambda day, cache=None: missing)
    euvi = EUVI(tmp_path)
    first = NOW.replace(hour=0, minute=0)
    assert euvi.list('20261026', first, first+timedelta(days=1), NOW) == []
    with pytest.raises(ValueError):
        euvi.list('20261020', first-timedelta(days=6), first-timedelta(days=5), NOW)
