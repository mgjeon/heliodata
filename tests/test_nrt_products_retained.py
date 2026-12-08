from unittest.mock import Mock

import pytest

from heliodata import nrt_products


class Counted:
    calls = 0


def test_retained_records_are_reread_at_most_once_per_interval(monkeypatch):
    product, now = Counted(), [1000.0]
    monkeypatch.setattr(nrt_products.time, 'monotonic', lambda: now[0])
    assert nrt_products.retained_due(product)
    product.retained_at = now[0]
    now[0] += nrt_products.RETAINED_SECONDS-1
    assert not nrt_products.retained_due(product)
    now[0] += 1
    assert nrt_products.retained_due(product)


@pytest.mark.parametrize(
    'kind,key,source,record',
    [
        (nrt_products.PHI, 'PHI', 'PHI',
         {'original_filename': 'provider.fits', 'file': 'archive/stored.fits'}),
        (nrt_products.EUVI, 'EUVI195', 'EUVI',
         {'url': 'https://example.test/provider.fits'}),
    ],
)
def test_native_collector_only_reads_instrument_fallback_when_catalog_unavailable(
    tmp_path, monkeypatch, kind, key, source, record,
):
    product = kind(tmp_path)
    product.archive.query = Mock(return_value=[record])
    read_names = Mock(side_effect=[{'provider.fits'}, set(), None, None, {'other.fits'}])
    monkeypatch.setattr(nrt_products, 'catalogued', read_names)
    payload = {'url': 'https://example.test/provider.fits'}

    product.refresh()
    assert product.done(key, 'provider.fits', payload)
    product.refresh()
    assert not product.done(key, 'provider.fits', payload)
    product.archive.query.assert_not_called()

    product.refresh()
    assert product.done(key, 'provider.fits', payload)
    product.refresh()
    product.archive.query.assert_called_once()
    assert product.archive.query.call_args.kwargs == {'source': source}

    product.refresh()
    assert not product.done(key, 'provider.fits', payload)
    product.archive.query.assert_called_once()
    assert [call.args for call in read_names.call_args_list] == [(source,)] * 5
