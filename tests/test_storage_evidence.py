from copy import deepcopy

import pytest

from heliodata.storage import resolve_metadata


def test_historical_acquisition_is_not_rebased_into_isolated_run(tmp_path):
    root=tmp_path/'isolated';root.mkdir();(root/'layout.json').write_text('{"schema":"phomap-layout-v3"}')
    old='F:/phomap_products/observations/solar-orbiter/eui-fsi/304/fits/old.fits'
    evidence={'acquisition_receipts':[{'acquisition':{'file':old}}]}
    value={'file':'phomap:science/so/eui/raw/304/current.fits','acquisition':evidence,
           'source_provenance':{'file':old},'acquisition_receipts':[{'source_file':old}]}
    original=deepcopy(value);result=resolve_metadata(value,root)
    assert result['file']==str(root/'science/so/eui/raw/304/current.fits')
    assert result['acquisition']==evidence and result['source_provenance']['file']==old
    assert result['acquisition_receipts'][0]['source_file']==old
    result['acquisition']['acquisition_receipts'].clear()
    assert value==original


def test_unknown_actual_data_locator_still_fails_closed(tmp_path):
    with pytest.raises(ValueError,match='unknown PHOMAP storage owner'):
        resolve_metadata({'file':'F:/phomap_products/observations/unmapped.fits'},tmp_path)
