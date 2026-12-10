import json

import pytest

from heliodata.storage import Layout, contained, resolve_locator


def test_external_solar_mount_requires_activation(tmp_path):
    root = tmp_path / 'phomap-data'
    target = tmp_path / 'external-so'
    target.mkdir()
    (root / 'nrt').mkdir(parents=True)
    alias = root / 'nrt/so'
    try:
        alias.symlink_to(target, target_is_directory=True)
    except OSError:
        # Windows directory junctions do not require symlink privileges.
        import subprocess
        subprocess.run(['cmd', '/c', 'mklink', '/J', str(alias), str(target)], check=True, capture_output=True)
    with pytest.raises(ValueError, match='escapes'):
        Layout(root).observation('nrt', 'EUI', 'raw', '174')
    marker = root / 'operations/storage/solar-nrt.json'
    marker.parent.mkdir(parents=True)
    marker.write_text(json.dumps({'status': 'active', 'target': str(target)}))
    path = Layout(root).observation('nrt', 'EUI', 'raw', '174')
    assert path == alias / 'eui/raw/174'
    assert path.resolve() == target / 'eui/raw/174'
    path.mkdir(parents=True)
    original = path / 'test.fits'
    original.write_bytes(b'original')
    assert resolve_locator(str(original), root) == str(original)
    assert contained(root, original.resolve()) == original
    assert Layout(root).observation('science', 'EUI', 'raw', '174') == root / 'science/so/eui/raw/174'
    # Real import/reuse keeps one content identity, both receipts and D: bytes.
    import numpy as np
    from astropy.io import fits

    from heliodata.observation_store import ObservationStore
    incoming = tmp_path / 'incoming.fits'
    fits.PrimaryHDU(np.ones((4, 4))).writeto(incoming)
    store = ObservationStore(root)
    kwargs = dict(source='PHI', channel='los', observed_at='2026-10-01T00:00:00Z', stream='low-latency')
    first = store.import_file(incoming, url='https://example.org/mps', **kwargs)
    second = store.import_file(incoming, url='https://example.org/soar', **kwargs)
    assert first['id'] == second['id']
    assert len(second['acquisition_receipts']) == 2
    assert (target / 'phi/raw/2026/10/01/incoming.fits').is_file()
    assert store.query('2026-10-01', '2026-10-02', stream='nrt')[0]['file'] == second['file']
    with pytest.raises(ValueError, match='escapes'):
        contained(root, target.parent / 'unrelated')
    marker.write_text(json.dumps({'status': 'pending', 'target': str(target)}))
    with pytest.raises(ValueError, match='escapes'):
        contained(root, original)
