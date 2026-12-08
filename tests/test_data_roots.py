import json
import os
from pathlib import Path
import subprocess
import pytest

import numpy as np
from astropy.io import fits

from heliodata.archive import initialize, path, observation_receipt, manifest_path, metadata
from heliodata.data_roots import initialize_source
from heliodata.observation_store import ObservationStore
from heliodata.nrt_archive import RawNRTArchive
def owners(tmp_path):
    product=initialize(tmp_path/'products')
    nrt=initialize_source(tmp_path/'nrt','nrt',product)
    science=initialize_source(tmp_path/'sci','science',product)
    marker=product/'manifests/storage';marker.mkdir(parents=True)
    (marker/'data-roots.json').write_text(json.dumps({'nrt':str(nrt),'science':str(science)}))
    mounts=[]
    for mode,target in (('nrt',nrt),('science',science)):
        alias=product/'data'/mode
        if os.name=='nt':subprocess.run(['cmd','/c','mklink','/J',str(alias),str(target)],check=True,capture_output=True)
        else:alias.symlink_to(target,target_is_directory=True)
        mounts.append({'alias':'data/'+mode,'target':str(target)})
    (marker/'solar-nrt.json').write_text(json.dumps({'status':'active','mounts':mounts}))
    return product,nrt,science


def test_default_collection_state_uses_the_shared_resolver():
    from heliodata.nrt_dashboard import SOURCE_ROOTS
    from heliodata.nrt_queue import QUEUE, queue_path
    from heliodata.roots import roots

    assert SOURCE_ROOTS == {"nrt": roots().collection("nrt"), "science": roots().collection("sci")}
    assert QUEUE == queue_path(roots().collection("nrt"))


def test_relocated_source_owner_preserves_original_and_legacy_reference(tmp_path):
    product,nrt,science=owners(tmp_path)
    incoming=tmp_path/'incoming.fits'
    fits.PrimaryHDU(np.ones((4,4)),fits.Header({'INSTRUME':'EUI','DETECTOR':'FSI','WAVELNTH':174})).writeto(incoming)
    original=ObservationStore(product).import_file(incoming,source='EUI',channel='174',observed_at='2026-10-01T00:00:00Z',stream='nrt')
    old=Path(original['file']);before=old.read_bytes();identity=old.stat().st_ino
    destination=tmp_path/'phomap/nrt';destination.parent.mkdir()
    assert nrt.resolve().is_relative_to(tmp_path.resolve()) and destination.resolve().is_relative_to(tmp_path.resolve())
    nrt.rename(destination)
    if os.name=='nt':subprocess.run(['cmd','/c','mklink','/J',str(nrt),str(destination)],check=True,capture_output=True,creationflags=getattr(subprocess,'CREATE_NO_WINDOW',0))
    else:nrt.symlink_to(destination,target_is_directory=True)
    registry=product/'manifests/storage/data-roots.json';saved=json.loads(registry.read_text());saved['nrt']=str(destination);registry.write_text(json.dumps(saved))
    from heliodata.data_roots import observation_root
    assert observation_root(product,'nrt')==destination.resolve()
    records=ObservationStore(product).query('2026-10-01T00:00:00Z','2026-10-01T00:01:00Z',source='EUI',stream='nrt')
    assert len(records)==1
    moved=Path(records[0]['file'])
    assert moved.is_relative_to(destination) and moved.read_bytes()==before and moved.stat().st_ino==identity
    assert old.read_bytes()==before and old.resolve()==moved.resolve()


def test_state_root_switches_with_the_directory_and_legacy_paths_follow(tmp_path, monkeypatch):
    import json
    from pathlib import Path
    from heliodata import data_roots, raw_moves
    old, state = tmp_path/'phomap'/'nrt', tmp_path/'raw'/'manifests'/'phomap'
    monkeypatch.setattr(data_roots, 'ALIASES', ((old, state/'nrt'), (tmp_path/'phomap'/'sci', state/'sci')))
    (old/'sdo').mkdir(parents=True)
    recorded = old/'sdo'/'a.fits.json'
    assert data_roots._current(state/'nrt', old) == old and data_roots.resolve(recorded) == recorded  # before the move
    (state).mkdir(parents=True)
    old.rename(state/'nrt')
    assert data_roots._current(state/'nrt', old) == state/'nrt'
    assert data_roots.resolve(recorded) == state/'nrt'/'sdo'/'a.fits.json'
    assert data_roots.legacy(state/'nrt'/'sdo'/'a.fits') == old/'sdo'/'a.fits'
    assert data_roots.resolve(tmp_path/'elsewhere'/'b') == tmp_path/'elsewhere'/'b'
    # rawarchive logged an original by its legacy path; the same file asked for under the new root is found too.
    archive = tmp_path/'raw'
    target = archive/'nrt'/'sdo'/'x.fits'
    target.parent.mkdir(parents=True)
    target.write_bytes(b'x')
    (archive/'manifests'/'moves.jsonl').write_text(json.dumps(
        {'source': str(old/'sdo'/'x.fits'), 'target': str(target), 'outcome': 'renamed'})+'\n', encoding='utf-8')
    raw_moves._state.update(archive=None, checked=0.0)
    assert raw_moves.moved(state/'nrt'/'sdo'/'x.fits', archive) == target
    assert raw_moves.moved_from(state/'nrt'/'sdo', archive) == [target]
    assert raw_moves.held(state/'nrt'/'sdo', '*.fits', archive) == [old/'sdo'/'x.fits']
    raw_moves._state.update(archive=None, checked=0.0)
