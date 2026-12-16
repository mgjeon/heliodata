import hashlib
import json
import os
import sqlite3
from datetime import UTC, datetime

from heliodata.nrt_dashboard import (
    START,
    aia_gap_reasons,
    alive,
    build,
    cached_aia_absences,
    product_errors,
    recent_error,
    retry_error,
    timeline,
)


def test_map_transfer_errors_only_affect_the_matching_product():
    daily = {"stage": "download", "product": "daily"}
    polfil = {"stage": "download", "product": "polfil"}
    shared = {"stage": "listing"}
    errors = [daily, polfil, shared]
    assert product_errors("hmimap", "hmi.mrdailysynframe_720s_nrt", None, errors) == [daily, shared]
    assert product_errors("hmimap", "hmi.mrdailysynframe_polfil_720s_nrt", None, errors) == [polfil, shared]


def setup(root):
    folder=root/'manifests';folder.mkdir(parents=True)
    db=sqlite3.connect(folder/'catalog.sqlite3')
    db.execute('CREATE TABLE observation_records(source TEXT,channel TEXT,observed_at TEXT,file TEXT,sha256 TEXT)')
    db.commit()
    return db


def test_timeline_preserves_empty_hours_and_counts_duplicate_times_separately():
    data=timeline([START+10,START+10,START+3*3600],START+4*3600)
    assert data['count']==3 and data['observation_times']==2
    assert data['buckets']==[[0,1],[3,1]]
    assert timeline([START-1],START+3600)['count']==0


def test_missing_catalog_is_unavailable_not_zero(tmp_path):
    value=build(tmp_path,START+86400)
    row=value['rows'][0]
    assert row['count'] is None and row['error']
    assert value['bandwidth']['rates'] is None
    # Disk rows are unavailable; map folders appear with their first download, so they count zero.
    maps=[r for r in value['rows'] if r['priority'] in ('hmimap','gong','adapt')]
    assert len(maps)==3 and all(r['count']==0 and not r['error'] for r in maps)
    assert all(r['count'] is None for r in value['rows'] if r not in maps)
    assert value['total_files']==0
    assert not value['validation']['full_audit']
    assert not (tmp_path/'manifests').exists()  # dashboard is read-only


def test_registered_missing_files_and_historical_sha_mismatch_are_not_counted(tmp_path):
    db=setup(tmp_path)
    native=tmp_path/'sta/current.fts';native.parent.mkdir();native.write_bytes(b'revised native')
    db.executemany('INSERT INTO observation_records VALUES (?,?,?,?,?)',[
        ('EUVI','195','2026-10-01T01:00:00Z','sta/current.fts','old-sha'),
        ('EUVI','195','2026-10-01T01:00:00Z','sta/current.fts',hashlib.sha256(native.read_bytes()).hexdigest()),
        ('EUVI','195','2026-10-01T02:00:00Z','sta/missing.fts','missing-sha')])
    db.commit();db.close()
    marker=tmp_path/'sta/metadata/canonical-revision-recovery-20261026.json'
    marker.parent.mkdir();marker.write_text(json.dumps({'unresolved':[{'expected_sha256':'old-sha'}]}))
    row=next(r for r in build(tmp_path,START+86400)['rows'] if r['id']=='sta195')
    assert row['count']==1 and row['missing']==1 and row['historical_mismatches']==1


def test_hmi_uses_drms_time_and_archived_aia_is_not_live(tmp_path):
    db=setup(tmp_path);db.close()
    folder=tmp_path/'sdo/hmi.m_720s_nrt';folder.mkdir(parents=True)
    (folder/'native.fits').write_bytes(b'preserved original')
    (folder/'native.fits.json').write_text(json.dumps({'observed_utc':'2026-10-01T00:11:23Z'}))
    aia=tmp_path/'sdo/aia/hmi-matched';(aia/'matched/171').mkdir(parents=True)
    rows=build(tmp_path,START+86400)['rows'];hmi=next(r for r in rows if r['id']=='hmi')
    assert hmi['count']==1 and hmi['time_basis']=='DRMS T_OBS 연계'
    assert not any(r['id']=='aia171' for r in rows)


def test_live_process_check_is_read_only():
    assert alive(os.getpid())


def test_ready_source_remains_visible_without_product_volume(tmp_path,monkeypatch):
    from heliodata import data_roots, nrt_dashboard
    native=tmp_path/'source';native.mkdir();db=setup(native);db.close()
    (native/'manifests/source-ready.json').write_text('{"status":"ready"}')
    monkeypatch.setattr(data_roots,'observation_root',lambda root,mode:tmp_path/'unavailable-products')
    monkeypatch.setattr(nrt_dashboard,'SOURCE_ROOTS',{'nrt':native,'science':native})
    assert nrt_dashboard.source_owner(tmp_path/'unavailable-products','nrt')==native
    assert not (tmp_path/'unavailable-products').exists()


def test_aia_gaps_distinguish_pending_slots_and_proven_absence():
    slots=[START+12*60,START+3*3600+12*60]
    gaps,pending,absent=aia_gap_reasons(slots,[START+12*60+5],[],[[0,1]],START+4*3600)
    assert dict(gaps)[1]=='not_selected' and dict(gaps)[3]=='pending'
    assert pending==1 and absent==0
    gaps,pending,absent=aia_gap_reasons(slots,[START+12*60+5],slots[1:],[[0,1]],START+4*3600)
    assert dict(gaps)[3]=='unavailable' and pending==0 and absent==1


def test_aia_slot_is_satisfied_by_an_observation_within_two_minutes():
    gaps,pending,_=aia_gap_reasons([START+3600],[START+59*60+5],[],[[0,1]],START+2*3600)
    assert dict(gaps)[1]=='matched_adjacent' and pending==0


def test_absence_requires_fresh_nonempty_official_listing(tmp_path):
    now=START+1800;target=START+11*60
    p=tmp_path/'sdo/aia/hmi-matched/metadata/listings/20261001T00.json';p.parent.mkdir(parents=True)
    p.write_text(json.dumps([{'channel':'171','nominal':'2026-10-01T00:12:00Z'}]));os.utime(p,(now,now))
    assert cached_aia_absences(tmp_path,[target],[],'193',now)==[target]
    assert cached_aia_absences(tmp_path,[target],[],'171',now)==[]
    os.utime(p,(now-3700,now-3700))
    assert cached_aia_absences(tmp_path,[target],[],'193',now)==[]
    p.write_text('[]');os.utime(p,(now,now))
    assert cached_aia_absences(tmp_path,[target],[],'193',now)==[]


def test_resolved_hmi_error_is_not_inherited_by_other_series(tmp_path):
    db=setup(tmp_path);db.close()
    folder=tmp_path/'sdo/hmi.m_720s_nrt';folder.mkdir(parents=True)
    native=folder/'native.fits';native.write_bytes(b'published')
    item={'series':'hmi.m_720s_nrt','keywords':{'T_REC':'record','CAMERA':'3'},'segment':{'name':'magnetogram'}}
    (folder/'native.fits.json').write_text(json.dumps(dict(item,observed_utc='2026-10-01T00:11:23Z',sha256='saved',bytes=9)))
    marker=tmp_path/'sdo/metadata/status.json';marker.parent.mkdir()
    marker.write_text(json.dumps({'phase':'download','errors':[{'item':item,'error':'database is locked'},
        {'item':{'series':'hmi.mrdailysynframe_polfil_720s_nrt'},'error':'NoDataDirectory'}]}))
    rows=build(tmp_path,START+86400)['rows'];mag=next(x for x in rows if x['id']=='hmi');daily=next(x for x in rows if x['id']=='hmi-polfil')
    assert mag['detail']['error_count']==0 and mag['detail']['resolved_history_count']==1
    assert daily['detail']['error_count']==0


def test_only_recent_lasting_errors_change_the_state():
    now=START+86400
    at=lambda seconds:datetime.fromtimestamp(now-seconds,UTC).isoformat()
    assert recent_error({'at':at(600)},now) and not recent_error({'at':at(7200)},now) and not recent_error({},now)
    for message in ('HTTP Error 408: Request Time-out','Remote end closed connection without response',
                    '[WinError 10053] aborted','database is locked','HTTP Error 503: Service Unavailable',
                    '<urlopen error [Errno 11001] getaddrinfo failed>',
                    "MEDOC has no unique matching record: {'success': True, 'total': 0}"):
        assert retry_error(message)
    assert not retry_error('ValueError: GONG map requires a Carrington CEA longitude axis')


def test_transient_listing_failures_do_not_mark_a_product_as_error():
    from heliodata.nrt_dashboard import retry_error
    assert retry_error({'error': 'IncompleteRead(0 bytes read)'})
    assert retry_error({'error': "[{'status': 'listing_query_failed', 'error': 'HTTPError: HTTP Error 404: Not Found'}]"})
    assert retry_error({'error': "[{'status': 'catalog_query_failed', 'error': 'ConnectionAbortedError: x'}]"})
    assert not retry_error({'error': 'HTTP Error 403: Forbidden'})


def test_fits_transfer_faults_are_temporary_but_invalid_fits_are_errors():
    from heliodata.remote_products import DownloadIntegrityError

    error = DownloadIntegrityError('FITS HTTP content length mismatch: expected 100, received 14')
    assert retry_error({'error': str(error)})
    assert retry_error(f'{type(error).__name__}: {error}')
    assert retry_error({'error': '[WinError 32] The process cannot access the file'})
    assert not retry_error({'error': 'Empty or corrupt FITS file'})


def test_recovered_transfer_clears_only_its_own_warning(tmp_path):
    from heliodata.nrt_dashboard import build_quick
    from heliodata.nrt_queue import queue_path

    queue = queue_path(tmp_path)
    queue.parent.mkdir(parents=True)
    marker = tmp_path / 'sdo/metadata/status.json'
    marker.parent.mkdir(parents=True)
    error = dict(stage='download', product='HMI', candidate='a', error='Incomplete JSOC segment',
                 at=datetime.fromtimestamp(START, UTC).isoformat())

    def state(*errors):
        marker.write_text(json.dumps(dict(errors=errors)))
        model = build_quick(tmp_path, START+120, done={}, bw=dict(clients=[dict(source='hmi')]))
        return next(row['state'] for row in model['rows'] if row['id']=='hmi')

    with sqlite3.connect(queue) as db:
        db.execute('CREATE TABLE items(product, item, state)')
        db.executemany('INSERT INTO items VALUES (?,?,?)', [('HMI','a','failed'), ('daily','a','done'), ('HMI','b','failed')])
        db.commit()
        assert state(error) == '오류'
        db.execute("UPDATE items SET state='done' WHERE item='a'")
        db.commit()
        assert state(error) == '수집 중'
        assert state(error, dict(error, candidate='b')) == '오류'
        assert state(error, dict(error, stage='listing')) == '오류'


def test_quick_model_reads_the_queue_and_never_touches_originals(tmp_path, monkeypatch):
    import heliodata.nrt_dashboard as module
    from heliodata.nrt_dashboard import build_quick
    from heliodata.nrt_queue import queue_path
    queue = queue_path(tmp_path)
    queue.parent.mkdir(parents=True)
    db = sqlite3.connect(queue)
    db.execute('CREATE TABLE items(product TEXT,item TEXT,observed REAL,payload TEXT,state TEXT,attempts INT,error TEXT,next_try REAL,updated REAL)')
    db.executemany('INSERT INTO items(product,item,observed,state) VALUES (?,?,?,?)',
                   [('EUI174', 'a', 10., 'done'), ('EUI174', 'b', 20., 'done'), ('AIA171', 'c', 30., 'pending')])
    db.commit(); db.close()
    monkeypatch.setattr(module, 'bandwidth', lambda root, now: dict(clients=[dict(source='eui')], rates=None))
    monkeypatch.setattr(module, 'connection', lambda path: (_ for _ in ()).throw(AssertionError('catalog opened')))
    eui = tmp_path/'manifests/operations/acquisition/eui'
    eui.mkdir(parents=True)
    (eui/'status.json').write_text(json.dumps(dict(errors=[dict(stage='listing', error='boom', at=datetime.fromtimestamp(START+50, UTC).isoformat())])))
    rows = {row['id']: row for row in build_quick(tmp_path, START+100)['rows']}
    assert len(rows) == 9 and 'aia171' not in rows
    assert (rows['so-eui174']['count'], rows['so-eui174']['last']) == (2, 20.)
    assert rows['so-eui174']['state'] == '오류' and rows['so-eui174']['worker_active']
    assert rows['hmi']['state'] == '수집기 중지' and rows['hmi']['last'] is None


def test_originals_moved_into_the_raw_archive_or_written_at_their_layout_path_are_counted(tmp_path,monkeypatch):
    from heliodata import raw_moves
    archive=tmp_path/'raw';monkeypatch.setattr(raw_moves,'ARCHIVE',archive);raw_moves._state.update(archive=None)
    root=tmp_path/'nrt';db=setup(root)
    moved_euvi=archive/'nrt/sta/euvi/L0/195/ssc/2026/10/01/a_n7euA.fts';moved_euvi.parent.mkdir(parents=True);moved_euvi.write_bytes(b'x')
    db.execute('INSERT INTO observation_records VALUES(?,?,?,?,?)',('EUVI','195','2026-10-01T00:00:00Z',str(root/'sta/euvi/raw/195/a_n7euA.fts'),'s1'))
    db.commit();db.close()
    folder=root/'sdo/hmi.m_720s_nrt';folder.mkdir(parents=True)
    moved=archive/'nrt/sdo/hmi/M_720s_nrt/jsoc/2026/10/01/hmi.M_720s_nrt.1.magnetogram.fits';moved.parent.mkdir(parents=True)
    moved.write_bytes(b'moved original')
    (folder/'moved.fits.json').write_text(json.dumps({'observed_utc':'2026-10-01T00:11:23Z'}))
    written=archive/'nrt/sdo/hmi/M_720s_nrt/jsoc/2026/10/01/hmi.M_720s_nrt.2.magnetogram.fits';written.write_bytes(b'new original')
    (folder/'new.fits.json').write_text(json.dumps({'observed_utc':'2026-10-01T01:11:23Z','file':str(written)}))
    (folder/'gone.fits.json').write_text(json.dumps({'observed_utc':'2026-10-01T02:11:23Z'}))
    (archive/'manifests').mkdir(parents=True)
    (archive/'manifests/moves.jsonl').write_text(''.join(json.dumps(r)+chr(10) for r in [
        {'source':str(folder/'moved.fits'),'target':str(moved),'outcome':'renamed'},
        {'source':str(root/'sta/euvi/raw/195/a_n7euA.fts'),'target':str(moved_euvi),'outcome':'renamed'}]))
    rows=build(root,START+86400)['rows']
    hmi=next(r for r in rows if r['id']=='hmi');sta=next(r for r in rows if r['id']=='sta195')
    assert hmi['count']==2 and hmi['missing']==1
    assert sta['count']==1 and sta['missing']==0
