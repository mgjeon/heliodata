"""Read-only live NRT timeline. No discovery, downloads or archive mutations."""
from collections import Counter
from collections import defaultdict
from datetime import datetime, timezone
import hashlib
import json
import os
from pathlib import Path
import sqlite3
import threading
import time
from functools import lru_cache

from . import raw_moves
from .nrt_cutover import original
from .raw_moves import current
from .nrt_bandwidth import PRIORITIES, RATE
from .roots import roots

NRT_ROOT = roots().collection("nrt")
SCIENCE_ROOT = roots().collection("sci")

LIMIT_MBPS = RATE*8/1e6

START = datetime(2026,10,1,tzinfo=timezone.utc).timestamp()
# Rows follow the shared transport priority (heliodata.nrt_bandwidth.PRIORITIES).
SPECS = [('so-phi','Solar Orbiter · PHI-FDT LOS','phi','PHI','los','so/phi/raw'),
         ('so-eui174','Solar Orbiter · EUI-FSI 174','eui','EUI','174','so/eui/raw/174'),
         ('so-eui304','Solar Orbiter · EUI-FSI 304','eui','EUI','304','so/eui/raw/304'),
         ('sta195','STEREO-A · EUVI 195','sta','EUVI','195','sta/euvi/raw/195'),
         ('sta304','STEREO-A · EUVI 304','sta','EUVI','304','sta/euvi/raw/304'),
         ('hmi','SDO · HMI LOS','hmi','hmi.m_720s_nrt',None,'sdo/hmi.m_720s_nrt'),
         ('aia171','SDO · AIA 171','aia','AIA','171','sdo/aia/hmi-matched/matched/171'),
         ('aia193','SDO · AIA 193','aia','AIA','193','sdo/aia/hmi-matched/matched/193'),
         ('aia304','SDO · AIA 304','aia','AIA','304','sdo/aia/hmi-matched/matched/304'),
         # Maps after every disk product: HMI > GONG > ADAPT. Folders separated by ';' are one row.
         ('hmi-synoptic','HMI synoptic map (mr)','hmimap','hmi.Synoptic_Mr_720s',None,'sdo/hmi.Synoptic_Mr_720s'),
         ('hmi-synoptic-nrt','HMI synoptic map (mr, NRT)','hmimap','hmi.synoptic_mr_720s_nrt',None,'sdo/hmi.synoptic_mr_720s_nrt'),
         ('hmi-synoptic-polfil','HMI synoptic map (mr, polfil)','hmimap','hmi.synoptic_mr_polfil_720s',None,'sdo/hmi.synoptic_mr_polfil_720s'),
         ('hmi-daily','HMI daily map (mr)','hmimap','hmi.mrdailysynframe_720s_nrt',None,'sdo/hmi.mrdailysynframe_720s_nrt'),
         ('hmi-polfil','HMI daily map (mr, polfil)','hmimap','hmi.mrdailysynframe_polfil_720s_nrt',None,'sdo/hmi.mrdailysynframe_polfil_720s_nrt'),
         ('gong-nqs','GONG synoptic map (mrnqs, zero-point)','gong','gong-nqs',None,'map/gong/gong-nqs'),
         ('gong-zqs','GONG hourly map (mrzqs, zero-point)','gong','gong-zqs',None,'map/gong/gong-zqs'),
         ('adapt-gong','ADAPT-GONG','adapt','adapt-gong',None,'map/adapt/adapt-gong'),
         ('adapt-hmi','ADAPT-HMI','adapt','adapt-hmi',None,'map/adapt/adapt-hmi'),
         ('adapt-hmi-phi','ADAPT-HMI-PHI','adapt','adapt-hmi-phi',None,'map/adapt/adapt-hmi-phi')]
_cache={}
_lock=threading.Lock()
_hashes={}
SOURCE_ROOTS={'nrt':NRT_ROOT,'science':SCIENCE_ROOT}


@lru_cache(maxsize=32768)
def _read_json(path, mtime, size):
    return json.loads(Path(path).read_text(encoding='utf-8'))


def read(path, default=None):
    try:
        stat=path.stat()
        return _read_json(str(path),stat.st_mtime_ns,stat.st_size)
    except (OSError,ValueError):return default


def epoch(value):
    t=datetime.fromisoformat(value.replace('Z','+00:00'))
    if t.tzinfo is None:raise ValueError('Observation time has no timezone')
    return t.timestamp()


def alive(pid, installed=0):
    if os.name=='nt':
        import ctypes
        from ctypes import wintypes
        kernel=ctypes.WinDLL('kernel32',use_last_error=True)
        kernel.OpenProcess.argtypes=[wintypes.DWORD,wintypes.BOOL,wintypes.DWORD]
        kernel.OpenProcess.restype=wintypes.HANDLE
        kernel.CloseHandle.argtypes=[wintypes.HANDLE]
        kernel.GetExitCodeProcess.argtypes=[wintypes.HANDLE,ctypes.POINTER(wintypes.DWORD)]
        kernel.GetProcessTimes.argtypes=[wintypes.HANDLE]+[ctypes.POINTER(wintypes.FILETIME)]*4
        handle=kernel.OpenProcess(0x1000,False,pid)
        if not handle:return False
        try:
            code=wintypes.DWORD()
            if not kernel.GetExitCodeProcess(handle,ctypes.byref(code)) or code.value!=259:return False
            values=[wintypes.FILETIME() for _ in range(4)]
            if installed and kernel.GetProcessTimes(handle,*[ctypes.byref(v) for v in values]):
                created=((values[0].dwHighDateTime<<32)|values[0].dwLowDateTime)/1e7-11644473600
                if created>installed+2:return False
            return True
        finally:kernel.CloseHandle(handle)
    try:os.kill(pid,0);return True
    except OSError:return False


def timeline(times, end, start=START, bucket_seconds=3600):
    points=sorted(t for t in times if start<=t<=end)
    unique=sorted(set(points))
    counts=Counter(int((t-start)//bucket_seconds) for t in unique)
    return dict(count=len(points),observation_times=len(unique),first=points[0] if points else None,
                last=points[-1] if points else None,buckets=[[i,n] for i,n in sorted(counts.items())])


def digest(path):
    stat=path.stat();key=(str(path),stat.st_size,stat.st_mtime_ns)
    if key not in _hashes:
        with path.open('rb') as stream:_hashes[key]=hashlib.file_digest(stream,'sha256').hexdigest()
    return _hashes[key]


def connection(path):
    if not path.is_file():raise FileNotFoundError(f'Catalog unavailable: {path}')
    db=sqlite3.connect(path.as_uri()+'?mode=ro',uri=True,timeout=2)
    db.execute('PRAGMA query_only=ON')
    return db


def source_owner(root, mode):
    from .data_roots import observation_root
    owner=Path(observation_root(root,mode)).resolve()
    if (owner/'manifests/catalog.sqlite3').is_file():return owner
    # The original owners are explicitly assigned by the user. Reading their
    # local evidence must not depend on the unrelated product volume staying
    # mounted. This fallback never creates or publishes a source catalog.
    candidate=SOURCE_ROOTS[mode]
    ready=read(candidate/'manifests/source-ready.json',{})
    if (candidate/'manifests/catalog.sqlite3').is_file() and (mode=='science' or ready.get('status')=='ready'):
        return candidate.resolve()
    return owner


def bandwidth(root, now):
    try:
        with connection(root/'manifests/operations/bandwidth/budget.sqlite3') as db:
            end=int(now)
            rates={str(n):db.execute('SELECT coalesce(sum(bytes),0)*8.0/?/1000000 FROM usage WHERE second>=? AND second<?',
                                   (n,end-n,end)).fetchone()[0] for n in (10,60)}
            peak=db.execute('SELECT max(n) FROM (SELECT sum(bytes)*8.0/1000000 n FROM usage WHERE second>=? AND second<? GROUP BY second)',(end-300,end)).fetchone()[0] or 0
            clients=[dict(pid=p,source=s) for p,s,installed in db.execute('SELECT pid,source,installed FROM clients') if alive(p,installed)]
            queues=[dict(priority=p,count=n) for p,n in db.execute('SELECT priority,count(*) FROM waiters WHERE heartbeat>? GROUP BY priority',(time.monotonic()-3,))]
        return dict(rates=rates,peak=peak,limit_mbps=LIMIT_MBPS,clients=clients,queues=queues,error=None)
    except (OSError,sqlite3.Error) as exc:
        return dict(rates=None,peak=None,limit_mbps=LIMIT_MBPS,clients=[],queues=[],error=str(exc))


def record_key(item):
    keys=item.get('keywords',{})
    segment=item.get('segment',{})
    return (keys.get('T_REC'),keys.get('CAMERA'),segment.get('name'),
            segment.get('storage_path'),keys.get('*recnum*'))


RECENT_ERROR_SECONDS=3600  # older status errors are history, not the current state


# NRT dashboard row -> NRT queue key, in dashboard (transfer priority) order.
QUEUE_KEYS={'so-phi':'PHI','so-eui174':'EUI174','so-eui304':'EUI304',
            'sta195':'EUVI195','sta304':'EUVI304','hmi':'HMI','aia171':'AIA171','aia193':'AIA193',
            'aia304':'AIA304','hmi-synoptic':'synoptic','hmi-synoptic-nrt':'synoptic-nrt','hmi-synoptic-polfil':'synoptic-polfil',
            'hmi-daily':'daily','hmi-polfil':'polfil','gong-nqs':'gong-nqs','gong-zqs':'gong-zqs',
            'adapt-gong':'adapt-gong','adapt-hmi':'adapt-hmi','adapt-hmi-phi':'adapt-hmi-phi'}


def recent_error(error, now):
    try:return now-datetime.fromisoformat(str(error.get('at')).replace('Z','+00:00')).timestamp()<=RECENT_ERROR_SECONDS
    except (AttributeError,TypeError,ValueError):return False


def retry_error(error):
    message=str(error).lower()
    # Transfers the collector retries by itself: resets, time-outs, closed or aborted
    # connections, server-side gateway errors, a briefly failing name lookup, a MEDOC mirror
    # that has not registered the file yet, a briefly locked queue, a dropped response and a
    # listing the source has not published yet (a long gap still shows as a stale observation).
    return any(s in message for s in ('reset','10054','10053','timeout','time-out','timed out','10060','database is locked',
                                      'getaddrinfo failed','11001','11002','medoc has no unique matching record',
                                      'incompleteread','fits http content length mismatch','winerror 32]',
                                      'http error 404','connectionabortederror',
                                      'connection broken','remote end closed','remotedisconnected','eof occurred',
                                      'handshake','http error 408','http error 429','http error 500','http error 502',
                                      'http error 503','http error 504'))


AIA_SLOT_SECONDS=720  # aia_hmi_retention keeps every 12-minute UTC slot


def aia_slot_done(minute, kept):
    return any(minute+d in kept for d in range(-2,3))


def aia_gap_reasons(slots, observed, unmatched, buckets, end):
    """Explain empty hours of the fixed 12-minute AIA slot policy."""
    kept={int(t//60) for t in observed};unmatched={int(t//60) for t in unmatched}
    targets=defaultdict(set)
    for t in slots:targets[int((t-START)//3600)].add(int(t//60))
    saved={i for i,n in buckets if n};gaps=[]
    for i in range(int((end-START)//3600)+1):
        if i in saved:continue
        selected=targets.get(i,set());waiting={m for m in selected if not aia_slot_done(m,kept)}
        kind=('not_selected' if not selected else 'unavailable' if waiting and waiting<=unmatched else
              'pending' if waiting else 'matched_adjacent')
        gaps.append([i,kind])
    waiting={int(t//60) for t in slots if not aia_slot_done(int(t//60),kept)}
    return gaps,len(waiting-unmatched),len(waiting&unmatched)


def cached_aia_absences(root, slots, observed, channel, now):
    """Only fresh or settled successful official listings can establish absent candidates."""
    kept={int(t//60) for t in observed};missing=[]
    for t in set(slots):
        if aia_slot_done(int(t//60),kept):continue
        hours={int((t+delta)//3600)*3600 for delta in (-120,0,120)}
        candidates=[];verified=True
        for hour in hours:
            stamp=datetime.fromtimestamp(hour,timezone.utc).strftime('%Y%m%dT%H')
            p=root/'sdo/aia/hmi-matched/metadata/listings'/(stamp+'.json')
            try:
                mtime=p.stat().st_mtime
                # A listing saved a day after its hour ended is final.
                if now-mtime>3600 and mtime<=hour+3600+86400:verified=False;break
            except OSError:verified=False;break
            records=read(p)
            if not isinstance(records,list) or not records:verified=False;break
            if any(not isinstance(r,dict) or 'nominal' not in r or r.get('channel') not in ('171','193','304') for r in records):
                verified=False;break
            candidates.extend(records)
        if verified and not any(r.get('channel')==channel and abs(int(epoch(r['nominal'])//60)-int(t//60))<=2 for r in candidates):
            missing.append(t)
    return missing


def beacon_proof(root):
    directory=root/'manifests/operations/acquisition/euvi/stereo-a/beacon-catalogs'
    for path in sorted(directory.glob('*.json'),key=lambda p:p.stat().st_mtime,reverse=True):
        saved=read(path,{})
        raw=saved.get('raw_text')
        if not raw or any(e.get('phase')=='catalog' for e in saved.get('errors',[])):continue
        try:
            from .beacon_catalog import parse_beacon_catalog
            records=parse_beacon_catalog(raw)
            if records:return dict(counts=dict(Counter(str(r['wavelength']) for r in records)),
                                   first=min(r['observed_at'] for r in records),last=max(r['observed_at'] for r in records),
                                   url=saved.get('catalog_url'))
        except (ValueError,KeyError):continue
    return None


def collector_statuses(root):
    status_paths={'so-eui174':'eui/status.json','so-eui304':'eui/status.json',
                  'so-phi':'solar-raw/phi/status.json','sta':'euvi/stereo-a/status.json'}
    statuses={k:read(root/'manifests/operations/acquisition'/p,{}) for k,p in status_paths.items()}
    statuses['hmi']=read(root/'sdo/metadata/status.json',{})
    statuses['aia']=read(root/'sdo/aia/hmi-matched/status.json',{})
    for family in ('hmimap','gong','adapt'):
        statuses[family]=read(root/'manifests/operations/acquisition/maps'/('hmi' if family=='hmimap' else family)/'status.json',{})
    return statuses


def product_errors(priority, source, ch, errors):
    """The errors of one collector's status that concern this product."""
    if priority in ('hmi','hmimap'):
        series=lambda e:e.get('series') or (e['item'].get('series') if isinstance(e.get('item'),dict) else None)
        errors=[e for e in errors if not series(e) or series(e) in source.split(';')]
    if priority in ('gong','adapt'):
        errors=[e for e in errors if e.get('stage')=='listing' or e.get('product')==source]
    if priority=='aia':
        errors=[e for e in errors if not e.get('url') or '_0'+ch+'.fits' in e['url'] or not e['url'].endswith('.fits')]
    return errors


def lasting_errors(errors, now):
    return [e for e in errors if isinstance(e,dict) and recent_error(e,now)
            and not retry_error(e) and 'NoDataDirectory' not in str(e)]


def build(root, now=None):
    root=Path(root).resolve();now=now or time.time()
    bw=bandwidth(root,now)
    statuses=collector_statuses(root)
    history=read(root/'sta/metadata/canonical-revision-recovery-20261026.json',{})
    historical={x['expected_sha256'] for x in history.get('unresolved',[])}
    db=None;db_error=None
    try:db=connection(root/'manifests/catalog.sqlite3')
    except (OSError,sqlite3.Error) as exc:db_error=str(exc)
    rows=[];proof=beacon_proof(root)
    aia_slots=list(range(int(START),int(now)+1,AIA_SLOT_SECONDS))
    for key,label,priority,source,ch,folder in SPECS:
        row=dict(id=key,label=label,priority=priority,folder=str(root/folder),error=None,missing=0,
                 historical_mismatches=0,latest=None,time_basis='FITS')
        stamps=[];stored_keys=set();stored_urls=set()
        try:
            if priority in ('phi','eui','sta'):
                if db is None:raise ValueError(db_error)
                for stamp,file,sha in db.execute('SELECT observed_at,file,sha256 FROM observation_records WHERE source=? AND channel=? AND observed_at>=?',(source,ch,'2026-10-01')):
                    path=Path(current(Path(file) if Path(file).is_absolute() else root/file))
                    if not path.is_file():row['missing']+=1;continue
                    if sha in historical and digest(path)!=sha:
                        row['historical_mismatches']+=1;continue
                    stamps.append(epoch(stamp))
            else:
                directories=[root/f for f in folder.split(';')]
                # A map folder appears with its first download.
                maps=priority in ('hmimap','gong','adapt')
                for directory in directories:
                    if not directory.is_dir() and not maps:raise FileNotFoundError(f'Original folder unavailable: {directory}')
                row['unknown_times']=0;row['outside_period']=0
                receipts=[r for d in directories if d.is_dir() for r in d.rglob('*.fits.json' if folder.startswith('sdo/') else '*.json')]
                for receipt in receipts:
                    item=read(receipt)
                    if item is None:raise ValueError(f'Unreadable receipt: {receipt}')
                    held=original(receipt,item)
                    if not held.is_file():row['missing']+=1;continue
                    if item.get('sha256') and item.get('bytes')==held.stat().st_size:
                        stored_keys.add(record_key(item))
                        if item.get('url'):stored_urls.add(item['url'])
                    stamp=item.get('observed_utc')
                    if not stamp:row['unknown_times']+=1;continue
                    t=epoch(stamp)
                    if not START<=t<=now:row['outside_period']+=1;continue
                    stamps.append(t)
                if priority in ('hmi','hmimap'):
                    row['time_basis']='DRMS T_OBS 연계'
            row.update(timeline(stamps,now))
        except (OSError,ValueError,KeyError,sqlite3.Error) as exc:
            row.update(count=None,observation_times=None,first=None,last=None,buckets=[],error=str(exc))
        state=statuses.get(key,statuses.get(priority,{})) or {}
        errors=product_errors(priority,source,ch,state.get('errors',[]))
        resolved=[e for e in errors if e.get('url') in stored_urls or (isinstance(e.get('item'),dict) and record_key(e['item']) in stored_keys)]
        errors=[e for e in errors if e not in resolved]
        active=any(x['source']==priority for x in bw['clients'])
        phase=state.get('phase',state.get('status'))
        # Normal operation reads '수집 중': listing, waiting for bandwidth or the next cycle,
        # retried transfers, records the source never provides and past errors are all normal.
        # Only a missing original, a stopped collector or a recent error that is not a retried
        # transfer or a proven absence changes the state.
        lasting=lasting_errors(errors,now)
        row['state']=('확인 필요' if row['error'] or row['missing'] else
                      '수집기 중지' if not active else '오류' if lasting else '수집 중')
        row['worker_active']=active
        summaries=[{k:e[k] for k in ('error','url','stage','phase','status') if k in e}
                   if isinstance(e,dict) else str(e) for e in errors[:20]]
        row['detail']=dict(phase=phase,activity=state.get('activity'),errors=summaries,error_count=len(errors),
                           recent_error_count=sum(isinstance(e,dict) and recent_error(e,now) for e in errors),
                           resolved_history_count=len(resolved),
                           updated=state.get('updated_utc') or state.get('heartbeat_at') or state.get('utc') or state.get('last_cycle_at'),
                           downloaded=state.get('downloaded'),reused=state.get('reused'),verified=state.get('verified'))
        if row['historical_mismatches'] and not row['missing'] and not row['error']:
            row['detail']['reason']='현재 수신본은 보존돼 있습니다. 과거에 등록된 다른 revision의 SHA 바이트를 찾지 못한 이력으로, 현재 파일 손상이나 수집 중단을 뜻하지 않습니다.'
        elif key=='so-phi' and errors:
            row['detail']['reason']='이 컴퓨터에서 MPS 연결이 timeout입니다. 별도 SOAR 조회는 계속되며, 출처 연결 실패를 데이터 없음으로 보지 않습니다.'
        elif errors and all(retry_error(e) or 'NoDataDirectory' in str(e) for e in errors) and any(retry_error(e) for e in errors):
            row['detail']['reason']='연결 끊김 또는 일시 오류로 아직 수신되지 않은 자료입니다. 원본 미제공이 확인된 상태가 아닙니다.'
        if priority in ('hmi','hmimap'):
            unprovided=[e for e in errors if 'NoDataDirectory' in str(e)]
            row['detail']['unavailable_records']=len(unprovided)
            row['gaps']=[[int((epoch(e['item']['recorded_utc'])-START)//3600),'unavailable']
                         for e in unprovided if isinstance(e.get('item'),dict) and e['item'].get('recorded_utc')]
            if unprovided:row['detail']['reason']='공식 DRMS에 record는 있으나 FITS 원본 경로가 NoDataDirectory인 항목입니다. 이 표시는 T_REC 기준의 원본 미제공 증거이며 실제 관측시각을 추정하지 않습니다.'
            if unprovided and any(retry_error(e) for e in errors):row['detail']['reason']+=' 그 외 일시 전송 오류는 재시도 대상입니다.'
        if priority=='aia':
            selection=read(root/'sdo/aia/hmi-matched/selection.json',{})
            missing_candidates=selection.get('unmatched',state.get('unmatched',[])) if phase=='listing' else state.get('unmatched',[])
            unmatched=cached_aia_absences(root,aia_slots,stamps,ch,now)
            row['gaps'],pending,absent=aia_gap_reasons(aia_slots,stamps,unmatched,row['buckets'],now)
            row['detail'].update(pending_matches=pending,unavailable_matches=absent,
                previous_unmatched_count=sum(x.get('channel')==ch for x in missing_candidates),
                reason='AIA는 HMI 유무와 관계없이 매 12분 UTC 슬롯을 보존합니다. 아직 받지 못한 슬롯은 수집 대기이며, 공식 목록에서 후보 없음이 확인된 슬롯만 미제공으로 구분합니다.')
        rows.append(row)
    if db:db.close()
    report=read(root/'manifests/operations/nrt-monitor/last-report.json',{})
    checks=report.get('verified',report.get('validation',{}).get('verified',[]))
    phi_queue=read(root/'manifests/operations/acquisition/nrt-refresh/phi/status.json',{})
    values=phi_queue.get('urls',{});values=values.values() if isinstance(values,dict) else values
    phi_errors=[x for x in values if isinstance(x,dict) and x.get('error')]
    return dict(generated=datetime.fromtimestamp(now,timezone.utc).isoformat(),root=str(root),start=START,end=now,
                bucket_seconds=3600,rows=rows,bandwidth=bw,total_files=(sum(x['count'] or 0 for x in rows) if any(x['count'] is not None for x in rows) else None),
                validation=dict(time=report.get('validated_utc') or report.get('report_utc'),checked=len(checks),
                                passed=sum(bool(x.get('sha_pass',x.get('matches_receipt',False))) for x in checks),
                                full_audit=False),phi_retry_errors=len(phi_errors),
                phi_next_retry=min((x['next_check_at'] for x in phi_errors if x.get('next_check_at')),default=None))


def build_quick(root, now=None, done=None, *, bw=None):
    """The hourly table's model from the queue and status files, without touching any original.

    Listing and stat-ing the archive takes up to an hour on the USB disk, so checking that
    originals still exist stays with the full model the site shows.
    """
    from .nrt_queue import queue_path
    from .nrt_queue_metrics import item_summaries, read_snapshot
    root=Path(root).resolve();now=now or time.time()
    bw=bandwidth(root,now) if bw is None else bw
    statuses=collector_statuses(root)
    if done is None:
        with read_snapshot(queue_path(root)) as db:
            done={product:(count,last) for product,state,count,last,_,_ in item_summaries(db) if state=='done'}
    rows=[]
    for key,label,priority,source,ch,folder in SPECS:
        state=statuses.get(key,statuses.get(priority,{})) or {}
        errors=product_errors(priority,source,ch,state.get('errors',[]))
        active=any(x['source']==priority for x in bw['clients'])
        count,last=done.get(QUEUE_KEYS[key],(0,None))
        rows.append(dict(id=key,label=label,priority=priority,count=count,last=last,error=None,missing=0,latest=None,buckets=[],
                         worker_active=active,state='수집기 중지' if not active else '오류' if lasting_errors(errors,now) else '수집 중',
                         detail=dict(error_count=len(errors))))
    return dict(generated=datetime.fromtimestamp(now,timezone.utc).isoformat(),root=str(root),start=START,end=now,
                bucket_seconds=3600,rows=rows,bandwidth=bw)


def build_etc(root, now=None):
    """Keep the original dataset registry as read-only historical timelines."""
    DATASETS = ()  # the retired dataset registry (phomap.data_jobs.DATASETS) is empty
    now=now or time.time();rows=[];all_stamps=[];directory_files={}
    def present(path):
        parent=path.parent
        if parent not in directory_files:
            try:
                with os.scandir(parent) as entries:directory_files[parent]={e.name for e in entries if e.is_file()}
            except FileNotFoundError:directory_files[parent]=set()
        if path.name in directory_files[parent]:return True
        moved=raw_moves.moved(path)  # an original rawarchive moved into D:/raw
        return moved is not None and moved!=path and present(moved)
    owners={mode:source_owner(root,mode) for mode in ('science','nrt')}
    catalogs={};catalog_errors={};jobs={};downloads={};historical={}
    for mode,owner in owners.items():
        history=read(owner/'sta/metadata/canonical-revision-recovery-20261026.json',{})
        historical[mode]={x['expected_sha256'] for x in history.get('unresolved',[])}
        try:
            with connection(owner/'manifests/catalog.sqlite3') as db:
                catalogs[mode]=db.execute('SELECT source,channel,observed_at,file,sha256 FROM observation_records').fetchall()
        except (OSError,sqlite3.Error) as exc:catalog_errors[mode]=str(exc);catalogs[mode]=[]
        for p in (owner/'manifests/collection-ui').glob('*.json'):
            if p.name.endswith('.records.json'):continue
            value=read(p,{})
            if isinstance(value,dict) and value.get('dataset'):
                old=jobs.get(value['dataset'],{})
                if str(value.get('updated',''))>=str(old.get('updated','')):jobs[value['dataset']]=value
        for p in (owner/'manifests/collection-ui/downloads').glob('*/*.json'):
            value=read(p,{})
            if isinstance(value,dict):downloads.setdefault(mode,[]).append(value)
    for spec in DATASETS:
        mode=spec['stream'];owner=owners[mode];source=spec.get('instrument','').upper()
        native={};missing=0;unknown=0;mismatches=0;job=jobs.get(spec['id'],{})
        if spec['kind']=='spacecraft' or spec['id']=='hmi-cr':
            chosen='HMI' if spec['id']=='hmi-cr' else source
            for src,ch,stamp,file,sha in catalogs[mode]:
                if src!=chosen:continue
                if chosen=='HMI' and (ch=='synoptic')!=(spec['id']=='hmi-cr'):continue
                path=Path(file) if Path(file).is_absolute() else owner/file
                if not present(path):missing+=1;continue
                if sha in historical[mode] and digest(path)!=sha:
                    mismatches+=1;continue
                try:native[sha]=epoch(stamp)
                except (ValueError,TypeError):unknown+=1
        # Exact old explicit-download receipts retain dataset and time evidence.
        for receipt in downloads.get(mode,[]):
            record=receipt.get('record',{});file=receipt.get('file');stamp=record.get('observed_at')
            if not file:continue
            path=Path(file) if Path(file).is_absolute() else owner/file
            matches=spec['id'] in path.parts
            if not matches or not present(path):continue
            if not stamp:unknown+=1;continue
            try:native[receipt.get('sha256') or str(path)]=epoch(stamp)
            except (ValueError,TypeError):unknown+=1
        if spec['id']=='hmi-daily-nrt':
            for receipt in (owner/'sdo'/spec['provider']).rglob('*.fits.json'):
                value=read(receipt,{})
                if value.get('observed_utc') and original(receipt,value).is_file():
                    try:native[value['sha256']]=epoch(value['observed_utc'])
                    except (ValueError,KeyError,TypeError):unknown+=1
        stamps=[t for t in native.values() if t<=now];all_stamps+=stamps
        folder=owner/('map' if spec['kind']=='map' else 'sdo' if source in ('HMI','AIA') else 'sta' if source=='EUVI' else 'so')
        row=dict(id='etc-'+spec['id'],label=spec['label'],priority='etc-'+mode,
                 folder=str(folder),error=catalog_errors.get(mode) if spec['kind']=='spacecraft' or spec['id']=='hmi-cr' else None,
                 missing=missing,historical_mismatches=mismatches,latest=None,time_basis='보관 카탈로그 관측시각',
                 worker_active=False,state='보관 목록',_times=stamps,
                 detail=dict(phase='보관',activity=None,errors=job.get('errors',[]),updated=job.get('updated'),
                             downloaded=None,reused=None,verified=None,original_catalog=job,
                             unknown_times=unknown,unindexed_map=spec['kind']=='map' and spec['id']!='hmi-cr' and not stamps,
                             legacy_url='/data#'+('cr' if spec['id'] in ('hmi-cr','gong-cr') else 'science' if mode=='science' else 'nrt')))
        rows.append(row)
    start=min(all_stamps) if all_stamps else START
    start=int(start//86400)*86400
    bucket=3600 if now-start<90*86400 else 86400
    for row in rows:
        row.update(timeline(row.pop('_times'),now,start,bucket))
        if row['error']:row.update(count=None,observation_times=None,state='기록 확인 필요')
        elif row['missing'] or row['historical_mismatches']:row['state']='참조 확인 필요'
        elif row['detail']['unindexed_map']:row.update(count=None,observation_times=None,state='목록 보관')
        elif row['count']==0:row['state']='목록 보관'
    return dict(mode='etc',generated=datetime.fromtimestamp(now,timezone.utc).isoformat(),root=str(root),
                start=start,end=now,bucket_seconds=bucket,rows=rows,
                total_files=(sum(r['count'] or 0 for r in rows) if any(r['count'] is not None for r in rows) else None),
                bandwidth=dict(rates=None,limit_mbps=LIMIT_MBPS,peak=None,queues=[],clients=[],error=None),
                validation=dict(time=None,checked=0,passed=0,full_audit=False),phi_retry_errors=0,phi_next_retry=None)


def snapshot(root, mode='nrt'):
    owner=source_owner(root,'nrt')
    key=(str(owner),mode)
    with _lock:
        entry=_cache.get(key)
        if entry and time.monotonic()-entry[0]<(120 if mode=='etc' else 15):return entry[1]
        value=build_etc(root) if mode=='etc' else build_quick(owner) if mode=='quick' else build(owner)
        value['mode']=mode
        _cache[key]=(time.monotonic(),value)
        return value
