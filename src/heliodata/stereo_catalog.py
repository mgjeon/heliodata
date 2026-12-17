"""Catalog-only SECCHI/EUVI discovery for Science and beacon NRT."""
import re
import threading
import time
import uuid
from datetime import UTC, datetime
from hashlib import sha256
from urllib.parse import urlsplit
from urllib.request import urlopen

from .beacon_catalog import COLUMNS, CatalogError, parse_beacon_catalog
from .vpn_route import vpn_fallback

SCIENCE_SUMMARY='https://stereo-ssc.nascom.nasa.gov/data/ins_data/secchi/L0/a/summary/'
SCIENCE_IMAGES='https://stereo-ssc.nascom.nasa.gov/data/ins_data/secchi/L0_YMD/a/img/euvi/'
NRT_SUMMARY='https://stereo-ssc.nascom.nasa.gov/data/beacon/ahead/secchi/summary/'
NRT_IMAGES='https://stereo-ssc.nascom.nasa.gov/pub/beacon/ahead/secchi/img/euvi/'
_MONTH_CACHE={}
_MONTH_LOCK=threading.RLock()


@vpn_fallback
def _read_catalog(url, timeout):
    with urlopen(url, timeout=timeout) as response:
        actual_url = response.geturl()
        if urlsplit(actual_url).hostname != 'stereo-ssc.nascom.nasa.gov':
            raise CatalogError('Catalog left official NASA host')
        return response.read(), actual_url, response.headers.get('Last-Modified')


def parse_science_catalog(text):
    lines=text.lstrip('\ufeff').splitlines()
    if not lines or lines[0].split()!=COLUMNS:raise CatalogError('Unrecognized Science SECCHI text schema')
    rows=[];separator=False
    for number,line in enumerate(lines[1:],2):
        if not line.strip():continue
        if re.fullmatch(r'=+',line.strip()):separator=True;continue
        fields=[v.strip() for v in line.split('|')]
        if not separator or len(fields)!=15:raise CatalogError(f'Malformed Science catalog line {number}')
        if fields[2]!='EUVI':raise CatalogError('Science EUVI catalog contains another telescope')
        # The full Science summary also lists the SW/beacon transmissions.
        # They remain NRT and must never become Science observations.
        if re.fullmatch(r'\d{8}_\d{6}_n7euA\.fts',fields[0]):continue
        if not re.fullmatch(r'\d{8}_\d{6}_[A-Za-z0-9]+\.fts',fields[0]):raise CatalogError('Unsafe Science EUVI filename')
        supported=bool(re.fullmatch(r'\d{8}_\d{6}_n[45]euA\.fts',fields[0]))
        actual=datetime.strptime(fields[1],'%Y/%m/%d %H:%M:%S').replace(tzinfo=UTC)
        wave=int(fields[7]);missing=int(fields[14])
        if wave not in (171,195,284,304):continue
        rows.append({'filename':fields[0],'observed_at':actual.isoformat(),'catalog_dateobs_utc':actual.isoformat(),
            'wavelength':wave,'exposure_seconds_catalog':float(fields[3]),'missing_blocks_catalog':missing,
            'destination_catalog':fields[10],'catalog_line':number,'stream':'science',
            'supported_filename':supported})
    if not separator:raise CatalogError('Missing SECCHI catalog separator')
    return rows


def discover_euvi(start,end,stream,*,timeout=30,cache_root=None):
    from .timeutil import utc
    start,end=utc(start),utc(end)
    if stream not in ('science','nrt'):raise ValueError('EUVI requires Science/NRT')
    month=start.replace(day=1,hour=0,minute=0,second=0,microsecond=0);rows=[];catalogs=[];excluded=[]
    while month<end:
        summary=SCIENCE_SUMMARY if stream=='science' else NRT_SUMMARY
        url=summary+f'sccA{month:%Y%m}.img.eu'
        with _MONTH_LOCK:
            cached=_MONTH_CACHE.get(url)
            if cached and time.monotonic()-cached['at']<300:
                raw,text,actual_url,modified,digest,parsed=(cached[k] for k in ('raw','text','actual_url','modified','digest','parsed'))
                reused=True
            else:
                raw,actual_url,modified=_read_catalog(url,timeout)
                text=raw.decode('utf-8')
                digest=sha256(raw).hexdigest();parsed=parse_science_catalog(text) if stream=='science' else parse_beacon_catalog(text)
                _MONTH_CACHE[url]={'at':time.monotonic(),'raw':raw,'text':text,'actual_url':actual_url,'modified':modified,'digest':digest,'parsed':parsed}
                reused=False
        catalog={'url':url,'actual_url':actual_url,'sha256':digest,'last_modified':modified,'record_count':len(parsed),'reused_within_300_seconds':reused}
        if cache_root is not None:
            from .archive import path as archive_path
            path=archive_path(cache_root,'operations/acquisition/euvi/text-catalogs')/stream/month.strftime('%Y%m')/(digest+'.txt')
            path.parent.mkdir(parents=True,exist_ok=True)
            if not path.exists():
                pending=path.with_name(path.name+'.'+uuid.uuid4().hex+'.part')
                try:pending.write_bytes(raw);pending.replace(path)
                finally:pending.unlink(missing_ok=True)
            elif sha256(path.read_bytes()).hexdigest()!=digest:raise CatalogError('Saved text catalog SHA mismatch')
            catalog['file']=str(path)
        else:catalog['raw_text']=text
        catalogs.append(catalog)
        for row in parsed:
            epoch=utc(row['observed_at'])
            # Summary DATE-OBS is truncated to seconds; DATE-AVG/exposure can
            # move a boundary frame. Download padded candidates, admit exact FITS time.
            if start<=epoch<end:
                if row.get('supported_filename') is False:
                    excluded.append({**row,'reason':'unsupported Science filename family','catalog_url':url})
                    continue
                file_day=datetime.strptime(row['filename'][:8],'%Y%m%d')
                base=SCIENCE_IMAGES+file_day.strftime('%Y/%m/%d')+'/' if stream=='science' else NRT_IMAGES+file_day.strftime('%Y%m%d')+'/'
                rows.append({**row,'url':base+row['filename'],'catalog_url':url,'catalog_sha256':digest,'catalog_match':True})
        month=month.replace(year=month.year+1,month=1) if month.month==12 else month.replace(month=month.month+1)
    return {'schema':'phomap-euvi-text-search-v1','stream':stream,'window':[start.isoformat(),end.isoformat()],
            'status':'queried','catalogs':catalogs,'records':rows,'excluded':excluded,'data_absence_verified':not rows and not excluded,
            'absence_scope':'catalog observations in inspected window at query time'}
