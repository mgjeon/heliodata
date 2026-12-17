"""Small, provenance-preserving adapters for public SOAR and GONG products."""
from __future__ import annotations

import ftplib
import gc
import hashlib
import json
import os
import re
import shutil
import tarfile
import time
import uuid
from datetime import UTC, datetime, timedelta
from email.message import Message
from html.parser import HTMLParser
from pathlib import Path, PurePosixPath
from urllib.parse import urlencode, urljoin, urlparse
from urllib.request import urlopen

from astropy.io import fits

from .direct_fetch import is_direct, open_url
from .storage import stage_dir, storage_path
from .timeutil import compact_utc
from .vpn_route import relay_destination, vpn_fallback

SOAR_TAP = "https://soar.esac.esa.int/soar-sl-tap/tap/sync"
SOAR_DATA = "https://soar.esac.esa.int/soar-sl-tap/data"


def soar_filename_url(filename: str, *, level: str = 'L2') -> str:
    """Retrieve one immutable filename, never a multi-version data-item bundle."""
    if not re.fullmatch(r'[A-Za-z0-9_.-]+\.fits', filename):
        raise ValueError('Expected a plain SOAR FITS filename')
    if level not in {'L2', 'LL02'}:
        raise ValueError('Unsupported SOAR processing level')
    table = 'v_sc_repository_file' if level == 'L2' else 'v_ll_repository_file'
    query = f"SELECT filepath,filename FROM {table} WHERE filename='{filename}'"
    return SOAR_DATA + '?' + urlencode({'retrieval_type': 'PRODUCT', 'QUERY': query})
GONG_CR_INDEX = "https://gong.nso.edu/data/magmap/crmap.html"
GONG_QR_ROOT = "https://gong.nso.edu/data/magmap/QR"
GONG_DISK_ROOT = "https://gong2.nso.edu/oDM/bzi"
GONG_DISK_FILENAME = re.compile(r"^mrbzi(?P<date>\d{6})t(?P<time>\d{4})\.fits\.gz$", re.IGNORECASE)
GONG_SYNOPTIC_FAMILIES = {
    "gong-bqs": {"directory": "bqs", "prefix": "mrbqs", "selector": "time", "note": "Standard QuickReduce hourly synoptic FITS."},
    "gong-zqs": {"directory": "zqs", "prefix": "mrzqs", "selector": "time", "note": "Zero-point-corrected QuickReduce hourly synoptic FITS."},
    "gong-bqj": {"directory": "bqj", "prefix": "mrbqj", "selector": "time", "note": "Janus QuickReduce hourly synoptic FITS."},
}


class _Links(HTMLParser):
    def __init__(self) -> None:
        super().__init__()
        self.hrefs: list[str] = []

    def handle_starttag(self, tag: str, attrs: list[tuple[str, str | None]]) -> None:
        if tag.lower() == "a":
            href = dict(attrs).get("href")
            if href:
                self.hrefs.append(href)


@vpn_fallback
def _read_json(url: str) -> dict:
    with urlopen(url, timeout=60) as response:
        return json.load(response)


def _sha256(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as stream:
        for block in iter(lambda: stream.read(1024 * 1024), b""):
            digest.update(block)
    return digest.hexdigest()


def _write_json(path: Path, payload: dict) -> None:
    from .archive import manifest_path, metadata_for_file
    path = manifest_path(path)
    payload = metadata_for_file(payload, path)
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(payload, indent=2, sort_keys=True) + "\n", encoding="utf-8")


def _discard_partial(partial: Path) -> None:
    """Remove a failed download; a rejected FITS can keep its handle until collected."""
    try:
        partial.unlink(missing_ok=True)
    except PermissionError:
        gc.collect()
        try:
            partial.unlink(missing_ok=True)
        except PermissionError:
            pass  # Never replace the download's own error; the next attempt overwrites the file.


def _replace_fits(partial: Path, path: Path) -> None:
    for delay in (0.05, 0.1, 0.2, None):
        try:
            partial.replace(path)
            return
        except PermissionError as exc:
            if getattr(exc, 'winerror', None) != 32 or delay is None:
                raise
            if delay == 0.05:
                gc.collect()
            time.sleep(delay)


@vpn_fallback
def _fetch_fits(url: str, path: Path) -> dict:
    path.parent.mkdir(parents=True, exist_ok=True)
    if path.is_file():
        try:
            with path.open("rb") as stream, fits.open(stream, memmap=False) as hdus:
                hdus.verify("exception")
            return {"file": str(path), "size_bytes": path.stat().st_size, "sha256": _sha256(path), "status": "reused"}
        except Exception:  # noqa: BLE001, S110 (a broken local copy is downloaded again)
            pass
    partial = path.with_name(path.name + ".part")
    try:
        with urlopen(url, timeout=120) as response, partial.open("wb") as output:
            headers = getattr(response, 'headers', {})
            length = (headers.get('Content-Length') or '').strip()
            transfer_codings = (headers.get('Transfer-Encoding') or '').lower().split(',')
            shutil.copyfileobj(response, output, length=1024 * 1024)
        if re.fullmatch(r'[0-9]+', length) and not any(coding.strip() == 'chunked' for coding in transfer_codings):
            received = partial.stat().st_size
            if str(received) != (length.lstrip('0') or '0'):
                raise DownloadIntegrityError(f'FITS HTTP content length mismatch: expected {length}, received {received}')
        with partial.open("rb") as stream, fits.open(stream, memmap=False) as hdus:
            hdus.verify("exception")
            if not any(hdu.data is not None for hdu in hdus):
                raise ValueError("Downloaded FITS has no data HDU")
        _replace_fits(partial, path)
    finally:
        _discard_partial(partial)
    return {"file": str(path), "size_bytes": path.stat().st_size, "sha256": _sha256(path), "status": "downloaded"}


class _PrefixedStream:
    """Return sniffed bytes before continuing a non-seekable HTTP stream."""
    def __init__(self,prefix,stream):
        self.prefix=prefix;self.stream=stream

    def read(self,size=-1):
        if size<0:
            prefix,self.prefix=self.prefix,b''
            return prefix+self.stream.read()
        prefix,self.prefix=self.prefix[:size],self.prefix[size:]
        return prefix+self.stream.read(size-len(prefix)) if len(prefix)<size else prefix


class DownloadIntegrityError(ValueError, OSError):
    """A short HTTP body must be downloaded again, never accepted as absence."""


def _validate_soar_fits(path):
    size=path.stat().st_size
    if not size or size%2880:raise ValueError('SOAR FITS is empty or has a truncated block')
    # FITS CHECKSUM/DATASUM describe the stored compressed binary table, not
    # Astropy's virtual decompressed image header. Verify the physical HDUs.
    with fits.open(path,memmap=False,disable_image_compression=True) as hdus:
        hdus.verify('exception')
        has_data=False
        for index,hdu in enumerate(hdus):
            info=hdus.fileinfo(index)
            if info and info['datLoc']+info['datSpan']>size:
                raise ValueError('SOAR FITS data are truncated')
            has_data|=hdu.data is not None
            if 'CHECKSUM' in hdu.header and hdu.verify_checksum()!=1:
                raise ValueError('SOAR FITS CHECKSUM mismatch')
            if 'DATASUM' in hdu.header and hdu.verify_datasum()!=1:
                raise ValueError('SOAR FITS DATASUM mismatch')
        if not has_data:raise ValueError('Downloaded SOAR FITS has no data HDU')
    # Also ensure compressed image payloads actually decode.
    with fits.open(path,memmap=False) as hdus:
        for hdu in hdus:
            if hdu.header.get('NAXIS',0)>=2 and hdu.data is not None:
                _=hdu.data.shape


@vpn_fallback
def _fetch_soar_fits(url: str, path: Path) -> dict:
    """Stream SOAR direct FITS or the requested safe member of a tar archive."""
    path=Path(path)
    path.parent.mkdir(parents=True, exist_ok=True)
    if path.is_file():
        _validate_soar_fits(path)
        return {"file": str(path), "size_bytes": path.stat().st_size, "sha256": _sha256(path), "status": "reused"}
    partial = path.with_name(path.name + '.' + uuid.uuid4().hex + ".part")
    response_format=None
    try:
        with (open_url(url, 120) if is_direct(url) else urlopen(url, timeout=120)) as response:
            from .transfer_progress import receiving
            receiving(partial, getattr(response,"headers",None))
            prefix=response.read(512);stream=_PrefixedStream(prefix,response)
            headers=getattr(response,'headers',{})
            if prefix.startswith((b'SIMPLE  =',b'XTENSION=')):
                response_format='fits'
                disposition=headers.get('Content-Disposition')
                if disposition:
                    metadata=Message();metadata['Content-Disposition']=disposition
                    name=metadata.get_filename()
                    if name is not None and name!=path.name:
                        raise ValueError(f'SOAR FITS filename mismatch: expected {path.name}, received {name}')
                with partial.open('wb') as output:
                    shutil.copyfileobj(stream,output,length=1024*1024)
                    output.flush();os.fsync(output.fileno())
                length=headers.get('Content-Length')
                if length and partial.stat().st_size!=int(length):
                    raise DownloadIntegrityError(f'SOAR FITS HTTP content length mismatch: expected {length}, received {partial.stat().st_size}')
            else:
                if prefix.lstrip().startswith((b'<',b'{',b'[')):
                    raise ValueError('SOAR returned an error document instead of FITS or tar')
                response_format='tar'
                with tarfile.open(fileobj=stream,mode='r|*') as archive:
                    member=None
                    for candidate in archive:
                        name=PurePosixPath(candidate.name.replace('\\','/'))
                        if name.name!=path.name:continue
                        if name.is_absolute() or '..' in name.parts or ':' in name.parts[0]:
                            raise ValueError(f'Unsafe SOAR tar member: {candidate.name}')
                        if candidate.isfile():member=candidate;break
                    if member is None:raise ValueError(f'SOAR tar does not contain {path.name}')
                    source=archive.extractfile(member)
                    if source is None:raise ValueError(f'SOAR tar entry is unreadable: {path.name}')
                    with source,partial.open('wb') as output:
                        shutil.copyfileobj(source,output,length=1024*1024)
                        output.flush();os.fsync(output.fileno())
        _validate_soar_fits(partial)
        partial.replace(path)
    finally:
        partial.unlink(missing_ok=True)
    return {"file": str(path), "size_bytes": path.stat().st_size, "sha256": _sha256(path),
            "status": "downloaded", "response_format":response_format}


def search_phi_disk(target: datetime, *, window_hours: float = 24,level: str='L2',before: bool=False) -> dict:
    target = target.astimezone(UTC)
    lower = (target - timedelta(hours=window_hours)).strftime("%Y-%m-%dT%H:%M:%S")
    if level not in {'L2','LL02'}:raise ValueError('PHI level must be L2 or LL02')
    upper = (target if before else target + timedelta(hours=window_hours)).strftime("%Y-%m-%dT%H:%M:%S")
    query = (
        f"SELECT data_item_id,begin_time,end_time,filename FROM {'v_sc_data_item' if level=='L2' else 'v_ll_data_item'} "
        f"WHERE instrument='PHI' AND level='{level}' "
        f"AND data_item_id LIKE 'solo_{level}_phi-fdt-blos%' "+("AND is_active='True' " if level=='L2' else '')+
        f"AND begin_time>='{lower}' AND begin_time<='{upper}' ORDER BY begin_time"
    )
    query_url = SOAR_TAP + "?" + urlencode({"REQUEST": "doQuery", "LANG": "ADQL", "FORMAT": "json", "QUERY": query})
    response = _read_json(query_url)
    names = [column["name"] for column in response.get("metadata", [])]
    rows = [dict(zip(names, values)) for values in response.get("data", [])]
    for row in rows:
        begin = datetime.fromisoformat(row["begin_time"].replace("Z", "+00:00")).replace(tzinfo=UTC)
        row["delta_seconds"] = abs((begin - target).total_seconds())
    selected = min(rows, key=lambda item: (item["delta_seconds"], item["begin_time"])) if rows else None
    return {"provider": "SOAR", "product": "phi-fdt-blos", "target_utc": target.isoformat(),
            "window_hours": window_hours, "query": query, "query_url": query_url,
            "candidate_count": len(rows), "selected": selected}


def fetch_phi_disk(target: datetime, root: Path, *, window_hours: float = 24,level: str='L2',before: bool=False) -> dict:
    result = search_phi_disk(target, window_hours=window_hours,level=level,before=before)
    selected = result["selected"]
    if selected is None:
        return result
    product_id = selected["data_item_id"]
    download_url = soar_filename_url(selected['filename'], level=level)
    destination = storage_path(root, Path("raw") / "phi" / Path(selected["filename"]).name)
    result["download_url"] = download_url
    result["download"] = _fetch_soar_fits(download_url, destination)
    _write_json(storage_path(root, Path("manifests") / "phi" / f"{product_id}.json"), result)
    return result


@vpn_fallback
def search_gong_synoptic(cr: int) -> dict:
    with urlopen(GONG_CR_INDEX, timeout=60) as response:
        text = response.read().decode("utf-8", errors="replace")
    parser = _Links()
    parser.feed(text)
    pattern = re.compile(rf"c{cr:04d}(?:_|\b)", re.IGNORECASE)
    candidates = sorted({urljoin(GONG_CR_INDEX, href) for href in parser.hrefs
                         if pattern.search(href) and href.lower().endswith((".fits.gz", ".fits"))})
    # The NSO index contains one completed-rotation mqs map per CR.
    selected = next((url for url in candidates if "/mqs/" in url.lower()), None)
    return {"provider": "NSO/GONG", "product": "mqs", "cr": cr, "index_url": GONG_CR_INDEX,
            "candidate_count": len(candidates), "candidates": candidates, "selected_url": selected}


def fetch_gong_synoptic(cr: int, root: Path) -> dict:
    result = search_gong_synoptic(cr)
    url = result["selected_url"]
    if url is None:
        return result
    name = Path(urlparse(url).path).name
    result["download"] = _fetch_fits(url, storage_path(root, Path("raw") / "gong" / "synoptic" / f"CR{cr:04d}" / name))
    _write_json(storage_path(root, Path("manifests") / "gong" / f"synoptic-CR{cr:04d}.json"), result)
    return result


def search_gong_integral_zpc(cr: int) -> dict:
    """Resolve the historical zero-point-corrected integral ``mrnqs`` map.

    The current NSO HTTP CR index exposes the paired standard ``mrmqs`` file;
    the corresponding corrected integral is stored in the historical FTP
    ``oQR/nqs`` archive with the same date/rotation token.
    """
    result = search_gong_synoptic(cr)
    standard = result.get("selected_url")
    if not standard:
        result.update({"provider": "NSO/GONG", "product": "mrnqs", "selected_url": None})
        return result
    parsed = urlparse(standard)
    parts = parsed.path.split("/")
    try:
        year_month = parts[-3]
        directory = parts[-2].replace("mrmqs", "mrnqs", 1)
        name = parts[-1].replace("mrmqs", "mrnqs", 1)
    except IndexError as exc:
        raise ValueError(f"unexpected GONG mqs URL: {standard}") from exc
    ftp_url = f"ftp://gong2.nso.edu/mnt/oQR/nqs/{year_month}/{directory}/{name}"
    return {**result, "product": "mrnqs", "standard_url": standard, "selected_url": ftp_url,
            "note": "Integral zero-point-corrected Carrington map; historical FTP oQR/nqs archive."}


@vpn_fallback
def _fetch_ftp_fits(url: str, path: Path) -> dict:
    """Download a GONG FTP FITS file without relying on an HTTP gateway."""
    parsed = urlparse(url)
    if parsed.scheme.lower() != "ftp":
        return _fetch_fits(url, path)
    path.parent.mkdir(parents=True, exist_ok=True)
    if path.is_file():
        with path.open("rb") as stream, fits.open(stream, memmap=False) as hdus:
            hdus.verify("exception")
        return {"file": str(path), "size_bytes": path.stat().st_size, "sha256": _sha256(path), "status": "reused"}
    partial = path.with_name(path.name + ".part")
    digest = hashlib.sha256()
    try:
        client = ftplib.FTP(parsed.hostname, timeout=120)
        if (address := relay_destination(getattr(client, 'sock', None))) is not None:
            # Passive FTP derives the data connection host from its control socket.
            # That socket has a loopback peer while relayed; keep the provider host.
            makepasv = client.makepasv

            def relayed_passive():
                _, port = makepasv()
                return address[0], port

            client.makepasv = relayed_passive
        client.login()
        client.cwd(str(Path(parsed.path).parent).replace("\\", "/"))
        with partial.open("wb") as output:
            def receive(block: bytes) -> None:
                output.write(block)
                digest.update(block)
            client.retrbinary(f"RETR {Path(parsed.path).name}", receive, blocksize=1024 * 1024)
        client.quit()
        with partial.open("rb") as stream, fits.open(stream, memmap=False) as hdus:
            hdus.verify("exception")
            if not any(hdu.data is not None for hdu in hdus):
                raise ValueError("Downloaded GONG FTP FITS has no data HDU")
        _replace_fits(partial, path)
    except EOFError as exc:
        raise ConnectionResetError('FTP server closed the connection') from exc
    finally:
        _discard_partial(partial)
    return {"file": str(path), "size_bytes": path.stat().st_size, "sha256": _sha256(path), "status": "downloaded"}


def fetch_gong_integral_zpc(cr: int, root: Path) -> dict:
    result = search_gong_integral_zpc(cr)
    url = result.get("selected_url")
    if not url:
        return result
    name = Path(urlparse(url).path).name
    from .archive import enabled
    folder = (Path(root)/'data/map/gong'/f'CR{cr:04d}'/'gong-mrnqs' if enabled(root)
              else stage_dir(root, "download", "synoptic", f"CR{cr:04d}") / "gong-mrnqs")
    result["download"] = _fetch_ftp_fits(url, folder / name)
    _write_json(folder / "manifest.json", result)
    return result


@vpn_fallback
def _archive_links(url: str) -> list[str]:
    with urlopen(url, timeout=60) as response:
        parser = _Links()
        parser.feed(response.read().decode("utf-8", errors="replace"))
    return [urljoin(url, href) for href in parser.hrefs]


def search_gong_synoptic_family(product: str, target: datetime) -> dict:
    """Find an hourly GONG standard/ZPC/Janus FITS near a UTC target."""
    try:
        spec = GONG_SYNOPTIC_FAMILIES[product]
    except KeyError as exc:
        raise ValueError(f"unsupported GONG hourly synoptic product: {product}") from exc
    target = target.astimezone(UTC)
    candidates: list[dict] = []
    for offset in (-1, 0, 1):
        day = target + timedelta(days=offset)
        day_url = f"{GONG_QR_ROOT}/{spec['directory']}/{day:%Y%m}/{spec['prefix']}{day:%y%m%d}/"
        try:
            links = _archive_links(day_url)
        except Exception:  # noqa: BLE001, S112 (a day without a listing is skipped)
            continue
        for url in links:
            name = Path(urlparse(url).path).name
            match = re.fullmatch(rf"{re.escape(str(spec['prefix']))}(\d{{6}})t(\d{{4}})c(\d{{4}})_\d{{3}}\.fits\.gz", name, re.IGNORECASE)
            if not match:
                continue
            observed = datetime.strptime(match.group(1) + match.group(2), "%y%m%d%H%M").replace(tzinfo=UTC)
            candidates.append({"name": name, "url": url, "time_utc": observed.isoformat(),
                               "delta_seconds": abs((observed - target).total_seconds()),
                               "cr": int(match.group(3))})
    selected = min(candidates, key=lambda item: (item["delta_seconds"], item["name"])) if candidates else None
    return {"provider": "NSO/GONG", "product": product, "target_utc": target.isoformat(),
            "family": spec["note"], "candidate_count": len(candidates),
            "candidates": candidates, "selected": selected}


def fetch_gong_synoptic_family(product: str, target: datetime, root: Path) -> dict:
    result = search_gong_synoptic_family(product, target)
    selected = result["selected"]
    if selected is None:
        return result
    folder = stage_dir(root, "download", "synchronic", compact_utc(target)) / product
    destination = folder / selected["name"]
    result["download"] = _fetch_fits(selected["url"], destination)
    _write_json(folder / "manifest.json", result)
    return result


def search_gong_disk(target: datetime, *, window_minutes: int = 30) -> dict:
    """Select a merged GONG LOS full-disk FITS from the NSO archive index."""
    target = target.astimezone(UTC)
    candidates: list[dict[str, object]] = []
    archive_errors: dict[str, str] = {}
    for offset in (0, -1, 1):
        day = target + timedelta(days=offset)
        day_url = f"{GONG_DISK_ROOT}/{day:%Y%m}/mrbzi{day:%y%m%d}/"
        links = None
        for attempt in range(3):
            try:
                links = _archive_links(day_url)
                break
            except Exception as exc:  # noqa: BLE001 (recorded or retried; one bad item must not stop the cycle)
                archive_errors[day_url] = f"{type(exc).__name__}: {exc}"
                if attempt < 2:
                    time.sleep(float(attempt + 1))
        if links is None:
            continue
        for url in links:
            name = Path(urlparse(url).path).name
            match = GONG_DISK_FILENAME.fullmatch(name)
            if match is None:
                continue
            observed = datetime.strptime(
                match.group("date") + match.group("time"), "%y%m%d%H%M"
            ).replace(tzinfo=UTC)
            if observed.date() != day.date():
                continue
            delta_seconds = abs((observed - target).total_seconds())
            if delta_seconds <= window_minutes * 60:
                candidates.append(
                    {
                        "name": name,
                        "time_utc": observed.isoformat(),
                        "delta_seconds": delta_seconds,
                        "url": url,
                    }
                )
    selected = min(candidates, key=lambda item: (item["delta_seconds"], item["name"])) if candidates else None
    return {
        "provider": "NSO/GONG",
        "product": "merged full-disk LOS",
        "target_utc": target.isoformat(),
        "window_minutes": window_minutes,
        "archive_root": GONG_DISK_ROOT,
        "selection_policy": "nearest mrbzi direct archive file inside the requested UTC window",
        "candidate_count": len(candidates),
        "archive_errors": archive_errors,
        "selected": selected,
    }


def fetch_gong_disk(target: datetime, root: Path, *, window_minutes: int = 30) -> dict:
    result = search_gong_disk(target, window_minutes=window_minutes)
    selected = result["selected"]
    if selected is None:
        return result
    name = Path(urlparse(selected["url"]).path).name
    result["download"] = _fetch_fits(selected["url"], storage_path(root, Path("raw") / "gong" / "disk" / name))
    _write_json(storage_path(root, Path("manifests") / "gong" / f"disk-{Path(name).stem}.json"), result)
    return result
