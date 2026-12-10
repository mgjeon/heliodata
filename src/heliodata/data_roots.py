"""Explicit owners for collected originals and derived PHOMAP products."""
import json
import os
from functools import lru_cache
from pathlib import Path

from .roots import collection_state_root

# Collection state (receipts, queues, catalogs, reports, logs) moves from D:/phomap to the canonical raw root
# (PHOMAP docs/STORAGE_RETIREMENT_D_PHOMAP.md). Each root is the new place once it exists, else the legacy one, so the switch
# is the directory move itself; legacy absolute paths recorded in receipts and catalogs resolve through resolve().
LEGACY_NRT_ROOT=Path('D:/phomap/nrt')
LEGACY_SCIENCE_ROOT=Path('D:/phomap/sci')
STATE_ROOT=collection_state_root(Path('D:/raw'))


def _current(new,old):
    return new if new.exists() or not old.exists() else old


NRT_ROOT=_current(STATE_ROOT/'nrt',LEGACY_NRT_ROOT)
SCIENCE_ROOT=_current(STATE_ROOT/'sci',LEGACY_SCIENCE_ROOT)
ALIASES=((LEGACY_NRT_ROOT,STATE_ROOT/'nrt'),(LEGACY_SCIENCE_ROOT,STATE_ROOT/'sci'))


def _norm(path):
    return os.path.normcase(os.path.normpath(str(path)))


def _swap(path,pairs):
    text=_norm(path)
    for old,new in pairs:
        prefix=_norm(old)
        if text==prefix or text.startswith(prefix+os.sep):
            return Path(str(new)+str(os.path.normpath(str(path)))[len(prefix):])
    return None


def resolve(path):
    """``path`` with a legacy D:/phomap/{nrt,sci} prefix replaced by the root now in use (unchanged otherwise)."""
    moved=_swap(path,[(old,new) for old,new in ALIASES if _current(new,old)==new])
    return moved if moved is not None else Path(path)


def legacy(path):
    """``path`` under a new state root written with its legacy D:/phomap prefix, or None (rawarchive's move log keys
    originals by the path they had before moving)."""
    return _swap(path,[(new,old) for old,new in ALIASES])


def _layout(root):
    marker=Path(root)/'manifests/layout.json'
    try:stamp=marker.stat().st_mtime_ns
    except FileNotFoundError:return {}
    return _parsed_layout(str(marker),stamp)


@lru_cache(maxsize=4096)
def _parsed_layout(marker,stamp):
    return json.loads(Path(marker).read_text(encoding='utf-8'))


def scope(root):
    return _layout(str(Path(root).absolute())).get('scope')


def product_root(root):
    data=_layout(str(Path(root).absolute()))
    if data.get('scope') in {'nrt','science'}:
        return Path(data['products_root']).absolute()
    return Path(root).absolute()


@lru_cache(maxsize=32)
def _registry(marker,stamp):
    return json.loads(Path(marker).read_text(encoding='utf-8'))


def configured(root):
    marker=product_root(root)/'manifests/storage/data-roots.json'
    return _registry(str(marker),marker.stat().st_mtime_ns) if marker.is_file() else None


def observation_root(root, mode):
    """Return an explicitly registered source owner; legacy roots stay local."""
    if mode not in {'science','nrt'}:raise ValueError('Unknown observation stream owner')
    data=configured(root)
    if data and data.get('status')=='migrating':
        ready=Path(data[mode])/'manifests/source-ready.json'
        if not ready.is_file() or json.loads(ready.read_text(encoding='utf-8')).get('status')!='ready':
            raise RuntimeError('Data-owner migration is in progress; source catalogs are not published yet')
    return Path(data[mode]).resolve() if data else Path(root).resolve()


def initialize_source(root, mode, products_root):
    """Adopt only a recognized direct spacecraft archive, never unrelated data."""
    if mode not in {'science','nrt'}:raise ValueError('Unknown source scope')
    root=Path(root).resolve();products_root=Path(products_root).resolve()
    if root==products_root or root.is_relative_to(products_root) or products_root.is_relative_to(root):
        raise ValueError('Source and product roots must be separate directories')
    root.mkdir(parents=True,exist_ok=True)
    allowed={'sdo','sta','so','map','manifests'}
    if any(p.name not in allowed for p in root.iterdir()):
        raise ValueError('Source root contains unrelated files; inspect before adoption')
    for relative in ('sdo','sta','so','map/hmi','map/gong','map/adapt','manifests'):
        (root/relative).mkdir(parents=True,exist_ok=True)
    (root/'manifests/layout.json').write_text(json.dumps({
        'schema':'phomap-layout-v4','scope':mode,'products_root':str(Path(products_root).resolve()),
        'originals':'{sdo,sta,so}/instrument/raw','collection_manifests':'manifests',
        'derived_products':'products_root'},indent=2)+'\n',encoding='utf-8')
    _parsed_layout.cache_clear()
    return root


@lru_cache(maxsize=131072)
def original_reference(value):
    """Resolve historical raw receipts after the source-owner relocation."""
    path=Path(value)
    normalized=str(value).replace('\\','/')
    for old,owner in (('d:/sci/',SCIENCE_ROOT),('d:/nrt/',NRT_ROOT)):
        if normalized.lower().startswith(old):
            candidate=owner.joinpath(*normalized[len(old):].split('/'))
            if Path(os.path.abspath(candidate)).is_relative_to(Path(os.path.abspath(owner))):return candidate
    return path


def portable_path(value) -> Path:
    """A recorded Windows drive path read from WSL as /mnt/<drive>/...; unchanged on Windows or for POSIX paths."""
    import platform
    import re
    value = str(value)
    if platform.system() != "Windows" and re.match(r"^[A-Za-z]:[\\/]", value):
        return Path("/mnt") / value[0].lower() / value[3:].replace("\\", "/")
    return Path(value)


def wsl_path(value) -> str:
    """A Windows drive path as WSL sees it (/mnt/<drive>/...); other paths unchanged, in POSIX form."""
    path = Path(value)
    if path.drive and path.drive[0].isalpha():
        return f"/mnt/{path.drive[0].lower()}{path.as_posix()[2:]}"
    return path.as_posix()
