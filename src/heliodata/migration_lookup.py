"""Resolve addresses recorded before an archive migration (the import index under <root>/manifests/migration)."""
from functools import lru_cache
import json
from pathlib import Path
import sqlite3
import threading

_CONNECTIONS = {}
_LOOKUP_LOCK = threading.RLock()


@lru_cache(maxsize=64)
def _json_snapshot(path, stamp):
    return json.loads(Path(path).read_text(encoding='utf-8'))


def _indexed_json(path):
    return _json_snapshot(str(path),path.stat().st_mtime_ns)


def index(root):
    return Path(root)/'manifests/migration/import.sqlite3'


def lookup(root, value):
    """Resolve exact historical addresses, including traversed mount aliases."""
    if not isinstance(value, str):
        return None
    if not Path(value).is_absolute() and not value.startswith('phomap:'):
        return None
    database = index(root)
    if not database.is_file():return None
    key = str(database.absolute())
    with _LOOKUP_LOCK:
        if key not in _CONNECTIONS:
            _CONNECTIONS[key] = sqlite3.connect(database.as_uri()+'?mode=ro', uri=True, check_same_thread=False)
    candidate = value.replace('\\', '/').rstrip('/')
    if Path(candidate).is_absolute():candidate=Path(candidate).as_posix()
    marker = Path(root)/'manifests/migration/import.json'
    if marker.is_file():
        sources = _indexed_json(marker)['sources']
        if any(Path(candidate) == Path(source) for source in sources):
            return str(Path(root))
    if candidate.startswith('phomap:') and marker.is_file():
        source = _indexed_json(marker)['sources'][0]
        candidate = str(Path(source)/candidate[7:]).replace('\\', '/')
    with _LOOKUP_LOCK:
        row = _CONNECTIONS[key].execute('SELECT destination FROM files WHERE source=? AND status="verified"',
                                        (candidate.lower(),)).fetchone()
    aliases = Path(root)/'manifests/migration/directory-aliases.json'
    if not row and aliases.is_file():
        for old,new in _indexed_json(aliases).items():
            if candidate.lower().startswith(old+'/'):
                return str(Path(root)/new/Path(candidate[len(old)+1:]))
    return str(Path(root)/row[0]) if row else None
