"""Single owner for raw data, products, models, execution records and views."""
from __future__ import annotations

import functools
import json
import os
from pathlib import Path
from dataclasses import dataclass
from hashlib import sha256


STAGES = ("download", "preprocess", "map", "figure")
OWNERS = ("raw", "products", "models", "runs", "site", "cache")
UNIFIED_OWNERS = ("map", "science", "nrt", "aisfm", "products", "reference", "models", "operations", "cache", "runs", "site")
OBSERVATION_SOURCES = {
    "HMI": ("sdo", "hmi"), "AIA": ("sdo", "aia"),
    "EUVI": ("sta", "euvi"), "EUI": ("so", "eui"), "PHI": ("so", "phi"),
}
UNIFIED_LEGACY_ALIASES = {
    'runs/hmi-history': 'operations/acquisition/hmi-history',
    'runs/hmi-observations': 'operations/acquisition/hmi-observations',
}


def unified_layout(root):
    """Recognize the new archive without silently changing legacy archives."""
    root = Path(root).resolve()
    from .archive import enabled
    if enabled(root):
        return True
    if root.name.lower() == "phomap-data":
        return True
    marker = root / "layout.json"
    if marker.is_file():
        try:
            return json.loads(marker.read_text(encoding="utf-8")).get("schema") == "phomap-layout-v3"
        except (OSError, ValueError):
            pass
    return False


def observation_mode(stream):
    """Provider admission determines mode; FITS processing level does not."""
    text = str(stream).lower()
    return "nrt" if text in {"nrt", "jsoc-nrt", "aia-synoptic-nrt", "beacon", "euvi-beacon",
                            "eui-lastday", "eui-lastweek", "low-latency"} else "science"


@functools.lru_cache(maxsize=4)
def archive_junctions(archive: str) -> tuple[tuple[Path, Path], ...]:
    """(alias, target) of every junction directly under the raw archive, read once per process."""
    out = []
    try:
        entries = list(os.scandir(archive))
    except OSError:
        return ()
    for entry in entries:
        alias = Path(entry.path)
        if alias.is_junction():
            target = alias.resolve()
            if target != alias and Path(target.anchor) != target:
                out.append((alias, target))
    return tuple(out)


def contained(root, path):
    root, path = Path(root).resolve(), Path(path).resolve()
    if not path.is_relative_to(root):
        # Originals moved into the canonical raw archive (D:/raw, rawarchive) stay admissible from any source root.
        from .raw_moves import ARCHIVE
        if path.is_relative_to(Path(ARCHIVE).resolve()) and Path(ARCHIVE).resolve() != Path(path.anchor):
            return path
        # A top of the raw archive kept on another volume behind a junction (nrt/ and map/ on the SSD, user approval
        # 2026-12-09) stays admissible under its archive path.
        for alias, target in archive_junctions(str(ARCHIVE)):
            if path.is_relative_to(target):
                return alias / path.relative_to(target)
        from .data_roots import scope,product_root
        if scope(root) in {'science','nrt'} and path.is_relative_to(product_root(root)):
            return path
        if scope(root) in {'science','nrt'}:
            from .data_roots import configured
            sources=configured(root)
            if sources and any(path.is_relative_to(Path(sources[mode]).resolve()) for mode in ('science','nrt')):
                return path
        marker = root / 'manifests/storage/solar-nrt.json'
        if marker.is_file():
            mounts = json.loads(marker.read_text(encoding='utf-8'))
            for mount in mounts.get('mounts', []):
                relative = Path(mount['alias'])
                if relative.is_absolute() or '..' in relative.parts or not relative.parts:
                    raise ValueError('Invalid registered mount alias')
                alias = root / relative
                target = Path(mount['target']).resolve()
                if (mounts.get('status') == 'active' and target != root
                        and not target.is_relative_to(root) and not root.is_relative_to(target)
                        and alias.resolve() == target and path.is_relative_to(target)):
                    return alias / path.relative_to(target)
        # An explicitly activated Solar Orbiter mount keeps one logical catalog
        # namespace while its bytes live on another volume. Never admit an
        # arbitrary junction or an unrelated directory on that volume.
        marker = root / 'operations/storage/solar-nrt.json'
        if marker.is_file():
            mount = json.loads(marker.read_text(encoding='utf-8'))
            target = Path(mount['target']).resolve()
            alias = root / 'nrt/so'
            if (mount.get('status') == 'active' and target != root
                    and not root.is_relative_to(target)
                    and alias.resolve() == target and path.is_relative_to(target)):
                return alias / path.relative_to(target)
        raise ValueError(f"path escapes PHOMAP root: {path}")
    return path


@dataclass(frozen=True)
class Layout:
    root: Path

    def __post_init__(self):
        object.__setattr__(self, "root", Path(self.root).resolve())

    def initialize(self):
        from .archive import enabled
        if enabled(self.root):
            return self
        for owner in UNIFIED_OWNERS if unified_layout(self.root) else OWNERS:
            (self.root/owner).mkdir(parents=True, exist_ok=True)
        return self

    def observation(self, mode, source, stage, channel=None, observed_at=None):
        """Physical observation owner: mode/platform/instrument/raw|prep/channel/day."""
        if mode not in {"science", "nrt"} or stage not in {"raw", "prep"}:
            raise ValueError("Invalid observation mode or stage")
        source = str(source).upper()
        if source not in OBSERVATION_SOURCES:
            raise ValueError("Unsupported observation instrument")
        parts = [mode, *OBSERVATION_SOURCES[source], stage]
        if channel and str(channel) != "los":
            channel = str(channel)
            if not channel.isdecimal():
                raise ValueError("Observation channel must be a wavelength or los")
            parts.append(channel)
        if observed_at is not None:
            from datetime import datetime, timezone
            epoch = (datetime.fromisoformat(observed_at.replace("Z", "+00:00"))
                     if isinstance(observed_at, str) else observed_at)
            if epoch.tzinfo is None:
                epoch = epoch.replace(tzinfo=timezone.utc)
            parts.extend(epoch.astimezone(timezone.utc).strftime("%Y/%m/%d").split("/"))
        from .archive import path
        return contained(self.root, path(self.root, Path(*parts)))

    def product(self, domain, source, epoch, identity):
        if domain not in {"magnetogram", "euv", "aisfm", "map"}:
            raise ValueError("unknown product domain")
        return contained(self.root, self.root/"products"/domain/source/epoch/identity)

    def model(self, model="aisfm4.0"):
        from .archive import path
        return contained(self.root, path(self.root, 'models')/model)


def product_id(parameters, parents=()):
    body = json.dumps({"parameters": parameters, "parents": list(parents)}, sort_keys=True, separators=(",", ":"))
    return sha256(body.encode()).hexdigest()[:16]


def storage_path(root, relative):
    """Canonical routing for producers and immutable historical locators."""
    root = Path(root).resolve()
    parts = list(Path(relative).parts)
    if not parts or ".." in parts or Path(relative).is_absolute():
        raise ValueError("storage locator must be a contained relative path")
    from .archive import enabled, path
    if enabled(root):
        # Raw provider adapters still use their logical legacy source names.
        if parts[:2] == ['raw', 'map'] or parts[:2] == ['download', 'synoptic']:
            label = '/'.join(parts).lower()
            family = 'adapt' if 'adapt' in label else 'gong' if 'gong' in label else 'hmi'
            from .data_roots import scope,observation_root
            if scope(root) in {'science','nrt'}:
                owner=observation_root(root,'science')
                return contained(owner,owner.joinpath('map',family,*parts[2:]))
            return contained(root, Path(root).joinpath('data', 'map', family, *parts[2:]))
        return contained(root, path(root, relative))
    head, *rest = parts
    if unified_layout(root) and head == "map" and len(rest) == 1 and rest[0].startswith("cr_"):
        return contained(root, root.joinpath(*parts))
    if head in UNIFIED_OWNERS and head not in OWNERS and head != "map":
        return contained(root, root.joinpath(*parts))
    if head == "phomap" and rest:
        action, *tail = rest
        if action == "data" and tail:
            source, *tail = tail
            if source == "hmi-disk":
                parts = ["raw", "magnetogram", "hmi", "science", *tail]
            elif source == "mdi-disk":
                parts = ["raw", "magnetogram", "mdi", *tail]
            elif source.startswith("adapt-"):
                parts = ["raw", "map", "adapt", source[6:], *tail]
            elif source == "hmi-synop-from-disk":
                parts = ["raw", "magnetogram", "hmi", "synoptic-inputs", *tail]
            else:
                parts = ["raw", "map", source, *tail]
        elif action in {"data-inspect", "data-preflight", "data-plan"}:
            parts = ["runs", "plans" if action=="data-plan" else "inspections", *tail]
        elif action == "maps":
            parts = ["products", "map", "phomap", *tail]
        elif action == "figure":
            parts = ["products", "magnetogram", "comparison", *tail]
        else:
            parts = ["runs", "legacy", action, *tail]
    elif head == "download":
        if rest and rest[0] == "disk": parts = ["raw", "magnetogram", "hmi", *rest[1:]]
        elif rest and rest[0] == "pipeline": parts = ["runs", "inspections", "pipeline", *rest[1:]]
        else: parts = ["raw", "map", *rest]
    elif head == "preprocess": parts = ["products", "map", "reference", *rest]
    elif head == "figure": parts = ["products", "map", "reference", *rest[:2], "png", *rest[2:]]
    elif head == "map":
        if rest and rest[0] == "synchronic":
            tail = rest[1:]
            if tail and tail[0] == "validation": parts = ["runs", "validation", *tail[1:]]
            elif len(tail)>=2 and tail[0] in {"science", "nrt", "mosaic"}:
                parts = ["products", "map", "phomap", tail[1], tail[0], *tail[2:]]
            elif tail and tail[0][:4].isdigit(): parts = ["products", "map", "phomap", tail[0], "science", *tail[1:]]
            else: parts = ["products", "map", "phomap", *tail]
        else: parts = ["products", "map", "phomap", *rest]
    elif head == "synoptic": parts = ["products", "map", "phomap", "synoptic", *rest]
    elif head == "viewer": parts = ["site", *rest] if rest and rest[0]=="snapshot" else ["cache", "viewer", *rest]
    elif head == "raw" and rest and rest[0] == "phi": parts = ["raw", "magnetogram", "phi", "l2", *rest[1:]]
    elif head == "raw" and rest and rest[0] == "gong":
        parts = ["raw", "map" if len(rest)>1 and rest[1]=="synoptic" else "magnetogram", "gong", *rest[1:]]
    elif head == "manifests": parts = ["raw", "receipts", *rest]
    elif head == "initmap": parts = ["products", "map", "reference", "initial", *rest]
    elif head == "oft": parts = ["products", "map", "phomap", "oft", *rest]
    elif head not in OWNERS: raise ValueError(f"unknown PHOMAP storage owner: {head}")
    if unified_layout(root) and parts[0] == 'raw':
        if parts[:4] == ['raw', 'map', 'adapt', 'gong']:
            parts = ['reference', 'adapt-gong', *parts[4:]]
        else:
            # Legacy acquisition APIs may still need staging directories before
            # the exact native epoch/channel is known. Final originals belong
            # to ObservationStore, never a second top-level raw archive.
            parts = ['operations', 'acquisition', 'staging', *parts[1:]]
    return contained(root, root.joinpath(*parts))


_LOCATORS = {}
_MERGED_LOCATORS = {}


def _locator_index(root):
    indexes = [Path(root) / relative for relative in
               ('runs/migration/locators.json', 'operations/migration/locators.json')]
    signature = tuple((str(index), index.stat().st_mtime_ns) for index in indexes if index.is_file())
    cache_key = str(Path(root))
    if _MERGED_LOCATORS.get(cache_key, (None,))[0] == signature:
        return _MERGED_LOCATORS[cache_key][1]
    merged = {}
    if unified_layout(root):
        merged.update(UNIFIED_LEGACY_ALIASES)
    for key in signature:
        index = Path(key[0])
        if key not in _LOCATORS:
            _LOCATORS[key] = json.loads(index.read_text(encoding="utf-8"))
        merged.update(_LOCATORS[key])
    _MERGED_LOCATORS[cache_key] = (signature, merged)
    return merged


def _mapped_relative(relative, mappings):
    """Resolve file and directory aliases, including chained older migrations."""
    visited = set()
    while relative not in visited:
        visited.add(relative)
        if relative in mappings:
            relative = mappings[relative]
            continue
        parent = relative.rsplit('/', 1)[0] if '/' in relative else ''
        prefix = None
        while parent:
            if parent in mappings:
                prefix = parent
                break
            parent = parent.rsplit('/', 1)[0] if '/' in parent else ''
        if prefix is None:
            break
        relative = mappings[prefix].rstrip('/') + '/' + relative[len(prefix.rstrip('/')) + 1:]
    return relative


def resolve_locator(value, root):
    """Rebase historical addresses in memory; saved provenance is never edited."""
    if not isinstance(value, str): return value
    text = value.replace("\\", "/")
    if '/' not in text and text!='.' and not text.startswith('phomap:'):
        return value
    if not text.startswith('phomap:') and text not in {'.', './'}:
        # An original moved into the canonical raw archive (D:/raw) is found through the archive's move receipts. A path that never
        # moved costs one in-memory lookup and no disk access.
        from .raw_moves import moved
        relocated = moved(text if Path(text).is_absolute() else Path(root)/text)
        if relocated is not None:
            return str(relocated)
    from .archive import enabled
    if enabled(root) and text in {'.', './'}:
        return str(Path(root).resolve())
    from .data_roots import scope,product_root
    if scope(root) in {'science','nrt'}:
        if text.startswith('phomap:') and (text[7:] in {'.',''} or text[7:].split('/')[0] in {'data','figure','manifests'}):
            return str(contained(root,product_root(root)/text[7:]))
        if text.split('/')[0] in {'data','figure'} or text.startswith(('manifests/products/','manifests/aisfm/','manifests/aisfm_outputs/','manifests/site/')):
            return str(contained(root,product_root(root)/text))
        if Path(text).is_absolute() and Path(text).is_relative_to(product_root(root)):
            return str(contained(root,text))
        if text.split('/')[0] in {'sdo','sta','so','map'}:
            return str(contained(root,Path(root)/text))
        from .migration_lookup import lookup
        relocated=lookup(product_root(root),value)
        if relocated is not None:return str(contained(root,relocated))
    if enabled(root):
        from .migration_lookup import lookup
        relocated = lookup(root, value)
        if relocated is not None:return relocated
    if enabled(root) and text.split('/')[0] in {'data', 'manifests', 'figure'}:
        return str(contained(root, Path(root)/text))
    prefixes = (str(Path(root)).replace("\\", "/"), "F:/phomap_products", "F:/phomap", "G:/phomap")
    if not text.startswith('phomap:') and not any(text.lower().startswith(prefix.lower() + '/')
            for prefix in (*prefixes, 'F:/phomap_data', 'F:/solo_ll_fsi')):
        return value
    mappings = _locator_index(root)
    if text in mappings:
        return str(contained(root, Path(root) / mappings[text]))
    # Explicit aliases for preserved historical acquisition receipts. The
    # bytes now live within the unified root; metadata stays immutable.
    if Path(root).name.lower()=='phomap_products' or unified_layout(root):
        for old,new in (('F:/phomap_data','operations/migration/legacy-nrt'),
                        ('F:/solo_ll_fsi','operations/acquisition/eui-rolling')):
            if text.lower().startswith(old.lower()+'/'):
                relative = new + '/' + text[len(old)+1:]
                return str(contained(root, Path(root) / _mapped_relative(relative, mappings)))
    if text.startswith("phomap:"):
        return str(contained(root, Path(root) / _mapped_relative(text[7:], mappings)))
    for prefix in prefixes:
        if text.lower().startswith(prefix.lower()+"/"):
            relative = text[len(prefix)+1:]
            relative = _mapped_relative(relative, mappings)
            original = Path(root)/relative
            if original.exists(): return str(original)
            return str(storage_path(root, relative))
    return value


def resolve_metadata(value, root):
    if isinstance(value, dict):
        from copy import deepcopy
        # Acquisition evidence describes historical locations. It is not a
        # request to resolve those locations in a different calculation root.
        evidence = {'acquisition', 'source_provenance', 'acquisition_receipts', 'all_acquisition_receipts'}
        return {key: deepcopy(item) if key in evidence else resolve_metadata(item, root)
                for key,item in value.items()}
    if isinstance(value, list): return [resolve_metadata(item, root) for item in value]
    return resolve_locator(value, root)


def stage_dir(root: Path, stage: str, kind: str, key: str) -> Path:
    if stage not in STAGES:
        raise ValueError(f"stage must be one of {STAGES}")
    if not kind or not key or any(part in {".", ".."} for part in (kind, key)):
        raise ValueError("kind and key must be simple relative names")
    path = storage_path(root, Path(stage)/kind/key)
    path.mkdir(parents=True, exist_ok=True)
    return path


def write_manifest(folder: Path, payload: dict) -> Path:
    path = folder / "manifest.json"
    path.write_text(json.dumps(payload, indent=2, sort_keys=True) + "\n", encoding="utf-8")
    return path
