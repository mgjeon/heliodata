"""Root-relative storage contract for the overview pipeline (layout v4).

Legacy roots retain their original layout. Explicit imports preserve their
original evidence and record verified relocations; there is no implicit fallback.
"""
import json
from pathlib import Path

SCHEMA = 'phomap-layout-v4'
DEFAULT_ROOT = Path('F:/phomap')


def enabled(root):
    from .data_roots import _layout
    return _layout(str(Path(root).absolute())).get('schema') == SCHEMA


def initialize(root):
    root = Path(root).resolve()
    from .data_roots import scope
    if scope(root) in {'science','nrt'}:
        raise ValueError('An observation source root cannot be used as the products root')
    # Refuse to reinterpret a populated historical archive as the new layout.
    if root.exists() and any(root.iterdir()) and not enabled(root):
        raise ValueError('Nonempty root has no v4 manifest; select a new archive root')
    for relative in ('manifests', 'data/disk/sdo', 'data/disk/sta', 'data/disk/so',
                     'data/map/hmi', 'data/map/gong', 'data/map/adapt',
                     'figure/overview', 'figure/overview_hipft'):
        (root/relative).mkdir(parents=True, exist_ok=True)
    (root/'manifests/layout.json').write_text(json.dumps({
        'schema': SCHEMA, 'paths': {'disk': 'data/disk', 'map': 'data/map',
        'overview': 'figure/overview', 'overview_hipft': 'figure/overview_hipft',
        'metadata': 'manifests'}, 'overview_hipft_status': 'reserved; initial map and DA undecided'
    }, indent=2)+'\n', encoding='utf-8')
    return root


def path(root, relative):
    """Route an existing owner's logical directory without changing its science."""
    root, relative = Path(root), Path(relative)
    if relative.is_absolute() or '..' in relative.parts or not relative.parts:
        raise ValueError('Archive paths must be relative and contained')
    if not enabled(root):
        return root/relative
    head, *tail = relative.parts
    from .data_roots import scope, product_root
    mode=scope(root)
    if mode in {'science','nrt'}:
        if head in {'science','nrt'}:
            if head!=mode:
                from .data_roots import observation_root
                owner=observation_root(root,head)
                if owner==root.resolve():raise ValueError('The other observation owner is not registered')
                return path(owner,relative)
            if len(tail)>2 and tail[2]=='prep':
                return path(product_root(root),relative)
            return root.joinpath(*tail)
        if head in {'aisfm','aisfm_outputs','products','site','models'}:
            return path(product_root(root),relative)
        if head=='cache' and tail and tail[0] in {'ephemeris','viewer'}:
            return path(product_root(root),relative)
        if head in {'data','figure'}:
            return path(product_root(root),relative)
        if head=='map':return root.joinpath('map','hmi',*tail)
        if head=='reference':
            family='adapt' if tail and tail[0].startswith('adapt') else 'gong' if tail and tail[0].startswith('gong') else 'hmi'
            return root.joinpath('map',family,*tail)
        return root/relative if head=='manifests' else root/'manifests'/relative
    if head=='operations' and tail and tail[0]=='acquisition':
        from .data_roots import configured
        if configured(root):
            return root/'data/science/manifests'/relative
    if head in ('data', 'figure', 'manifests'):
        return root/relative
    if head in ('science', 'nrt'):
        return root.joinpath('data', 'disk', *tail[:2], head, *tail[2:])
    if head == 'map':
        return root.joinpath('data', 'map', 'hmi', *tail)
    if head == 'reference':
        family = 'adapt' if tail and tail[0].startswith('adapt') else 'gong' if tail and tail[0].startswith('gong') else 'hmi'
        return root.joinpath('data', 'map', family, *tail)
    if head == 'models':
        return root.joinpath('data', 'models', *tail)
    return root.joinpath('manifests', head, *tail)


def metadata(value, root):
    """Store local locators relative to ROOT; preserve URLs and external evidence."""
    if isinstance(value, dict):
        return {metadata(k, root): metadata(v, root) for k, v in value.items()}
    if isinstance(value, (tuple, list)):
        return [metadata(v, root) for v in value]
    if isinstance(value, (str, Path)):
        candidate = Path(value)
        if candidate.is_absolute() and candidate.is_relative_to(Path(root).absolute()):
            return candidate.relative_to(Path(root).absolute()).as_posix()
        if candidate.is_absolute() and enabled(root):
            from .storage import contained
            from .data_roots import scope,product_root,configured
            if scope(root) in {'science','nrt'}:
                sources=configured(root)
                allowed=[product_root(root)]+([Path(sources[m]) for m in ('science','nrt')] if sources else [])
                if not any(candidate.is_relative_to(owner) for owner in allowed):
                    return value
            try:logical=contained(root,candidate)
            except ValueError:pass
            else:
                if logical.is_relative_to(Path(root).absolute()):
                    return logical.relative_to(Path(root).absolute()).as_posix()
                from .data_roots import scope,product_root
                if scope(root) in {'science','nrt'}:
                    products=product_root(root)
                    try:reference=contained(products,logical)
                    except ValueError:pass
                    else:return 'phomap:'+reference.relative_to(products).as_posix()
        if isinstance(value, Path):
            return value.as_posix()
    return value


def metadata_for_file(value, destination):
    owner=metadata_root(destination)
    return metadata(value,owner) if owner is not None else value


def metadata_root(destination, default=None):
    """Choose the physical owner when a compatibility alias crosses roots."""
    for candidate in (Path(destination).resolve(),Path(destination).absolute()):
        for ancestor in candidate.parents:
            if (ancestor/'manifests/layout.json').is_file() and enabled(ancestor):
                return ancestor
    return Path(default) if default is not None else None


def manifest_path(destination):
    destination = Path(destination)
    ancestor=metadata_root(destination)
    if ancestor is not None:
        native=destination.resolve()
        if not native.is_relative_to(ancestor):native=destination.absolute()
        relative=native.relative_to(ancestor)
        return ancestor/'manifests'/relative if relative.parts[0]!='manifests' else native
    return destination


def observation_receipt(native):
    """Find moved native metadata without relaxing instrument stream checks."""
    from .files import sha256_file
    native = Path(native).absolute()
    from .data_roots import scope
    for root in native.resolve().parents:
        if scope(root) in {'science','nrt'}:
            digest=sha256_file(native)
            receipt=root/'manifests/observations'/(digest+'.json')
            catalog=root/'manifests/catalog.sqlite3'
            if not receipt.exists() and catalog.is_file():
                import sqlite3
                from contextlib import closing
                with closing(sqlite3.connect(catalog.as_uri()+'?mode=ro',uri=True)) as db:
                    row=db.execute('SELECT payload FROM observation_records WHERE sha256=?',(digest,)).fetchone()
                if row:
                    from .observation_store import _atomic_json
                    _atomic_json(receipt,json.loads(row[0]))
            return receipt
    for root in native.parents:
        if (root/'manifests/layout.json').is_file() and enabled(root):
            return root/'manifests/observations'/(sha256_file(native)+'.json')
    return native.with_name(native.name+'.json')


def original(root, proposed, *, source_url=None):
    """Native comparison download destination; receipts stay in manifests/."""
    if not enabled(root):
        return Path(proposed)
    import hashlib
    proposed = Path(proposed)
    parts = proposed.parts
    label = '/'.join(parts[parts.index('originals')+1:] if 'originals' in parts else parts).lower()
    if 'adapt' in label:
        owner = 'data/map/adapt'
    elif any(s in label for s in ('gong', 'mrzqs', 'mrnqs')):
        owner = 'data/map/gong'
    elif any(s in label for s in ('ref-', 'hmi-daily', 'synop')):
        owner = 'data/map/hmi'
    elif any(s in label for s in ('euvi', 'stereo')):
        owner = 'data/disk/sta'
    elif any(s in label for s in ('phi', 'eui')):
        owner = 'data/disk/so'
    else:
        owner = 'data/disk/sdo'
    # Keep record/product identity even when providers use generic basenames.
    # Provider segment basenames (e.g. Mr_polfil.fits) repeat across records.
    # Keep the complete case identity when no immutable source URL is supplied.
    if source_url:
        identity=str(source_url)
    elif proposed.absolute().is_relative_to(Path(root).absolute()):
        identity=str(proposed.absolute().relative_to(Path(root).absolute()))
    else:
        identity=str(proposed.absolute())
    key = hashlib.sha256(identity.replace('\\','/').encode()).hexdigest()[:20]
    from .data_roots import configured,scope
    sources=configured(root)
    if sources:
        mode=scope(root) or ('nrt' if any(s in label for s in ('hmi-daily','beacon','lastday','lastweek','low-latency')) else 'science')
        if owner.startswith('data/map/'):
            relative=Path('map')/owner.split('/')[-1]/'comparison'/key/proposed.name
        else:
            ship=owner.split('/')[-1]
            instrument='euvi' if ship=='sta' else ('phi' if 'phi' in label else 'eui') if ship=='so' else ('aia' if 'aia' in label else 'hmi')
            relative=Path(ship)/instrument/'raw/comparison'/key/proposed.name
        return (Path(root)/relative if scope(root) else Path(root)/'data'/mode/relative)
    return Path(root)/owner/'raw'/key/proposed.name
