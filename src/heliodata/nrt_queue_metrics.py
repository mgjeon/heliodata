"""Transactional counts and indexed time bounds for the shared NRT queue."""
from contextlib import closing
from pathlib import Path
import sqlite3


def has_counts(db):
    return db.execute("SELECT 1 FROM sqlite_master WHERE name='queue_item_counts' AND type='table'").fetchone() is not None


def initialize(db):
    """Install the schema and backfill counts once, under the same writer lock; verified before it commits."""
    if has_counts(db):
        return
    db.execute('BEGIN IMMEDIATE')
    try:
        if not has_counts(db):
            for statement in SCHEMA:
                db.execute(statement)
            verify(db)
        db.execute('COMMIT')
    except BaseException:
        db.execute('ROLLBACK')
        raise


class CountsMismatch(sqlite3.IntegrityError):
    """The count tables differ from the rows they count."""


def verify(db):
    """Raise CountsMismatch when queue_item_counts or queue_scope_times differ from items and scopes."""
    counted = {(product, state): count for product, state, count in
               db.execute('SELECT product,state,count FROM queue_item_counts')}
    actual = {(product, state): count for product, state, count in
              db.execute('SELECT product,state,count(*) FROM items NOT INDEXED GROUP BY product,state')}
    if counted != actual:
        raise CountsMismatch(f'queue_item_counts {counted} differ from the items {actual}')
    times = set(db.execute('SELECT product,listed,checked FROM queue_scope_times'))
    expected = set(db.execute('SELECT product,max(listed),max(CASE WHEN error IS NULL THEN listed END) '
                              'FROM scopes GROUP BY product'))
    if times != expected:
        raise CountsMismatch(f'queue_scope_times {sorted(times)} differ from the scopes {sorted(expected)}')


_ADD = """
    INSERT INTO queue_item_counts VALUES (NEW.product, NEW.state, 1)
    ON CONFLICT(product,state) DO UPDATE SET count=count+1;
"""
_REMOVE = """
    UPDATE queue_item_counts SET count=count-1 WHERE product=OLD.product AND state=OLD.state;
    DELETE FROM queue_item_counts WHERE product=OLD.product AND state=OLD.state AND count=0;
"""
_REFRESH_SCOPE = """
    UPDATE queue_scope_times SET
        listed=(SELECT max(listed) FROM scopes WHERE product={row}.product),
        checked=(SELECT max(listed) FROM scopes WHERE product={row}.product AND error IS NULL)
    WHERE product={row}.product;
"""
SCHEMA = (
    """CREATE TABLE IF NOT EXISTS items (product TEXT, item TEXT, observed REAL, payload TEXT,
        state TEXT, attempts INTEGER DEFAULT 0, error TEXT, next_try REAL DEFAULT 0, updated REAL,
        PRIMARY KEY (product, item))""",
    "CREATE INDEX IF NOT EXISTS items_next ON items (product, state, observed)",
    """CREATE TABLE IF NOT EXISTS scopes (product TEXT, scope TEXT, listed REAL, settled INTEGER,
        count INTEGER, error TEXT, PRIMARY KEY (product, scope))""",
    "CREATE INDEX queue_items_updated ON items (product, state, updated, observed)",
    "CREATE INDEX queue_scopes_listed ON scopes (product, listed)",
    "CREATE INDEX queue_scopes_checked ON scopes (product, listed) WHERE error IS NULL",
    """CREATE TABLE queue_item_counts (product TEXT NOT NULL, state TEXT NOT NULL, count INTEGER NOT NULL,
        PRIMARY KEY (product,state)) WITHOUT ROWID""",
    "INSERT INTO queue_item_counts SELECT product,state,count(*) FROM items GROUP BY product,state",
    # Never write items with INSERT OR REPLACE (or REPLACE INTO): with recursive_triggers off (the default) the row
    # it deletes fires no DELETE trigger, so the replaced row's count is never removed and the counts drift. Insert
    # new rows and UPDATE known ones, as nrt_queue.Queue.add_many does. Scopes are safe: their triggers recompute.
    f"CREATE TRIGGER queue_items_insert AFTER INSERT ON items BEGIN {_ADD} END",
    f"CREATE TRIGGER queue_items_delete AFTER DELETE ON items BEGIN {_REMOVE} END",
    f"""CREATE TRIGGER queue_items_update AFTER UPDATE OF product,state ON items
        WHEN OLD.product IS NOT NEW.product OR OLD.state IS NOT NEW.state BEGIN {_REMOVE} {_ADD} END""",
    """CREATE TABLE queue_scope_times (product TEXT PRIMARY KEY, listed REAL, checked REAL) WITHOUT ROWID""",
    "INSERT INTO queue_scope_times SELECT product,max(listed),max(CASE WHEN error IS NULL THEN listed END) FROM scopes GROUP BY product",
    # Also works with the old collector's INSERT OR REPLACE, including when a successful scope becomes an error.
    f"""CREATE TRIGGER queue_scopes_insert AFTER INSERT ON scopes BEGIN
        INSERT OR IGNORE INTO queue_scope_times VALUES (NEW.product, NULL, NULL);
        {_REFRESH_SCOPE.format(row='NEW')} END""",
    f"""CREATE TRIGGER queue_scopes_delete AFTER DELETE ON scopes BEGIN
        {_REFRESH_SCOPE.format(row='OLD')}
        DELETE FROM queue_scope_times WHERE product=OLD.product
          AND NOT EXISTS (SELECT 1 FROM scopes WHERE product=OLD.product); END""",
    f"""CREATE TRIGGER queue_scopes_update AFTER UPDATE ON scopes BEGIN
        {_REFRESH_SCOPE.format(row='OLD')}
        DELETE FROM queue_scope_times WHERE product=OLD.product
          AND NOT EXISTS (SELECT 1 FROM scopes WHERE product=OLD.product);
        INSERT OR IGNORE INTO queue_scope_times VALUES (NEW.product, NULL, NULL);
        {_REFRESH_SCOPE.format(row='NEW')} END""",
)


def item_summaries(db, *, product=None):
    """Return (product, state, count, newest observation, latest update, oldest observation)."""
    where, params = ('', ()) if product is None else (' WHERE product=?', (product,))
    if not has_counts(db):
        return db.execute(
            f"""SELECT product,state,count(*),max(observed),max(updated),min(observed)
                FROM items NOT INDEXED{where} GROUP BY product,state""", params).fetchall()
    return db.execute(
        f"""SELECT product,state,count,
            (SELECT max(observed) FROM items WHERE product=c.product AND state=c.state),
            (SELECT max(updated) FROM items WHERE product=c.product AND state=c.state),
            (SELECT min(observed) FROM items WHERE product=c.product AND state=c.state)
            FROM queue_item_counts AS c{where}""", params).fetchall()


def scope_times(db, *, product=None, checked=False):
    where, params = ('', ()) if product is None else (' WHERE product=?', (product,))
    if has_counts(db):
        column = 'checked' if checked else 'listed'
        if checked:
            where += (' AND ' if where else ' WHERE ') + 'checked IS NOT NULL'
        return db.execute(f'SELECT product,{column} FROM queue_scope_times{where}', params)
    if checked:
        where += (' AND ' if where else ' WHERE ') + 'error IS NULL'
    return db.execute(f'SELECT product,max(listed) FROM scopes{where} GROUP BY product', params)


def recent_delays(db, product, since):
    return [float(delay) for delay, in db.execute(
        """SELECT CAST(updated-observed AS TEXT) FROM items
           WHERE product=? AND state='done' AND updated>=? AND observed IS NOT NULL""", (product, since))]


def read_snapshot(path, timeout=30):
    """Open a read-only snapshot. The caller closes it after consuming all queries."""
    db = sqlite3.connect(Path(path).resolve().as_uri()+'?mode=ro', uri=True, timeout=timeout)
    db.execute('BEGIN')
    return closing(db)


def progress(db, products=None):
    """The collector/viewer progress contract, from one SQLite snapshot."""
    value = {}
    for product in (None,) if products is None else products:
        scopes = dict(scope_times(db, product=product))
        value.update((key, dict(done=0, total=0, absent=0, failed=0, withdrawn=0, last_download=None,
                                updated=None, listed=listed)) for key, listed in scopes.items())
        for key, state, count, _, updated, _ in item_summaries(db, product=product):
            row = value.setdefault(key, dict(done=0, total=0, absent=0, failed=0, withdrawn=0, last_download=None,
                                             updated=None, listed=None))
            if state not in ('absent', 'withdrawn'):
                row['total'] += count
            if state in ('done', 'absent', 'failed', 'withdrawn'):
                row[state] += count
            if state == 'done':
                row['last_download'] = updated
            if updated is not None and (row['updated'] is None or updated > row['updated']):
                row['updated'] = updated
    return value
