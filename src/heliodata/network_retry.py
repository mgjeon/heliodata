"""Bounded immediate retries; persistent acquisition owners retry later cycles."""
import sqlite3
import time
from urllib.error import HTTPError, URLError

from .vpn_route import with_vpn_fallback


def transient(exc):
    from .approvals import NotApproved
    # Our own refusal (an address outside approvals.toml, e.g. a provider's downtime redirect, or a file already held)
    # is a PermissionError, so an OSError, but asking again at once gets the same answer (2026-12-12).
    if isinstance(exc,NotApproved):return False
    if isinstance(exc,sqlite3.OperationalError) and str(exc) in ('database is locked','database table is locked'):return True
    if isinstance(exc,RuntimeError) and str(exc).startswith('Another PHOMAP prepare-'):return True
    if isinstance(exc,HTTPError):return exc.code in (408,429) or exc.code>=500
    # requests' HTTPError is an OSError: a 404 or 403 must not be asked for again here either.
    status=getattr(getattr(exc,'response',None),'status_code',None)
    if status is not None:return status in (408,429) or status>=500
    return isinstance(exc,(URLError,TimeoutError,ConnectionError,OSError))


def retry_network(operation,*,attempts=4,delay=1):
    for index in range(attempts):
        try:return with_vpn_fallback(operation) if index == 0 else operation()
        except Exception as exc:
            if not transient(exc) or index==attempts-1:raise
            time.sleep(min(delay*2**index,15))
