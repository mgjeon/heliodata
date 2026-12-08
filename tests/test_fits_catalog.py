from contextlib import closing
import os
import sqlite3

import numpy as np
from astropy.io import fits

from heliodata import raw_catalog
from heliodata.fits_catalog import DAILY, index_headers
def test_index_another_product_by_catalogued_path_preserves_its_clock(tmp_path):
    relative = "nrt/sta/euvi/L0/304/ssc/2026/12/03/20261203_020000_n7euA.fts"
    path = tmp_path / relative
    path.parent.mkdir(parents=True)
    fits.PrimaryHDU(np.ones((2, 2))).writeto(path)
    raw_catalog.register([path], tmp_path)
    assert index_headers(tmp_path, relative_path=relative)["indexed"] == 1
    raw_catalog.register([path], tmp_path)
    with closing(sqlite3.connect(raw_catalog.database(tmp_path))) as db:
        assert db.execute("SELECT path FROM current_fits_headers").fetchone()[0] == relative
        assert db.execute("SELECT observed FROM files").fetchone()[0] is not None
