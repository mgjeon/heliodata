"""Former name of heliodata.request_guard (renamed 2026-12-12): this module is that same module object."""
import sys

from . import request_guard

sys.modules[__name__] = request_guard
