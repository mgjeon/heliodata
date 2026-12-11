"""The machine-wide request guard (see heliodata.jsoc_guard, its first name): this module is that same module object."""
import sys

from . import jsoc_guard

sys.modules[__name__] = jsoc_guard
