"""HELIODATA: unified collection of public heliophysics data."""
from . import jsoc_guard as _request_guard  # noqa: F401  installs the machine-wide request guard (heliodata.request_guard)
from .approvals import install as _install_approvals

_install_approvals()  # only providers listed in approvals.toml are reachable from a HELIODATA process
