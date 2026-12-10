"""HELIODATA: unified collection of public heliophysics data."""
from .approvals import install as _install_approvals

_install_approvals()  # only providers listed in approvals.toml are reachable from a HELIODATA process
