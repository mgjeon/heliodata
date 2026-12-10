from pathlib import Path

import pytest

from heliodata.path_safety import PathSafetyError, ensure_host_path_safe


def test_long_windows_path_rejected():
    p = Path("C:/")
    while len(str(p)) < 250:
        p = p / "abcdefghijklmnopqrst"
    with pytest.raises(PathSafetyError):
        ensure_host_path_safe(p, force_windows=True)
