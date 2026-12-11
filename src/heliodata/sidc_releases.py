"""The SIDC's official EUI data releases and the release each L2 file name belongs to.

The EUI team publishes its data in numbered releases under https://data.observatory.be/science/solo/eui/releases/
(`202012_release_1.0` ... `202606_release_7.0`); a release folder holds `files_L2.txt`, one `./L2/YYYY/MM/DD/<name>` line per
file (release 1.0 has none). The latest release keeps taking new data until the next one (release 7.0 notes, DOI
10.24414/djgv-ff95). `fetch` keeps each list under D:/raw/manifests/sidc-eui/releases/<release>/files_L2.txt; `index` maps
every listed FSI image name to the newest release that lists it ("R7"), so a held file can be checked against the official list
and labelled `sidc-R7`.

    uv run --locked --no-sync python -m heliodata.sidc_releases     # fetch the lists, then print counts per release
"""
from __future__ import annotations

import argparse
import re
from pathlib import Path

RELEASES = "https://data.observatory.be/science/solo/eui/releases/"
FOLDER = Path("D:/raw/manifests/sidc-eui/releases")
RELEASE = re.compile(r"(\d{6})_release_(\d+)\.(\d+)/?$")
FSI_IMAGE = re.compile(r"solo_L2_eui-fsi(?:174|304)-image_\d{8}T\d+_V\d+\.fits")


def releases() -> list[str]:
    """Release folder names in order, e.g. ['202012_release_1.0', ..., '202606_release_7.0']."""
    from .sci_archive import _links

    names = {RELEASE.search(link)[0].rstrip("/") for link in _links(RELEASES) if RELEASE.search(link)}
    return sorted(names, key=lambda name: tuple(int(part) for part in RELEASE.search(name).groups()[1:]))


def fetch(folder: Path = FOLDER, progress=print) -> list[Path]:
    """Download every release's files_L2.txt not yet held at the size the server reports; returns the held lists."""
    import urllib.request

    from .vpn_route import with_vpn_fallback

    def content_length(url):
        with urllib.request.urlopen(urllib.request.Request(url, method="HEAD"), timeout=60) as response:
            return int(response.headers.get("Content-Length", -1))

    held = []
    for name in releases():
        url, target = f"{RELEASES}{name}/files_L2.txt", folder / name / "files_L2.txt"
        try:
            size = with_vpn_fallback(content_length, url)
        except OSError as exc:
            progress(f"{name}: no files_L2.txt ({exc})")
            continue
        if not (target.is_file() and target.stat().st_size == size):
            target.parent.mkdir(parents=True, exist_ok=True)
            pending = target.with_suffix(".part")
            with_vpn_fallback(urllib.request.urlretrieve, url, pending)
            if pending.stat().st_size != size:
                raise ValueError(f"{url}: got {pending.stat().st_size} bytes, the server reported {size}")
            pending.replace(target)
            progress(f"{name}: {size / 1e6:.1f} MB")
        held.append(target)
    return held


def label(release_folder: str) -> str:
    """'202606_release_7.0' -> 'R7' (a minor number other than 0 stays: 'R7.1')."""
    major, minor = RELEASE.search(release_folder).groups()[1:]
    return f"R{major}" if minor == "0" else f"R{major}.{minor}"


def index(folder: Path = FOLDER) -> dict[str, str]:
    """FSI 174/304 image name -> label of the newest release whose files_L2.txt lists it."""
    found: dict[str, str] = {}
    lists = sorted(folder.glob("*/files_L2.txt"), key=lambda p: tuple(int(x) for x in RELEASE.search(p.parent.name).groups()[1:]))
    for path in lists:
        tag = label(path.parent.name)
        with path.open(encoding="utf-8", errors="replace") as lines:
            for line in lines:
                name = line.rstrip().rsplit("/", 1)[-1]
                if FSI_IMAGE.fullmatch(name):
                    found[name] = tag  # later releases overwrite earlier ones
    return found


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--folder", type=Path, default=FOLDER)
    args = parser.parse_args()
    fetch(args.folder)
    from collections import Counter

    print(dict(sorted(Counter(index(args.folder).values()).items())))


if __name__ == "__main__":
    main()
