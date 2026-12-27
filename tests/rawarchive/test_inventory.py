import os

from rawarchive.inventory import duplicates, survey, walk


def test_identical_bytes_are_grouped_and_hard_links_are_not(tmp_path):
    a, b = tmp_path / "a", tmp_path / "b"
    a.mkdir()
    b.mkdir()
    payload = os.urandom(3 << 20)
    (a / "x.fits").write_bytes(payload)
    (b / "renamed.fits").write_bytes(payload)  # same bytes under another name
    os.link(a / "x.fits", a / "x_link.fits")  # a hard link costs no bytes
    other = bytearray(payload)
    other[(3 << 20) // 2] ^= 1  # same size and same edges, different middle
    (b / "middle.fits").write_bytes(bytes(other))
    (b / "skip.fits.part").write_bytes(payload)
    entries = walk(tmp_path)
    assert len(entries) == 4
    assert len(duplicates(entries)) == 1 and len(duplicates(entries)[0]) == 3  # the edges cannot see the middle
    groups = duplicates(entries, full=True)
    assert len(groups) == 1 and len(groups[0]) == 2
    report = survey([a, b], depth=0, full=True, progress=lambda line: None)
    assert report["files"] == 3 and report["hard_link_paths"] == 1
    assert report["redundant_bytes"] == len(payload)
