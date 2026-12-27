import os

from rawarchive.move import adopt, former_location


def test_rename_keeps_bytes_and_leaves_a_receipt(tmp_path):
    source, target, receipts = tmp_path / "old/x.fits", tmp_path / "raw/a/x.fits", tmp_path / "raw/moves.jsonl"
    source.parent.mkdir()
    payload = os.urandom(1000)
    source.write_bytes(payload)
    row = adopt(source, target, receipts)
    assert row["outcome"] == "renamed" and not source.exists() and target.read_bytes() == payload
    assert former_location(receipts, str(source)) == str(target)


def test_existing_target_is_never_overwritten(tmp_path):
    source, target, receipts = tmp_path / "x.fits", tmp_path / "raw/x.fits", tmp_path / "moves.jsonl"
    source.write_bytes(b"new bytes")
    target.parent.mkdir()
    target.write_bytes(b"old bytes")
    assert adopt(source, target, receipts)["outcome"] == "conflict: target holds other bytes"
    assert source.exists() and target.read_bytes() == b"old bytes"
    target.write_bytes(b"new bytes")
    assert adopt(source, target, receipts)["outcome"] == "redundant copy kept" and source.exists()
    assert adopt(source, target, receipts, delete_redundant=True)["outcome"] == "redundant copy deleted" and not source.exists()


def test_a_source_that_changed_since_it_was_catalogued_is_left_alone(tmp_path):
    source, target, receipts = tmp_path / "x.fits", tmp_path / "raw/x.fits", tmp_path / "moves.jsonl"
    source.write_bytes(b"bytes")
    row = adopt(source, target, receipts, expected_sha256="0" * 64)
    assert row["outcome"] == "source does not match its recorded SHA-256" and source.exists() and not target.exists()


def test_a_conflict_can_be_kept_as_a_variant_beside_the_target(tmp_path):
    import json

    from rawarchive.inventory import sha256
    from rawarchive.move import adopt

    source, target = tmp_path / "old/a.fits", tmp_path / "raw/a.fits"
    for path, data in ((source, b"other bytes"), (target, b"first bytes")):
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_bytes(data)
    receipts = tmp_path / "moves.jsonl"
    digest = sha256(str(source))
    assert adopt(source, target, receipts, digest)["outcome"] == "conflict: target holds other bytes" and source.exists()
    row = adopt(source, target, receipts, digest, variant_on_conflict=True)
    variant = tmp_path / "raw/variants" / digest[:12] / "a.fits"
    assert row["outcome"] == "renamed" and row["target"] == str(variant) and variant.read_bytes() == b"other bytes"
    assert target.read_bytes() == b"first bytes" and not source.exists()
    assert json.loads(receipts.read_text().splitlines()[-1])["target"] == str(variant)
