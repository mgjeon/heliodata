import json

from rawarchive.apply import apply
from rawarchive.relayout import plan_relayout

NAME = "solo_L2_eui-fsi174-image-short_20261013T230050224_V00"


def test_a_misfiled_phomap_variant_is_planned_to_its_variants_folder_and_moved(tmp_path):
    archive = tmp_path / "raw"
    wrong = archive / f"nrt/so/eui/L2/fsi174-image-short/sidc-V00__919cfc1cfb938810/2026/10/13/{NAME}__919cfc1cfb938810.fits"
    right_place = archive / f"nrt/so/eui/L2/fsi174-image-short/sidc-V00/2026/10/13/{NAME}.fits"
    for path in (wrong, right_place):
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_bytes(b"x")
    receipts = archive / "manifests/moves.jsonl"
    receipts.parent.mkdir(parents=True)
    rows = [{"source": "old/a.fits", "target": str(wrong), "sha256": "ab" * 32, "outcome": "renamed"},
            {"source": "old/b.fits", "target": str(right_place), "sha256": "cd" * 32, "outcome": "renamed"}]
    receipts.write_text("".join(json.dumps(row) + "\n" for row in rows), encoding="utf-8")
    plan = plan_relayout(archive, receipts)
    fixed = archive / f"nrt/so/eui/L2/fsi174-image-short/sidc-V00/2026/10/13/variants/919cfc1cfb93/{NAME}.fits"
    assert [(step["from"], step["target"], step["sha256"]) for step in plan["steps"]] == [(str(wrong), str(fixed), "ab" * 32)]
    assert apply(plan, receipts, {"rename"}, None, quiet=(0, 0), progress=lambda line: None, trust_renames=True) == {"renamed": 1}
    assert fixed.is_file() and not wrong.exists()
    assert plan_relayout(archive, receipts)["steps"] == []  # nothing left to re-file
