from pathlib import Path

from rawarchive.plan import Held, plan

N1 = "solo_L2_phi-fdt-blos_20250413T060009_V03_0450130202.fits"
N2 = "solo_L2_phi-fdt-blos_20220401T000009_V02_0240401001.fits"


def test_a_local_copy_is_renamed_into_its_release_and_others_become_redundant():
    entries = [Held(f"D:/source-maps/sci/so/phi/raw/2025/04/13/{N1}", "a" * 64, None, "phomap"),
               Held(f"G:/source-phi/phi/L2-release4/blos/{N1}", "a" * 64, "R4", "solres"),
               Held(f"G:/source-phi/phi/L2-release1/blos/{N2}", "b" * 64, "R1", "solres")]
    result = plan(entries, Path("D:/raw"))
    steps = {Path(step["target"]).name: step for step in result["steps"]}
    assert steps[N1]["action"] == "rename" and steps[N1]["from"].startswith("D:/source-maps")
    assert "R4" in steps[N1]["target"] and steps[N1]["redundant"] == [f"G:/source-phi/phi/L2-release4/blos/{N1}"]
    assert steps[N2]["action"] == "copy" and "R1" in steps[N2]["target"]
    assert result["count"] == {"rename": 1, "redundant": 1, "copy": 1, "variant": 0} and not result["conflicts"]


def test_other_bytes_under_one_name_become_a_variant_and_one_file_in_two_releases_is_a_conflict():
    entries = [Held(f"G:/a/{N1}", "a" * 64, "R4", "x"), Held(f"G:/b/{N1}", "c" * 64, "R4", "y"),
               Held(f"G:/c/{N2}", "b" * 64, "R1", "x"), Held(f"G:/d/{N2}", "b" * 64, "R2", "y")]
    result = plan(entries, Path("D:/raw"))
    assert result["files"] == 2 and len(result["conflicts"]) == 1 and len(result["variants"]) == 1
    assert "variants" in result["variants"][0]["target"] and result["count"]["variant"] == 1


def test_a_renamed_file_takes_its_official_name_from_the_header(tmp_path):
    from rawarchive.plan import hashed

    card = lambda text: text.ljust(80).encode()
    header = card("SIMPLE  =                    T") + card(f"FILENAME= '{N2}'") + card("END")
    (tmp_path / "collected.fits").write_bytes(header.ljust(2880, b" "))
    (tmp_path / "other.fits").write_bytes(card("SIMPLE  =                    T").ljust(2880, b" ") + card("END").ljust(2880, b" "))
    found = hashed(tmp_path, None, "test")
    assert [entry.official for entry in found] == [N2]
    assert hashed(tmp_path, None, "test", {str(tmp_path / "collected.fits").replace("\\", "/")}) == []  # known in another spelling
    result = plan(found, Path("D:/raw"))
    assert result["steps"][0]["target"].endswith(N2)


def test_nrt_catalog_rows_are_placed_by_name_and_hmi_is_left_unplaced(tmp_path):
    import json
    import sqlite3

    from rawarchive.plan import from_phomap_nrt_catalog

    db = tmp_path / "catalog.sqlite3"
    with sqlite3.connect(db) as con:
        con.execute("create table observation_records (id text, sha256 text, source text, channel text, observed_at text, file text, payload text)")
        rows = [("AIA", "171", "sdo/aia/raw/171/2026/09/01/AIA20260901_000000_0171.fits", "{}"),
                ("EUI", "174", "so/eui/raw/174/2026/10/01/solo_L2_eui-fsi174-image_20261001T000055230_V00.fits", "{}"),
                ("EUVI", "195", "sta/euvi/raw/195/2026/09/01/20260901_000500_n7euA.fts", json.dumps({"original_filename": "20260901_000500_n7euA.fts"})),
                ("HMI", "los", "sdo/hmi/raw/2026/09/01/hmi_m_720s_20260901T010004__7041bde6f56e17e2.fits", "{}")]
        for number, (source, channel, file, payload) in enumerate(rows):
            con.execute("insert into observation_records values (?,?,?,?,?,?,?)", (str(number), f"{number:064d}", source, channel, "", file, payload))
    entries, unplaced = from_phomap_nrt_catalog(db, tmp_path / "nrt", {"AIA", "EUI", "EUVI", "HMI"})
    assert sorted(entry.relative.split("/")[1] for entry in entries) == ["sdo", "so", "sta"]
    assert all(entry.relative.startswith("nrt/") for entry in entries) and len(unplaced) == 1


def test_an_nrt_hmi_row_with_a_recnum_takes_the_jsoc_record_name_dated_in_tai(tmp_path):
    import json
    import sqlite3

    from rawarchive.plan import from_phomap_nrt_catalog

    db = tmp_path / "catalog.sqlite3"
    payload = {"recnum": 690001, "series": "hmi.M_720s_nrt", "t_rec_utc": "2026-10-20T23:59:23+00:00",
               "urls": ["http://jsoc.stanford.edu/SUM8/D1/S00000/magnetogram.fits"]}
    with sqlite3.connect(db) as con:
        con.execute("create table observation_records (id text, sha256 text, source text, channel text, observed_at text, file text, payload text)")
        con.execute("insert into observation_records values ('1', 'ab', 'HMI', 'los', '', 'sdo/hmi/raw/2026/10/20/hmi_m_720s_20261020T235958.fits', ?)",
                    (json.dumps(payload),))
    entries, unplaced = from_phomap_nrt_catalog(db, tmp_path / "nrt", {"HMI"})
    assert unplaced == []
    assert [entry.relative for entry in entries] == ["nrt/sdo/hmi/M_720s_nrt/jsoc/2026/10/21/hmi.M_720s_nrt.690001.magnetogram.fits"]


def test_an_archived_copy_of_unknown_release_is_planned_onto_the_release_copy_with_its_bytes_and_deleted(tmp_path):
    import json

    from rawarchive.apply import apply
    from rawarchive.inventory import sha256
    from rawarchive.plan import hashed

    name = "solo_L2_phi-fdt-blos_20220308T070009_V02.fits"
    released = tmp_path / "sci/so/phi/L2/blos/R1/2022/03/08" / name
    unknown = tmp_path / "sci/so/phi/L2/blos/soar-V02/2022/03/08" / name
    other = tmp_path / "sci/so/phi/L2/blos/soar-V02/2022/03/09" / name.replace("0308", "0309")
    for path, data in ((released, b"same"), (unknown, b"same"), (other, b"alone")):
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_bytes(data)
    entries = []
    for folder in sorted((tmp_path / "sci/so/phi/L2").glob("*/soar-V*")):
        entries += hashed(folder, None, "archive")
    result = plan(entries, tmp_path)
    assert [(Path(step["from"]), Path(step["target"])) for step in result["steps"]] == [(unknown, released)]  # the lone copy stays
    receipts = tmp_path / "manifests/moves.jsonl"
    tally = apply(result, receipts, {"rename"}, None, delete_redundant=True, quiet=(0, 0), progress=lambda line: None)
    assert tally == {"redundant copy deleted": 1}
    assert not unknown.exists() and released.read_bytes() == b"same" and other.exists()
    row = json.loads(receipts.read_text(encoding="utf-8"))
    assert Path(row["source"]) == unknown and Path(row["target"]) == released and row["sha256"] == sha256(str(released))


def test_a_file_is_never_its_own_redundant_copy(tmp_path):
    import pytest

    from rawarchive.move import adopt

    path = tmp_path / "a.fits"
    path.write_bytes(b"x")
    with pytest.raises(ValueError):
        adopt(path, path, None, delete_redundant=True)
    assert path.exists()


def test_plan_phi_source_defaults_and_explicit_overrides(tmp_path, monkeypatch):
    import sys

    from rawarchive import cli

    calls = []
    monkeypatch.setattr(cli, "plan_phi", lambda args, archive: calls.append((args, archive)))
    monkeypatch.setenv("RAWARCHIVE_ROOT", str(tmp_path / "raw"))
    monkeypatch.setenv("PHOMAP_SCI_ROOT", str(tmp_path / "sci"))
    monkeypatch.setenv("SOLRES_PHI_ROOT", str(tmp_path / "phi"))

    monkeypatch.setattr(sys, "argv", ["rawarchive", "plan-phi"])
    cli.main()
    args, archive = calls[-1]
    assert archive == tmp_path / "raw"
    assert args.science_root == tmp_path / "sci"
    assert args.catalog == tmp_path / "sci/manifests/catalog.sqlite3"
    assert args.solres == tmp_path / "phi"

    monkeypatch.setattr(sys, "argv", [
        "rawarchive", "plan-phi", "--science-root", "custom-sci",
        "--catalog", "custom-db", "--solres", "custom-phi",
    ])
    cli.main()
    args, _ = calls[-1]
    assert args.science_root == Path("custom-sci")
    assert args.catalog == Path("custom-db")
    assert args.solres == Path("custom-phi")

    monkeypatch.delenv("PHOMAP_SCI_ROOT")
    monkeypatch.delenv("SOLRES_PHI_ROOT")
    monkeypatch.setattr(sys, "argv", ["rawarchive", "plan-phi", "--archived-soar"])
    cli.main()
    assert calls[-1][0].archived_soar
