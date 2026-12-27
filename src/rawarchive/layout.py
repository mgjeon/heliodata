"""Where an original belongs in the canonical archive, from its official file name (see README.md, principle 3).

    <archive>/<stream>/<spacecraft>/<instrument>/<level>/<product>/<release|provider>/YYYY/MM/DD/<official name>

The date folders are the observation date in the file name (UTC). A release or provider the name does not carry (an MPS PHI L2 data
release, for example) is passed in by the caller that knows it; nothing is guessed.
"""
from __future__ import annotations

import re
from datetime import date
from pathlib import Path, PurePosixPath

PHI = re.compile(r"^solo_(?P<level>L2|LL02)_phi-fdt-(?P<product>[a-z]+)_(?P<date>\d{8})T\d{6}_V(?P<version>\w+?)(?:_\d+)?\.fits$")


def phi_provider(version: str) -> str:
    """LL02 from the MPS server carries its processing stamp as the version (V202609020836C); SOAR's carries V01C."""
    return "mps" if re.fullmatch(r"\d{12}C", version) else "soar"


def phi(name: str, release: str | None = None) -> PurePosixPath:
    """Relative canonical path of a Solar Orbiter PHI-FDT file. L2 goes to sci/ under its MPS release (R1..R5) when known, else to
    soar-V<version>; LL02 goes to nrt/ under its provider."""
    match = PHI.match(name)
    if match is None:
        raise ValueError(f"not an official PHI-FDT L2 or LL02 name: {name}")
    day = PurePosixPath(match["date"][:4], match["date"][4:6], match["date"][6:])
    if match["level"] == "LL02":
        return PurePosixPath("nrt/so/phi/LL02", match["product"], phi_provider(match["version"])) / day / name
    if release is not None and not re.fullmatch(r"R\d+", release):
        raise ValueError(f"PHI L2 release must look like R4, got {release}")
    return PurePosixPath("sci/so/phi/L2", match["product"], release or f"soar-V{match['version']}") / day / name


def place(archive: Path, relative: PurePosixPath) -> Path:
    return Path(archive, *relative.parts)


def release_rank(release: str) -> tuple[int, int]:
    """MPS releases R1 < R2 < ... rank above a SOAR copy whose release is unknown (soar-V03), which ranks by its version."""
    if re.fullmatch(r"R\d+", release):
        return (1, int(release[1:]))
    match = re.fullmatch(r"soar-V(\d+)\w*", release)
    return (0, int(match[1]) if match else -1)


def newest_release(paths: list[Path]) -> list[Path]:
    """One file per observation and product: the one in the newest release. Data releases reprocess the same observations (R3 and R4
    both hold 2024, R1, R2 and R5 hold 2022-2023), and the newest is what SOAR serves as current."""
    best: dict[tuple[str, str, str], tuple[tuple[int, int], Path]] = {}
    for path in paths:
        match = PHI.match(path.name)
        if match is None:
            continue
        key = (match["level"], match["product"], match["date"] + path.name.split("_")[3][8:])
        rank = release_rank(path.parent.parent.parent.parent.name)
        if key not in best or rank > best[key][0]:
            best[key] = (rank, path)
    return sorted((path for _, path in best.values()), key=lambda path: path.name)


JSOC_DATE = re.compile(r"^(\d{4})[.-](\d{2})[.-](\d{2})")
EUVI = re.compile(r"^(?P<date>\d{8})_\d{6}_(?P<kind>[a-z0-9]{2})(?P<tel>eu)(?P<sc>[AB])\.fts$")
EUI = re.compile(r"^solo_(?P<level>L\d)_eui-(?P<product>[a-z0-9-]+)_(?P<date>\d{8})T\d{6,9}_V(?P<version>\d+)(?:__(?P<variant>[0-9a-f]{8,64}))?\.fits$")


def jsoc(drms_id: str, t_rec: str, wavelength: int | None = None, stream: str = "sci") -> PurePosixPath:
    """A JSOC record has no single official file name (each export protocol names it differently), so its name is built from the
    record's identity in its own header, DRMS_ID = series:recnum:segment: <series>.<recnum>.<segment>.fits, dated by T_REC.
        sci/sdo/hmi/M_720s/jsoc/2024/02/20/hmi.M_720s.837969.magnetogram.fits
        sci/sdo/aia/lev1_euv_12s/171/jsoc/2026/09/30/aia.lev1_euv_12s.333546275.image.fits"""
    series, recnum, segment = drms_id.split(":")
    instrument, short = series.split(".", 1)
    date = JSOC_DATE.match(t_rec)
    if date is None or not recnum.isdigit():
        raise ValueError(f"not a JSOC record identity: {drms_id} at {t_rec}")
    folder = PurePosixPath(stream, "sdo", instrument.lower(), short)
    if wavelength is not None:
        folder /= str(int(wavelength))
    return folder / "jsoc" / date[1] / date[2] / date[3] / jsoc_name(drms_id)


def jsoc_name(drms_id: str) -> str:
    """The file name of a JSOC record segment, from DRMS_ID = series:recnum:segment: <series>.<recnum>.<segment>.fits."""
    series, recnum, segment = drms_id.split(":")
    if not recnum.isdigit() or "." not in series or not segment or "/" in drms_id or "\\" in drms_id:
        raise ValueError(f"not a JSOC record identity: {drms_id}")
    return f"{series}.{recnum}.{segment}.fits"


def euvi(name: str, wavelength: int, stream: str = "sci") -> PurePosixPath:
    """STEREO SECCHI EUVI keeps its SSC name; science is level 0.5 (n4/n7... images), the beacon stream is nrt."""
    match = EUVI.match(name)
    if match is None:
        raise ValueError(f"not an official SECCHI EUVI name: {name}")
    spacecraft = "sta" if match["sc"] == "A" else "stb"
    day = PurePosixPath(match["date"][:4], match["date"][4:6], match["date"][6:])
    return PurePosixPath(stream, spacecraft, "euvi", "L0", str(int(wavelength)), "ssc") / day / name


def eui(name: str, stream: str = "sci", provider: str = "soar") -> PurePosixPath:
    """Solar Orbiter EUI keeps its official name; like PHI, the folder carries the product and the provider's version: soar-V02 for
    SOAR, sidc-V00 for the SIDC rolling feeds (lastDayFSI, lastWeekFSI), or contact-V00 for EUI team deliveries."""
    match = EUI.match(name)
    if match is None:
        raise ValueError(f"not an official EUI name: {name}")
    if provider not in {"soar", "sidc", "contact"}:
        raise ValueError(f"EUI provider must be soar, sidc or contact, got {provider}")
    day = PurePosixPath(match["date"][:4], match["date"][4:6], match["date"][6:8])
    folder = PurePosixPath(stream, "so", "eui", match["level"], match["product"], f"{provider}-V{match['version']}") / day
    if match["variant"]:
        # PHOMAP stored a re-issued file (same official name, other bytes) as <name>__<sha256 prefix>.fits. Like any variant it keeps
        # the official name in variants/<sha256[:12]>/ (plan.py).
        official = name[: name.index("__")] + ".fits"
        return folder / "variants" / match["variant"][:12] / official
    return folder / name


AIA_SYNOPTIC = re.compile(r"^AIA(?P<date>\d{8})_\d{4}(?:\d{2})?_(?P<wave>\d{4})\.fits$")


def aia_synoptic(name: str, stream: str = "nrt") -> PurePosixPath:
    """JSOC's synoptic AIA images (1024 x 1024, /data/aia/synoptic/[nrt/]) are plain files with their own name, not DRMS records:
        nrt/sdo/aia/synoptic/171/jsoc/2026/11/08/AIA20261108_001200_0171.fits"""
    match = AIA_SYNOPTIC.match(name)
    if match is None:
        raise ValueError(f"not an AIA synoptic name: {name}")
    day = PurePosixPath(match["date"][:4], match["date"][4:6], match["date"][6:])
    return PurePosixPath(stream, "sdo", "aia", "synoptic", str(int(match["wave"])), "jsoc") / day / name


TOKEN = re.compile(r"^[A-Za-z0-9][A-Za-z0-9_.+-]*$")


def map_file(source: str, product: str, name: str, *, day: date | None = None, rotation: int | None = None) -> PurePosixPath:
    """A full-Sun map keeps its provider's name under map/<source>/<product>/, foldered by the map's UTC day or, for a map that
    belongs to one Carrington rotation and has no single day, by that rotation (exactly one of the two):
        map/gong/mrzqs/2026/11/08/mrzqs261108t0004c2317_055.fits.gz
        map/adapt/gong/2026/11/08/adapt40311_03k012_202611080000_i00005600n1.fts.gz
        map/hmi/synoptic_mr_720s_nrt/CR2317/hmi.synoptic_mr_720s_nrt.2317.synopMr.fits"""
    if not all(TOKEN.match(part) for part in (source, product, name)) or (day is None) == (rotation is None):
        raise ValueError(f"map needs plain source, product and name and exactly one of day and rotation: {source} {product} {name}")
    folder = PurePosixPath(f"CR{int(rotation):04d}") if rotation is not None else PurePosixPath(f"{day:%Y}", f"{day:%m}", f"{day:%d}")
    return PurePosixPath("map", source, product) / folder / name


SYNOPTIC_SEGMENTS = {
    "hmi.synoptic_mr_polfil_720s": "Mr_polfil",
    "hmi.synoptic_mr_720s": "synopMr",
    "mdi.synoptic_mr_96m": "data",
}
HMI_POLFIL = re.compile(r"hmi\.synoptic_mr_polfil_720s\.CR(?P<rotation>\d{4})\.recnum(?P<recnum>\d+)\.Mr_polfil\.fits")
GONG_MAP = re.compile(r"(?P<product>mr[zn]qs)(?P<date>\d{6})t\d{4}c\d{4}_\d{3}\.fits\.gz")
ADAPT_GONG = re.compile(r"adapt40311_[a-z0-9]+_(?P<date>\d{8})\d{4}_i\d+n1\.fts\.gz")
ADAPT_HMI = re.compile(r"adapt40411_[a-z0-9]+_(?P<epoch>(?P<date>\d{8})\d{4})_i\d+n1\.fts\.gz")
SHARP_CEA = re.compile(
    r"(?P<harp>\d+)_(?P<date>\d{4}\.\d{2}\.\d{2})_\d{6}_TAI_"
    r"(?P<segment>Br|Bt|Bp|Br_err|Bt_err|Bp_err|bitmap|conf_disambig|Dopplergram|continuum|magnetogram)\.fits"
)
LASCO = re.compile(r"(?P<id>\d{8})(?P<kcorona>clBk)?\.fts(?:\.gz)?")
PSP_PRODUCTS = {
    "fld_l2_mag_rtn": ("fields", "L2", "mag-rtn"),
    "swp_spe_sf0_l3_pad": ("sweap", "L3", "spe-sf0-pad"),
    "swp_spi_sf00_l3_mom": ("sweap", "L3", "spi-sf00-mom"),
}
PSP = re.compile(r"psp_(?P<product>[a-z0-9_]+)_(?P<date>\d{8})(?P<hour>\d{2})?_v\d+\.cdf", re.IGNORECASE)
GOES_PRODUCTS = {
    "xrsf": ("xrs", {"avg1m", "flsum", "flloc"}),
    "sgps": ("sgps", {"avg5m"}),
    "magn": ("mag", {"avg1m"}),
}
GOES = re.compile(
    r"(?P<edition>dn|sci)_(?P<sensor>xrsf|sgps|magn)-l2-(?P<product>[a-z0-9]+)"
    r"_g(?P<sat>\d{2})_(?:d(?P<day>\d{8})|s(?P<start>\d{8})_e(?P<end>\d{8}))_v\d+(?:-\d+)+\.nc"
)
SXI = re.compile(r"SXI_(?P<date>\d{8})_\d{9}_(?P<level>[AB])[A-Z]_(?P<sat>\d{2})\.FTS")
SXI_INDEX = re.compile(r"INDEX_(?P<date>\d{8})_(?P<level>[AB])_(?P<sat>\d{2})\.FTS")
TRACE = re.compile(r"stra_(?P<wave>\d{5})_fd_(?P<date>\d{8})_\d{4}\.fts")
XRT = re.compile(r"XRT(?P<date>\d{8})_\d{6}\.\d[de]?\.fits")
MDI_CONTINUUM = re.compile(r"mdi\.rwbin_Ic\.(?P<date>\d{4}\.\d{2}\.\d{2})_\d{2}(?P<sep>[:-])\d{2}(?P=sep)\d{2}_TAI\.data\.fits")
MDI_EXPORT = re.compile(r"mdi_rwbin_Ic_(?P<first>\d+)_(?P=first)\.tar")
ZENODO_RECORDS = {
    "ConstrainingGlobalCoronalModelsZenodo.zip": 6342187,
    "flow_files_conflow_1cr_340cut.tar.gz": 11205509,
}


def _date_path(value: str) -> PurePosixPath:
    day = date.fromisoformat(value.replace(".", "-"))
    return PurePosixPath(f"{day:%Y/%m/%d}")


def synoptic_magnetogram(drms_id: str, rotation: int) -> PurePosixPath:
    """Use the Carrington rotation and the JSOC segment identity for provider synoptic maps."""
    name = jsoc_name(drms_id)
    series, _, segment = drms_id.split(":")
    if SYNOPTIC_SEGMENTS.get(series) != segment or not 1 <= rotation <= 9999:
        raise ValueError(f"not a supported synoptic magnetogram: {drms_id} at CR{rotation}")
    source, product = series.split(".")
    return map_file(source, product, name, rotation=rotation)


def gong_map(name: str) -> PurePosixPath:
    """Use the UTC day in the GONG provider filename."""
    match = GONG_MAP.fullmatch(name)
    if match is None:
        raise ValueError(f"not a GONG map archive name: {name}")
    return map_file("gong", match["product"], name, day=date.fromisoformat(f"20{match['date']}"))


def adapt_gong(name: str) -> PurePosixPath:
    match = ADAPT_GONG.fullmatch(name)
    if match is None:
        raise ValueError(f"not an ADAPT-GONG archive name: {name}")
    return map_file("adapt", "gong", name, day=date.fromisoformat(match["date"]))


def adapt_hmi(name: str) -> PurePosixPath:
    match = ADAPT_HMI.fullmatch(name)
    if match is None:
        raise ValueError(f"not an ADAPT-HMI archive name: {name}")
    return map_file("adapt", "hmi", name, day=date.fromisoformat(match["date"]))


def sharp_cea(name: str, stream: str = "sci") -> PurePosixPath:
    """Keep the HARP, T_REC and segment together for JSOC SUMS downloads."""
    match = SHARP_CEA.fullmatch(name)
    if match is None:
        raise ValueError(f"not a SHARP CEA segment name: {name}")
    return PurePosixPath(stream, "sdo/hmi/sharp_cea_720s", match["segment"], "jsoc") / _date_path(match["date"]) / name


def lasco(
    name: str, detector: str, observation_date: str, stream: str = "sci", *, provider: str | None = None
) -> PurePosixPath:
    match = LASCO.fullmatch(name)
    if match is None or detector not in {"C2", "C3"}:
        raise ValueError(f"not a LASCO C2/C3 archive product: {name}")
    if provider == "idoc" and not match["kcorona"]:
        level, product = "L1", "white-light"
    elif match["kcorona"]:
        level, product, provider = "L1", "k-corona", "idoc"
    elif match["id"].startswith(detector[-1] + "5"):
        level, product, provider = "L1", "white-light", "nrl"
    elif match["id"].startswith(detector[-1] + "2"):
        level, product, provider = "L0.5", "white-light", "nrl"
    else:
        raise ValueError(f"unknown LASCO product: {name}")
    day = _date_path(observation_date[:10].replace("/", "-"))
    return PurePosixPath(stream, "soho", f"lasco-{detector.lower()}", level, product, provider) / day / name


def psp(name: str, stream: str = "sci") -> PurePosixPath:
    match = PSP.fullmatch(name)
    if match is None or match["product"].lower() not in PSP_PRODUCTS:
        raise ValueError(f"not a supported PSP CDF: {name}")
    key = match["product"].lower()
    if (match["hour"] is not None) != (key == "fld_l2_mag_rtn"):
        raise ValueError(f"unexpected time granularity for PSP product: {name}")
    instrument, level, product = PSP_PRODUCTS[key]
    return PurePosixPath(stream, "psp", instrument, level, product, "spdf") / _date_path(match["date"]) / name


def goes(name: str, stream: str = "sci") -> PurePosixPath:
    match = GOES.fullmatch(name)
    if match is None:
        raise ValueError(f"not a supported GOES NetCDF: {name}")
    instrument, products = GOES_PRODUCTS[match["sensor"]]
    product = match["product"]
    if product not in products or (match["start"] is not None) != (product == "flloc"):
        raise ValueError(f"unknown GOES product or date range: {name}")
    return PurePosixPath(stream, f"goes{match['sat']}", instrument, "L2", product, "ncei") / _date_path(match["day"] or match["start"]) / name


def sxi(name: str, stream: str = "sci") -> PurePosixPath:
    index = SXI_INDEX.fullmatch(name)
    match = index or SXI.fullmatch(name)
    if match is None:
        raise ValueError(f"not a GOES SXI archive name: {name}")
    level = "L0" if match["level"] == "A" else "L1"
    product = "index" if index else "image"
    return PurePosixPath(stream, f"goes{match['sat']}", "sxi", level, product, "ncei") / _date_path(match["date"]) / name


def trace_mosaic(name: str, stream: str = "sci") -> PurePosixPath:
    match = TRACE.fullmatch(name)
    if match is None:
        raise ValueError(f"not a TRACE full-disk mosaic name: {name}")
    return PurePosixPath(stream, "trace/trace/mosaic", str(int(match["wave"])), "sdac") / _date_path(match["date"]) / name


def xrt(name: str, stream: str = "sci") -> PurePosixPath:
    match = XRT.fullmatch(name)
    if match is None:
        raise ValueError(f"not a Hinode XRT archive name: {name}")
    return PurePosixPath(stream, "hinode/xrt/L0/image/darts") / _date_path(match["date"]) / name


def mdi_continuum(name: str, member: str | None = None, stream: str = "sci") -> PurePosixPath:
    match = MDI_CONTINUUM.fullmatch(member or name)
    if match is None or (member is not None and not MDI_EXPORT.fullmatch(name)):
        raise ValueError(f"not a SOHO MDI binned continuum segment or export: {name}")
    return PurePosixPath(stream, "soho/mdi/rwbin_Ic/continuum/sha") / _date_path(match["date"]) / name.replace(":", "-")


def zenodo(record: int, name: str) -> PurePosixPath:
    if record <= 0 or TOKEN.fullmatch(name) is None:
        raise ValueError(f"Zenodo needs a positive record number and plain file name: {record}, {name}")
    return PurePosixPath("archive/zenodo", str(record), name)
