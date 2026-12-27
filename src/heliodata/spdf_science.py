"""전송 중단 감시. 연구에서 확인한 비압축 단일 파일 CDF에 한정한다.

검사값이 없는 배포본은 내부 EOF로 전송 길이만 검사한다. 기존 등록본의
갱신과 무관하며 Wind SWE의 더 강한 검사값 필수 조건은 그대로 유지한다.
"""

import hashlib
import re

PREFIX = "https://spdf.gsfc.nasa.gov/pub/data/"
PATHS = (
    ("wind/3dp/3dp_elpd", "wi_elpd_3dp"),
    ("wind/mfi/mfi_h0", "wi_h0_mfi"),
    ("psp/fields/l2/mag_rtn_1min", "psp_fld_l2_mag_rtn_1min"),
    ("psp/sweap/spe/l3/spe_sf0_pad", "psp_swp_spe_sf0_l3_pad"),
    ("psp/sweap/spi/l3/spi_sf00_l3_mom", "psp_swp_spi_sf00_l3_mom"),
    (
        "solar-orbiter/mag/science/l2/rtn-normal-1-minute",
        "solo_l2_mag-rtn-normal-1-minute",
    ),
    ("solar-orbiter/swa/science/l2/pas-grnd-mom", "solo_l2_swa-pas-grnd-mom"),
    ("solar-orbiter/swa/science/l3/his-comp-10min", "solo_l3_swa-his-comp-10min"),
    ("solar-orbiter/swa/science/l3/eas-nmpad-psd", "solo_l3_swa-eas-nmpad-psd"),
    ("stereo/ahead/l2/impact/swea/pad", "sta_l2_swea_pad"),
)
FILES = tuple(
    re.compile(
        re.escape(PREFIX + folder)
        + r"/(202[2-6])/"
        + re.escape(base)
        + r"_\1\d{4}_v\d+\.cdf"
    )
    for folder, base in PATHS
)


def supported(url):
    return url.startswith(PREFIX) and any(f.fullmatch(url) for f in FILES)


def layout(raw):
    """Return logical end and digest length from CDR and GDR. Big-endian descriptor fields."""
    if len(raw) < 48 or raw[4:8] != bytes.fromhex("0000ffff"):
        raise ValueError("Not an uncompressed CDF")
    width = {bytes.fromhex("cdf30001"): 8, bytes.fromhex("cdf26002"): 4}.get(raw[:4])
    if not width:
        raise ValueError("Unexpected CDF version")

    def uint(i, n=4):
        if i < 0 or i + n > len(raw):
            raise ValueError("Short CDF descriptor")
        return int.from_bytes(raw[i : i + n], "big")

    cdr = 8
    gdr = uint(cdr + width + 4, width)
    if uint(cdr + width) != 1 or gdr < 48 or uint(gdr + width) != 2:
        raise ValueError("Unexpected CDF descriptor types")
    flags = uint(cdr + 2 * width + 16)
    if not flags & 2 or flags & 28 not in (0, 12):
        raise ValueError("Unexpected file format or checksum method")
    eof = uint(gdr + 4 * width + 4, width)
    if eof < gdr + 5 * width + 4:
        raise ValueError("Invalid CDF end offset")
    return eof, (16 if flags & 12 else 0)


def verify(raw):
    end, n = layout(raw)
    if len(raw) != end + n:
        raise ValueError(f"CDF size mismatch: received {len(raw)}, expected {end + n}")
    if n and hashlib.md5(raw[:end], usedforsecurity=False).digest() != raw[end:]:
        raise ValueError("CDF checksum mismatch")


def checked_transfer(path, fetch):
    incoming = path.with_name(path.name + ".incoming")
    try:
        fetch(incoming)
        verify(incoming.read_bytes())
        incoming.replace(path)
    finally:
        incoming.unlink(missing_ok=True)
