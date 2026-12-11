from types import SimpleNamespace

import pytest

from heliodata import direct_fetch


@pytest.fixture
def asked(monkeypatch):
    monkeypatch.setenv(direct_fetch.SWITCH, "1")
    monkeypatch.setattr(direct_fetch.shutil, "which", lambda name: "curl")


def test_the_route_changes_only_when_a_run_asks(monkeypatch):
    monkeypatch.delenv(direct_fetch.SWITCH, raising=False)
    assert not direct_fetch.is_direct("https://gong.nso.edu/a.fts.gz")


def test_jsoc_always_stays_on_the_vpn(asked):
    assert not direct_fetch.is_direct("http://jsoc.stanford.edu/SUM1/x.fits")
    assert not direct_fetch.is_direct("https://jsoc1.stanford.edu/SUM1/x.fits")
    assert direct_fetch.is_direct("https://www.sidc.be/EUI/x.fits")


def test_soar_stays_on_the_vpn_where_it_is_faster(asked):
    assert not direct_fetch.is_direct("https://soar.esac.esa.int/soar-sl-tap/data?retrieval_type=PRODUCT")
    assert direct_fetch.is_direct("https://stereo-ssc.nascom.nasa.gov/data/a.fts")


def test_curl_failure_is_an_error(asked, monkeypatch, tmp_path):
    monkeypatch.setattr(direct_fetch.subprocess, "run", lambda *a, **k: SimpleNamespace(returncode=22, stderr="404"))
    with pytest.raises(OSError):
        direct_fetch.curl_to_file("https://x.org/a", tmp_path / "a")


def test_the_body_comes_from_curl(asked, monkeypatch):
    def fake(command, **kwargs):
        with open(command[command.index("--output") + 1], "wb") as stream:
            stream.write(b"SIMPLE")
        return SimpleNamespace(returncode=0, stderr="")

    monkeypatch.setattr(direct_fetch.subprocess, "run", fake)
    with direct_fetch.open_url("https://x.org/a", 5) as response:
        assert response.read() == b"SIMPLE"
        assert response.headers == {}


def test_a_failed_route_falls_back_to_the_normal_request(asked, monkeypatch):
    class Normal:
        headers = {"Content-Length": "2"}

        def __enter__(self):
            return self

        def __exit__(self, *args):
            return False

        def read(self):
            return b"ok"

    monkeypatch.setattr(direct_fetch.subprocess, "run", lambda *a, **k: SimpleNamespace(returncode=7, stderr="no"))
    monkeypatch.setattr(direct_fetch, "urlopen", lambda url, timeout: Normal())
    with direct_fetch.open_url("https://x.org/a", 5) as response:
        assert response.read() == b"ok"


def test_jsoc_goes_direct_only_with_its_own_switch_and_through_the_guard(monkeypatch, tmp_path):
    monkeypatch.setattr(direct_fetch.shutil, "which", lambda name: "curl")
    url = "https://jsoc1.stanford.edu/SUM95/D1/S00000/magnetogram.fits"
    monkeypatch.delenv(direct_fetch.JSOC_SWITCH, raising=False)
    monkeypatch.setenv(direct_fetch.SWITCH, "1")
    assert not direct_fetch.is_direct_jsoc(url) and not direct_fetch.is_direct(url)
    monkeypatch.setenv(direct_fetch.JSOC_SWITCH, "1")
    assert direct_fetch.is_direct_jsoc(url) and not direct_fetch.is_direct_jsoc("https://gong.nso.edu/a.fits")
    admitted, asked = [], []
    from heliodata import request_guard
    monkeypatch.setattr(request_guard, "admit", lambda u, now=None, same_url=True: admitted.append((u, same_url)))
    monkeypatch.setattr(direct_fetch, "curl_to_file", lambda u, p, redirects=None: (asked.append((u, redirects)), p.write_bytes(b"x")))
    direct_fetch.curl_jsoc_to_file("http://jsoc.stanford.edu/SUM89/D1/S00003/magnetogram.fits", tmp_path / "f")
    final = "https://jsoc1.stanford.edu/SUM89/D1/S00003/magnetogram.fits"
    assert admitted == [(final, True)] and asked == [(final, 0)] and (tmp_path / "f").read_bytes() == b"x"
    assert direct_fetch.sums_url("https://gong.nso.edu/SUM1/a") == "https://gong.nso.edu/SUM1/a"


def test_a_failed_direct_jsoc_transfer_falls_back_to_the_vpn(monkeypatch, tmp_path):
    from heliodata import jsoc

    url = "https://jsoc1.stanford.edu/SUM95/D1/S00000/magnetogram.fits"
    monkeypatch.setenv(direct_fetch.JSOC_SWITCH, "1")
    monkeypatch.setattr(direct_fetch.shutil, "which", lambda name: "curl")

    def broken(u, p):
        p.write_bytes(b"partial")
        raise OSError("curl exit 28")

    monkeypatch.setattr(direct_fetch, "curl_jsoc_to_file", broken)
    raw = tmp_path / "raw.part"
    assert jsoc._fetched_direct(url, raw) is False and not raw.exists()
    monkeypatch.setattr(direct_fetch, "curl_jsoc_to_file", lambda u, p: p.write_bytes(b"ok"))
    assert jsoc._fetched_direct(url, raw) is True and raw.read_bytes() == b"ok"
