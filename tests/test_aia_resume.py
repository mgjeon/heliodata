import hashlib
import json
from datetime import datetime,timezone
import pytest
import requests
from heliodata import aia_hmi_retention as policy
from heliodata.aia_nrt import BASE
from heliodata.network_retry import retry_network


class Response:
    def __init__(self,status,headers,chunks):self.status_code=status;self.headers=headers;self.chunks=chunks
    def __enter__(self):return self
    def __exit__(self,*args):pass
    def raise_for_status(self):pass
    def iter_content(self,size):
        for chunk in self.chunks:
            if isinstance(chunk,Exception):raise chunk
            yield chunk


def fixture(monkeypatch):
    monkeypatch.setattr(policy,'retry_network',lambda f:retry_network(f,delay=0))
    def validate(p,ch):
        return dict(sha256=hashlib.sha256(p.read_bytes()).hexdigest(),bytes=p.stat().st_size,
                    observed_utc='2026-10-01T00:00:05+00:00',quality='0',shapes=[[1,1]])
    monkeypatch.setattr(policy,'validate',validate)
    return dict(filename='AIA20261001_000000_0171.fits',channel='171',nominal=datetime(2026,10,1,tzinfo=timezone.utc),url=BASE+'original.fits')


def test_connection_reset_resumes_exact_validated_offset(tmp_path,monkeypatch):
    row=fixture(monkeypatch);calls=[]
    responses=iter([Response(200,{'Content-Length':'10','ETag':'"v1"'},[b'0123',requests.exceptions.ChunkedEncodingError('reset')]),
                    Response(206,{'Content-Range':'bytes 4-9/10','ETag':'"v1"'},[b'456789'])])
    def get(url,**kwargs):calls.append(kwargs['headers']);return next(responses)
    monkeypatch.setattr(policy.requests,'get',get)
    receipt,new=policy.fetch(row,tmp_path)
    assert (tmp_path/row['filename']).read_bytes()==b'0123456789'
    assert calls[0]=={} and calls[1]=={'Range':'bytes=4-','If-Range':'"v1"'} and new


def test_changed_source_never_appends_to_previous_bytes(tmp_path,monkeypatch):
    row=fixture(monkeypatch);part=tmp_path/row['filename'].replace('.fits','.fits.part');part.write_bytes(b'old')
    part.with_name(row['filename'].replace('.fits','.resume.json')).write_text(json.dumps(dict(url=row['url'],validator='"v1"',total=10)))
    monkeypatch.setattr(policy.requests,'get',lambda *a,**k:Response(200,{'Content-Length':'3','ETag':'"v2"'},[b'new']))
    policy.fetch(row,tmp_path)
    assert (tmp_path/row['filename']).read_bytes()==b'new'
    assert next(tmp_path.glob('*.interrupted-*')).read_bytes()==b'old'


def test_wrong_resumed_range_is_preserved_and_rejected(tmp_path,monkeypatch):
    row=fixture(monkeypatch);part=tmp_path/row['filename'].replace('.fits','.fits.part');part.write_bytes(b'0123')
    (tmp_path/row['filename'].replace('.fits','.resume.json')).write_text(json.dumps(dict(url=row['url'],validator='"v1"',total=10)))
    monkeypatch.setattr(policy.requests,'get',lambda *a,**k:Response(206,{'Content-Range':'bytes 3-9/10'},[b'bad']))
    with pytest.raises(ValueError,match='Content-Range'):policy.fetch(row,tmp_path)
    assert part.read_bytes()==b'0123' and not (tmp_path/row['filename']).exists()


def test_a_file_is_one_request_when_nothing_breaks(tmp_path,monkeypatch):
    row=fixture(monkeypatch);calls=[]
    def get(url,**kwargs):calls.append(kwargs['headers']);return Response(200,{'Content-Length':'10','ETag':'"v1"'},[b'0123456789'])
    monkeypatch.setattr(policy.requests,'get',get)
    policy.fetch(row,tmp_path)
    assert calls==[{}]


def test_no_validator_cannot_loop_on_the_same_file(tmp_path,monkeypatch):
    row=fixture(monkeypatch);calls=[]
    def get(url,**kwargs):calls.append(kwargs['headers']);return Response(200,{'Content-Length':'10'},[b'0123'])
    monkeypatch.setattr(policy.requests,'get',get)
    with pytest.raises(OSError,match='Incomplete'):policy.fetch(row,tmp_path)
    assert len(calls)==4 and all(call=={} for call in calls)


def test_missing_file_is_asked_for_once(tmp_path,monkeypatch):
    row=fixture(monkeypatch);calls=[]
    class Missing(Response):
        def raise_for_status(self):
            response=requests.Response();response.status_code=404
            raise requests.HTTPError('404',response=response)
    def get(url,**kwargs):calls.append(url);return Missing(404,{},[])
    monkeypatch.setattr(policy.requests,'get',get)
    with pytest.raises(requests.HTTPError):policy.fetch(row,tmp_path)
    assert len(calls)==1


def test_older_hour_listings_are_asked_for_hourly():
    from heliodata.nrt_products import listing_ttl
    assert listing_ttl(3600)==600 and listing_ttl(4*3600)==3600
