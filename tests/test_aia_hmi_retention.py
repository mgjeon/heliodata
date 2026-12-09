from datetime import datetime, timezone, timedelta
from heliodata import aia_hmi_retention as policy


def test_nearest_is_per_channel_bounded_and_prefers_earlier_tie():
    t=datetime(2026,10,1,tzinfo=timezone.utc)
    rows=[dict(channel='171',nominal=t+timedelta(seconds=x)) for x in (-60,60,300)]
    assert policy.nearest(rows,t,'171',120)['nominal']==t-timedelta(seconds=60)
    assert policy.nearest(rows,t,'193',120) is None
    assert policy.nearest(rows,t,'171',0) is None


def test_matching_ignores_seconds_within_a_utc_minute():
    t=datetime(2026,10,1,tzinfo=timezone.utc)
    rows=[dict(channel='171',nominal=t+timedelta(minutes=x)) for x in (0,1)]
    assert policy.nearest(rows,t+timedelta(seconds=59),'171',120)['nominal']==t
    assert policy.minute_delta(t+timedelta(seconds=59),t)==0


def test_slots_follow_the_fixed_720_second_utc_grid():
    start=datetime(2026,10,1,0,5,tzinfo=timezone.utc)
    got=policy.slots(start,datetime(2026,10,1,0,40,tzinfo=timezone.utc))
    assert [t.strftime('%H:%M') for t in got]==['00:12','00:24','00:36']


def listing(hour):
    return [dict(channel=c,filename=f"AIA{(hour+timedelta(minutes=m)).strftime('%Y%m%d_%H%M%S')}_0{c}.fits",
                 nominal=hour+timedelta(minutes=m),url=f'u/{c}/{m}/{hour:%H}') for m in range(0,60,3) for c in policy.CHANNELS]






def test_retained_minutes_checks_a_held_receipt_once(tmp_path, monkeypatch):
    receipt = tmp_path / 'matched' / '171' / 'AIA20261209_101200_0171.fits.json'
    receipt.parent.mkdir(parents=True)
    receipt.write_text('{}')
    receipt.with_suffix('').write_bytes(b'x')
    assert policy.retained_minutes(tmp_path)['171']
    receipt.with_suffix('').unlink()
    monkeypatch.setattr('heliodata.nrt_cutover.held', lambda *a, **k: (_ for _ in ()).throw(AssertionError('checked again')))
    assert policy.retained_minutes(tmp_path)['171']
