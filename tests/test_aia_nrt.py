from datetime import datetime, timezone
import io


from heliodata import aia_nrt


def test_only_requested_linked_aia_channels_are_discovered(monkeypatch):
    hour = datetime(2026,10,1,tzinfo=timezone.utc)
    text = '<html>'+''.join(f'<a href="AIA20261001_003000_{wave:04d}.fits">x</a>'
                           for wave in [94,171,193,304,211])+'</html>'
    monkeypatch.setattr(aia_nrt, 'urlopen', lambda *a, **k: io.BytesIO(text.encode()))
    records = aia_nrt.discover_hour(hour)
    assert {row['channel'] for row in records} == {'171','193','304'}
    assert all(row['url'].startswith(aia_nrt.hour_url(hour)) for row in records)




