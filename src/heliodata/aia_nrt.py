"""Incremental acquisition of linked JSOC AIA synoptic NRT originals."""
from datetime import datetime, timezone
from html.parser import HTMLParser
import re
from urllib.parse import urljoin
from urllib.request import urlopen

BASE = 'https://jsoc1.stanford.edu/data/aia/synoptic/nrt/'
NAME = re.compile(r'AIA(\d{8})_(\d{6})_0(171|193|304)\.fits')


class Links(HTMLParser):
    def __init__(self):
        super().__init__(); self.names = set()

    def handle_starttag(self, tag, attrs):
        name = dict(attrs).get('href', '')
        if tag == 'a' and NAME.fullmatch(name):
            self.names.add(name)


def hour_url(hour):
    return BASE+hour.strftime('%Y/%m/%d/H%H00/')


def discover_hour(hour):
    url = hour_url(hour)
    with urlopen(url, timeout=30) as response:
        if hasattr(response, 'geturl') and response.geturl() != url:
            raise ValueError('AIA listing redirected away from its official hour')
        parser = Links(); parser.feed(response.read().decode('utf-8'))
    records = []
    for name in sorted(parser.names, reverse=True):
        match = NAME.fullmatch(name)
        nominal = datetime.strptime(match[1]+match[2], '%Y%m%d%H%M%S').replace(tzinfo=timezone.utc)
        if nominal.replace(minute=0, second=0) != hour:
            raise ValueError('AIA href does not belong to its listed hour')
        records.append({'filename': name, 'channel': match[3], 'nominal': nominal, 'url': urljoin(url, name)})
    return records


