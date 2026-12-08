from heliodata.nrt_delay_stats import grouped, markdown, status_table, summarize


def row(**values):
    return {'id': 'aia171', 'label': 'SDO · AIA 171', **values}


def test_each_delay_counts_only_snapshots_that_carry_it():
    snaps = [
        {'utc': '2026-11-13T01:00:00+00:00', 'rows': [row(newest_observed=1794531600 - 1200, recent_downloads=5,
                                                          recent_delay_median=1200, source_newest=1794531600 - 600)]},
        {'utc': '2026-11-13T02:00:00+00:00', 'rows': [row(newest_observed=1794531600 - 1200, recent_downloads=0,
                                                          recent_delay_median=None, source_newest=None)]},
        {'utc': '2026-11-13T03:00:00+00:00', 'rows': [row(newest_observed=None, recent_downloads=2,
                                                          recent_delay_median=3000, source_newest=1794538800 - 1800)]},
    ]
    out = summarize(snaps)['aia171']
    assert out['snapshots'] == 3
    assert out['download'] == {'n': 2, 'mean': 2100.0, 'median': 2100.0}
    # 01:00 is 1794531600: ages 1200 s then 4800 s; the third snapshot holds nothing yet.
    assert out['freshness'] == {'n': 2, 'mean': 3000.0, 'median': 3000.0}
    assert out['source']['n'] == 2 and out['source']['median'] == 1200.0
    assert '| SDO · AIA 171 | 3 (수집 2) | 35분 | 35분 | 50분 |' in markdown(summarize(snaps))


def test_the_grouped_source_delay_keeps_the_group_order_and_renames_the_hmi_magnetogram():
    snaps = [{'utc': '2026-11-13T01:00:00+00:00', 'rows': [
        {'id': 'gong-zqs', 'label': 'GONG hourly', 'source_newest': 1794531600 - 2700},
        {'id': 'hmi', 'label': 'SDO · HMI magnetogram', 'source_newest': 1794531600 - 3600},
        {'id': 'aia171', 'label': 'SDO · AIA 171', 'source_newest': 1794531600 - 1380}]}]
    lines = grouped(summarize(snaps), groups={'Full disk': ('hmi', 'aia171', 'missing'), 'Synoptic': ('gong-zqs',)}).splitlines()
    assert lines[0] == '| 묶음 | 자료 | 평균 | 중앙값 |'
    assert lines[2:] == ['| Full disk | SDO · HMI LOS | 1.0시간 | 1.0시간 |', '|  | SDO · AIA 171 | 23분 | 23분 |',
                         '| Synoptic | GONG hourly | 45분 | 45분 |']


def test_the_status_table_follows_the_groups():
    snap = {'utc': '2026-11-13T01:00:00+00:00', 'rows': [
        {'id': 'gong-nqs', 'label': 'GONG synoptic map (mrnqs, zero-point)', 'done': 7, 'listed': 7, 'pending': 0,
         'failed': 0, 'state': '수집 중', 'newest_observed': 1794531600 - 3*86400},
        {'id': 'hmi', 'label': 'SDO · HMI LOS', 'done': 5102, 'listed': 5103, 'pending': 1, 'failed': 0,
         'state': '수집 중', 'newest_observed': 1794531600 - 3600}]}
    lines = status_table(snap, groups={'Full disk': ('hmi',), 'Synoptic': ('gong-nqs',)}).splitlines()
    assert lines[2:] == ['| Full disk | SDO · HMI LOS | 5,102 / 5,103 | 1.0시간 전 | - | - | 1·0·0 | 수집 중 |',
                         '| Synoptic | GONG synoptic map (mrnqs, zero-point) | 7 / 7 | 3.0일 전 | - | - | 0·0·0 | 수집 중 |']


def test_the_report_puts_the_source_delay_beside_the_newest_observation():
    snap = {'utc': '2026-11-13T01:00:00+00:00', 'rows': [
        {'id': 'aia171', 'label': 'SDO · AIA 171', 'done': 9, 'listed': 9, 'pending': 0, 'failed': 0,
         'state': '수집 중', 'newest_observed': 1794531600 - 2880, 'source_newest': 1794531600 - 1380,
         'source_checked': 1794531600 - 2*3600}]}
    lines = status_table(snap, groups={'Full disk': ('aia171',)}, summary=summarize([snap])).splitlines()
    assert lines[0] == ('| 묶음 | 자료 | 받음 / 목록 | 받은 최신 관측 | 출처 지연 | 수집 지연 | 출처 지연 평균 (7일) '
                        '| 출처 지연 중앙값 (7일) | 대기·실패·내려감 | 상태 |')
    assert lines[1].count('---') == 10
    # 48 min held = 23 min at the source + 25 min not yet received; the listing is 2 h old, so it is shown.
    assert lines[2] == ('| Full disk | SDO · AIA 171 | 9 / 9 | 48분 전 | 23분 (확인 2.0시간 전) | 25분 | 23분 | 23분 '
                        '| 0·0·0 | 수집 중 |')
