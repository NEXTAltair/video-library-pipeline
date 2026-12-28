from video_pipeline.domain.path_placement_rules import DriveRoute, DriveRoutes


def test_genre_override_beats_metadata_and_epg():
    routes = DriveRoutes('B:\\Video', 'flat', [
        DriveRoute({'genre': 'news', 'dest_root': 'B:\\News'}),
        DriveRoute({'genre': 'documentary', 'dest_root': 'B:\\Docs'}),
    ], genre_overrides=[{'program_title': '番組', 'pattern': 'スペシャル', 'genre': 'documentary'}])
    special = {'program_title': '番組', 'filename': '番組スペシャル.ts', 'genre': 'ニュース・報道'}
    assert routes.resolve(special)[0].genre == 'documentary'
    assert routes.resolve({**special, 'filename': '番組通常.ts'})[0].genre == 'news'


def test_override_is_excluded_from_program_consensus_and_edits():
    from video_pipeline.domain.program_genre_policy import validate_program_genre_consistency
    from video_pipeline.application.reviewed_metadata import expand_program_genres
    routes = DriveRoutes('B:\\Video', 'flat', [
        DriveRoute({'genre': 'news', 'dest_root': 'B:\\News'}),
        DriveRoute({'genre': 'documentary', 'dest_root': 'B:\\Docs'}),
    ], genre_overrides=[{'program_title': '番組', 'pattern': 'スペシャル', 'genre': 'documentary'}])
    rows = [dict(path_id='1', program_title='番組', path='B:\\番組通常.ts', genre='ニュース・報道'),
            dict(path_id='2', program_title='番組', path='B:\\番組スペシャル.ts', genre='ドキュメンタリー・情報')]
    validate_program_genre_consistency(rows, routes)
    edits = expand_program_genres(rows, {'番組': {'genre': 'news', 'review_note': 'reviewed'}}, routes)
    assert set(edits) == {'1'}


def test_consensus_excludes_special():
    from video_pipeline.domain.program_genre_policy import prepare_program_genre_review
    routes = DriveRoutes('B:\\Video', 'flat', [
        DriveRoute({'genre': 'news', 'dest_root': 'B:\\News'}),
        DriveRoute({'genre': 'documentary', 'dest_root': 'B:\\Docs'}),
    ], genre_overrides=[{'program_title': '番組', 'pattern': 'スペシャル', 'genre': 'documentary'}])
    rows = [{'path_id': str(i), 'program_title': '番組', 'filename': '通常.ts', 'genre': 'news', 'source_genre': 'news'} for i in range(3)]
    rows.append({'path_id': 'special', 'program_title': '番組', 'filename': 'スペシャル.ts', 'genre': 'documentary', 'source_genre': 'documentary'})
    report = prepare_program_genre_review(rows, routes=routes)
    assert report['programs'][0]['votes'] == {'news': 3}
    assert 'special' not in report['row_overrides']
