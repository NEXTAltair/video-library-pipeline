from video_pipeline.domain.path_placement_rules import DriveRoute, DriveRoutes, build_routed_dest_path


def test_override_uses_actual_source_filename_not_stale_metadata_path():
    routes = DriveRoutes('B:\\Video', 'flat', [
        DriveRoute({'genre': 'news', 'dest_root': 'B:\\News', 'layout': 'flat'}),
        DriveRoute({'genre': 'documentary', 'dest_root': 'B:\\Docs', 'layout': 'flat'}),
    ], genre_overrides=[{'program_title': '番組', 'pattern': 'スペシャル', 'genre': 'documentary'}])
    md = {'program_title': '番組', 'path': 'B:\\番組通常.ts', 'genre': 'news'}
    # resolve receives the actual source filename from the placement entry point.
    assert routes.resolve({**md, 'filename': '番組スペシャル.ts'})[0].genre == 'documentary'


def test_placement_uses_source_filename_for_new_and_relocated_recordings():
    routes = DriveRoutes('B:\\Video', 'flat', [
        DriveRoute({'genre': 'news', 'dest_root': 'B:\\News', 'layout': 'flat'}),
        DriveRoute({'genre': 'documentary', 'dest_root': 'B:\\Docs', 'layout': 'flat'}),
    ], genre_overrides=[{'program_title': '番組', 'pattern': 'スペシャル', 'genre': 'documentary'}])
    md = {'program_title': '番組', 'air_date': '2026-01-01', 'needs_review': False,
          'genre': 'news', 'epg_genres': [{'category': 'ニュース/報道', 'subcategory': 'その他'}]}
    for root in ('B:\\Incoming', 'B:\\News'):
        assert build_routed_dest_path(routes, root + '\\番組スペシャル.ts', md) == ('B:\\Docs\\番組スペシャル.ts', 'documentary', None)
        assert build_routed_dest_path(routes, root + '\\番組通常.ts', md) == ('B:\\News\\番組通常.ts', 'news', None)


def test_genre_override_takes_precedence_over_work_route():
    routes = DriveRoutes('B:\\Video', 'flat', [
        DriveRoute({'genre': 'news', 'dest_root': 'B:\\News', 'layout': 'flat'}),
        DriveRoute({'genre': 'documentary', 'dest_root': 'B:\\Docs', 'layout': 'flat'}),
    ], work_routes=[{'works': ['番組'], 'dest_root': 'B:\\Series', 'layout': 'by_title'}],
        genre_overrides=[{'program_title': '番組', 'pattern': 'スペシャル', 'genre': 'documentary'}])
    md = {'program_title': '番組', 'air_date': '2026-01-01', 'needs_review': False, 'genre': 'ニュース・報道'}
    dst, genre, error = build_routed_dest_path(routes, 'B:\\Series\\番組\\スペシャル.ts', md)
    assert error is None and genre == 'documentary' and dst.startswith('B:\\Docs\\')
