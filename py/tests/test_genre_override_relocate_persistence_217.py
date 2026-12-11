import json
from contextlib import closing

from mediaops_schema import connect_db, create_schema_if_needed
from upsert_path_metadata_jsonl import upsert_records
from db_helpers import latest_path_metadata


def test_genre_only_override_keeps_relocated_human_metadata(tmp_path):
    db = tmp_path / 'test.sqlite'
    with closing(connect_db(str(db))) as con:
        create_schema_if_needed(con)
        path = r'B:\Video\番組スペシャル.ts'
        con.execute('INSERT INTO paths(path_id,path,created_at,updated_at) VALUES (?,?,?,?)',
                    ('special', path, 'old', 'old'))
        con.execute('INSERT INTO path_metadata(path_id,source,data_json,updated_at,program_title,air_date,human_reviewed) VALUES (?,?,?,?,?,?,?)',
                    ('special', 'human_reviewed', json.dumps({'genre': 'ニュース・報道', 'review_note': 'original', 'human_reviewed_at': 'old'}), 'old', '番組', '2026-01-01', 1))
        con.commit()
        con.execute('BEGIN IMMEDIATE')
        upsert_records(con, [{'path_id': 'special', 'path': path, 'program_title': '番組',
                              'air_date': '2026-01-01', 'needs_review': False, 'genre': 'ドキュメンタリー・情報'}],
                       source='agent_accepted', strict=True,
                       reviewed_fields={'special': ['genre']},
                       accepted_review_context={'genre_only': True})
        con.commit()
        md, source = latest_path_metadata(con, 'special')
        assert md['genre'] == 'ドキュメンタリー・情報'
        assert md['review_note'] == 'original'
        assert md['human_reviewed_at'] == 'old'
        assert source == 'human_reviewed'
