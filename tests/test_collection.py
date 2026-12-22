import os
import sqlite3
import subprocess
import sys
import tempfile
import unittest
from contextlib import closing
from datetime import date
from pathlib import Path
from threading import Event
from unittest.mock import Mock, patch

import duckdb

from news_pipeline.collection import storage
from news_pipeline.collection.tasks import archive, diffbot, ingest
from news_pipeline.collection.utils.http import ProviderError, fetch
from news_pipeline.collection.utils.url import google_dedup_key

STAMP = '2026-12-20T12:00:00+09:00'
URL = 'https://publisher.example/story'
ROOT = Path(__file__).resolve().parents[1]


def response(url=URL, **extra):
    item = dict(text='Article body', title='AI Story', siteName='Publisher', resolvedPageUrl=url)
    item.update(extra)
    return Mock(status_code=200, json=Mock(return_value={'objects': [item]}))


class CollectionTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.data = Path(self.temp.name)

    def tearDown(self):
        self.temp.cleanup()

    def add(self, scope, link, title='AI Story - Publisher', publisher='Publisher', stamp=STAMP, source='google'):
        with storage.connect(self.data) as db:
            storage.save_discoveries(db, source, scope, [ingest.Discovery(link, title, publisher, stamp)])

    def run_worker(self, reply=None, limit=20):
        with patch.object(diffbot.requests, 'Session') as factory:
            session = factory.return_value.__enter__.return_value
            session.get.return_value = reply or response(URL + '?utm_source=rss#fragment')
            failures = diffbot.process_bodies(self.data, 'test-token', Event(), limit=limit)
            return failures, session.get.call_args_list

    def test_overlapping_scopes_canonical_merge_and_archive(self):
        self.add('en', URL + '?gclid=tracking', source='newsapi')
        for scope in ('KR', 'US', 'HK', 'TW'):
            self.add(scope, 'https://news.google.com/rss/articles/' + scope,
                     title='  AI  STORY - publisher ', publisher='PUBLISHER')
        failures, calls = self.run_worker(limit=1)
        self.assertEqual(failures, 0)
        self.assertEqual(len(calls), 1)
        self.assertTrue(calls[0].kwargs['params']['url'].startswith('https://news.google.com/'))
        self.add('KR', 'https://news.google.com/rss/articles/later')
        self.assertEqual(len(self.run_worker()[1]), 0)
        with storage.connect(self.data) as db:
            self.assertEqual(db.execute('SELECT count(*) FROM articles').fetchone()[0], 1)
            self.assertEqual(db.execute('SELECT in_newsapi, in_google_news FROM articles').fetchone()[:], (1, 1))
            self.assertEqual(db.execute('SELECT count(*) FROM discoveries WHERE article_url = ?', (URL,)).fetchone()[0], 6)
        archive.archive_articles(self.data, today=date(2026, 12, 22))
        archive.archive_articles(self.data, today=date(2026, 12, 22))
        with duckdb.connect() as con:
            self.assertEqual(con.execute('SELECT count(*), count(DISTINCT url), bool_and(in_newsapi AND in_google_news) FROM read_parquet(?)',
                [str(archive.article_file(self.data, '2026-12-20'))]).fetchone(), (1, 1, True))

    def test_missing_metadata_uses_exact_link(self):
        for field in ('title', 'publisher', 'stamp'):
            with self.subTest(field=field):
                self.add(field + 'a', 'https://news.google.com/' + field + 'a', **{field: None})
                self.add(field + 'b', 'https://news.google.com/' + field + 'b', **{field: None})
                self.add(field + 'c', 'https://news.google.com/' + field + 'a', **{field: None})
        self.assertEqual(len(self.run_worker()[1]), 6)

    def test_key_normalization_and_distinct_metadata(self):
        key = google_dedup_key(STAMP, 'Publisher', 'AI Story - Publisher', 'a')
        self.assertEqual(key, google_dedup_key(STAMP, 'PUBLISHER', '  ＡＩ  Story! - publisher ', 'b'))
        self.assertNotEqual(key, google_dedup_key(STAMP, 'Other', 'AI Story', 'a'))
        self.assertNotEqual(key, google_dedup_key('2026-12-20T13:00:00+09:00', 'Publisher', 'AI Story', 'a'))
        self.assertNotEqual(google_dedup_key(STAMP, '', 'Story', 'a'), google_dedup_key(STAMP, '', 'Story', 'b'))

    def test_google_guard_and_shared_retry(self):
        for canonical in ('https://news.google.com/rss/articles/unresolved', '', 'not a URL', 'https://bad host/article'):
            with self.subTest(canonical=canonical):
                with self.assertRaises(ProviderError):
                    diffbot.diffbot_article(Mock(get=Mock(return_value=response(canonical))), 'google', 'token')
        self.add('KR', 'https://news.google.com/a')
        self.add('US', 'https://news.google.com/b')
        failures, calls = self.run_worker(response('https://news.google.com/wrapper'))
        self.assertEqual((failures, len(calls)), (1, 1))
        self.add('HK', 'https://news.google.com/c')
        self.assertEqual(len(self.run_worker()[1]), 0)
        with storage.connect(self.data) as db:
            self.assertEqual(db.execute('SELECT count(*) FROM articles').fetchone()[0], 0)
            self.assertIsNone(storage.next_google_discovery(db))

    def test_page_url_fallback(self):
        result = diffbot.diffbot_article(Mock(get=Mock(return_value=response(None, pageUrl=URL))), 'google', 'token')
        self.assertEqual(result['url'], URL)

    def test_exact_link_reuse_with_metadata_enrichment(self):
        self.add('KR', 'https://news.google.com/same', title=None)
        self.run_worker()
        self.add('US', 'https://news.google.com/same')
        self.assertEqual(len(self.run_worker()[1]), 0)
        self.add('KR', 'https://news.google.com/same')
        with storage.connect(self.data) as db:
            row = db.execute("SELECT * FROM discoveries WHERE scope = 'KR'").fetchone()
            self.assertEqual(row['dedup_key'], google_dedup_key(STAMP, 'Publisher', 'AI Story - Publisher', row['link']))

    def test_closed_archive_merge_even_with_missing_or_different_date(self):
        archive.write_day(archive.article_file(self.data, '2026-12-01'), [
            (URL, 'Old title', 'Publisher', '2026-12-01T12:00:00+09:00', 'Original body', '[]', '[]', True, False)])
        self.add('KR', 'https://news.google.com/archived')
        self.assertEqual(len(self.run_worker()[1]), 1)
        archive.archive_articles(self.data, today=date(2026, 12, 22))
        with duckdb.connect() as con:
            self.assertEqual(con.execute('SELECT count(*), count(DISTINCT url), bool_and(in_google_news AND in_newsapi), min(body) FROM read_parquet(?, hive_partitioning=false)',
                [str(self.data / 'date=*' / 'articles.parquet')]).fetchone(), (1, 1, True, 'Original body'))

    def test_newsapi_redirect_merges_into_existing_article(self):
        self.add('KR', 'https://news.google.com/a')
        self.run_worker()
        self.add('en', 'https://publisher.example/old', source='newsapi')
        self.assertEqual(len(self.run_worker()[1]), 1)
        with storage.connect(self.data) as db:
            self.assertEqual(db.execute('SELECT url, in_google_news, in_newsapi FROM articles').fetchall()[0][:], (URL, 1, 1))
            self.assertEqual(db.execute('SELECT count(*) FROM articles').fetchone()[0], 1)

    def test_legacy_schema_migrates_and_backfills(self):
        with closing(sqlite3.connect(self.data / 'collection.sqlite3')) as db, db:
            db.executescript(storage.SCHEMA.replace('    resolved_url TEXT,\n', ''))
            db.execute('INSERT INTO discoveries(source, scope, link, title, publisher, published_at_kst) VALUES (?, ?, ?, ?, ?, ?)',
                ('google', 'KR', 'https://news.google.com/a', 'AI Story', 'Publisher', STAMP))
        with storage.connect(self.data) as db:
            row = db.execute('SELECT * FROM discoveries').fetchone()
            self.assertTrue(row['dedup_key'])
            self.assertIsNone(row['resolved_url'])
        with storage.connect(self.data):
            pass

    def test_http_error_detail(self):
        session = Mock(get=Mock(return_value=Mock(status_code=429, json=Mock(return_value={'error': {'message': 'Rate limit exceeded'}}))))
        with self.assertRaisesRegex(ProviderError, 'HTTP 429: Rate limit exceeded') as caught:
            fetch(session, 'API', 'https://example.com', params={})
        self.assertTrue(caught.exception.stop)

    def test_newsapi_page_delay(self):
        session = Mock()
        session.get.side_effect = [Mock(status_code=200, json=Mock(return_value={'status': 'ok', 'totalResults': 2,
            'articles': [{'url': URL, 'publishedAt': STAMP}]})) for _ in range(2)]
        with patch.object(ingest, 'sleep') as sleep:
            self.assertEqual(len(list(ingest.newsapi_pages(session, date(2026, 12, 20), 'en', 'key'))), 2)
            sleep.assert_called_once_with(1.0)

    def test_cli_commands(self):
        for args in (['news_pipeline.collection', '--help'], ['news_pipeline.collection', 'schedule', '--show'],
                     ['news_pipeline.filtering', 'info']):
            result = subprocess.run([sys.executable, '-m', *args], cwd=ROOT,
                env=dict(os.environ, PYTHONUTF8='1'), capture_output=True, text=True, encoding='utf-8')
            self.assertEqual(result.returncode, 0, result.stderr)
            self.assertTrue(result.stdout)
            if args[-1] == '--help':
                self.assertNotIn('decode', result.stdout)


if __name__ == '__main__':
    unittest.main()
