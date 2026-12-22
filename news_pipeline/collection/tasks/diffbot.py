"""원문 URL을 기사에 연결하고 Diffbot 본문을 확보합니다."""

import logging
from urllib.parse import urlsplit

import duckdb
import requests

from . import archive
from ..utils.url import normalize_url
from .. import storage
from ..utils.http import ProviderError, fetch, response_json
from ..utils.timestamps import publication_timestamp

LOG = logging.getLogger(__name__)


def diffbot_article(session, url, token):
    """기사 링크에서 원문 URL과 본문, 분류 정보를 가져옵니다."""
    result = response_json(fetch(
        session, 'Diffbot', 'https://api.diffbot.com/v3/article', params={'url': url, 'token': token},
    ), 'Diffbot')
    objects = result.get('objects')
    if not isinstance(objects, list):
        raise ProviderError('Diffbot 응답에 기사 목록이 없습니다.')
    for item in objects:
        if not isinstance(item, dict):
            continue
        body = item.get('text')
        if isinstance(body, str) and body.strip():
            canonical = normalize_url(item.get('resolvedPageUrl') or item.get('pageUrl'))
            if not canonical or urlsplit(canonical).hostname == 'news.google.com':
                raise ProviderError('Diffbot did not return a valid publisher URL (resolvedPageUrl/pageUrl).')
            return {
                'url': canonical,
                'title': item.get('title'),
                'publisher': item.get('siteName'),
                'published_at': publication_timestamp(item.get('date')) or publication_timestamp(item.get('estimatedDate')),
                'body': body.strip(),
                'categories': item.get('categories') or [],
                'tags': item.get('tags') or [],
            }
    raise ProviderError('Diffbot 응답에 기사 본문이 없습니다.')


def attach_newsapi_articles(db, data, stop, limit):
    pending = storage.pending_article_links(db, limit)
    if not pending:
        return
    with duckdb.connect() as con:
        for item in pending:
            if stop.is_set():
                break
            url = normalize_url(item['link'])
            if not url:
                continue
            known = db.execute('SELECT body IS NOT NULL OR exported_at IS NOT NULL FROM articles WHERE url = ?', (url,)).fetchone()
            archived = None if known and known[0] else archive.find_article(con, data, item['published_at_kst'], url)
            storage.attach_article(db, item, url, archived)


def store_extraction(db, data, item, result, *, previous_url=None):
    """Attach to the canonical article, preserving flags and any archived body."""
    url = result['url']
    with duckdb.connect() as con:
        archived = archive.find_article(con, data, item['published_at_kst'] or result['published_at'], url)
    storage.attach_article(db, item, url, archived)
    if previous_url and previous_url != url:
        with db:
            db.execute("""UPDATE articles SET
                in_newsapi = MAX(in_newsapi, (SELECT in_newsapi FROM articles WHERE url = ?)),
                in_google_news = MAX(in_google_news, (SELECT in_google_news FROM articles WHERE url = ?)),
                needs_export = 1 WHERE url = ?""", (previous_url, previous_url, url))
            db.execute('UPDATE discoveries SET article_url = ? WHERE article_url = ?', (url, previous_url))
            db.execute('DELETE FROM articles WHERE url = ?', (previous_url,))
    known = db.execute('SELECT body IS NOT NULL OR exported_at IS NOT NULL FROM articles WHERE url = ?', (url,)).fetchone()
    if not known[0]:
        storage.save_body(db, url, result)


def process_bodies(data, token, stop, *, limit=None):
    failures = successes = 0
    with storage.worker_lock(data) as acquired:
        if not acquired:
            LOG.debug('다른 워커가 본문 또는 보관을 처리 중입니다.')
            return None
        with storage.connect(data) as db, requests.Session() as session:
            attach_newsapi_articles(db, data, stop, None)
            while not stop.is_set():
                google = storage.next_google_discovery(db)
                if google:
                    known = storage.known_google_article(db, google)
                    if known:
                        storage.attach_article(db, google, known)
                        continue
                if (limit is not None and successes + failures >= limit) or storage.cooldown_until(db, 'diffbot'):
                    break
                article = None if google else storage.next_body_article(db)
                if not google and article is None:
                    break
                url = google['link'] if google else article['url']
                item = google or db.execute('SELECT * FROM discoveries WHERE article_url = ? LIMIT 1', (url,)).fetchone()
                if item is None:
                    # Legacy articles can exist without an attached discovery.
                    row = db.execute('SELECT * FROM articles WHERE url = ?', (url,)).fetchone()
                    item = dict(row, source='newsapi', scope='', link=url)
                try:
                    result = diffbot_article(session, url, token)
                except ProviderError as exc:
                    failures += 1
                    if google:
                        storage.retry_google_later(db, google, str(exc), stop=exc.stop)
                    else:
                        storage.retry_body_later(db, url, str(exc), stop=exc.stop)
                    LOG.warning('Diffbot 본문 수집 실패. %s', exc)
                    if exc.stop:
                        break
                else:
                    store_extraction(db, data, item, result, previous_url=None if google else url)
                    successes += 1
    if successes or failures:
        LOG.info('Diffbot 본문 수집 결과 성공 %d건, 오류 %d건', successes, failures)
    return failures
