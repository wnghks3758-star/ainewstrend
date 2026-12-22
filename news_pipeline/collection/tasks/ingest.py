"""RSS와 NewsAPI에서 기사 목록을 수집해 SQLite에 저장합니다."""

import logging
from time import sleep
from dataclasses import dataclass
from datetime import UTC, datetime, time, timedelta

import feedparser
import requests

from ..utils.url import normalize_url
from .. import storage
from ..utils.http import ProviderError, fetch, response_json
from ..utils.timestamps import publication_timestamp
from ...config import GOOGLE_EDITIONS, KST

LOG = logging.getLogger(__name__)


@dataclass(frozen=True)
class Discovery:
    url: str
    title: str | None
    publisher: str | None
    published_at: str | None


def discovery(url, title, publisher, published_at):
    if normalize_url(url):
        return Discovery(url.strip(), title, publisher, publication_timestamp(published_at))
    return None


def google_items(session, country):
    """최근 한 시간의 지역별 RSS 기사 목록을 읽습니다."""
    locale, edition, keyword = GOOGLE_EDITIONS[country]
    response = fetch(session, 'Google News', 'https://news.google.com/rss/search', params={
        'q': f'({keyword}) when:1h', 'hl': locale,
        'gl': country, 'ceid': f'{country}:{edition}',
    })
    feed = feedparser.parse(response.content)
    if feed.bozo or not feed.version:
        raise ProviderError('Google News RSS 응답을 읽을 수 없습니다.')
    rows = []
    for entry in feed.entries:
        item = discovery(entry.get('link'), entry.get('title'),
                         entry.get('source', {}).get('title'), entry.get('published'))
        if item:
            rows.append(item)
    return rows


def newsapi_pages(session, target_day, language, key):
    """NewsAPI에서 언어별 기사 목록을 페이지 단위로 읽습니다."""
    start = datetime.combine(target_day, time.min, tzinfo=KST).astimezone(UTC)
    end = start + timedelta(days=1, seconds=-1)
    seen = 0
    for page in range(1, 101):
        if page > 1:
            sleep(1.0)
        response = fetch(session, 'NewsAPI', 'https://newsapi.org/v2/everything', headers={'X-Api-Key': key}, params={
            'q': 'AI', 'language': language, 'sortBy': 'publishedAt', 'pageSize': 100, 'page': page,
            'from': start.isoformat(), 'to': end.isoformat(),
        })
        data = response_json(response, 'NewsAPI')
        articles = data.get('articles')
        total = data.get('totalResults')
        if data.get('status') != 'ok' or not isinstance(articles, list) or not isinstance(total, int):
            raise ProviderError('NewsAPI 기사 목록 또는 결과 건수를 확인할 수 없습니다.')
        rows = []
        for article in articles:
            if not isinstance(article, dict):
                raise ProviderError('NewsAPI 기사 레코드의 형식이 올바르지 않습니다.')
            item = discovery(article.get('url'), article.get('title'),
                             (article.get('source') or {}).get('name'), article.get('publishedAt'))
            if item and (item.published_at is None or item.published_at[:10] == target_day.isoformat()):
                rows.append(item)
        yield rows
        seen += len(articles)
        if seen >= total:
            return
        if not articles:
            break
    raise ProviderError('NewsAPI가 보고한 전체 결과를 받기 전에 페이지가 끝났습니다.')


def collect_lists(data, source, scopes, *, day=None, key=None):
    """목록을 페이지별로 저장해 뒤쪽 요청이 실패해도 앞쪽 목록을 보존합니다."""
    failures = 0
    stopped = False
    with storage.connect(data) as db, requests.Session() as session:
        for scope in scopes:
            error = None
            fetched = 0
            try:
                if stopped:
                    raise ProviderError('앞선 인증 또는 요청 한도 오류로 건너뜀')
                if source == 'google':
                    items = google_items(session, scope)
                    storage.save_discoveries(db, source, scope, items)
                    fetched = len(items)
                else:
                    for items in newsapi_pages(session, day, scope, key):
                        storage.save_discoveries(db, source, scope, items)
                        fetched += len(items)
            except ProviderError as exc:
                error = str(exc)
                failures += 1
                stopped = stopped or exc.stop
                LOG.warning('%s %s 목록 수집 실패. %s', source, scope, error)
            else:
                LOG.info('%s %s 목록 수집 완료. 응답 %d건', source, scope, fetched)
            storage.record_run(db, source, scope, day.isoformat() if day else None, error)
    return failures
