"""SQLite에 수집 대기열과 최근 URL을 저장합니다."""

import json
import sqlite3
from contextlib import closing, contextmanager

from .utils.url import google_dedup_key


LOCK_BUSY_EXIT = 75

SCHEMA = '''
CREATE TABLE IF NOT EXISTS articles (
    url TEXT PRIMARY KEY NOT NULL,
    title TEXT,
    publisher TEXT,
    published_at_kst TEXT,
    body TEXT,
    categories_json TEXT NOT NULL DEFAULT '[]',
    tags_json TEXT NOT NULL DEFAULT '[]',
    in_newsapi INTEGER NOT NULL DEFAULT 0,
    in_google_news INTEGER NOT NULL DEFAULT 0,
    exported_at TEXT,
    needs_export INTEGER NOT NULL DEFAULT 1,
    last_error TEXT,
    retry_at TEXT
);
CREATE INDEX IF NOT EXISTS articles_by_date ON articles(substr(published_at_kst, 1, 10));

CREATE TABLE IF NOT EXISTS discoveries (
    source TEXT NOT NULL,
    scope TEXT NOT NULL,
    link TEXT NOT NULL,
    title TEXT,
    publisher TEXT,
    published_at_kst TEXT,
    article_url TEXT REFERENCES articles(url) ON DELETE CASCADE,
    resolved_url TEXT,
    last_error TEXT,
    retry_at TEXT,
    PRIMARY KEY(source, scope, link)
);
CREATE INDEX IF NOT EXISTS discoveries_by_article ON discoveries(article_url);
CREATE INDEX IF NOT EXISTS google_discoveries_by_link ON discoveries(link) WHERE source = 'google';

CREATE TABLE IF NOT EXISTS collection_runs (
    id INTEGER PRIMARY KEY,
    source TEXT NOT NULL,
    scope TEXT NOT NULL,
    requested_date TEXT,
    finished_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP,
    status TEXT NOT NULL,
    error TEXT
);

CREATE TABLE IF NOT EXISTS collection_cooldowns (
    task TEXT PRIMARY KEY NOT NULL,
    retry_at TEXT NOT NULL
);
'''


@contextmanager
def connect(data, *, initialize=True):
    data.mkdir(parents=True, exist_ok=True)
    with closing(sqlite3.connect(data / 'collection.sqlite3', timeout=30)) as db:
        db.row_factory = sqlite3.Row
        db.execute('PRAGMA foreign_keys = ON')
        if not initialize:
            yield db
            return
        db.execute('PRAGMA journal_mode = WAL')
        db.executescript(SCHEMA)
        with db:
            db.execute('BEGIN IMMEDIATE')
            columns = {row['name'] for row in db.execute('PRAGMA table_info(discoveries)')}
            for column in ('resolved_url', 'dedup_key'):
                if column not in columns:
                    db.execute(f'ALTER TABLE discoveries ADD COLUMN {column} TEXT')
            rows = db.execute("SELECT rowid, * FROM discoveries WHERE source = 'google' AND dedup_key IS NULL").fetchall()
            db.executemany('UPDATE discoveries SET dedup_key = ? WHERE rowid = ?', [
                (google_dedup_key(r['published_at_kst'], r['publisher'], r['title'], r['link']), r['rowid']) for r in rows])
            db.execute("CREATE INDEX IF NOT EXISTS google_discoveries_by_key ON discoveries(dedup_key) WHERE source = 'google'")
        yield db


@contextmanager
def worker_lock(data, *, name='worker'):
    """같은 데이터 폴더에서 동일한 잠금을 한 프로세스만 잡게 합니다."""
    data.mkdir(parents=True, exist_ok=True)
    with closing(sqlite3.connect(data / f'{name}-lock.sqlite3', timeout=0)) as lock:
        try:
            lock.execute('BEGIN IMMEDIATE')
        except sqlite3.OperationalError as exc:
            if exc.sqlite_errorcode != sqlite3.SQLITE_BUSY:
                raise
            yield False
        else:
            yield True


def save_discoveries(db, source, scope, items):
    with db:
        db.executemany('''
            INSERT INTO discoveries(source, scope, link, title, publisher, published_at_kst, dedup_key)
            VALUES (?, ?, ?, ?, ?, ?, ?)
            ON CONFLICT(source, scope, link) DO UPDATE SET
                published_at_kst = COALESCE(discoveries.published_at_kst, excluded.published_at_kst),
                title = COALESCE(NULLIF(discoveries.title, ''), excluded.title),
                publisher = COALESCE(NULLIF(discoveries.publisher, ''), excluded.publisher)
        ''', [(source, scope, i.url, i.title, i.publisher, i.published_at,
              google_dedup_key(i.published_at, i.publisher, i.title, i.url) if source == 'google' else None) for i in items])
        if source == 'google':
            rows = db.execute("SELECT rowid, * FROM discoveries WHERE source = 'google' AND scope = ?", (scope,)).fetchall()
            db.executemany('UPDATE discoveries SET dedup_key = ? WHERE rowid = ?', [
                (google_dedup_key(r['published_at_kst'], r['publisher'], r['title'], r['link']), r['rowid']) for r in rows])
        # 본문을 이미 받은 기사에도 나중에 확인된 발행 시각을 채울 수 있습니다.
        db.execute('''
            UPDATE articles SET published_at_kst = (
                SELECT MIN(d.published_at_kst) FROM discoveries d WHERE d.article_url = articles.url
            ) WHERE published_at_kst IS NULL AND EXISTS (
                SELECT 1 FROM discoveries d WHERE d.article_url = articles.url AND d.published_at_kst IS NOT NULL
            )
        ''')


def record_run(db, source, scope, day=None, error=None):
    with db:
        db.execute('''
            INSERT INTO collection_runs(source, scope, requested_date, status, error)
            VALUES (?, ?, ?, ?, ?)
        ''', (source, scope, day, 'failed' if error else 'complete', error))


def daily_archive_completed(db, day):
    return db.execute('''SELECT 1 FROM collection_runs WHERE source = 'archive' AND scope = 'daily'
        AND requested_date = ? AND status = 'complete' LIMIT 1''', (day,)).fetchone() is not None


def cooldown_until(db, task):
    row = db.execute('''SELECT retry_at FROM collection_cooldowns
        WHERE task = ? AND retry_at > CURRENT_TIMESTAMP''', (task,)).fetchone()
    return row[0] if row else None


def pending_article_links(db, limit=None):
    return db.execute("""SELECT * FROM discoveries WHERE article_url IS NULL
        AND source <> 'google' ORDER BY published_at_kst, link LIMIT ?""",
        (-1 if limit is None else limit,)).fetchall()


def next_google_discovery(db):
    # A retry applies to the whole identity, including discoveries arriving after a failure.
    return db.execute("""SELECT d.* FROM discoveries d
        WHERE d.source = 'google' AND d.article_url IS NULL
          AND NOT EXISTS (SELECT 1 FROM discoveries k WHERE k.source = 'google'
              AND (k.dedup_key = d.dedup_key OR k.link = d.link) AND k.retry_at > CURRENT_TIMESTAMP)
        ORDER BY d.published_at_kst, d.link LIMIT 1""").fetchone()


def known_google_article(db, item):
    row = db.execute("""SELECT article_url FROM discoveries WHERE source = 'google'
        AND (dedup_key = ? OR link = ?) AND article_url IS NOT NULL LIMIT 1""", (item['dedup_key'], item['link'])).fetchone()
    return row['article_url'] if row else None


def retry_google_later(db, item, error, *, stop=False):
    with db:
        db.execute("""UPDATE discoveries SET last_error = ?, retry_at = datetime('now', '+30 minutes')
            WHERE source = 'google' AND (dedup_key = ? OR link = ?) AND article_url IS NULL""",
            (error, item['dedup_key'], item['link']))
        if stop:
            db.execute("""INSERT INTO collection_cooldowns(task, retry_at) VALUES ('diffbot', datetime('now', '+30 minutes'))
                ON CONFLICT(task) DO UPDATE SET retry_at = MAX(collection_cooldowns.retry_at, excluded.retry_at)""")


def next_body_article(db):
    return db.execute("""SELECT url FROM articles WHERE body IS NULL AND exported_at IS NULL
        AND (retry_at IS NULL OR retry_at <= CURRENT_TIMESTAMP)
        ORDER BY published_at_kst, url LIMIT 1""").fetchone()


def diffbot_ready(db):
    return bool(pending_article_links(db, 1) or (not cooldown_until(db, 'diffbot')
        and (next_body_article(db) or next_google_discovery(db))))


def attach_article(db, item, url, archived=None):
    google = item['source'] == 'google'
    archived = archived or {}
    # 보관된 기사라면 SQLite에 본문을 다시 복사하지 않고 출처만 합칩니다.
    with db:
        db.execute('''
            INSERT INTO articles(url, title, publisher, published_at_kst, in_newsapi, in_google_news, exported_at, needs_export)
            VALUES (?, ?, ?, ?, ?, ?, CASE WHEN ? THEN CURRENT_TIMESTAMP END, ?)
            ON CONFLICT(url) DO UPDATE SET
                published_at_kst = CASE WHEN excluded.exported_at IS NOT NULL THEN excluded.published_at_kst
                    ELSE COALESCE(articles.published_at_kst, excluded.published_at_kst) END,
                exported_at = COALESCE(articles.exported_at, excluded.exported_at),
                needs_export = MAX(articles.needs_export,
                    excluded.in_newsapi > articles.in_newsapi OR excluded.in_google_news > articles.in_google_news),
                in_newsapi = MAX(articles.in_newsapi, excluded.in_newsapi),
                in_google_news = MAX(articles.in_google_news, excluded.in_google_news)
        ''', (url, item['title'], item['publisher'], archived.get('published_at_kst') or item['published_at_kst'],
              not google or archived.get('in_newsapi', False), google or archived.get('in_google_news', False),
              bool(archived), not archived or not archived['in_google_news' if google else 'in_newsapi']))
        db.execute('''
            UPDATE discoveries SET article_url = ?, resolved_url = NULL, last_error = NULL, retry_at = NULL
            WHERE (source, scope, link) = (?, ?, ?)
        ''', (url, item['source'], item['scope'], item['link']))


def save_body(db, url, body):
    """본문과 발행 시각을 기록합니다. 목록에 날짜가 없으면 Diffbot 날짜를 씁니다."""
    with db:
        db.execute('''
            UPDATE articles SET title = COALESCE(?, title), publisher = COALESCE(?, publisher),
                published_at_kst = COALESCE(published_at_kst, ?), body = ?, categories_json = ?,
                tags_json = ?, last_error = NULL, retry_at = NULL WHERE url = ?
        ''', (body['title'], body['publisher'], body['published_at'], body['body'],
              json.dumps(body['categories'], ensure_ascii=False), json.dumps(body['tags'], ensure_ascii=False), url))


def retry_body_later(db, url, error, *, stop=False):
    with db:
        db.execute('''UPDATE articles SET last_error = ?, retry_at = datetime('now', '+30 minutes')
                      WHERE url = ?''', (error, url))
        if stop:
            db.execute('''INSERT INTO collection_cooldowns(task, retry_at)
                SELECT 'diffbot', retry_at FROM articles WHERE url = ?
                ON CONFLICT(task) DO UPDATE SET retry_at = MAX(collection_cooldowns.retry_at, excluded.retry_at)
            ''', (url,))
