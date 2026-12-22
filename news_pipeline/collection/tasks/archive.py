"""발행일별 Parquet을 생성하고 검증한 뒤 SQLite의 본문을 정리합니다."""

import logging
from datetime import timedelta
from pathlib import Path
from tempfile import NamedTemporaryFile

import duckdb

from .. import storage
from ...config import RETENTION_DAYS

LOG = logging.getLogger(__name__)
FIELDS = 'url, title, publisher, published_at_kst, body, categories_json, tags_json, in_newsapi, in_google_news'


def article_file(data, day):
    return data / f'date={day}' / 'articles.parquet'


def find_article(con, data, timestamp, url):
    """최근 URL 캐시가 만료된 경우 발행일 파일에 같은 원문이 있는지 확인합니다."""
    # Canonical URLs may have been archived under a different discovery date.
    preferred = article_file(data, timestamp[:10]) if timestamp else None
    paths = ([preferred] if preferred and preferred.is_file() else [])
    paths.extend(path for path in sorted(data.glob('date=*/articles.parquet')) if path != preferred)
    for path in paths:
        row = con.execute("""SELECT published_at_kst, in_newsapi, in_google_news
            FROM read_parquet(?, hive_partitioning=false) WHERE url = ?""", (str(path), url)).fetchone()
        if row:
            return dict(zip(('published_at_kst', 'in_newsapi', 'in_google_news'), row))
    return None


def write_day(path, rows):
    """URL별 병합 결과를 검증한 뒤 기존 파일을 교체합니다."""
    path.parent.mkdir(parents=True, exist_ok=True)
    with NamedTemporaryFile(dir=path.parent, suffix='.tmp', delete=False) as temp:
        temp_path = Path(temp.name)
    try:
        with duckdb.connect() as con:
            con.execute('''CREATE TABLE daily (
                url VARCHAR PRIMARY KEY, title VARCHAR, publisher VARCHAR, published_at_kst VARCHAR,
                body VARCHAR, categories_json VARCHAR, tags_json VARCHAR,
                in_newsapi BOOLEAN NOT NULL, in_google_news BOOLEAN NOT NULL
            )''')
            if path.is_file():
                con.execute(f'INSERT INTO daily SELECT {FIELDS} FROM read_parquet(?, hive_partitioning=false)', [str(path)])
            con.executemany(f'''
                INSERT INTO daily ({FIELDS}) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
                ON CONFLICT (url) DO UPDATE SET
                    in_newsapi = daily.in_newsapi OR excluded.in_newsapi,
                    in_google_news = daily.in_google_news OR excluded.in_google_news
            ''', rows)
            count, missing = con.execute("SELECT count(*), count(*) FILTER (WHERE body IS NULL OR body = '') FROM daily").fetchone()
            if missing:
                raise ValueError('본문이 없는 기사가 있어 Parquet 교체를 중단합니다.')
            con.execute('COPY (SELECT * FROM daily ORDER BY url) TO ? (FORMAT PARQUET, COMPRESSION ZSTD)', [str(temp_path)])
            saved_count, distinct_urls = con.execute('SELECT count(*), count(DISTINCT url) FROM read_parquet(?)', [str(temp_path)]).fetchone()
            if count != saved_count or count != distinct_urls:
                raise ValueError('Parquet 기사 수 검증에 실패했습니다.')
        temp_path.replace(path)
    finally:
        temp_path.unlink(missing_ok=True)


def export_closed_dates(db, data, today):
    """오늘보다 오래된 발행일을 처리합니다. 늦게 도착한 기사도 여기에 포함됩니다."""
    days = db.execute('''SELECT DISTINCT substr(published_at_kst, 1, 10) AS day FROM articles
        WHERE substr(published_at_kst, 1, 10) < ? AND needs_export = 1
          AND (body IS NOT NULL OR exported_at IS NOT NULL) ORDER BY day''', (today.isoformat(),)).fetchall()
    for (day,) in days:
        rows = [tuple(row) for row in db.execute(f'''SELECT {FIELDS} FROM articles
            WHERE substr(published_at_kst, 1, 10) = ? AND needs_export = 1
              AND (body IS NOT NULL OR exported_at IS NOT NULL)''', (day,))]
        write_day(article_file(data, day), rows)
        # 교체가 먼저 완료되므로 중단 후 재실행해도 원문 URL로 다시 병합됩니다.
        with db:
            db.executemany('''UPDATE articles SET body = NULL, categories_json = '[]', tags_json = '[]',
                exported_at = CURRENT_TIMESTAMP, needs_export = 0 WHERE url = ?''', [(row[0],) for row in rows])
        LOG.info('%s 발행분 %d건 Parquet 반영', day, len(rows))

    with db:
        db.execute('''DELETE FROM articles WHERE exported_at IS NOT NULL AND needs_export = 0
                        AND substr(published_at_kst, 1, 10) < ?''', ((today - timedelta(days=RETENTION_DAYS - 1)).isoformat(),))
        db.execute("DELETE FROM collection_runs WHERE finished_at < datetime('now', '-30 days')")


def archive_articles(data, *, today, scheduled_date=None):
    """완료 기사를 보관합니다. 본문·보관 잠금이 사용 중이면 False를 반환합니다."""
    slot = scheduled_date.isoformat() if scheduled_date else None
    with storage.worker_lock(data) as acquired:
        if not acquired:
            return False
        with storage.connect(data) as db:
            if slot and storage.daily_archive_completed(db, slot):
                LOG.info('%s 정기 보관은 이미 완료되었습니다.', slot)
                return True
            export_closed_dates(db, data, scheduled_date or today)
            if slot:
                storage.record_run(db, 'archive', 'daily', slot)
            pending = db.execute('SELECT count(*) FROM articles WHERE published_at_kst IS NULL').fetchone()[0]
            if pending:
                LOG.info('발행 시각 미확인 기사 %d건은 SQLite에 보류합니다.', pending)
    return True
