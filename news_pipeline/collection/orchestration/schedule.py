"""실행 시각과 SQLite 대기열을 확인해 개별 수집 작업을 시작합니다."""

import logging
import sqlite3
import subprocess
import sys
import time
from datetime import datetime, timedelta

from .. import storage
from ...config import KST, ROOT, today_kst


POLL_SECONDS = 2
RETRY_SECONDS = 30


def jobs_at(moment, newsapi_time):
    if moment.minute in (0, 30):
        yield 'rss_kr_us', ('rss', '--countries', 'KR', 'US')
    if moment.minute in (15, 45):
        yield 'rss_hk_tw', ('rss', '--countries', 'HK', 'TW')
    if (moment.hour, moment.minute) == (newsapi_time.hour, newsapi_time.minute):
        day = moment.date() - timedelta(days=1)
        yield 'newsapi', ('newsapi', '--date', day.isoformat())
    if (moment.hour, moment.minute) == (0, 5):
        yield 'archive', ('archive', '--scheduled-date', moment.date().isoformat())


def supervise(data_dir, *, newsapi_time, diffbot_enabled):
    active = {}
    retry_after = {}
    last_slot = None
    pending_archive = None
    data_dir = data_dir.resolve()

    def can_start(name):
        return name not in active and time.monotonic() >= retry_after.get(name, 0)

    def start(name, command):
        try:
            child = subprocess.Popen(
                [sys.executable, '-u', '-m', 'news_pipeline.collection', *command, '--data-dir', str(data_dir)],
                cwd=ROOT,
            )
        except OSError:
            retry_after[name] = time.monotonic() + RETRY_SECONDS
            logging.exception('%s 시작 실패', name)
        else:
            active[name] = (child, command)
            logging.info('%s 시작 (PID %d)', name, child.pid)

    try:
        with storage.connect(data_dir):
            pass
        while True:
            for name, (child, command) in list(active.items()):
                status = child.poll()
                if status is None:
                    continue
                log = logging.warning if status else logging.info
                log('%s 종료 (코드 %d)', name, status)
                del active[name]
                if status:
                    retry_after[name] = time.monotonic() + RETRY_SECONDS
                elif name == 'archive' and pending_archive == command:
                    pending_archive = None

            slot = datetime.now(KST).replace(second=0, microsecond=0)
            if slot != last_slot:
                last_slot = slot
                for name, command in jobs_at(slot, newsapi_time):
                    if name == 'archive':
                        pending_archive = command
                    elif can_start(name):
                        start(name, command)
                    else:
                        logging.warning('%s 실행 중 또는 재시도 대기 중이라 이 회차를 건너뜁니다.', name)

            archive_due = pending_archive is not None and can_start('archive')
            if archive_due and 'diffbot' not in active:
                start('archive', pending_archive)

            try:
                with storage.connect(data_dir, initialize=False) as db:
                    if (diffbot_enabled and not archive_due and 'archive' not in active
                            and can_start('diffbot') and storage.diffbot_ready(db)):
                        start('diffbot', ('diffbot',))
            except sqlite3.OperationalError:
                logging.exception('SQLite 대기열 확인 실패')

            time.sleep(POLL_SECONDS)
    finally:
        for child, _ in active.values():
            if child.poll() is None:
                try:
                    child.wait(timeout=5)
                except subprocess.TimeoutExpired:
                    child.terminate()
                    child.wait()


def watch_schedule(data_dir, *, start_date, newsapi_time, diffbot_enabled):
    """폴더의 총괄 잠금을 잡고 시작일부터 작업을 감시합니다. 잠금이 사용 중이면 False를 반환합니다."""
    with storage.worker_lock(data_dir, name='scheduler') as acquired:
        if not acquired:
            return False
        while today_kst() < start_date:
            time.sleep(POLL_SECONDS)
        if not diffbot_enabled:
            logging.warning('DIFFBOT_TOKEN이 없어 Diffbot 작업은 보류합니다. 설정 후 총괄을 다시 시작하세요.')
        supervise(data_dir, newsapi_time=newsapi_time, diffbot_enabled=diffbot_enabled)
    return True
