"""일일 뉴스 수집, 재시도, 보관의 공통 실행 명령입니다."""

import argparse
import logging
import os
from datetime import date, time, timedelta
from pathlib import Path
from threading import Event

from .orchestration.schedule import watch_schedule
from .orchestration.workflow import process_pending
from .storage import LOCK_BUSY_EXIT
from .tasks.archive import archive_articles
from .tasks.diffbot import process_bodies
from .tasks.ingest import collect_lists
from ..config import DATA, GOOGLE_EDITIONS, NEWSAPI_LANGUAGES, require_key, settings, today_kst


def run_rss(args, _parser):
    return int(collect_lists(args.data_dir, 'google', dict.fromkeys(args.countries)) > 0)


def run_newsapi(args, parser):
    today = today_kst()
    day = args.date or today - timedelta(days=1)
    if day >= today:
        parser.error('한국 시간 기준 어제 또는 그 이전 날짜를 입력하세요.')
    key = require_key(parser, 'NEWSAPI_KEY')

    return int(collect_lists(args.data_dir, 'newsapi', NEWSAPI_LANGUAGES, day=day, key=key) > 0)


def run_retry(args, parser):
    return int(bool(process_pending(args.data_dir, require_key(parser, 'DIFFBOT_TOKEN'))))


def run_diffbot(args, parser):
    failures = process_bodies(args.data_dir, require_key(parser, 'DIFFBOT_TOKEN'), Event(), limit=20)
    return LOCK_BUSY_EXIT if failures is None else int(failures > 0)


def run_archive(args, parser):
    today = today_kst()
    scheduled_date = args.scheduled_date
    if scheduled_date and scheduled_date > today:
        parser.error('한국 시간 기준 오늘 또는 그 이전 회차를 입력하세요.')
    if not archive_articles(args.data_dir, today=today, scheduled_date=scheduled_date):
        logging.info('본문 또는 보관 작업이 실행 중입니다.')
        return LOCK_BUSY_EXIT if scheduled_date else 0
    return 0


def run_schedule(args, _parser):
    print(f'한국 시간 {args.start_date}부터 | RSS KR/US 00·30분, HK/TW 15·45분 | '
          f'NewsAPI {args.newsapi_time:%H:%M} | Parquet 00:05 | Diffbot 대기열 감시', flush=True)
    if args.show:
        return 0

    diffbot_enabled = bool(os.getenv('DIFFBOT_TOKEN', '').strip())
    try:
        started = watch_schedule(args.data_dir, start_date=args.start_date, newsapi_time=args.newsapi_time,
                                 diffbot_enabled=diffbot_enabled)
    except KeyboardInterrupt:
        logging.info('수집 총괄을 종료합니다.')
        return 0
    if not started:
        logging.error('이 데이터 폴더의 총괄 프로세스가 이미 실행 중입니다.')
        return LOCK_BUSY_EXIT
    return 0


def main(argv=None):
    parser = argparse.ArgumentParser(prog='python -m news_pipeline.collection', description=__doc__)
    commands = parser.add_subparsers(dest='command', required=True)
    common = argparse.ArgumentParser(add_help=False)
    common.add_argument('--data-dir', type=Path, default=DATA, help='SQLite와 Parquet 저장 폴더')

    rss = commands.add_parser('rss', parents=[common], help='Google RSS 목록 수집')
    rss.add_argument('--countries', nargs='+', required=True, choices=tuple(GOOGLE_EDITIONS))
    rss.set_defaults(handler=run_rss)

    newsapi = commands.add_parser('newsapi', parents=[common], help='NewsAPI 일일 수집')
    newsapi.add_argument('--date', type=date.fromisoformat, help='한국 기준 대상 날짜. 기본값은 어제.')
    newsapi.set_defaults(handler=run_newsapi)

    commands.add_parser('retry', parents=[common], help='미완료 항목 재시도').set_defaults(handler=run_retry)
    commands.add_parser('diffbot', parents=[common], help='Diffbot 본문 처리 한 묶음').set_defaults(handler=run_diffbot)

    archive = commands.add_parser('archive', parents=[common], help='발행일별 Parquet 보관')
    archive.add_argument('--scheduled-date', type=date.fromisoformat, help='중복 없이 실행할 정기 보관 회차')
    archive.set_defaults(handler=run_archive)

    schedule = commands.add_parser('schedule', parents=[common], help='수집 스케줄 실행')
    schedule.add_argument('--start-date', type=date.fromisoformat, default=date(2027, 1, 1))
    schedule.add_argument('--newsapi-time', type=time.fromisoformat, default=time(4, 5))
    schedule.add_argument('--show', action='store_true', help='일정만 출력합니다.')
    schedule.set_defaults(handler=run_schedule)

    args = parser.parse_args(argv)
    settings()
    return args.handler(args, parser)


if __name__ == '__main__':
    raise SystemExit(main())
