"""수집 지역, 한국 시간, 프로젝트 경로를 정의합니다."""

import logging
import os
from datetime import datetime
from pathlib import Path
from zoneinfo import ZoneInfo

from dotenv import load_dotenv


ROOT = Path(__file__).resolve().parents[1]
DATA = ROOT / 'data'
FILTERED_DATA = DATA / 'filtered'
QUALITY_MODEL_DIR = ROOT / 'models' / 'quality_filter'
KST = ZoneInfo('Asia/Seoul')
GOOGLE_EDITIONS = {
    'KR': ('ko', 'ko', 'AI OR 인공지능'),
    'US': ('en-US', 'en', 'AI'),
    'HK': ('zh-HK', 'zh-Hant', 'AI OR 人工智能'),
    'TW': ('zh-TW', 'zh-Hant', 'AI OR 人工智慧'),
}
NEWSAPI_LANGUAGES = ('en', 'zh')
RETENTION_DAYS = 7


def today_kst():
    return datetime.now(KST).date()


def settings():
    logging.basicConfig(level=logging.INFO, format='%(asctime)s %(levelname)s %(message)s')
    load_dotenv(ROOT / '.env')


def require_key(parser, name):
    value = os.getenv(name, '').strip()
    if not value:
        parser.error(f'.env에 {name}을 설정하세요.')
    return value
