"""외부 응답의 기사 발행 시각을 한국 시간으로 통일합니다."""

from datetime import datetime
from email.utils import parsedate_to_datetime

from ...config import KST


def publication_timestamp(value):
    """발행 시각을 한국 시간으로 통일합니다."""
    if not isinstance(value, str) or not value.strip():
        return None
    try:
        timestamp = datetime.fromisoformat(value)
    except ValueError:
        try:
            timestamp = parsedate_to_datetime(value)
        except (TypeError, ValueError, OverflowError):
            return None
    if timestamp.tzinfo is None:
        return None
    return timestamp.astimezone(KST).isoformat(timespec='seconds')
