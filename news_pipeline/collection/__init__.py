"""일일 기사 수집과 보관을 담당합니다."""

from .orchestration.workflow import process_pending
from .tasks.ingest import collect_lists
