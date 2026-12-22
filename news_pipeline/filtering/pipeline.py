"""보관된 발행일별 Parquet을 읽어 XGBoost 품질 필터를 적용하고 정제 Parquet을 생성합니다."""

import logging
from pathlib import Path
from tempfile import NamedTemporaryFile

import duckdb
import pandas as pd

from ..config import DATA, FILTERED_DATA, QUALITY_MODEL_DIR
from .model import QualityFilter

LOG = logging.getLogger(__name__)


def _atomic_write_parquet(df, path):
    path.parent.mkdir(parents=True, exist_ok=True)
    with NamedTemporaryFile(dir=path.parent, suffix='.tmp', delete=False) as temp:
        temp_path = Path(temp.name)
    try:
        with duckdb.connect() as con:
            con.register('frame', df)
            con.execute('COPY frame TO ? (FORMAT PARQUET, COMPRESSION ZSTD)', [str(temp_path)])
        temp_path.replace(path)
    finally:
        temp_path.unlink(missing_ok=True)


def filter_file(
    input_path,
    output_path,
    *,
    api_key,
    model_dir=QUALITY_MODEL_DIR,
    threshold=None,
    audit_path=None,
    max_workers=4,
):
    """단일 articles.parquet에 품질 필터를 적용해 정상 기사만 output_path에 저장합니다."""
    input_path = Path(input_path)
    output_path = Path(output_path)
    if not input_path.is_file():
        raise FileNotFoundError(f'입력 Parquet 파일이 없습니다: {input_path}')

    with duckdb.connect() as con:
        df = con.execute('SELECT * FROM read_parquet(?, hive_partitioning=false)', [str(input_path)]).df()

    articles = df.to_dict(orient='records')
    quality_filter = QualityFilter(model_dir=model_dir)
    cutoff = quality_filter.threshold if threshold is None else float(threshold)
    scored, total_tokens = quality_filter.score_articles(
        articles,
        api_key=api_key,
        threshold=cutoff,
        max_workers=max_workers,
    )

    keep_mask = [not row['predicted_error'] for row in scored]
    filtered_df = df.loc[keep_mask].reset_index(drop=True)
    _atomic_write_parquet(filtered_df, output_path)

    if audit_path is not None:
        audit_df = pd.DataFrame(scored)
        _atomic_write_parquet(audit_df, Path(audit_path))

    total = len(articles)
    kept = int(len(filtered_df))
    excluded = total - kept
    LOG.info(
        '품질 필터 완료 (%s): 전체 %d건 -> 유지 %d건, 제외 %d건 (임계값=%.6f, 토큰=%d)',
        input_path.name, total, kept, excluded, cutoff, total_tokens,
    )
    return {
        'input_path': str(input_path),
        'output_path': str(output_path),
        'audit_path': str(audit_path) if audit_path is not None else None,
        'total': total,
        'kept': kept,
        'excluded': excluded,
        'threshold': cutoff,
        'embedding_tokens': total_tokens,
    }


def filter_day(
    day,
    *,
    api_key,
    data_dir=DATA,
    output_dir=FILTERED_DATA,
    model_dir=QUALITY_MODEL_DIR,
    threshold=None,
    save_audit=True,
    max_workers=4,
):
    """특정 발행일(YYYY-MM-DD)의 articles.parquet을 필터링해 data/filtered/date=YYYY-MM-DD/에 저장합니다."""
    day_str = day.isoformat() if hasattr(day, 'isoformat') else str(day)
    input_path = Path(data_dir) / f'date={day_str}' / 'articles.parquet'
    out_day_dir = Path(output_dir) / f'date={day_str}'
    output_path = out_day_dir / 'articles.parquet'
    audit_path = (out_day_dir / 'quality_audit.parquet') if save_audit else None
    return filter_file(
        input_path,
        output_path,
        api_key=api_key,
        model_dir=model_dir,
        threshold=threshold,
        audit_path=audit_path,
        max_workers=max_workers,
    )
