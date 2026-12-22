"""XGBoost 품질 필터링 CLI 명령입니다."""

import argparse
from datetime import date, timedelta
import json
from pathlib import Path

from ..config import DATA, FILTERED_DATA, QUALITY_MODEL_DIR, ROOT, require_key, settings, today_kst
from .model import QualityFilter, train_and_save
from .pipeline import filter_day, filter_file

DEFAULT_EVAL_DIR = ROOT / 'evaluation' / 'quality-2026-12-03-2200'


def run_filter(args, parser):
    key = require_key(parser, 'OPENAI_API_KEY')
    if args.input:
        output_path = args.output
        if output_path is None:
            parser.error('--input을 지정할 때는 --output도 함께 지정하세요.')
        audit_path = None if args.no_audit else output_path.with_name('quality_audit.parquet')
        summary = filter_file(
            args.input,
            output_path,
            api_key=key,
            model_dir=args.model_dir,
            threshold=args.threshold,
            audit_path=audit_path,
            max_workers=args.workers,
        )
    else:
        target_day = args.date or (today_kst() - timedelta(days=1))
        summary = filter_day(
            target_day,
            api_key=key,
            data_dir=args.data_dir,
            output_dir=args.output_dir,
            model_dir=args.model_dir,
            threshold=args.threshold,
            save_audit=not args.no_audit,
            max_workers=args.workers,
        )
    print(json.dumps(summary, ensure_ascii=False, indent=2))
    return 0


def run_train(args, _parser):
    model_path, metadata_path, metadata = train_and_save(
        args.eval_dir,
        args.model_dir,
        budget_percent=args.budget,
    )
    print(json.dumps({
        'model_path': str(model_path),
        'metadata_path': str(metadata_path),
        'threshold_policy': metadata['threshold_policy'],
        'threshold': metadata['threshold'],
        'rows': metadata['training_cohort']['rows'],
    }, ensure_ascii=False, indent=2))
    return 0


def run_info(args, _parser):
    qf = QualityFilter(model_dir=args.model_dir)
    print(json.dumps(qf.metadata, ensure_ascii=False, indent=2))
    return 0


def main(argv=None):
    parser = argparse.ArgumentParser(prog='python -m news_pipeline.filtering', description=__doc__)
    commands = parser.add_subparsers(dest='command', required=True)

    common = argparse.ArgumentParser(add_help=False)
    common.add_argument('--model-dir', type=Path, default=QUALITY_MODEL_DIR, help='고정 모델 저장 폴더')

    flt = commands.add_parser('filter', parents=[common], help='Parquet 기사에 품질 필터 적용')
    flt.add_argument('--date', type=date.fromisoformat, help='대상 발행일(YYYY-MM-DD). 기본값은 어제.')
    flt.add_argument('--data-dir', type=Path, default=DATA, help='원본 Parquet 폴더')
    flt.add_argument('--output-dir', type=Path, default=FILTERED_DATA, help='정제 Parquet 저장 폴더')
    flt.add_argument('--input', type=Path, help='단일 입력 Parquet 파일 직접 지정')
    flt.add_argument('--output', type=Path, help='단일 출력 Parquet 파일 직접 지정')
    flt.add_argument('--threshold', type=float, help='임계값 수동 지정 (미지정 시 모델 기본값 사용)')
    flt.add_argument('--no-audit', action='store_true', help='quality_audit.parquet 생성 생략')
    flt.add_argument('--workers', type=int, default=4, help='임베딩 동시 요청 수')
    flt.set_defaults(handler=run_filter)

    trn = commands.add_parser('train', parents=[common], help='평가 코호트로 고정 모델 학습 및 저장')
    trn.add_argument('--eval-dir', type=Path, default=DEFAULT_EVAL_DIR, help='평가 데이터 폴더')
    trn.add_argument('--budget', type=int, default=2, help='기본 임계값 산출용 정상 제외 허용률(%)')
    trn.set_defaults(handler=run_train)

    info = commands.add_parser('info', parents=[common], help='저장된 모델 메타데이터 출력')
    info.set_defaults(handler=run_info)

    args = parser.parse_args(argv)
    settings()
    return args.handler(args, parser)


if __name__ == '__main__':
    raise SystemExit(main())
