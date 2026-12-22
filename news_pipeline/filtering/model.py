"""고정 파라미터 XGBoost 품질 필터 모델의 학습, 저장, 로드 및 추론."""

from datetime import datetime
import json
from pathlib import Path

import duckdb
import numpy as np
import xgboost

from ..config import KST, QUALITY_MODEL_DIR
from .features import EMBEDDING_DIMENSION, EMBEDDING_MODEL, FEATURES, extract_features

MODEL_FILENAME = 'model.ubj'
METADATA_FILENAME = 'metadata.json'

MODEL_SETTINGS = {
    'n_estimators': 150,
    'max_depth': 3,
    'learning_rate': 0.05,
    'min_child_weight': 2,
    'subsample': 1,
    'colsample_bytree': 1,
    'reg_lambda': 1,
    'scale_pos_weight': 1,
    'tree_method': 'hist',
    'n_jobs': 1,
    'random_state': 42,
    'eval_metric': 'logloss',
}


def _select_recall_threshold(scores, truth, budget_percent):
    candidates = np.r_[np.unique(scores), np.nextafter(float(scores.max()), np.inf)]
    flagged = scores[None, :] >= candidates[:, None]
    tp = flagged[:, truth == 1].sum(axis=1)
    fp = flagged[:, truth == 0].sum(axis=1)
    allowed = np.flatnonzero(fp * 100 <= budget_percent * (truth == 0).sum())
    best = max(allowed, key=lambda i: (tp[i], -fp[i], -abs(candidates[i] - 0.5)))
    return float(candidates[best]), int(tp[best]), int(fp[best])


def _select_f1_threshold(scores, truth, *, normal_99=False):
    candidates = np.r_[np.unique(scores), np.nextafter(float(scores.max()), np.inf)]
    flagged = scores[None, :] >= candidates[:, None]
    tp = flagged[:, truth == 1].sum(axis=1)
    fp = flagged[:, truth == 0].sum(axis=1)
    positives = int(truth.sum())
    f1 = 2 * tp / (tp + fp + positives)
    possible = np.arange(len(candidates))
    if normal_99:
        possible = possible[100 * fp <= (len(truth) - positives)]
    best = max(possible, key=lambda i: (f1[i], tp[i], -fp[i], -abs(candidates[i] - 0.5)))
    return float(candidates[best]), int(tp[best]), int(fp[best])


def train_and_save(eval_dir, output_dir=QUALITY_MODEL_DIR, *, budget_percent=2):
    """평가 코호트 전체 데이터로 current(6변수) XGBoost 모델을 학습하고 고정 저장합니다."""
    eval_dir = Path(eval_dir)
    output_dir = Path(output_dir)
    output_dir.mkdir(parents=True, exist_ok=True)

    labels_path = eval_dir / 'article_labels_and_features.parquet'
    additional_path = eval_dir / 'feature-expansion' / 'additional_features.parquet'
    centroid_path = eval_dir / 'feature-expansion' / 'centroid-similarity' / 'centroid_features.parquet'
    oof_path = eval_dir / 'feature-expansion' / 'rank2-5-similarity' / 'oof_predictions.parquet'

    with duckdb.connect() as con:
        rows = con.execute(f"""
            SELECT
                l.id,
                l.label,
                l.sim_max,
                l.sim_top3,
                c.centroid_cosine,
                l.sentence_count,
                a.title_non_echo_sentence_trigram_coverage,
                a.body_characters
            FROM read_parquet('{labels_path.as_posix()}') AS l
            JOIN read_parquet('{additional_path.as_posix()}') AS a ON l.id = a.id
            JOIN read_parquet('{centroid_path.as_posix()}') AS c ON l.id = c.id
            ORDER BY l.id
        """).fetchall()

        oof_rows = con.execute(f"""
            SELECT error_score, actual_error
            FROM read_parquet('{oof_path.as_posix()}')
            WHERE feature_set = 'current' AND threshold_policy = 'recall_budget_02'
            ORDER BY id
        """).fetchall()

    x = np.array([row[2:] for row in rows], dtype=np.float32)
    y = np.array([1 if row[1] == 'unusable' else 0 for row in rows], dtype=np.int32)
    if not np.isfinite(x).all() or len(x) == 0:
        raise ValueError('학습 피처에 결측 또는 비정상 값이 있습니다.')

    classifier = xgboost.XGBClassifier(**MODEL_SETTINGS)
    classifier.fit(x, y)

    model_path = output_dir / MODEL_FILENAME
    classifier.save_model(str(model_path))

    oof_scores = np.array([r[0] for r in oof_rows], dtype=np.float64)
    oof_truth = np.array([1 if r[1] else 0 for r in oof_rows], dtype=np.int32)

    th_02, tp_02, fp_02 = _select_recall_threshold(oof_scores, oof_truth, 2)
    th_05, tp_05, fp_05 = _select_recall_threshold(oof_scores, oof_truth, 5)
    th_99, tp_99, fp_99 = _select_f1_threshold(oof_scores, oof_truth, normal_99=True)
    default_threshold, default_tp, default_fp = _select_recall_threshold(oof_scores, oof_truth, budget_percent)

    metadata = {
        'model_name': 'quality_filter_current_6f',
        'model_file': MODEL_FILENAME,
        'created_at_kst': datetime.now(KST).isoformat(),
        'xgboost_version': xgboost.__version__,
        'embedding_model': EMBEDDING_MODEL,
        'embedding_dimension': EMBEDDING_DIMENSION,
        'features': list(FEATURES),
        'model_settings': MODEL_SETTINGS,
        'positive_label': 'unusable',
        'threshold_policy': f'recall_budget_{budget_percent:02d}',
        'threshold': default_threshold,
        'reference_thresholds_oof': {
            'recall_budget_02': {'threshold': th_02, 'tp': tp_02, 'fp': fp_02},
            'recall_budget_05': {'threshold': th_05, 'tp': tp_05, 'fp': fp_05},
            'normal_99': {'threshold': th_99, 'tp': tp_99, 'fp': fp_99},
        },
        'training_cohort': {
            'source_dir': str(eval_dir),
            'rows': int(len(y)),
            'unusable_rows': int(y.sum()),
            'usable_rows': int((y == 0).sum()),
            'oof_default_policy_tp': default_tp,
            'oof_default_policy_fp': default_fp,
        },
    }
    metadata_path = output_dir / METADATA_FILENAME
    metadata_path.write_text(json.dumps(metadata, ensure_ascii=False, indent=2) + '\n', encoding='utf-8')
    return model_path, metadata_path, metadata


class QualityFilter:
    """저장된 고정 XGBoost 모델과 임계값을 로드해 기사 품질을 판정합니다."""

    def __init__(self, model_dir=QUALITY_MODEL_DIR):
        self.model_dir = Path(model_dir)
        metadata_path = self.model_dir / METADATA_FILENAME
        if not metadata_path.is_file():
            raise FileNotFoundError(f'모델 메타데이터가 없습니다: {metadata_path}')
        self.metadata = json.loads(metadata_path.read_text(encoding='utf-8'))
        self.features = tuple(self.metadata['features'])
        self.threshold = float(self.metadata['threshold'])

        model_path = self.model_dir / self.metadata['model_file']
        if not model_path.is_file():
            raise FileNotFoundError(f'모델 파일이 없습니다: {model_path}')
        self.classifier = xgboost.XGBClassifier()
        self.classifier.load_model(str(model_path))

    def predict_scores(self, feature_rows):
        """피처 딕셔너리 목록에서 오류 확률(error_score) 배열을 반환합니다."""
        if not feature_rows:
            return np.empty(0, dtype=np.float64)
        matrix = np.array(
            [[row[name] for name in self.features] for row in feature_rows],
            dtype=np.float32,
        )
        return self.classifier.predict_proba(matrix)[:, 1].astype(np.float64)

    def score_articles(self, articles, *, api_key, threshold=None, nlp=None, tokenizer=None, max_workers=4):
        """기사 목록에 대해 피처 추출, 오류 점수 산출, 오류 판정을 수행합니다."""
        cutoff = self.threshold if threshold is None else float(threshold)
        feature_rows, total_tokens = extract_features(
            articles,
            api_key=api_key,
            nlp=nlp,
            tokenizer=tokenizer,
            max_workers=max_workers,
        )
        valid_indices = [i for i, feat in enumerate(feature_rows) if feat is not None]
        valid_features = [feature_rows[i] for i in valid_indices]
        valid_scores = self.predict_scores(valid_features)

        results = []
        score_map = {idx: float(score) for idx, score in zip(valid_indices, valid_scores)}
        for index, (article, feat) in enumerate(zip(articles, feature_rows)):
            if feat is None:
                results.append({
                    'url': article.get('url'),
                    'error_score': 1.0,
                    'threshold': cutoff,
                    'predicted_error': True,
                    'missing_text': True,
                    **{name: None for name in self.features},
                })
            else:
                score = score_map[index]
                results.append({
                    'url': article.get('url'),
                    'error_score': score,
                    'threshold': cutoff,
                    'predicted_error': bool(score >= cutoff),
                    'missing_text': False,
                    **feat,
                })
        return results, total_tokens
