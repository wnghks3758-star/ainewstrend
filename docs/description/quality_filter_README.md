# 뉴스 수집 품질 필터링 (XGBoost)

Google News RSS·NewsAPI와 Diffbot으로 수집한 기사 중 실제 보도로 사용할 수 없는 **수집 오류 기사(`unusable`)**를 자동으로 걸러내기 위한 이진 분류 필터입니다.

> **현재 상태**: `current` 6개 피처 모델로 고정하여 2단계 파이프라인([news_pipeline/filtering/](../../news_pipeline/filtering/__main__.py))과 고정 아티팩트([models/quality_filter/](../../models/quality_filter/metadata.json))를 반영 완료했습니다. 원본 `data/date=YYYY-MM-DD/articles.parquet`은 그대로 유지하고 정제 기사만 `data/filtered/date=YYYY-MM-DD/articles.parquet`에 저장합니다.

---

## 1. 목적과 운영 정책

Diffbot 추출 결과에는 로그인·구독 안내, 메뉴·추천 기사 목록만 남은 페이지, 본문 없는 영상 페이지, 제목과 무관한 다른 기사가 저장되는 수집 오류가 섞일 수 있습니다. 후속 **AI 뉴스 트렌드 및 토픽 요약 대시보드**의 품질을 보장하기 위해 아래 정책을 확정했습니다.

* **분류 목표**:
  * **양성(`1`, 제외 대상)**: `unusable` (수집 오류 — 다른 기사/사건, 메뉴·목록 페이지, 접근 제한·로그인, 실질 본문 없는 영상, 제목 핵심 미전달)
  * **음성(`0`, 유지 대상)**: `usable` 및 `usable_with_noise` (일부 잡음이 있더라도 실제 보도 내용을 담고 있는 기사)
* **임계값 정책 (Recall 우선)**:
  * 정상 기사 제외를 **2~5% 수준까지 허용**하는 범위에서 오류 탐지율(Recall)을 최대화하는 임계값을 선택합니다.
* **처리 방식**:
  * 오류로 판정된 기사는 **최종 보관 및 후속 트렌드·토픽 분석 대상에서 제외**합니다.

---

## 2. 모델 설정 및 피처 구성

### 모델 설정

* **알고리즘**: `xgboost.XGBClassifier` (보정 없음 / `unweighted`, 오버샘플링 미적용)
* **하이퍼파라미터** ([crossfit.py](../../evaluation/quality-2026-12-03-2200/crossfit.py)):
  * `n_estimators=150`, `max_depth=3`, `learning_rate=0.05`, `min_child_weight=2`
  * `subsample=1`, `colsample_bytree=1`, `reg_lambda=1`, `scale_pos_weight=1`
  * `tree_method="hist"`, `eval_metric="logloss"`, `random_state=42`, `n_jobs=1`
* **임베딩**: OpenAI `text-embedding-3-small` (768차원) — RSS 제목 및 spaCy(`en_core_web_sm`)로 분할한 유효 본문 앞 최대 49문장

### 현재 베이스 피처 (6개)

Diffbot 카테고리 점수는 제외하고, 텍스트·임베딩 기반 6개 피처를 베이스로 사용합니다.

| 피처명 | 정의 |
| --- | --- |
| `sim_max` | RSS 제목 벡터와 본문 유효 문장(최대 49문장) 벡터 간 코사인 유사도 최댓값 |
| `sim_top3` | 코사인 유사도 상위 3개 문장의 평균 (3문장 미만이면 전체 평균) |
| `centroid_cosine` | RSS 제목 벡터와 본문 유효 문장 단위 벡터 평균(중심 벡터) 간 코사인 유사도 |
| `sentence_count` | 49문장 절단 전 유효 본문 문장 수 |
| `title_non_echo_sentence_trigram_coverage` | 제목을 그대로 반복한 문장을 제외한 본문 문장 중, 정규화 RSS 제목 3-gram 일치 비율의 최댓값 |
| `body_characters` | 공백을 한 칸으로 정리한 본문 글자 수 |

### 추가 피처 탐색 결과 (기각·보류 기록)

* `sim_rank2_5`, `sim_ge_045_cnt`, `is_video_url` 추가 및 교체 조합을 동일 폴드에서 검증했으나 2%·5%·`normal_99` 전반에서 `current` 6개 피처를 일관되게 상회하지 못해 현재는 **6개 베이스 피처로 고정**했습니다. (`lead_similarity_mean` 추가 조합은 AP `85.48%`로 유망했으나, 다중 발행일 데이터 확보 후 재검증 예정)

---

## 2-1. 고정 모델 아티팩트 및 실행 방법

* **저장 위치**: `models/quality_filter/model.ubj`, `models/quality_filter/metadata.json`
* **기본 임계값**: **`0.230535`** (`recall_budget_02`, OOF 기준 TP 60/76, FP 19/1,012) — 참고 임계값(`recall_budget_05`: `0.074245`, `normal_99`: `0.559865`)도 `metadata.json`에 함께 기록되어 있습니다.

```powershell
.\.venv\Scripts\python.exe -m news_pipeline.filtering info
.\.venv\Scripts\python.exe -m news_pipeline.filtering filter --date 2026-12-03
.\.venv\Scripts\python.exe -m news_pipeline.filtering train
```

---

## 3. 오프라인 검증 파이프라인 (`evaluation/`)

2026-12-03 22시 KST 마감 스냅샷(유효 표본 1,088건: 사용 가능 1,012건, 수집 오류 76건)을 대상으로 다음 순서로 검증했습니다.

1. **스냅샷·문장 분할** (`snapshot.py`): SQLite에서 원문 URL 기준 중복 제거 후 스냅샷 생성, 민감정보 마스킹 및 spaCy 문장 분할
2. **임베딩·기본 피처** (`embed.py`): `text-embedding-3-small`(768차원) 벡터 추출 및 `embeddings.npz` 저장
3. **정답 라벨링** (`annotate.py`): LLM으로 제목·본문 대응 여부를 전수 판정 (`usable` 546, `usable_with_noise` 466, `unusable` 76)
4. **중첩 그룹 교차검증** (`crossfit.py`): 동일 도메인·정규화 제목/본문·4-gram 유사 중복을 402개 그룹으로 묶고, **Outer 5-fold × Inner 5-fold `StratifiedGroupKFold`**로 누수 없이 평가 (Inner OOF에서 임계값 선택 후 Outer 테스트셋 적용)
5. **피처 확장 비교** (`feature-expansion/`): 저장된 스냅샷·임베딩·폴드 분할을 그대로 재사용해 피처 조합 및 임계값 정책 비교

### 주요 검증 결과 요약 (2026-12-03 단일 발행일)

#### 피처 진화 비교 (정상 보존율 99% 목표 기준)

| 단계 | 구성 | 오류 탐지 (/ 76) | 정상 제외 (/ 1,012) | 오류 Recall | 정상 보존율 | 오류 F1 |
| --- | --- | ---: | ---: | ---: | ---: | ---: |
| 기존 SCstory 경로 | 전처리 + v1 분류기 | 66 | 723 | 86.84% | 28.56% | - |
| 1. 기본 4변수 | `sim_max`, `sim_top3`, `sim_mean`, `sentence_count` | 44 | 9 | 57.89% | 99.11% | 68.22% |
| 2. 어휘+길이 6변수 | 기본 4변수 + 어휘 일치도 + 본문 글자 수 | 53 | 6 | 69.74% | 99.41% | 78.52% |
| **3. 현재 베이스 6변수** | **`sim_mean` → `centroid_cosine` 교체** | **56** | **6** | **73.68%** | **99.41%** | **81.16%** |

#### Recall 우선 기준 (현재 베이스 6변수, 안쪽 검증 정상 제외 허용률별)

| 안쪽 검증 정상 제외 허용률 | 오류 탐지 (/ 76) | 실제 정상 제외 (/ 1,012) | 오류 Recall | 오류 F1 |
| --- | ---: | ---: | ---: | ---: |
| 1% | 56 | 9 (0.89%) | 73.68% | 79.43% |
| **2%** | **58** | **19 (1.88%)** | **76.32%** | **75.82%** |
| **5%** | **65** | **40 (3.95%)** | **85.53%** | **71.82%** |

---

## 4. 향후 고도화 로드맵

1. **다중 발행일 독립 검증**: 고정된 `current` 6개 피처 모델을 미사용 후속 발행일에 적용해 실제 오류 Recall 및 정상 제외율을 검증
2. **재학습 및 임계값 갱신**: 다중 발행일 라벨이 축적되면 `python -m news_pipeline.filtering train`으로 모델과 임계값을 재고정 (`lead_similarity_mean`, `is_video_url` 등 추가 후보 재검증 포함)
