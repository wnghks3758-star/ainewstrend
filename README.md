# ainewstrend

다국어 AI 뉴스를 자동 수집하고, 수집 오류 기사를 XGBoost 품질 필터로 걸러낸 뒤, **AI 뉴스 트렌드 및 토픽 요약 대시보드**를 생성하는 통합 파이프라인 프로젝트입니다.

---

## 프로젝트 목적 및 파이프라인

```text
[1단계: 수집·보관]                    [2단계: 품질 필터링]                    [3단계: 트렌드·토픽 대시보드]
Google News RSS (한·미·홍콩·대만)  →  임베딩 + 텍스트 피처 추출            →  정제 코퍼스 기반 토픽 추출
NewsAPI (영어·중국어)                  XGBoost 이진 분류 (오류 기사 탐지)     트렌드 변화 요약 및 대시보드 생성
Diffbot 본문 추출 · SQLite · Parquet   Recall 우선(정상 제외 2~5% 허용)
                                       오류 판정 기사 보관·분석에서 제외
```

| 단계 | 역할 | 현재 상태 | 상세 문서 |
| --- | --- | --- | --- |
| **1. 수집·보관** | Google News RSS·NewsAPI 목록 수집, Google 메타데이터 중복 제거, Diffbot 본문·정규 URL 확보, KST 발행일별 Parquet 보관 | **구현 완료** (`news_pipeline/collection/`) | [수집·보관 문서](docs/description/collection_README.md) |
| **2. 품질 필터링** | 수집 오류 기사(`unusable`)를 XGBoost로 탐지해 정제 Parquet에서 제외 (Recall 우선, 기본 2% 예산 임계값 `0.230535`) | **구현 완료 · 고정 모델 반영** (`news_pipeline/filtering/`, `models/quality_filter/`) | [품질 필터 문서](docs/description/quality_filter_README.md) |
| **3. 트렌드·토픽 대시보드** | 정제된 AI 뉴스 코퍼스에서 주요 토픽과 트렌드 변화를 요약·시각화하는 대시보드 생성 | **예정** | - |

### 품질 필터링(2단계) 확정 사양

* **고정 모델**: `current` 6개 피처 (`sim_max`, `sim_top3`, `centroid_cosine`, `sentence_count`, `title_non_echo_sentence_trigram_coverage`, `body_characters`), 보정 없음(unweighted) `XGBClassifier` → [models/quality_filter/model.ubj](models/quality_filter/model.ubj)
* **운영 정책**: Recall 우선 기본 임계값 **`0.230535`** (`recall_budget_02`, `--threshold`로 변경 가능). 원본 `data/date=YYYY-MM-DD/articles.parquet`은 유지하고, 정제 기사만 `data/filtered/date=YYYY-MM-DD/articles.parquet`에 저장(판정 상세는 `quality_audit.parquet`에 함께 기록)합니다.
* **향후 계획**: 다중 발행일 독립 검증 후 필요 시 `python -m news_pipeline.filtering train`으로 모델과 임계값을 재고정합니다.

---

## 폴더 구조

```text
news_pipeline/
├── config.py
└── collection/
    ├── __main__.py            # 공통 실행 명령
    ├── tasks/
    │   ├── ingest.py          # RSS·NewsAPI 목록 수집과 적재
    │   ├── diffbot.py         # 기사 연결과 Diffbot 본문 수집
    │   └── archive.py         # 발행일별 Parquet 보관
    ├── orchestration/
    │   ├── schedule.py        # 일정과 대기열 감시, 작업 시작
    │   └── workflow.py        # 본문 처리의 수동 재시도
    ├── storage.py             # SQLite 대기열과 실행 기록
    └── utils/
        ├── url.py             # URL 정규화와 Google 발견 중복 키
        ├── http.py            # 공통 HTTP 요청과 응답 확인
        └── timestamps.py      # 외부 발행 시각을 한국 시간으로 변환
└── filtering/
    ├── __main__.py            # 품질 필터 실행 명령 (filter, train, info)
    ├── features.py            # 6개 품질 피처 추출 (spaCy + OpenAI 임베딩)
    ├── model.py               # 고정 XGBoost 모델 학습·저장·로드·추론
    └── pipeline.py            # 발행일별 Parquet 필터링 및 감사 로그 저장
models/
└── quality_filter/            # 고정 XGBoost 모델(model.ubj)과 메타데이터(metadata.json)
evaluation/                    # 오프라인 품질 평가 및 XGBoost 피처 확장 실험
data/                          # SQLite 대기열, 원본 Parquet, 정제 Parquet(data/filtered/)
docs/                          # 단계별 상세 문서
└── description/
    ├── collection_README.md       # 1단계: 수집·보관 상세
    └── quality_filter_README.md   # 2단계: XGBoost 품질 필터 상세
```

---

## 수집 파이프라인 실행 (1단계)

`ainewstrend` 폴더에서 프로젝트의 `.venv`를 사용합니다. `--show`는 실행 시각만 출력합니다.

```powershell
.\.venv\Scripts\python.exe -m news_pipeline.collection schedule --show
.\.venv\Scripts\python.exe -m news_pipeline.collection schedule
```

스케줄러 기본 시작일은 2027년 1월 1일입니다. 프로세스가 실행 중인 동안 아래 시간을 기준으로 작업을 시작합니다. Windows의 시작 프로그램이나 작업 스케줄러에 자동 등록되지는 않습니다.

시작일 이후에는 총괄 프로세스가 약 2초마다 SQLite를 확인합니다. 당장 처리할 항목이 있으면 Diffbot 작업을 별도 프로세스로 시작합니다. 각 작업은 최대 20개 요청을 처리하고 종료하며, 시작·종료 코드는 총괄 프로세스의 콘솔에 표시됩니다.

Google 발견은 `(published_at_kst, 정규화한 매체, 정규화한 제목)`으로 묶어 중복 Diffbot 요청을 줄입니다. 제목의 마지막 ` - 매체`를 제거하고 공백·유니코드·대소문자·문장부호를 정규화합니다. 필수 메타데이터가 없으면 정확히 같은 Google 링크만 재사용합니다. Google 링크를 Diffbot에 직접 전달하고 `resolvedPageUrl` (없으면 `pageUrl`)을 정규화해 NewsAPI 및 기존 Parquet 기사와 출처를 병합합니다. 정규 URL이 유효하지 않거나 `news.google.com`이면 오류로 보류합니다.

| 한국 시간 | 작업 |
| --- | --- |
| 매시 00분, 30분 | Google RSS 한국·미국 |
| 매시 15분, 45분 | Google RSS 홍콩·대만 |
| 매일 00:05 | 지난 발행일의 기사 Parquet 보관 |
| 매일 04:05 | NewsAPI에서 전날 기사 수집 (`--newsapi-time`으로 변경) |

00:05에 본문 처리 중이면 현재 묶음 직후 보관합니다. 늦게 완료된 기사는 다음 보관 때 원래 발행일의 파일에 합칩니다. 총괄 프로세스가 00:05에 꺼져 있었다면 다음 정기 보관 때 지난 발행일을 함께 처리합니다.

시범 운전에서 기본 시작일을 앞당기려면 `--start-date YYYY-MM-DD`를 사용합니다. 시범용 SQLite와 Parquet이 필요하면 `--data-dir data/pilot`을 함께 지정합니다.

전체 옵션은 `.\.venv\Scripts\python.exe -m news_pipeline.collection --help`로 확인합니다. 총괄도 다음과 같은 개별 명령을 별도 프로세스로 실행합니다.

```powershell
.\.venv\Scripts\python.exe -m news_pipeline.collection rss --countries KR US
.\.venv\Scripts\python.exe -m news_pipeline.collection newsapi --date 2026-12-01
.\.venv\Scripts\python.exe -m news_pipeline.collection diffbot
.\.venv\Scripts\python.exe -m news_pipeline.collection retry
.\.venv\Scripts\python.exe -m news_pipeline.collection archive
```

`rss`와 `newsapi`는 기사 목록을 SQLite에 저장합니다. `diffbot`은 한 묶음을 처리하며, `retry`는 대기열에서 지금 처리 가능한 항목을 처리합니다. NewsAPI 페이지 요청 사이에는 1초 간격을 둡니다.

---

## 품질 필터 파이프라인 실행 (2단계)

원본 보관본(`data/date=YYYY-MM-DD/articles.parquet`)에 고정 XGBoost 모델을 적용해 정제본(`data/filtered/date=YYYY-MM-DD/articles.parquet`)과 점수 기록(`quality_audit.parquet`)을 생성합니다.

```powershell
# 저장된 고정 모델·임계값 메타데이터 확인
.\.venv\Scripts\python.exe -m news_pipeline.filtering info

# 특정 발행일 필터링 (기본 임계값: recall_budget_02 = 0.230535)
.\.venv\Scripts\python.exe -m news_pipeline.filtering filter --date 2026-12-03

# 임계값을 수동 변경해 실행 (예: recall_budget_05 = 0.074245)
.\.venv\Scripts\python.exe -m news_pipeline.filtering filter --date 2026-12-03 --threshold 0.074245

# 평가 코호트로 모델 재학습 및 고정 저장
.\.venv\Scripts\python.exe -m news_pipeline.filtering train
```

---

## 환경 설정

기존 `.env`에 있는 `DIFFBOT_TOKEN`, `NEWSAPI_KEY`, `OPENAI_API_KEY`(품질 필터 임베딩 및 향후 트렌드·토픽 요약 단계용)를 사용합니다. 새 가상환경에서는 아래 명령으로 의존성과 spaCy 모델을 설치합니다.

```powershell
.\.venv\Scripts\python.exe -m pip install -r requirements.txt
.\.venv\Scripts\python.exe -m spacy download en_core_web_sm
```
