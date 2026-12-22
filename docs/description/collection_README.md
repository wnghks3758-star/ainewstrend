# 뉴스 수집과 보관

## 수집 설정

| 수집원 | 검색 방식 |
| --- | --- |
| Google News RSS | 지역별 `when:1h` 검색. 한국 `AI OR 인공지능`, 미국 `AI`, 홍콩 `AI OR 人工智能`, 대만 `AI OR 人工智慧` |
| NewsAPI | 한국 시간 대상일을 UTC 범위로 변환해 `AI` 기사 검색. 영어·중국어, 최신순, 페이지당 100개, 최대 100페이지 |

RSS 두 지역 묶음의 30분 주기는 한 시간짜리 RSS 조회 범위가 겹치도록 설정했습니다. 스케줄러가 꺼져 있던 시간에 놓친 RSS 결과는 자동으로 복구하지 않습니다. NewsAPI는 `--date`로 과거 날짜를 다시 수집할 수 있습니다.

## 처리 흐름

1. `python -m news_pipeline.collection rss`와 `newsapi` 하위 명령은 RSS 지역별 응답과 NewsAPI 페이지를 받을 때마다 SQLite에 저장합니다. `tasks/ingest.py`가 HTTP 요청과 목록 파싱을 맡으며, 발견 기록은 수집원·지역/언어별로 보존합니다.
2. Google 발견은 `(published_at_kst, norm(publisher), clean_norm_title(title, publisher))`를 JSON 배열 문자열로 직렬화한 `dedup_key`로 묶습니다. 제목은 공백을 합치고 대소문자를 무시해 마지막 ` - <publisher>`를 제거합니다. 이후 제목과 매체에 NFKC, casefold, `re.sub(r"[\W_]+", "", s)`를 적용합니다. 시각·매체·제목 중 하나라도 비어 있으면 정확히 같은 Google 링크를 키로 사용합니다. 다른 지역이나 겹치는 RSS 조회에 같은 키가 있으면 완료 기사 연결을 재사용하거나 같은 처리·재시도 상태를 따릅니다.
3. `tasks/diffbot.py`는 Google 링크를 `https://api.diffbot.com/v3/article`에 직접 전달합니다. 응답의 `resolvedPageUrl` 또는 `pageUrl`을 `utils/url.py`의 `normalize_url`로 정규화해 추적 파라미터·프래그먼트를 제거합니다. 유효하지 않은 URL이나 `news.google.com`은 `ProviderError`로 보류합니다. 정규 URL이 같은 NewsAPI·Google 기사나 기존 Parquet 기사는 하나로 합치고 `in_newsapi`·`in_google_news`를 보존합니다. 발행 시각은 목록을 우선하고 없으면 Diffbot 응답을 사용하며, 기존 보관본이 있으면 그 발행일을 유지합니다. 시각이 끝내 없으면 SQLite에 보류합니다.
4. 총괄 프로세스는 한국 시간 00:05에 일일 보관 작업을 시작합니다. 작업은 **오늘보다 앞선 발행일**의 완료 기사를 `data/date=YYYY-MM-DD/articles.parquet`에 보관합니다. 지난 발행일 기사가 늦게 완료되면 다음 보관 시 원래 발행일 파일에 원문 URL 기준으로 합칩니다. 새 파일의 행 수와 URL 중복 여부를 확인한 뒤 기존 파일을 교체하고 SQLite 본문을 지웁니다.

`python -m news_pipeline.collection schedule`은 시각과 SQLite 대기열을 약 2초마다 확인해 같은 패키지의 작업 명령을 자식 프로세스로 실행합니다. 목록 수집은 일정에 맞춰 실행합니다. Diffbot은 최대 20개 요청 단위로 실행합니다. 정기 보관 시각에 Diffbot이 실행 중이면 해당 묶음 뒤에 보관을 시작합니다. 보관이 시작되지 못하거나 실패하면 총괄 프로세스가 실행 중인 동안 재시도하고, 성공한 회차는 SQLite에 기록합니다.

`rss`와 `newsapi`는 목록 수집을 실행합니다. `diffbot`은 한 묶음을 처리하고, `retry`는 기존 대기열에서 당장 처리할 수 있는 항목을 처리합니다. 수동 Parquet 보관은 `archive`로 실행합니다. 별도 Google URL 디코딩 작업과 라이브러리는 사용하지 않습니다.

## SQLite에 남는 데이터

| 테이블 | 역할 |
| --- | --- |
| `discoveries` | 수집원·지역/언어·발견 링크의 조합. `dedup_key`는 Google 중복 키, `article_url`은 연결이 끝난 정규 URL. 기존 `resolved_url` 열은 호환성용으로만 유지 |
| `articles` | 원문 URL이 기본 키. 보관 전 본문, 발행 시각, 두 수집원의 발견 여부, 본문 재시도와 보관 상태 |
| `collection_runs` | 수집원과 범위별 목록 수집 결과·오류와 정기 보관 완료 회차, 최근 30일 보관 |
| `collection_cooldowns` | Diffbot 인증·요청 한도 오류 이후 다음 요청 가능 시각 |

NewsAPI는 연속 페이지 요청 사이에 1초 간격을 둡니다. HTTP 오류에는 JSON의 `message` 또는 `error`를 짧게 포함합니다. 본문 수집이 실패하면 해당 항목을 30분 뒤 재시도하며, Google 항목은 같은 중복 키 전체에 재시도 시각을 적용합니다. Diffbot이 인증 또는 요청 한도 오류를 반환하면 새 본문 요청도 30분간 보류합니다.

작업 프로세스는 같은 `collection.sqlite3`의 대기열을 사용합니다. 기존 DB를 열면 필요한 열과 인덱스를 추가하고 Google 중복 키를 채웁니다. 기존 `resolved_url` 값과 이전 쿨다운 행이 남아 있어도 새 흐름에서는 사용하지 않습니다. `scheduler-lock.sqlite3`는 데이터 폴더별로 총괄을 하나만 실행하게 하고, `worker-lock.sqlite3`는 본문 처리와 Parquet 파일 교체를 한 번에 한 작업만 수행하게 합니다.

보관 완료 기사의 URL과 출처는 **한국 시간 오늘을 포함한 최근 7개 발행일**만 SQLite에 남깁니다. 이전 기사가 다시 발견되면 정규 URL로 기존 발행일 Parquet을 조회하고, 필요하면 다른 날짜의 보관본도 확인합니다. NewsAPI의 정규 URL이 이미 보관돼 있으면 본문 요청을 생략합니다. Google은 캐시에 중복 키가 없으면 Diffbot 요청으로 정규 URL을 확인한 뒤 기존 보관본에 출처만 합칩니다. 본문·발행일 미확인 기사와 보관 실패 기사는 정리 대상에서 제외합니다.

## Parquet 열

`data/date=YYYY-MM-DD/articles.parquet`에는 해당 한국 시간 발행일의 기사를 원문 URL당 한 행으로 저장합니다. 다음 자료형은 DuckDB에서 조회할 때의 기준입니다.

| 열 | 자료형 | 설명 |
| --- | --- | --- |
| `url` | `VARCHAR` | 정규화한 원문 기사 URL. 같은 기사를 합칠 때 사용하는 키 |
| `title` | `VARCHAR` | 기사 제목. Diffbot이 제목을 반환하면 그 값을 사용하고, 없으면 수집 목록의 값을 사용 |
| `publisher` | `VARCHAR` | 기사 발행 매체. Diffbot이 매체명을 반환하면 그 값을 사용하고, 없으면 수집 목록의 값을 사용 |
| `published_at_kst` | `VARCHAR` | 한국 시간 기준 발행 시각을 ISO 8601 문자열로 저장. 예시 `2026-12-03T11:30:00+09:00` |
| `body` | `VARCHAR` | Diffbot으로 확보한 기사 본문. 본문이 있는 기사만 보관 |
| `categories_json` | `VARCHAR` | Diffbot이 반환한 기사 분류를 담은 JSON 문자열. 값이 없으면 `[]` |
| `tags_json` | `VARCHAR` | Diffbot이 반환한 기사 태그를 담은 JSON 문자열. 값이 없으면 `[]` |
| `in_newsapi` | `BOOLEAN` | NewsAPI에서 발견한 적이 있으면 `true` |
| `in_google_news` | `BOOLEAN` | Google News에서 발견한 적이 있으면 `true` |
| `date` | `DATE` | `hive_partitioning=true`로 조회할 때 `date=YYYY-MM-DD` 폴더 이름에서 읽는 한국 시간 기준 발행일 |

## Parquet 조회

`in_newsapi`와 `in_google_news`는 불리언 컬럼입니다. 두 수집원에 모두 나온 기사만 조회하려면 아래처럼 필터링합니다. `date`는 한국 시간 기준 발행일 폴더에서 읽습니다. [DuckDB Hive 파티션](https://duckdb.org/docs/stable/data/partitioning/hive_partitioning)

```sql
SELECT title, publisher, url, published_at_kst
FROM read_parquet('data/date=*/articles.parquet', hive_partitioning=true)
WHERE date BETWEEN DATE '2026-12-01' AND DATE '2026-12-03'
  AND in_newsapi AND in_google_news
  AND title ILIKE '%반도체%'
LIMIT 100;
```
