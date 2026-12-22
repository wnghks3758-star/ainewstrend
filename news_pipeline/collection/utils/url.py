"""URL normalization and deterministic Google discovery identities."""

import json
import re
import unicodedata
from urllib.parse import unquote_plus, urlsplit


def normalize_url(value):
    if not isinstance(value, str):
        return None
    try:
        parts = urlsplit(value.strip())
        port = parts.port
    except ValueError:
        return None
    if parts.scheme not in ('http', 'https') or not parts.hostname or parts.username is not None:
        return None
    if re.search(r'[\s\\]', parts.hostname):
        return None
    if port in (None, 80 if parts.scheme == 'http' else 443):
        host = parts.hostname
        netloc = f'[{host}]' if ':' in host else host
    else:
        netloc = parts.netloc.lower()

    # 값과 순서가 의미 있는 원문 쿼리는 그대로 두고 확인된 추적 파라미터만 뺍니다.
    query = []
    for field in parts.query.split('&'):
        key = unquote_plus(field.partition('=')[0]).lower()
        if not key.startswith('utm_') and key not in ('fbclid', 'gclid', 'msclkid'):
            query.append(field)
    return parts._replace(netloc=netloc, path=parts.path or '/', query='&'.join(query), fragment='').geturl()


def normalized_text(value):
    return re.sub(r"[\W_]+", "", unicodedata.normalize("NFKC", value).casefold())


def google_dedup_key(timestamp, publisher, title, link):
    if not all(isinstance(v, str) and v.strip() for v in (timestamp, publisher, title)):
        return json.dumps(['link', link], ensure_ascii=False)
    publisher = ' '.join(publisher.split())
    title = ' '.join(title.split())
    title = re.sub(r'\s+-\s+' + re.escape(publisher) + r'$', '', title, flags=re.IGNORECASE)
    publisher, title = normalized_text(publisher), normalized_text(title)
    if not publisher or not title:
        return json.dumps(['link', link], ensure_ascii=False)
    return json.dumps(['metadata', timestamp, publisher, title], ensure_ascii=False)
