"""수집 서비스에서 공통으로 쓰는 HTTP 요청과 응답 검증입니다."""

import requests


class ProviderError(RuntimeError):
    def __init__(self, message, *, stop=False):
        super().__init__(message)
        self.stop = stop


def fetch(session, provider, endpoint, *, params, headers=None):
    try:
        response = session.get(endpoint, params=params, headers=headers, timeout=(5, 30), allow_redirects=False)
    except requests.RequestException as exc:
        raise ProviderError(f'{provider} 연결 실패 ({type(exc).__name__})') from None
    if response.status_code != 200:
        detail = ''
        try:
            payload = response.json()
            if isinstance(payload, dict):
                message = payload.get('message') or payload.get('error')
                if isinstance(message, dict):
                    message = message.get('message') or message.get('type')
                if message:
                    detail = ': ' + ' '.join(str(message).split())[:240]
        except ValueError:
            pass
        raise ProviderError(
            f'{provider} HTTP {response.status_code}{detail}',
            stop=response.status_code in (401, 403, 429),
        )
    return response


def response_json(response, provider):
    try:
        data = response.json()
    except ValueError:
        raise ProviderError(f'{provider} JSON 응답을 읽을 수 없습니다.') from None
    if not isinstance(data, dict):
        raise ProviderError(f'{provider} 응답 형식이 올바르지 않습니다.')
    return data
