"""수동 수집과 재시도에서 Diffbot 대기열을 처리합니다."""

from concurrent.futures import ThreadPoolExecutor
from threading import Event

from .. import storage
from ..tasks.diffbot import process_bodies


def drain_queue(worker, upstream_done, stop):
    failures = 0
    while not stop.is_set():
        # 앞 단계 종료를 관측한 뒤에도 한 번 처리해 마지막 커밋을 놓치지 않습니다.
        final_pass = upstream_done.is_set()
        failures += worker() or 0
        if final_pass:
            break
        stop.wait(1)
    return failures


def process_pending(data, token, *, collect=None):
    """수동 수집·재시도에서 본문 대기열을 끝까지 처리합니다."""
    with storage.connect(data):
        pass
    collecting_done = Event()
    stop = Event()

    if collect is None:
        collecting_done.set()
    with ThreadPoolExecutor(max_workers=1, thread_name_prefix='collection') as workers:
        body = workers.submit(drain_queue, lambda: process_bodies(data, token, stop), collecting_done, stop)
        try:
            failures = collect() if collect is not None else 0
            collecting_done.set()
            return failures + body.result()
        finally:
            stop.set()
