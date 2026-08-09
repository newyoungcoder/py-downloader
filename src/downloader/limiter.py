"""限速：按 key（数据源或 rate_key）强制两次调用之间的最小间隔，防 burst。

线程安全：多个并发 worker 共享同一个 RateLimiter 实例。
"""
from __future__ import annotations

import random
import threading
import time


class RateLimiter:
    def __init__(self) -> None:
        self._last: dict[str, float] = {}
        self._lock = threading.Lock()

    def wait(self, key: str, min_interval: float, max_interval: float | None = None) -> None:
        """等待直到距上一次 key 调用至少 min_interval ~ max_interval 秒。"""
        if min_interval <= 0:
            return
        hi = max_interval if (max_interval and max_interval > min_interval) else min_interval
        with self._lock:
            now = time.monotonic()
            last = self._last.get(key, 0.0)
            gap = random.uniform(min_interval, hi)
            wait = gap - (now - last)
            if wait > 0:
                time.sleep(wait)
            self._last[key] = time.monotonic()

    def reset(self, key: str) -> None:
        with self._lock:
            self._last.pop(key, None)
