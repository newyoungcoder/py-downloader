import time

from downloader.limiter import RateLimiter


def test_limiter_enforces_min_interval():
    limiter = RateLimiter()
    limiter.wait("sina", 0.15, 0.15)  # 首次调用无需等待
    t1 = time.monotonic()
    limiter.wait("sina", 0.15, 0.15)  # 第二次必须距上次至少 0.15s
    elapsed = time.monotonic() - t1
    assert elapsed >= 0.15 - 0.05  # 容差


def test_limiter_different_keys_independent():
    limiter = RateLimiter()
    t0 = time.monotonic()
    limiter.wait("a", 0.2, 0.2)
    limiter.wait("b", 0.2, 0.2)  # 不同 key，不应等待
    assert time.monotonic() - t0 < 0.2
