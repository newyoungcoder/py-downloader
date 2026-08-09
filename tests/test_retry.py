import time

import pytest

from downloader.retry import RetryPolicy, retry_call


def test_retry_success_on_second_attempt():
    calls = {"n": 0}

    def flaky():
        calls["n"] += 1
        if calls["n"] < 2:
            raise ConnectionError("boom")
        return "ok"

    assert retry_call(flaky, RetryPolicy(max_attempts=3, base_delay=0.01, jitter=0)) == "ok"
    assert calls["n"] == 2


def test_retry_gives_up_after_max_attempts():
    def always_fail():
        raise ValueError("x")

    with pytest.raises(ValueError):
        retry_call(always_fail, RetryPolicy(max_attempts=2, base_delay=0.01, jitter=0))


def test_retry_not_on_do_not_retry():
    calls = {"n": 0}

    def bad():
        calls["n"] += 1
        raise KeyError("no retry")

    policy = RetryPolicy(max_attempts=3, base_delay=0.01, jitter=0, do_not_retry_on=(KeyError,))
    with pytest.raises(KeyError):
        retry_call(bad, policy)
    assert calls["n"] == 1


def test_delay_grows_exponentially():
    p = RetryPolicy(base_delay=1.0, max_delay=10.0, jitter=0)
    d1 = p.delay(1)
    d2 = p.delay(2)
    d3 = p.delay(3)
    assert d1 == 1.0
    assert d2 == 2.0
    assert d3 == 4.0
    assert p.delay(10) == 10.0  # capped
