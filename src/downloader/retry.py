"""重试策略：指数退避 + 抖动 + 按异常类型决定是否重试。

可选依赖：不强制用 tenacity，这里实现一个精简但完整的最小版本，
让核心包保持零业务依赖。若后续需要更复杂策略，可平滑替换为 tenacity。
"""
from __future__ import annotations

import random
import time
from dataclasses import dataclass, field
from typing import Any, Callable


@dataclass
class RetryPolicy:
    max_attempts: int = 3
    base_delay: float = 1.0
    max_delay: float = 30.0
    jitter: float = 0.3
    backoff: str = "exponential"  # "exponential" | "fixed"
    retry_on: tuple = (Exception,)
    do_not_retry_on: tuple = ()

    def delay(self, attempt: int) -> float:
        """第 attempt 次失败后、下一次重试前等待的秒数（attempt 从 1 开始）。"""
        if self.backoff == "fixed":
            d = self.base_delay
        else:
            d = self.base_delay * (2 ** (attempt - 1))
        d = min(d, self.max_delay)
        if self.jitter > 0:
            d += random.uniform(0, self.jitter)
        return d

    def should_retry(self, exc: BaseException) -> bool:
        if isinstance(exc, self.do_not_retry_on):
            return False
        return isinstance(exc, self.retry_on)


def retry_call(fn: Callable[[], Any], policy: RetryPolicy) -> Any:
    """执行 fn，失败时按 policy 重试；超出重试次数则抛出最后一次异常。"""
    last: BaseException | None = None
    for attempt in range(1, policy.max_attempts + 1):
        try:
            return fn()
        except Exception as e:  # noqa: BLE001
            last = e
            if attempt >= policy.max_attempts or not policy.should_retry(e):
                raise
            time.sleep(policy.delay(attempt))
    raise last  # type: ignore[misc]


def is_retryable(exc: BaseException, policy: RetryPolicy) -> bool:
    return policy.should_retry(exc)
