"""数据源：一种"拉取实现" + 它自己的限速 / 健康状态。

数据源由使用方注册（注册任意可调用实现），引擎不知道具体数据源是什么。
多数据源能力链按任务声明的顺序解析，引擎会跳过当前不健康的源。
"""
from __future__ import annotations

import threading
from dataclasses import dataclass, field
from typing import TYPE_CHECKING, Any, Callable

if TYPE_CHECKING:
    from .task import FetchCtx, FetchTask

SourceFetch = Callable[["FetchTask", "FetchCtx"], Any]


@dataclass
class Source:
    id: str
    fetch: SourceFetch
    rate_key: str | None = None
    min_interval: float = 0.0
    max_interval: float = 0.0
    max_consecutive_fail: int = 5
    healthy: bool = True
    consecutive_fail: int = 0
    _lock: threading.Lock = field(default_factory=threading.Lock)

    def mark_fail(self) -> None:
        with self._lock:
            self.consecutive_fail += 1
            if self.consecutive_fail >= self.max_consecutive_fail:
                self.healthy = False

    def mark_success(self) -> None:
        with self._lock:
            self.consecutive_fail = 0
            self.healthy = True


class SourceRegistry:
    """数据源注册表：task.sources 里的名字 → Source 实现。"""

    def __init__(self, default_source: str | None = None) -> None:
        self._sources: dict[str, Source] = {}
        self.default_source = default_source

    def register(self, source: Source) -> Source:
        self._sources[source.id] = source
        if self.default_source is None:
            self.default_source = source.id
        return source

    def add(
        self,
        source_id: str,
        fetch: SourceFetch,
        *,
        rate_key: str | None = None,
        min_interval: float = 0.0,
        max_interval: float = 0.0,
        max_consecutive_fail: int = 5,
    ) -> Source:
        return self.register(
            Source(
                id=source_id,
                fetch=fetch,
                rate_key=rate_key,
                min_interval=min_interval,
                max_interval=max_interval,
                max_consecutive_fail=max_consecutive_fail,
            )
        )

    def get(self, source_id: str) -> Source | None:
        return self._sources.get(source_id)

    def resolve_chain(self, task: "FetchTask") -> list[Source]:
        """把任务声明的 sources（或默认源）解析为已注册的 Source 列表（去重、跳过未注册）。"""
        ids = list(task.sources) if task.sources else ([self.default_source] if self.default_source else [])
        out: list[Source] = []
        seen: set[str] = set()
        for sid in ids:
            if sid in seen:
                continue
            seen.add(sid)
            src = self._sources.get(sid)
            if src is None:
                continue
            out.append(src)
        return out
