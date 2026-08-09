"""运行汇报：进度 / 统计 / 失败清单。"""
from __future__ import annotations

from collections import Counter
from typing import Iterable

from .task import FetchResult, TaskStatus


class RunReport:
    def __init__(self) -> None:
        self.results: list[FetchResult] = []
        self.failures: list[FetchResult] = []

    def add(self, res: FetchResult) -> None:
        self.results.append(res)
        if not res.ok:
            self.failures.append(res)

    @property
    def counts(self) -> Counter[str]:
        return Counter(r.status.value for r in self.results)

    def summarize(self) -> str:
        parts = [f"{k}={v}" for k, v in sorted(self.counts.items())]
        return ", ".join(parts) if parts else "empty"

    def failed_ids(self) -> list[str]:
        return [r.task_id for r in self.failures]

    def failed_listing(self, limit: int | None = None) -> list[FetchResult]:
        return self.failures if limit is None else self.failures[:limit]


def write_failure_list(path, failures: Iterable[FetchResult], encoding: str = "utf-8") -> None:
    """把失败任务 ID 写入文件（一行一个）。"""
    from .store import atomic_write_text

    lines = "\n".join(r.task_id for r in failures) + "\n"
    atomic_write_text(path, lines, encoding=encoding)
