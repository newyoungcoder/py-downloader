"""任务模型：只描述"做什么"，不关心"怎么跑"。

引擎消费 FetchTask，通过 SourceRegistry 拿到 fetch 实现，通过 task 上的
validate / repair / retry / rate_key / timeout 等参数决定如何执行。
"""
from __future__ import annotations

from dataclasses import dataclass, field
from enum import Enum
from typing import TYPE_CHECKING, Any, Callable

if TYPE_CHECKING:  # 仅在类型检查时导入，避免运行时循环依赖
    from .repair import RepairFn
    from .retry import RetryPolicy
    from .validate import ValidatePolicy, Validator


class TaskStatus(str, Enum):
    """任务的最终状态。"""
    DONE = "done"
    SKIPPED = "skipped"
    FAILED = "failed"
    TIMEOUT = "timeout"
    UNREACHABLE = "unreachable"


@dataclass
class FetchCtx:
    """单次拉取的上下文，透传给 fetch / save / validate / repair。"""
    task_id: str
    source: str
    attempt: int
    params: dict = field(default_factory=dict)

    @property
    def label(self) -> str:
        return f"{self.task_id}@{self.source}"

    def get(self, key: str, default: Any = None) -> Any:
        return self.params.get(key, default)


SaveFn = Callable[[Any, FetchCtx], Any]


@dataclass
class FetchTask:
    """一个下载任务。

    - id：稳定唯一 ID，作为断点续跑 / 失败清单的 key。
    - sources：多数据源能力链（有序）。为空时使用 SourceRegistry 的默认源。
    - fetch 实现由 SourceRegistry 提供（source.fetch(task, ctx)），不在任务里。
    - save / validate / repair：全部可选，默认不做。
    """
    id: str
    sources: tuple[str, ...] = ()
    params: dict = field(default_factory=dict)
    save: SaveFn | None = None
    validate: "Validator | None" = None
    repair: "RepairFn | None" = None
    validate_policy: "ValidatePolicy | None" = None
    retry: "RetryPolicy | None" = None
    rate_key: str | None = None
    timeout: float | None = None


@dataclass
class FetchResult:
    """单个任务的执行结果。"""
    task_id: str
    status: TaskStatus
    source: str | None = None
    message: str = ""
    attempts: int = 0
    detail: str = ""

    @property
    def ok(self) -> bool:
        return self.status in (TaskStatus.DONE, TaskStatus.SKIPPED)

    def __str__(self) -> str:
        return f"{self.task_id}: {self.status.value} ({self.message})"
