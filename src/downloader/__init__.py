"""py-downloader：通用并发下载框架。

用法示例：
    from downloader import Downloader, SourceRegistry, FetchTask
    from downloader.validate import expect_not_empty

    registry = SourceRegistry()
    registry.add("em", lambda task, ctx: {...})

    report = Downloader(registry, mode="thread", workers=4).run([
        FetchTask(id="600000", sources=("em",), validate=expect_not_empty()),
    ])
    print(report.summarize())
"""
from __future__ import annotations

from .checkpoint import CheckpointStore
from .engine import Downloader
from .executors import ProcessRunner, SerialRunner, ThreadRunner, run_with_timeout
from .limiter import RateLimiter
from .parallel import ParallelOutcome, run_parallel
from .report import RunReport
from .retry import RetryPolicy, retry_call
from .source import Source, SourceRegistry
from .store import (
    atomic_write_bytes,
    atomic_write_json,
    atomic_write_text,
    ensure_dir,
    read_json,
)
from .task import FetchCtx, FetchResult, FetchTask, TaskStatus

__version__ = "0.1.0"

__all__ = [
    "Downloader",
    "CheckpointStore",
    "Source",
    "SourceRegistry",
    "FetchTask",
    "FetchCtx",
    "FetchResult",
    "TaskStatus",
    "RetryPolicy",
    "retry_call",
    "RateLimiter",
    "RunReport",
    "run_parallel",
    "ParallelOutcome",
    "SerialRunner",
    "ThreadRunner",
    "ProcessRunner",
    "run_with_timeout",
    "atomic_write_bytes",
    "atomic_write_text",
    "atomic_write_json",
    "ensure_dir",
    "read_json",
]
