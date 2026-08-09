"""进程模式（Windows spawn）：worker 必须是模块顶层函数，任务必须可 pickle。

数据源实现注册为顶层函数（通过 init 在每个 worker 里重建 SourceRegistry 的
全局引用），任务只传 id / sources / params —— 与 market-data kline 的
_process 顶层函数模式一致。
"""
import time

import pytest

from downloader import FetchResult, FetchTask, TaskStatus

_GLOBAL_SOURCES = None


def _init_process(worker_init_state: str) -> None:
    """在每个 worker 进程里执行：重建数据源（模拟 baostock login 等初始化）。"""
    from downloader import SourceRegistry

    global _GLOBAL_SOURCES
    _GLOBAL_SOURCES = SourceRegistry()
    _GLOBAL_SOURCES.add("em", lambda task, ctx: {"code": task.params["code"], "init": worker_init_state})


def _process_worker(task: FetchTask) -> FetchResult:
    """模块顶层 worker（可 pickle）。返回 FetchResult。"""
    from downloader import FetchCtx

    assert _GLOBAL_SOURCES is not None
    src = _GLOBAL_SOURCES.resolve_chain(task)[0]
    data = src.fetch(task, FetchCtx(task.id, src.id, 1, task.params))
    return FetchResult(task.id, TaskStatus.DONE, source=src.id, message=str(data))


def test_process_runner_direct():
    from downloader.executors import ProcessRunner

    tasks = [FetchTask(id=f"t{i}", sources=("em",), params={"code": f"{i:06d}"}) for i in range(4)]
    runner = ProcessRunner(
        _process_worker,
        workers=2,
        per_task_timeout=30.0,
        init=_init_process,
        initargs=("producer",),
    )
    results: list[FetchResult] = []
    runner.run(tasks, on_result=results.append)
    assert len(results) == 4
    for r in results:
        assert r.status == TaskStatus.DONE
        assert r.source == "em"


def test_engine_process_mode():
    """Downloader(mode='process', process_worker=...) 全引擎流程：报告/进度/结果收集。"""
    from downloader.engine import Downloader

    tasks = [FetchTask(id=f"t{i}", sources=("em",), params={"code": f"{i:06d}"}) for i in range(4)]
    dl = Downloader(
        mode="process",
        workers=2,
        per_task_timeout=30.0,
        process_worker=_process_worker,
        process_init=_init_process,
        process_initargs=("engine",),
        progress=False,
    )
    try:
        report = dl.run(tasks, resume=False)
    finally:
        dl.close()
    assert report.counts["done"] == 4
    assert len(report.results) == 4


def test_engine_process_requires_worker():
    from downloader.engine import Downloader

    try:
        Downloader(mode="process", process_worker=None)
    except ValueError as e:
        assert "process_worker" in str(e)
    else:
        pytest.fail("应要求提供 process_worker")
