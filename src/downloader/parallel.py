"""计算型并行组件：与抓取流水线（Downloader）正交的纯并发脚手架。

run_parallel(worker, items, ...)：
- 把 items 交给 worker 逐个处理，worker(item) -> value
- mode: "serial" | "thread" | "process"
- process 模式：spawn + 单任务超时自动重建池（复用 ProcessRunner 的挂死处理）
- Ctrl+C：清理（进程模式立即 terminate 池）后重新抛出 KeyboardInterrupt
- should_abort：每轮轮询的可选回调，返回 True 则停止提交并返回已完成部分（不抛异常）
- 结果按提交顺序对齐：list[ParallelOutcome(index, ok, value|None, error)]
- on_result：每项完成回调（进度 / 日志 / 流式消费）

并发任务约定（防死锁 / 卡住，写新任务前对照）：
1. worker 必须是模块顶层函数，输入输出均可 pickle（process 模式）
2. 连接 / 锁 / Session / 模型等不可 pickle 对象，在 process_init 里于子进程内初始化，
   不要传进任务
3. worker 内禁止再建池 / join 线程 / 直接落盘（副作用收回主进程）
4. 需要防挂死就配 per_item_timeout；线程模式下 time.sleep 等阻塞不可打断
5. 大结果集用 on_result 流式消费，不要攒 list
6. 先串行跑通，再上 process
"""
from __future__ import annotations

from concurrent.futures import ThreadPoolExecutor, TimeoutError as FuturesTimeoutError, as_completed
from dataclasses import dataclass
from functools import partial
from typing import Any, Callable, Sequence

from .executors import ProcessRunner, run_with_timeout


@dataclass
class ParallelOutcome:
    """单个任务的计算结果（按 index 对齐输入顺序）。"""
    index: int
    ok: bool
    value: Any = None
    error: str = ""


def run_parallel(
    worker: Callable[[Any], Any],
    items: Sequence[Any],
    *,
    mode: str = "thread",          # "serial" | "thread" | "process"
    workers: int = 4,
    per_item_timeout: float | None = None,
    on_result: Callable[[ParallelOutcome], None] | None = None,
    description: str = "",
    process_init: Callable[..., None] | None = None,
    process_initargs: tuple = (),
    should_abort: Callable[[], bool] | None = None,
    on_pool_created: Callable[[Any], None] | None = None,
) -> list[ParallelOutcome]:
    mode = (mode or "thread").lower()
    if mode == "process":
        return _run_process(
            worker, items,
            workers=workers,
            per_item_timeout=per_item_timeout,
            on_result=on_result,
            description=description,
            process_init=process_init,
            process_initargs=process_initargs,
            should_abort=should_abort,
            on_pool_created=on_pool_created,
        )
    if mode == "serial":
        return _run_serial(
            worker, items,
            per_item_timeout=per_item_timeout,
            on_result=on_result,
            should_abort=should_abort,
        )
    return _run_thread(
        worker, items,
        workers=workers,
        per_item_timeout=per_item_timeout,
        on_result=on_result,
        should_abort=should_abort,
    )


def _emit(outcome: ParallelOutcome, on_result: Callable[[ParallelOutcome], None] | None) -> None:
    if on_result:
        on_result(outcome)


def _run_serial(
    worker: Callable[[Any], Any],
    items: Sequence[Any],
    *,
    per_item_timeout: float | None,
    on_result: Callable[[ParallelOutcome], None] | None,
    should_abort: Callable[[], bool] | None,
) -> list[ParallelOutcome]:
    outcomes: list[ParallelOutcome] = []
    for i, item in enumerate(items):
        if should_abort and should_abort():
            break
        if per_item_timeout:
            try:
                value = run_with_timeout(lambda it=item: worker(it), per_item_timeout, label=f"item[{i}]")
                outcome = ParallelOutcome(i, True, value=value)
            except TimeoutError:
                outcome = ParallelOutcome(i, False, error="单任务超时")
            except Exception as e:  # noqa: BLE001
                outcome = ParallelOutcome(i, False, error=str(e))
        else:
            try:
                outcome = ParallelOutcome(i, True, value=worker(item))
            except Exception as e:  # noqa: BLE001
                outcome = ParallelOutcome(i, False, error=str(e))
        outcomes.append(outcome)
        _emit(outcome, on_result)
    # 按提交顺序对齐（中断时缺失项标记"未完成"）
    by_index = {o.index: o for o in outcomes}
    return [by_index.get(i, ParallelOutcome(i, False, error="未完成")) for i in range(len(items))]


def _run_thread(
    worker: Callable[[Any], Any],
    items: Sequence[Any],
    *,
    workers: int,
    per_item_timeout: float | None,
    on_result: Callable[[ParallelOutcome], None] | None,
    should_abort: Callable[[], bool] | None,
) -> list[ParallelOutcome]:
    outcomes: list[ParallelOutcome] = []
    with ThreadPoolExecutor(max_workers=max(1, int(workers)), thread_name_prefix="dl_par_") as ex:
        pending = {ex.submit(worker, item): i for i, item in enumerate(items)}
        try:
            while pending:
                if should_abort and should_abort():
                    for f in pending:
                        f.cancel()
                    break
                try:
                    for fut in as_completed(pending, timeout=0.2):
                        if should_abort and should_abort():
                            for f in pending:
                                f.cancel()
                            break
                        i = pending.pop(fut)
                        try:
                            value = fut.result(timeout=per_item_timeout)
                            outcome = ParallelOutcome(i, True, value=value)
                        except FuturesTimeoutError:
                            outcome = ParallelOutcome(i, False, error="单任务超时")
                        except Exception as e:  # noqa: BLE001
                            outcome = ParallelOutcome(i, False, error=str(e))
                        outcomes.append(outcome)
                        _emit(outcome, on_result)
                    else:
                        continue  # 全部完成
                    break  # 内层 abort 触发
                except (TimeoutError, FuturesTimeoutError):
                    continue  # 0.2s 内无完成 → 回到 while 检查 should_abort
        except KeyboardInterrupt:
            for f in pending:
                f.cancel()
            raise
    # 按提交顺序对齐（线程模式按完成顺序收集）
    by_index = {o.index: o for o in outcomes}
    return [by_index.get(i, ParallelOutcome(i, False, error="未完成")) for i in range(len(items))]


def _wrapped_worker(worker: Callable[[Any], Any], pair: tuple[int, Any]) -> tuple[int, Any]:
    """模块顶层包装（可 pickle）：拆包 (index, item) → (index, worker(item))。"""
    i, item = pair
    return (i, worker(item))


def _run_process(
    worker: Callable[[Any], Any],
    items: Sequence[Any],
    *,
    workers: int,
    per_item_timeout: float | None,
    on_result: Callable[[ParallelOutcome], None] | None,
    description: str,
    process_init: Callable[..., None] | None,
    process_initargs: tuple,
    should_abort: Callable[[], bool] | None,
    on_pool_created: Callable[[Any], None] | None,
) -> list[ParallelOutcome]:
    pairs = [(i, item) for i, item in enumerate(items)]
    collected: list[ParallelOutcome] = []

    def _on_pair(res: Any) -> None:
        if isinstance(res, ParallelOutcome):  # 超时 / 错误工厂直接产出 outcome
            outcome = res
        else:
            i, value = res
            outcome = ParallelOutcome(i, True, value=value)
        collected.append(outcome)
        _emit(outcome, on_result)

    runner = ProcessRunner(
        partial(_wrapped_worker, worker),  # partial 可 pickle（worker 须模块顶层函数）
        workers=workers,
        per_task_timeout=per_item_timeout or 60.0,
        init=process_init,
        initargs=process_initargs,
        timeout_result=lambda task: ParallelOutcome(index=task[0], ok=False, error="单任务超时"),
        error_result=lambda task, exc: ParallelOutcome(index=task[0], ok=False, error=str(exc)),
        should_abort=should_abort,
        on_pool_created=on_pool_created,
    )
    runner.run(pairs, on_result=_on_pair)

    # 按提交顺序对齐；未完成的项（中断 / 超时重建池丢弃）标记失败
    by_index = {o.index: o for o in collected}
    return [
        by_index.get(i, ParallelOutcome(i, False, error="未完成（中断或超时重建池丢弃）"))
        for i in range(len(items))
    ]
