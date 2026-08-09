"""执行器：串行 / 线程 / 进程三种并发模式，统一 on_result 回调。

- serial  ：逐个执行。为保证"卡死的调用不拖死整批"，每个任务套一层
            daemon 线程 + 超时（超时后任务判 timeout，线程放后台自生自灭）。
- thread  ：ThreadPoolExecutor，有界并发 + 每任务超时（future.result(timeout=)）。
- process ：ProcessPoolExecutor。任务必须可 pickle，worker 必须顶层函数；
            单任务超时 → 重建进程池（解决 baostock 这类 C 库永久阻塞的挂死），
            其余未完成任务自动重新入队。
"""
from __future__ import annotations

import threading
import time
from concurrent.futures import (
    Future,
    ThreadPoolExecutor,
    TimeoutError as FuturesTimeoutError,
    as_completed,
)
from typing import Any, Callable, Iterable, Sequence

WorkerFn = Callable[[Any], Any]
OnResultFn = Callable[[Any], None]


def run_with_timeout(fn: Callable[[], Any], timeout_sec: float, label: str = "") -> Any:
    """在独立 daemon 线程中执行 fn，超时抛 TimeoutError（线程留在后台，不阻止主进程退出）。"""
    if timeout_sec is None or timeout_sec <= 0:
        return fn()
    tag = label or "task"
    box: dict[str, Any] = {}
    err: dict[str, Any] = {}
    done = threading.Event()

    def _target() -> None:
        try:
            box["v"] = fn()
        except BaseException as e:  # noqa: BLE001
            err["e"] = e
        finally:
            done.set()

    t = threading.Thread(target=_target, name=f"dl_timeout_{tag}", daemon=True)
    t.start()
    if not done.wait(timeout_sec):
        raise TimeoutError(f"{tag} 超时 ({timeout_sec:.0f}s)")
    if "e" in err:
        raise err["e"]
    return box["v"]


class SerialRunner:
    def __init__(self, worker: WorkerFn, *, per_task_timeout: float | None = None) -> None:
        self.worker = worker
        self.per_task_timeout = per_task_timeout

    def run(self, tasks: Sequence[Any], on_result: OnResultFn | None = None) -> None:
        for task in tasks:
            try:
                if self.per_task_timeout:
                    res = run_with_timeout(
                        lambda t=task: self.worker(t), self.per_task_timeout, label=getattr(task, "id", "")
                    )
                else:
                    res = self.worker(task)
            except TimeoutError:
                res = _timeout_result(task)
            except Exception as e:  # noqa: BLE001
                res = _error_result(task, e)
            if on_result:
                on_result(res)


class ThreadRunner:
    def __init__(self, worker: WorkerFn, *, workers: int = 4, per_task_timeout: float | None = None) -> None:
        self.worker = worker
        self.workers = max(1, int(workers))
        self.per_task_timeout = per_task_timeout

    def run(self, tasks: Sequence[Any], on_result: OnResultFn | None = None) -> None:
        with ThreadPoolExecutor(max_workers=self.workers, thread_name_prefix="dl_") as ex:
            futures: dict[Future, Any] = {ex.submit(self.worker, t): t for t in tasks}
            for fut in as_completed(futures):
                task = futures[fut]
                try:
                    res = fut.result(timeout=self.per_task_timeout)
                except FuturesTimeoutError:
                    res = _timeout_result(task)
                except Exception as e:  # noqa: BLE001
                    res = _error_result(task, e)
                if on_result:
                    on_result(res)


class ProcessRunner:
    """进程池 + 超时自动重建池。

    约束（Windows spawn 下必须满足）：
    - worker 必须是模块顶层函数（可 pickle）
    - tasks 必须可 pickle（FetchTask 里的闭包不能进进程 → 进程模式下请把
      数据源实现注册为顶层函数，任务只用 id / sources / params）
    - init / initargs：在每个 worker 进程里初始化共享状态（如 baostock login）

    泛化参数：
    - timeout_result / error_result：超时 / 异常时生成的结果对象工厂
      （默认生成 FetchResult；计算型并发可换成自己的结果类型）
    - should_abort：每轮轮询的可选回调，返回 True 则终止池并提前返回
    - on_pool_created：每次创建（含超时重建）进程池后回调（供外部池注册/监控）
    - Ctrl+C（KeyboardInterrupt）：立即 terminate 池后重新抛出，不等卡死任务
    """

    def __init__(
        self,
        worker: WorkerFn,
        *,
        workers: int = 4,
        per_task_timeout: float = 60.0,
        init: Callable[..., None] | None = None,
        initargs: tuple = (),
        timeout_result: Callable[[Any], Any] | None = None,
        error_result: Callable[[Any, Exception], Any] | None = None,
        should_abort: Callable[[], bool] | None = None,
        on_pool_created: Callable[[Any], None] | None = None,
    ) -> None:
        self.worker = worker
        self.workers = max(1, int(workers))
        self.per_task_timeout = per_task_timeout
        self.init = init
        self.initargs = initargs
        self.timeout_result = timeout_result or _timeout_result
        self.error_result = error_result or _error_result
        self.should_abort = should_abort
        self.on_pool_created = on_pool_created

    def _new_pool(self, mp):
        pool = mp.Pool(
            processes=self.workers,
            initializer=self.init,
            initargs=self.initargs,
            maxtasksperchild=50,
        )
        if self.on_pool_created:
            self.on_pool_created(pool)
        return pool

    def run(self, tasks: Sequence[Any], on_result: OnResultFn | None = None) -> None:
        import multiprocessing as mp
        from collections import deque

        ctx = mp.get_context("spawn")
        pool = self._new_pool(ctx)
        q: deque[tuple[Any, Any]] = deque(enumerate(tasks))  # (index, task)
        inflight: list[dict[str, Any]] = []
        terminated = False

        try:
            while q or inflight:
                if self.should_abort and self.should_abort():
                    terminated = True
                    break
                while q and len(inflight) < self.workers:
                    idx, task = q.popleft()
                    ar = pool.apply_async(self.worker, (task,))
                    inflight.append({"idx": idx, "task": task, "ar": ar, "t0": time.monotonic()})

                progressed = False
                # 收割已完成任务（不阻塞）
                i = 0
                while i < len(inflight):
                    rec = inflight[i]
                    if getattr(rec["ar"], "ready", lambda: False)():
                        idx = rec["idx"]
                        try:
                            res = rec["ar"].get(timeout=0.01)
                        except Exception as e:  # noqa: BLE001
                            res = self.error_result(rec["task"], e)
                        if on_result:
                            on_result(res)
                        inflight.pop(i)
                        progressed = True
                        continue
                    i += 1

                # 超时 → 认为池内有卡死 worker → 重建池，其余任务重新入队
                now = time.monotonic()
                timed_out = next(
                    (r for r in inflight if now - float(r["t0"]) >= float(self.per_task_timeout)), None
                )
                if timed_out is not None:
                    if on_result:
                        on_result(self.timeout_result(timed_out["task"]))
                    rest = [r for r in inflight if r is not timed_out]
                    for r in reversed(rest):
                        q.appendleft((r["idx"], r["task"]))
                    inflight = []
                    try:
                        pool.terminate()
                    finally:
                        pool.join()
                    pool = self._new_pool(ctx)
                    progressed = True

                if not progressed:
                    time.sleep(0.05)
        except KeyboardInterrupt:
            # Ctrl+C：立即终止池（不等卡死任务），重新抛出
            terminated = True
            raise
        finally:
            if terminated:
                try:
                    pool.terminate()
                finally:
                    pool.join()
            else:
                try:
                    pool.close()
                    pool.join()
                except Exception:
                    try:
                        pool.terminate()
                    finally:
                        pool.join()


def _timeout_result(task: Any):
    from .task import FetchResult, TaskStatus

    return FetchResult(getattr(task, "id", "?"), TaskStatus.TIMEOUT, message="单任务超时")


def _error_result(task: Any, exc: Exception):
    from .task import FetchResult, TaskStatus

    return FetchResult(getattr(task, "id", "?"), TaskStatus.FAILED, message=f"执行异常: {exc}")


def make_runner(
    worker: WorkerFn,
    *,
    mode: str = "thread",
    workers: int = 4,
    per_task_timeout: float | None = None,
    process_init: Callable[..., None] | None = None,
    process_initargs: tuple = (),
) -> object:
    mode = (mode or "thread").lower()
    if mode == "serial":
        return SerialRunner(worker, per_task_timeout=per_task_timeout)
    if mode == "process":
        return ProcessRunner(
            worker,
            workers=workers,
            per_task_timeout=per_task_timeout or 60.0,
            init=process_init,
            initargs=process_initargs,
        )
    return ThreadRunner(worker, workers=workers, per_task_timeout=per_task_timeout)
