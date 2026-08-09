"""引擎：Downloader —— 通用下载调度器。

只负责"怎么跑"，不碰任何业务规则：
- 数据源 fetch 实现来自 SourceRegistry（使用方注册）
- 校验 / 修复 / 保存是任务参数（使用方传入）
- 重试、限速、超时、断点、并发模式由引擎统一处理

单任务流水线：
1. 断点检查（resume=True 时跳过已完成）
2. 按能力链遍历健康源：限速 → fetch（重试 + 超时）→ 成功即选定该源
3. save(data)（可选）
4. validate(data)（可选）→ 失败按 ValidatePolicy 走 repair / 判失败
5. 记录结果 → checkpoint → on_result 回调（进度 / 失败清单）
"""
from __future__ import annotations

import time
from pathlib import Path
from typing import Any, Callable, Iterable

from .checkpoint import CheckpointStore
from .executors import make_runner
from .limiter import RateLimiter
from .report import RunReport
from .retry import RetryPolicy
from .source import Source, SourceRegistry
from .task import FetchCtx, FetchResult, FetchTask, TaskStatus
from .validate import ValidatePolicy, normalize

OnResultFn = Callable[[FetchResult], None]


class Downloader:
    def __init__(
        self,
        registry: SourceRegistry | None = None,
        *,
        mode: str = "thread",          # "serial" | "thread" | "process"
        workers: int = 4,
        per_task_timeout: float | None = 60.0,
        default_retry: RetryPolicy | None = None,
        default_validate_policy: ValidatePolicy | None = None,
        checkpoint: str | Path | None = None,   # sqlite 断点文件路径
        progress: bool = True,
        on_result: OnResultFn | None = None,
        # process 模式专属（必须可 pickle）：
        process_worker: Any | None = None,      # 模块顶层 worker(task) -> FetchResult
        process_init: Any | None = None,        # 每个 worker 进程的初始化函数（如 baostock login）
        process_initargs: tuple = (),
    ) -> None:
        if mode == "process" and process_worker is None:
            raise ValueError(
                "mode='process' 需要提供 process_worker：模块顶层、可 pickle 的函数，"
                "签名 worker(task) -> FetchResult；可选 process_init/process_initargs 在子进程初始化。"
            )
        self.registry = registry or SourceRegistry()
        self.mode = mode
        self.workers = workers
        self.per_task_timeout = per_task_timeout
        self.default_retry = default_retry or RetryPolicy(max_attempts=3, base_delay=1.0)
        self.default_validate_policy = default_validate_policy or ValidatePolicy()
        self.progress = progress
        self.user_on_result = on_result
        self.process_worker = process_worker
        self.process_init = process_init
        self.process_initargs = process_initargs
        self.limiter = RateLimiter()
        self._ckpt: CheckpointStore | None = None
        self.report = RunReport()
        if checkpoint:
            self._ckpt = CheckpointStore(checkpoint)

    # ------------------------------------------------------------------ run
    def run(self, tasks: Iterable[FetchTask], *, resume: bool = True) -> RunReport:
        task_list = list(tasks)
        self.report = RunReport()

        if self.mode == "process":
            from .executors import ProcessRunner

            runner = ProcessRunner(
                self.process_worker,
                workers=self.workers,
                per_task_timeout=self.per_task_timeout or 60.0,
                init=self.process_init,
                initargs=self.process_initargs,
            )
        else:
            runner = make_runner(
                self._process_one,
                mode=self.mode,
                workers=self.workers,
                per_task_timeout=self.per_task_timeout,
            )
        on_result = self._make_on_result(resume, total=len(task_list))
        runner.run(task_list, on_result=on_result)
        return self.report

    def close(self) -> None:
        """关闭断点状态（释放 sqlite 连接）。实例可跨多次 run 复用。"""
        if self._ckpt:
            self._ckpt.close()
            self._ckpt = None

    def __enter__(self) -> "Downloader":
        return self

    def __exit__(self, *exc: Any) -> None:
        self.close()

    def _make_on_result(self, resume: bool, total: int) -> OnResultFn:
        def _on_result(res: FetchResult) -> None:
            self.report.add(res)
            if self._ckpt:
                self._ckpt.set(res.task_id, res.status.value, message=res.message, source=res.source)
            if self.user_on_result:
                self.user_on_result(res)

        if self.progress:
            try:
                from tqdm import tqdm

                pbar = tqdm(total=total, desc=f"downloader[{self.mode}]")
                wrapped = _on_result

                def _on_result_pb(res: FetchResult) -> None:
                    wrapped(res)
                    pbar.update(1)
                    if pbar.n >= pbar.total:
                        pbar.close()

                return _on_result_pb
            except ImportError:
                pass
        return _on_result

    # --------------------------------------------------------- single task
    def _process_one(self, task: FetchTask) -> FetchResult:
        # 1) 断点续跑
        if self._ckpt:
            st = self._ckpt.get(task.id)
            if st and st["status"] == "done":
                return FetchResult(task.id, TaskStatus.SKIPPED, source=st["source"], message="已存在")

        # 2) 能力链解析
        chain = self.registry.resolve_chain(task)
        if not chain:
            return FetchResult(task.id, TaskStatus.FAILED, message="未找到已注册的数据源")

        # 3) 遍历健康源拉取
        last_err: str = ""
        used: Source | None = None
        data: Any = None
        for source in chain:
            if not source.healthy:
                continue
            ok, fetched, err = self._fetch_via(task, source)
            if ok:
                used = source
                data = fetched
                break
            last_err = err
            source.mark_fail()

        if used is None:
            msg = last_err or "能力链全部失败"
            return FetchResult(task.id, TaskStatus.FAILED, message=msg[:300])
        used.mark_success()

        ctx = FetchCtx(task.id, used.id, 1, task.params)

        # 4) 保存
        if task.save:
            try:
                task.save(data, ctx)
            except Exception as e:  # noqa: BLE001
                return FetchResult(task.id, TaskStatus.FAILED, source=used.id, message=f"save 失败: {e}")

        # 5) 校验 + 修复
        if task.validate:
            ok_v, reason = self._validate_loop(task, data, ctx)
            if not ok_v:
                return FetchResult(task.id, TaskStatus.FAILED, source=used.id, message=reason[:300])
            return FetchResult(task.id, TaskStatus.DONE, source=used.id, message=reason)

        return FetchResult(task.id, TaskStatus.DONE, source=used.id)

    def _fetch_via(self, task: FetchTask, source: Source) -> tuple[bool, Any, str]:
        key = task.rate_key or source.rate_key or source.id
        self.limiter.wait(key, source.min_interval, source.max_interval)

        policy = task.retry or self.default_retry
        last_exc: BaseException | None = None
        for attempt in range(1, policy.max_attempts + 1):
            ctx = FetchCtx(task.id, source.id, attempt, task.params)
            try:
                if task.timeout:
                    from .executors import run_with_timeout

                    data = run_with_timeout(
                        lambda: source.fetch(task, ctx),
                        task.timeout,
                        label=ctx.label,
                    )
                else:
                    data = source.fetch(task, ctx)
                return True, data, ""
            except Exception as e:  # noqa: BLE001
                last_exc = e
                if attempt >= policy.max_attempts or not policy.should_retry(e):
                    break
                time.sleep(policy.delay(attempt))
        return False, None, f"{source.id}: {last_exc}"

    def _validate_loop(self, task: FetchTask, data: Any, ctx: FetchCtx) -> tuple[bool, str]:
        policy = task.validate_policy or self.default_validate_policy
        ok, reason = normalize(task.validate(data, ctx))
        if ok:
            return True, ""

        if policy.on_fail == "skip":
            return True, f"校验未通过，已跳过: {reason}"
        if policy.on_fail != "repair" or task.repair is None:
            return False, f"校验未通过: {reason}"

        # repair 循环
        for _round in range(max(1, int(policy.max_repair_rounds))):
            try:
                repaired, new_data, msg = task.repair(task, ctx, data)
            except Exception as e:  # noqa: BLE001
                return False, f"修复异常: {e}"
            if not repaired:
                return False, f"修复失败: {msg}"
            data = new_data if new_data is not None else data
            if task.save:
                try:
                    task.save(data, ctx)
                except Exception as e:  # noqa: BLE001
                    return False, f"修复后保存失败: {e}"
            ok, reason = normalize(task.validate(data, ctx))
            if ok:
                return True, ""
        return False, f"修复 {policy.max_repair_rounds} 轮后仍未通过校验: {reason}"

    # ----------------------------------------------------------------- misc
    def reset_checkpoint(self) -> None:
        if self._ckpt:
            self._ckpt.reset()

    @property
    def last_report(self) -> RunReport:
        return self.report
