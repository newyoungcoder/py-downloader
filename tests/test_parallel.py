"""run_parallel 计算型并行组件测试。"""
import time

import pytest

from downloader import ParallelOutcome, run_parallel


def _identity(x):
    return x * 2


def test_serial_order_and_values():
    outcomes = run_parallel(_identity, [1, 2, 3], mode="serial")
    assert [o.value for o in outcomes] == [2, 4, 6]
    assert all(o.ok for o in outcomes)
    assert [o.index for o in outcomes] == [0, 1, 2]


def test_thread_mode_order():
    def slow(x):
        time.sleep(0.02)
        return x

    outcomes = run_parallel(slow, list(range(8)), mode="thread", workers=4)
    assert [o.value for o in outcomes] == list(range(8))
    assert all(o.ok for o in outcomes)


def test_error_isolation():
    def flaky(x):
        if x == 2:
            raise ValueError(f"bad {x}")
        return x

    outcomes = run_parallel(flaky, [1, 2, 3], mode="thread", workers=2)
    assert outcomes[0].ok and outcomes[0].value == 1
    assert not outcomes[1].ok and "bad 2" in outcomes[1].error
    assert outcomes[2].ok and outcomes[2].value == 3


def test_per_item_timeout_serial():
    def sleepy(x):
        time.sleep(0.5)
        return x

    t0 = time.monotonic()
    outcomes = run_parallel(sleepy, [1], mode="serial", per_item_timeout=0.1)
    assert time.monotonic() - t0 < 0.4
    assert not outcomes[0].ok
    assert "超时" in outcomes[0].error


def test_on_result_called_in_order():
    seen: list[int] = []
    run_parallel(
        _identity, [10, 20, 30], mode="serial",
        on_result=lambda o: seen.append(o.value),
    )
    assert seen == [20, 40, 60]


def test_should_abort_serial():
    def slow(x):
        time.sleep(0.1)
        return x

    calls = {"n": 0}

    def abort():
        calls["n"] += 1
        return calls["n"] >= 2  # 第 2 项前中断

    outcomes = run_parallel(slow, [1, 2, 3, 4], mode="serial", should_abort=abort)
    assert sum(1 for o in outcomes if o.ok) < 4  # 部分完成
    assert all(o.ok or "未完成" in o.error for o in outcomes)


def test_should_abort_thread():
    def slow(x):
        time.sleep(0.05)
        return x

    state = {"stop": False}

    def abort():
        return state["stop"]

    with _AbortScheduler(state, delay=0.1):  # 20 项全跑完需 ~0.25s，0.1s 时中断
        outcomes = run_parallel(slow, list(range(20)), mode="thread", workers=4, should_abort=abort)
    assert sum(1 for o in outcomes if o.ok) < 20
    assert all(o.ok or "未完成" in o.error for o in outcomes)
    assert len(outcomes) == 20  # 始终按序对齐返回


class _AbortScheduler:
    """后台线程：delay 秒后置 should_abort 为 True。"""

    def __init__(self, state: dict, delay: float):
        import threading

        self._state = state
        self._delay = delay
        self._thread = threading.Thread(target=self._run, daemon=True)

    def _run(self):
        time.sleep(self._delay)
        self._state["stop"] = True

    def __enter__(self):
        self._thread.start()
        return self

    def __exit__(self, *exc):
        return False


# ── 进程模式：worker 必须模块顶层函数（Windows spawn） ─────────────────────────
_GLOBAL_SCALE = 1


def _init_process(scale: int) -> None:
    global _GLOBAL_SCALE
    _GLOBAL_SCALE = int(scale)


def _process_worker(x):
    return x * _GLOBAL_SCALE


def test_process_mode():
    outcomes = run_parallel(
        _process_worker,
        [1, 2, 3, 4],
        mode="process",
        workers=2,
        process_init=_init_process,
        process_initargs=(3,),
    )
    assert [o.value for o in outcomes] == [3, 6, 9, 12]
    assert all(o.ok for o in outcomes)


def _flaky_worker(x):
    if x == 2:
        raise RuntimeError(f"boom {x}")
    return x


def test_process_mode_error_isolation():
    outcomes = run_parallel(_flaky_worker, [1, 2, 3], mode="process", workers=2)
    assert outcomes[0].ok and outcomes[0].value == 1
    assert not outcomes[1].ok and "boom 2" in outcomes[1].error
    assert outcomes[2].ok and outcomes[2].value == 3


def test_process_mode_on_pool_created():
    created: list = []

    def _hook(pool):
        created.append(pool)

    outcomes = run_parallel(
        _process_worker, [1, 2], mode="process", workers=2,
        process_init=_init_process, process_initargs=(3,),
        on_pool_created=_hook,
    )
    assert len(created) == 1  # 每次创建（含重建）都会回调
    assert [o.value for o in outcomes] == [3, 6]
