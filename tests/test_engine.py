"""引擎集成测试：覆盖成功、多源降级、健康追踪、校验 skip/repair、断点续跑、保存。"""
import time
from pathlib import Path

import pytest

from downloader import Downloader, FetchTask, SourceRegistry, TaskStatus
from downloader.checkpoint import CheckpointStore
from downloader.repair import redownload
from downloader.validate import ValidatePolicy, expect_not_empty


def test_simple_success(tmp_path: Path):
    registry = SourceRegistry()
    registry.add("em", lambda task, ctx: {"code": task.params["code"], "close": 1.0})

    report = Downloader(registry, mode="serial").run(
        [FetchTask(id="600000", sources=("em",), params={"code": "600000"})]
    )
    assert report.counts["done"] == 1
    assert report.results[0].source == "em"


def test_multi_source_fallback(tmp_path: Path):
    registry = SourceRegistry()
    registry.add("bad", lambda task, ctx: (_ for _ in ()).throw(ConnectionError("down")))
    registry.add("good", lambda task, ctx: {"ok": True})

    report = Downloader(registry, mode="serial").run(
        [FetchTask(id="a", sources=("bad", "good"))]
    )
    assert report.counts["done"] == 1
    assert report.results[0].source == "good"


def test_source_health_degradation(tmp_path: Path):
    """坏源连续失败 max_consecutive_fail 次后降级，后续任务跳过它。"""
    registry = SourceRegistry()
    calls = {"bad": 0}

    def bad_fetch(task, ctx):
        calls["bad"] += 1
        raise ConnectionError("down")

    registry.add("bad", bad_fetch, max_consecutive_fail=2)
    registry.add("good", lambda task, ctx: {"ok": True})

    tasks = [FetchTask(id=f"t{i}", sources=("bad", "good")) for i in range(4)]
    report = Downloader(registry, mode="serial").run(tasks)

    assert report.counts["done"] == 4
    # 每任务默认重试 3 次：任务0、任务1 各打 bad 3 次后降级；任务2、3 直接跳过 bad
    assert calls["bad"] == 6


def test_validate_skip_policy(tmp_path: Path):
    registry = SourceRegistry()
    registry.add("em", lambda task, ctx: None)

    task = FetchTask(
        id="a",
        sources=("em",),
        validate=expect_not_empty(),
        validate_policy=ValidatePolicy(on_fail="skip"),
    )
    report = Downloader(registry, mode="serial").run([task])
    assert report.counts["done"] == 1  # skip 视为成功
    assert "跳过" in report.results[0].message


def test_validate_fail_policy(tmp_path: Path):
    registry = SourceRegistry()
    registry.add("em", lambda task, ctx: None)

    task = FetchTask(
        id="a",
        sources=("em",),
        validate=expect_not_empty(),
        validate_policy=ValidatePolicy(on_fail="fail"),
    )
    report = Downloader(registry, mode="serial").run([task])
    assert report.counts["failed"] == 1


def test_repair_flow(tmp_path: Path):
    """fetch 返回空 → 校验失败 → repair 重下返回有效数据 → 校验通过。"""
    state = {"bad": True}
    registry = SourceRegistry()

    def fetch(task, ctx):
        return None if state["bad"] else {"ok": 1}

    registry.add("em", fetch)

    def make_repair():
        def _r(task, ctx, data):
            state["bad"] = False
            return True, fetch(task, ctx), "repaired"

        return _r

    task = FetchTask(
        id="a",
        sources=("em",),
        validate=expect_not_empty(),
        repair=make_repair(),
        validate_policy=ValidatePolicy(on_fail="repair", max_repair_rounds=3),
    )
    report = Downloader(registry, mode="serial").run([task])
    assert report.counts["done"] == 1


def test_save_called(tmp_path: Path):
    registry = SourceRegistry()
    registry.add("em", lambda task, ctx: {"code": task.params["code"]})
    out = tmp_path / "out.json"

    def save(data, ctx):
        import json

        from downloader.store import atomic_write_json

        atomic_write_json(out, data)

    report = Downloader(registry, mode="serial").run(
        [FetchTask(id="a", sources=("em",), params={"code": "1"}, save=save)]
    )
    assert report.counts["done"] == 1
    assert out.exists()


def test_checkpoint_resume(tmp_path: Path):
    registry = SourceRegistry()
    registry.add("em", lambda task, ctx: {"ok": 1})
    db = tmp_path / "state.sqlite"

    tasks = [FetchTask(id=f"t{i}", sources=("em",)) for i in range(3)]

    r1 = Downloader(registry, mode="serial", checkpoint=db).run(tasks, resume=True)
    assert r1.counts["done"] == 3

    # 第二次运行：全部从断点跳过，不重新拉取
    calls = {"n": 0}
    registry2 = SourceRegistry()
    registry2.add("em", lambda task, ctx: calls.__setitem__("n", calls["n"] + 1) or {"ok": 1})

    r2 = Downloader(registry2, mode="serial", checkpoint=db).run(tasks, resume=True)
    assert r2.counts["skipped"] == 3
    assert calls["n"] == 0


def test_thread_mode_concurrency(tmp_path: Path):
    registry = SourceRegistry()
    registry.add("em", lambda task, ctx: time.sleep(0.05) or {"ok": task.id})

    tasks = [FetchTask(id=f"t{i}", sources=("em",)) for i in range(6)]
    report = Downloader(registry, mode="thread", workers=3).run(tasks)
    assert report.counts["done"] == 6


def test_retry_on_fetch_exception(tmp_path: Path):
    calls = {"n": 0}
    registry = SourceRegistry()

    def flaky(task, ctx):
        calls["n"] += 1
        if calls["n"] < 2:
            raise ConnectionError("boom")
        return {"ok": 1}

    registry.add("em", flaky)
    report = Downloader(registry, mode="serial").run([FetchTask(id="a", sources=("em",))])
    assert report.counts["done"] == 1
    assert calls["n"] == 2  # 第一次失败，第二次成功
