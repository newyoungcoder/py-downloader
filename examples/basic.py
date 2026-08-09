"""演示：通用下载器典型用法。

场景：全市场指数快照下载 —— 多源能力链（em → tx）+ 限速 + 重试 +
断点续跑 + 保存 + 校验，全部通过参数声明，不写任何并发/重试代码。
"""
from pathlib import Path

from downloader import Downloader, FetchTask, SourceRegistry
from downloader.store import atomic_write_json
from downloader.validate import compose, expect_columns, expect_not_empty

OUT_DIR = Path(__file__).parent / "out"
CHECKPOINT = Path(__file__).parent / "state.sqlite"


# 数据源适配器（消费方提供，引擎不关心具体实现）
def _fetch_em(task, ctx):
    return {"index": task.params["index"], "close": 3200.0 + ctx.attempt}


def _fetch_tx(task, ctx):
    raise ConnectionError("腾讯暂时拒绝（演示降级）")


def _save(data, ctx):
    atomic_write_json(OUT_DIR / f"{ctx.task_id}.json", data)


def main() -> None:
    registry = SourceRegistry()
    registry.add(
        "em",
        _fetch_em,
        min_interval=0.3,
        max_interval=0.5,
        max_consecutive_fail=3,
    )
    registry.add("tx", _fetch_tx, min_interval=0.3, max_interval=0.5)

    tasks = [
        FetchTask(
            id=f"index_{i}",
            sources=("em", "tx"),  # 能力链：em 失败 → 换 tx
            params={"index": f"000{i:03d}"},
            save=_save,
            validate=compose(expect_not_empty(), expect_columns(["index", "close"])),
            timeout=30.0,
        )
        for i in range(5)
    ]

    dl = Downloader(registry, mode="thread", workers=3, checkpoint=CHECKPOINT)
    report = dl.run(tasks, resume=True)

    print("结果:", report.summarize())
    print("失败:", [r.task_id for r in report.failures])
    if report.failures:
        from downloader.report import write_failure_list

        write_failure_list(OUT_DIR / "_failures.txt", report.failures)
        print("失败清单已写入 out/_failures.txt")


if __name__ == "__main__":
    main()
