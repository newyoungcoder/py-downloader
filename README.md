# py-downloader

通用并发下载框架：**引擎只管"怎么跑"，任务只描述"做什么"；校验 / 修复 / 存储全部作为参数传入**。

设计动机：K 线 / 财报 / 指数等采集任务反复遇到同一类问题（并发 bug、限速、重试、断点续跑、下载后校验），但每次都要单独写一遍。本包把这些横切关注点收拢成一个可插拔的调度引擎，数据源与领域逻辑由使用方通过参数注入。

## 特性

- **多数据源能力链**：一个任务按顺序尝试多个数据源，失败自动切换，并按连续失败次数降级（健康追踪）。
- **单数据源**：`sources=("sina",)` 即可，能力链退化为单源。
- **串行 / 并发可插拔**：`mode="serial" | "thread" | "process"`。
  - process 模式：单任务超时自动重建进程池，解决 baostock 这类 C 库永久阻塞的挂死问题。
- **重试 + 单任务超时**：指数退避 + 抖动，按异常类型决定是否重试。
- **限速**：每数据源 / 每 rate_key 强制间隔，防 burst。
- **断点续跑**：sqlite 状态存储，中断后 `resume=True` 自动跳过已成功的任务。
- **校验参数化**：`task.validate` 是任意 callable，引擎只负责编排；内置 `expect_columns` / `expect_min_rows` / `compose` 等工厂。
- **修复参数化**：校验失败后按 `ValidatePolicy` 走 repair / 判失败；修复器由使用方提供。
- **原子写**：`tempfile + os.replace`，多读者 + 单写者并发安全。
- **零业务依赖**：核心只用标准库，不 import pandas / akshare / baostock。

## 安装

```bash
cd downloader
pip install -e .
```

## 快速上手

```python
from downloader import Downloader, SourceRegistry, FetchTask, RetryPolicy
from downloader.validate import expect_not_empty, compose

registry = SourceRegistry()
registry.add("em", lambda task, ctx: {"code": task.params["code"], "close": 10.0})

dl = Downloader(registry, mode="thread", workers=4)

report = dl.run([
    FetchTask(
        id="600000",
        sources=("em",),
        params={"code": "600000"},
        validate=compose(expect_not_empty(), expect_columns(["close"])),
    ),
])
print(report.summarize())
```

## 使用约定

- **数据源适配器留在消费方项目**（如 market-data 负责注册 sina / baostock 的实现），本包不内置任何数据源。
- 校验 / 修复是"消费方传参"，引擎不碰业务规则。
- 断点状态文件由调用方指定路径；`resume=False` 可强制全量重跑。
