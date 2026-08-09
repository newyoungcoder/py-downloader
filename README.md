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
- **计算型并行组件**：`run_parallel(worker, items, mode=...)` —— 与抓取流水线正交的纯并发脚手架（串行/线程/进程 + 超时重建池 + Ctrl+C 收束 + 按序结果对齐），用于回测分片、批量打分等 CPU 密集任务。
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

## 计算型并行（run_parallel）

```python
from downloader import run_parallel

# worker 必须模块顶层函数（process 模式）；输入输出均可 pickle
outcomes = run_parallel(
    _compute_chunk,            # 模块顶层函数
    chunks,                    # 分片列表
    mode="process",            # serial | thread | process
    workers=8,
    per_item_timeout=300,      # 单项超时 → 标记失败并重建池
    on_result=lambda o: pbar.update(1),   # 进度 / 日志
    process_init=_init_worker, process_initargs=(kline_df,),  # 子进程初始化注入大对象
    should_abort=interrupted,  # 可选：返回 True 则停止并返回已完成部分
)
# 返回按提交顺序对齐的 list[ParallelOutcome(index, ok, value|error)]，长度 == len(chunks)
for o in outcomes:
    if o.ok:
        use(o.index, o.value)
```

### 并发任务自检清单（写新任务前对照，防死锁 / 卡住）

1. worker 必须是模块顶层函数，输入输出均可 pickle（process 模式）
2. 连接 / 锁 / Session / 模型等不可 pickle 对象，在 `process_init` 里于子进程内初始化，不要传进任务
3. worker 内禁止再建池 / join 线程 / 直接落盘（副作用收回主进程）
4. 需要防挂死就配 `per_item_timeout`；线程模式下 `time.sleep` 等阻塞不可打断
5. 大结果集用 `on_result` 流式消费，不要攒 list
6. 先串行跑通，再上 process

## 使用约定

- **数据源适配器留在消费方项目**（如 market-data 负责注册 sina / baostock 的实现），本包不内置任何数据源。
- 校验 / 修复是"消费方传参"，引擎不碰业务规则。
- 断点状态文件由调用方指定路径；`resume=False` 可强制全量重跑。
