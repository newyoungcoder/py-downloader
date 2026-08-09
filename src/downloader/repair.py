"""修复协议：校验失败后的补救动作。

RepairFn 签名：``(task: FetchTask, ctx: FetchCtx, data: Any) -> tuple[bool, Any, str]``
返回 (是否修复成功, 修复后的新数据(无则 None), 说明)。

引擎在 validate 失败且 ValidatePolicy.on_fail == "repair" 时：
循环调用 task.repair → 重新 save → 重新 validate，直到通过或达到 max_repair_rounds。

复杂修复器（如 K 线的"逐级扩大窗口覆盖尾部 → 整文件重下 → 备份回滚"）
是消费方领域逻辑，由使用方提供并传入 task.repair；本模块只给一个通用例子。
"""
from __future__ import annotations

from typing import TYPE_CHECKING, Any, Callable

if TYPE_CHECKING:
    from .task import FetchCtx, FetchTask

RepairResult = tuple[bool, Any, str]
RepairFn = Callable[["FetchTask", "FetchCtx", Any], RepairResult]


def redownload(refetch: Callable[[], Any]) -> RepairFn:
    """通用修复：重新拉取一次数据并返回。refetch 由使用方提供。"""

    def _repair(task: "FetchTask", ctx: "FetchCtx", data: Any) -> RepairResult:
        try:
            new_data = refetch()
        except Exception as e:  # noqa: BLE001
            return False, data, f"重下失败: {e}"
        if new_data is None:
            return False, data, "重下返回空"
        return True, new_data, "重下完成"

    return _repair
