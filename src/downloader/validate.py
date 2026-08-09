"""校验协议：Validator 是任意可调用，引擎只负责编排，不内建任何领域规则。

Validator 签名：``(data: Any, ctx: FetchCtx) -> bool | tuple[bool, str]``
返回 True 表示通过；返回 (False, "原因") 表示不通过并说明原因。

内置通用工厂（对 DataFrame / dict / 序列都尽量兼容）：
- expect_not_empty
- expect_min_rows(n)
- expect_columns(cols)
- compose(*validators)：全部通过才算通过，返回第一个失败原因

领域校验器（如 K 线尾部对齐 ohlc_tail_match）由消费方提供，通过 task.validate 传入。
"""
from __future__ import annotations

from dataclasses import dataclass
from typing import TYPE_CHECKING, Any, Callable, Iterable

if TYPE_CHECKING:
    from .task import FetchCtx

Validator = Callable[[Any, "FetchCtx"], Any]  # bool | tuple[bool, str]


def normalize(result: Any) -> tuple[bool, str]:
    """把 Validator 返回值统一为 (ok, reason)。"""
    if isinstance(result, tuple):
        if len(result) == 2:
            ok, reason = result
            return bool(ok), str(reason)
        if len(result) == 3:
            ok, reason, _detail = result
            return bool(ok), str(reason)
    return bool(result), "" if result else "校验未通过"


@dataclass
class ValidatePolicy:
    """校验失败后的处理策略。

    on_fail:
      - "fail"   ：直接判任务失败
      - "skip"   ：校验不通过但跳过（视为成功，message 记录原因）
      - "repair" ：调用 task.repair 循环修复，修好为止；修不好判失败
      - "retry"  ：暂等同于 fail（重试由 fetch 阶段的 retry 策略负责）
    """
    on_fail: str = "fail"
    max_repair_rounds: int = 3


def compose(*validators: Validator) -> Validator:
    def _check(data: Any, ctx: "FetchCtx") -> tuple[bool, str]:
        for v in validators:
            ok, reason = normalize(v(data, ctx))
            if not ok:
                return False, reason
        return True, ""

    return _check


def expect_not_empty() -> Validator:
    def _check(data: Any, ctx: "FetchCtx") -> tuple[bool, str]:
        if data is None:
            return False, "数据为空 (None)"
        # pandas DataFrame / Series
        if hasattr(data, "empty"):
            if data.empty:
                return False, "数据为空 (empty)"
            return True, ""
        # 容器
        try:
            if len(data) == 0:
                return False, "数据为空 (len=0)"
            return True, ""
        except TypeError:
            return True, ""

    return _check


def expect_min_rows(n: int) -> Validator:
    def _check(data: Any, ctx: "FetchCtx") -> tuple[bool, str]:
        if hasattr(data, "shape"):  # DataFrame / ndarray
            rows = data.shape[0]
        elif hasattr(data, "__len__"):
            try:
                rows = len(data)
            except TypeError:
                return False, "无法获取行数"
        else:
            return False, "无法获取行数"
        if rows < n:
            return False, f"行数不足: {rows} < {n}"
        return True, ""

    return _check


def expect_columns(columns: Iterable[str]) -> Validator:
    cols = set(columns)

    def _check(data: Any, ctx: "FetchCtx") -> tuple[bool, str]:
        if hasattr(data, "columns"):  # DataFrame
            present = {str(c) for c in data.columns}
        elif isinstance(data, dict):  # 单条记录
            present = {str(k) for k in data.keys()}
        elif isinstance(data, (list, tuple)) and data and isinstance(data[0], dict):
            present = {str(k) for k in data[0].keys()}
        else:
            return False, "无法获取列结构"
        missing = cols - present
        if missing:
            return False, f"缺少列: {sorted(missing)}"
        return True, ""

    return _check
