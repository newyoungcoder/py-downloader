"""可选：HTTP 数据源适配器（依赖 httpx，未安装时给出提示）。

提供最常见的"GET 接口 → 返回 JSON / 文件"场景的工厂函数。
复杂数据源（akshare / baostock SDK）由消费方自行实现并注册。
"""
from __future__ import annotations

from typing import Any, Callable

from .source import Source
from .task import FetchCtx, FetchTask


def _require_httpx():
    try:
        import httpx  # noqa: F401
    except ImportError as e:  # pragma: no cover
        raise ImportError(
            "http 数据源需要 httpx，请安装: pip install 'py-downloader[http]'"
        ) from e


def http_get_source(
    source_id: str,
    url_template: str,
    *,
    headers: dict | None = None,
    user_agent: str | None = None,
    timeout: float = 15.0,
    parse: Callable[[Any], Any] | None = None,
    min_interval: float = 0.0,
    max_interval: float = 0.0,
) -> Source:
    """创建一个"GET url 模板 → 返回 JSON（或 parse 结果）"的数据源。

    url_template 支持 {params} 占位，例如 "https://api.x.com/quote?code={code}"，
    task.params 里的值会被填充。
    """
    _require_httpx()
    import httpx

    hdrs = dict(headers or {})
    if user_agent and "User-Agent" not in hdrs:
        hdrs["User-Agent"] = user_agent

    def _fetch(task: FetchTask, ctx: FetchCtx) -> Any:
        url = url_template.format(**task.params) if "{" in url_template else url_template
        with httpx.Client(timeout=timeout, headers=hdrs, follow_redirects=True) as client:
            resp = client.get(url)
            resp.raise_for_status()
            if parse is not None:
                return parse(resp)
            ctype = resp.headers.get("content-type", "")
            if "json" in ctype:
                return resp.json()
            return resp.content

    return Source(
        id=source_id,
        fetch=_fetch,
        min_interval=min_interval,
        max_interval=max_interval,
    )
