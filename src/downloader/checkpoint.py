"""断点续跑：用 sqlite 持久化每个任务的执行状态。

线程安全（内部锁 + 单连接串行化）；也适用于进程池场景（sqlite 文件跨进程可见）。
中断 / 崩溃后，引擎 run(resume=True) 会跳过已完成的任务。
"""
from __future__ import annotations

import sqlite3
import threading
import time
from pathlib import Path
from typing import Any


class CheckpointStore:
    def __init__(self, path: str | Path) -> None:
        self.path = str(path)
        Path(self.path).parent.mkdir(parents=True, exist_ok=True)
        self._lock = threading.Lock()
        self._conn = sqlite3.connect(self.path, check_same_thread=False)
        self._conn.execute(
            "CREATE TABLE IF NOT EXISTS tasks ("
            "id TEXT PRIMARY KEY, status TEXT NOT NULL,"
            "message TEXT DEFAULT '', source TEXT, updated REAL NOT NULL)"
        )
        self._conn.commit()

    def get(self, task_id: str) -> dict[str, Any] | None:
        with self._lock:
            row = self._conn.execute(
                "SELECT status, message, source, updated FROM tasks WHERE id = ?", (task_id,)
            ).fetchone()
        if row is None:
            return None
        return {"status": row[0], "message": row[1], "source": row[2], "updated": row[3]}

    def set(self, task_id: str, status: str, message: str = "", source: str | None = None) -> None:
        with self._lock:
            self._conn.execute(
                "INSERT OR REPLACE INTO tasks (id, status, message, source, updated)"
                " VALUES (?, ?, ?, ?, ?)",
                (task_id, status, message, source, time.time()),
            )
            self._conn.commit()

    def done_ids(self) -> set[str]:
        with self._lock:
            rows = self._conn.execute("SELECT id FROM tasks WHERE status = 'done'").fetchall()
        return {r[0] for r in rows}

    def failed_ids(self) -> set[str]:
        with self._lock:
            rows = self._conn.execute(
                "SELECT id FROM tasks WHERE status IN ('failed', 'timeout', 'unreachable')"
            ).fetchall()
        return {r[0] for r in rows}

    def all(self) -> dict[str, dict[str, Any]]:
        with self._lock:
            rows = self._conn.execute(
                "SELECT id, status, message, source, updated FROM tasks"
            ).fetchall()
        return {r[0]: {"status": r[1], "message": r[2], "source": r[3], "updated": r[4]} for r in rows}

    def reset(self, task_id: str | None = None) -> None:
        with self._lock:
            if task_id is None:
                self._conn.execute("DELETE FROM tasks")
            else:
                self._conn.execute("DELETE FROM tasks WHERE id = ?", (task_id,))
            self._conn.commit()

    def close(self) -> None:
        with self._lock:
            try:
                self._conn.close()
            except sqlite3.Error:
                pass

    def __enter__(self) -> "CheckpointStore":
        return self

    def __exit__(self, *exc: Any) -> None:
        self.close()
