from pathlib import Path

from downloader.checkpoint import CheckpointStore


def test_checkpoint_roundtrip(tmp_path: Path):
    db = tmp_path / "state.sqlite"
    with CheckpointStore(db) as ck:
        assert ck.get("a") is None
        ck.set("a", "done", source="em")
        st = ck.get("a")
        assert st["status"] == "done"
        assert st["source"] == "em"
        assert "a" in ck.done_ids()

        ck.set("b", "failed", message="boom")
        assert "b" in ck.failed_ids()
        assert "a" not in ck.failed_ids()

        ck.reset("a")
        assert ck.get("a") is None
        assert ck.get("b") is not None


def test_checkpoint_persists_across_instances(tmp_path: Path):
    db = tmp_path / "state.sqlite"
    with CheckpointStore(db) as ck:
        ck.set("x", "done")
    # 重新打开，状态仍在
    with CheckpointStore(db) as ck2:
        assert ck2.get("x")["status"] == "done"
