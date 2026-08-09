from downloader.task import FetchCtx, FetchTask
from downloader.validate import compose, expect_columns, expect_min_rows, expect_not_empty


def _ctx(task=None):
    t = task or FetchTask(id="t", sources=("s",))
    return FetchCtx(t.id, "s", 1, t.params)


def test_expect_not_empty_none():
    assert expect_not_empty()(None, _ctx()) == (False, "数据为空 (None)")


def test_expect_not_empty_list():
    assert expect_not_empty()([], _ctx())[0] is False
    assert expect_not_empty()([1, 2], _ctx())[0] is True


def test_expect_min_rows_dict_list():
    data = [{"close": 1}, {"close": 2}]
    assert expect_min_rows(2)(data, _ctx())[0] is True
    assert expect_min_rows(3)(data, _ctx())[0] is False


def test_expect_columns_dict():
    data = {"close": 1.0, "open": 2.0}
    assert expect_columns(["close"])(data, _ctx())[0] is True
    assert expect_columns(["volume"])(data, _ctx())[0] is False


def test_compose_reports_first_failure():
    v = compose(expect_not_empty(), expect_min_rows(5))
    data = [1, 2]
    ok, reason = v(data, _ctx())
    assert ok is False
    assert "行数不足" in reason
