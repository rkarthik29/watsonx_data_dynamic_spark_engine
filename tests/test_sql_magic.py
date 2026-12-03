"""%%sql in the wxd kernel helper: option parsing, the table payload and the automatic chart choice.

    .venv/bin/python tests/test_sql_magic.py
"""
import datetime
import decimal
import json
import os
import sys

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
import wxd_kernel as w  # noqa: E402

S, N, T = "string", "number", "temporal"


def _chart(cols, rows, **kw):
    sp = w.chart_spec([{"name": n, "type": t} for n, t in cols], rows, **kw)
    return None if sp is None else (sp["mark"]["type"], sp["encoding"]["x"]["field"], sp["encoding"]["y"]["field"])


def test_options():
    opts, q = w.parse_sql_args("--limit 10 --chart bar --y a,b SELECT name FROM t WHERE x = 'O''Brien'")
    assert opts["limit"] == 10 and opts["chart"] == "bar" and opts["y"] == ["a", "b"]
    assert q == "SELECT name FROM t WHERE x = 'O''Brien'"  # the SQL is left as written
    opts, q = w.parse_sql_args("--no-table --var r")
    assert opts["table"] is False and opts["var"] == "r" and q == ""
    for bad in ("--chart pie", "--frobnicate 1", "--limit"):
        try:
            w.parse_sql_args(bad)
        except ValueError:
            continue
        raise AssertionError(f"{bad!r} should be rejected")


def test_chart_choice():
    assert _chart([("cat", S), ("n", N)], [("a", 1), ("b", 2)]) == ("bar", "cat", "n")
    assert _chart([("d", T), ("n", N)], [("2001-01-01", 1), ("2001-01-02", 2)]) == ("line", "d", "n")
    assert _chart([("p", N), ("q", N)], [(1, 2), (3, 4)]) == ("point", "p", "q")
    assert _chart([("cat", S), ("a", N), ("b", N)], [("x", 1, 2), ("y", 3, 4)]) == ("bar", "cat", "value")  # folded
    assert _chart([("c", S), ("n", N)], [(str(i), i) for i in range(60)]) is None  # too many categories
    assert _chart([("c", S), ("n", N)], [("a", 1)]) is None                       # one row
    assert _chart([("c", S), ("d", S)], [("a", "b"), ("c", "d")]) is None          # nothing numeric
    assert _chart([("c", S), ("n", N)], [(str(i), i) for i in range(60)], kind="bar") == ("bar", "c", "n")
    assert _chart([("c", S), ("n", N)], [("a", 1), ("b", 2)], kind="none") is None
    spec = w.chart_spec([{"name": "c", "type": S}, {"name": "n", "type": N}], [("a", 1), ("b", 2)])
    assert isinstance(spec["width"], int), "width must be fixed – 'container' makes JupyterLab hang"
    # numeric keys are not charted as values; repeated categories are summed
    spec = w.chart_spec([{"name": "ss_item_sk", "type": N}, {"name": "cat", "type": S}, {"name": "rev", "type": N}],
                        [(1, "a", 5), (2, "a", 6), (3, "b", 7)])
    assert spec["encoding"]["x"]["field"] == "cat" and spec["encoding"]["y"]["field"] == "rev"
    assert spec["encoding"]["y"]["aggregate"] == "sum"
    assert "aggregate" not in w.chart_spec([{"name": "c", "type": S}, {"name": "n", "type": N}],
                                           [("a", 1), ("b", 2)])["encoding"]["y"]
    spec = w.chart_spec([{"name": "a.b", "type": S}, {"name": "n", "type": N}], [("x", 1), ("y", 2)])
    assert spec["encoding"]["x"]["field"] == "a\\.b"  # dotted names escaped for Vega-Lite


def test_payload_is_json():
    p = w.result_payload([{"name": "d", "type": T}, {"name": "x", "type": N}],
                         [(datetime.date(2001, 1, 1), decimal.Decimal("1.5")), (None, float("nan"))], truncated=True)
    s = json.dumps(p)
    assert p["rows"] == [["2001-01-01", 1.5], [None, None]] and p["truncated"] is True, s
    assert "<td>2001-01-01</td>" in w._html_table(p)


if __name__ == "__main__":
    test_options()
    test_chart_choice()
    test_payload_is_json()
    print("all passed")
