"""Helper loaded by the "watsonx.data Spark" Jupyter kernel in a Spark lab (imported as ``wxd``).

    wxd.catalogs()                       # catalogs you can access (live from watsonx.data)
    spark = wxd.connect("cat_a", "cat_b")  # SparkSession with those catalogs
    spark = wxd.connect()                # pick catalogs with checkboxes

Catalog access travels in the session's Spark conf (metastore over HTTPS + bucket access signed by
watsonx.data), exactly as for the app's Spark jobs, so nothing is associated with the engine.

The API key comes from the WXD_API_KEY environment variable (set when the app starts JupyterLab);
if it is not there you are asked for it once per kernel, and it is kept only in this kernel's memory.
"""
from __future__ import annotations

import base64
import getpass
import glob
import json
import os
import sys
import urllib.error
import urllib.parse
import urllib.request

import wxd_conf

IAM_URL = "https://iam.cloud.ibm.com/identity/token"
APP_NAME = "wxd-notebook"
# watsonx.data's edge (Cloudflare) rejects urllib's default "Python-urllib/x.y" agent with error 1010
USER_AGENT = "wxd-dynamic-spark-kernel/1.0"

_state: dict = {"key": None, "token": None, "claims": {}, "catalogs": None, "connected": []}


# ------------------------------------------------------------------ settings
def _env(name: str) -> str:
    v = os.environ.get(name, "").strip()
    if not v:
        raise RuntimeError(f"{name} is not set – start JupyterLab from the watsonx.data dynamic Spark app.")
    return v


def _api_key() -> str:
    if not _state["key"]:
        _state["key"] = os.environ.get("WXD_API_KEY", "").strip() or \
            getpass.getpass("IBM Cloud API key (kept in this kernel's memory only): ").strip()
    return _state["key"]


def set_api_key(key: str | None = None):
    """Use another API key in this kernel (asks for it when not given)."""
    _state.update(key=(key or getpass.getpass("IBM Cloud API key: ")).strip(), token=None, catalogs=None)


# ------------------------------------------------------------------ REST
def _http(method: str, url: str, *, headers: dict, data: bytes | None = None) -> dict:
    req = urllib.request.Request(url, data=data, headers={"User-Agent": USER_AGENT, **headers}, method=method)
    try:
        with urllib.request.urlopen(req, timeout=60) as r:
            body = r.read()
    except urllib.error.HTTPError as e:
        raise RuntimeError(f"{method} {url} → HTTP {e.code}: {e.read()[:300].decode('utf-8', 'replace')}") from None
    return json.loads(body or b"{}")


def _token() -> str:
    if not _state["token"]:
        data = urllib.parse.urlencode({"grant_type": "urn:ibm:params:oauth:grant-type:apikey",
                                       "apikey": _api_key()}).encode()
        tok = _http("POST", IAM_URL, data=data, headers={"Accept": "application/json",
                    "Content-Type": "application/x-www-form-urlencoded"})["access_token"]
        payload = tok.split(".")[1]
        _state["claims"] = json.loads(base64.urlsafe_b64decode(payload + "=" * (-len(payload) % 4)))
        _state["token"] = tok
    return _state["token"]


def _api(path: str) -> dict:
    headers = {"Authorization": f"Bearer {_token()}", "AuthInstanceId": _env("WXD_INSTANCE_CRN"),
               "Accept": "application/json"}
    return _http("GET", _env("WXD_BASE_URL").rstrip("/") + path, headers=headers)


def _catalog_objects(refresh: bool = False) -> list[dict]:
    if _state["catalogs"] is None or refresh:
        try:
            data = _api("/v3/catalogs")
        except RuntimeError:
            data = _api("/v2/catalogs")
        _state["catalogs"] = data.get("catalogs", []) if isinstance(data, dict) else data
    return _state["catalogs"]


# ------------------------------------------------------------------ public API
def catalogs(refresh: bool = False) -> list[str]:
    """Names of the watsonx.data catalogs you can access."""
    return [wxd_conf.catalog_name(c) for c in _catalog_objects(refresh)]


def conf_for(names) -> dict[str, str]:
    """Spark conf for the given catalogs (what connect() applies)."""
    objs = {wxd_conf.catalog_name(c): c for c in _catalog_objects()}
    missing = [n for n in names if n not in objs]
    if missing:
        raise ValueError(f"Unknown catalog(s) {missing}. Available: {sorted(objs)}")
    key, conf, buckets = _api_key(), {}, {}
    for n in names:
        conf.update(wxd_conf.build_catalog_conf(objs[n], key))
        buckets.update(wxd_conf.catalog_buckets(objs[n]))
    _token()  # fills the claims (email) used for the bucket-access user
    email = _state["claims"].get("email")
    conf.update(wxd_conf.bucket_access_conf(
        buckets, api_key=key, user=f"ibmlhapikey_{email}" if email else "ibmlhapikey",
        base_url=_env("WXD_BASE_URL"), crn=_env("WXD_INSTANCE_CRN")))
    conf.pop("spark.wxd.catalog.type", None)
    conf["spark.wxd.catalog"] = ",".join(names)
    return conf


def _import_pyspark():
    try:
        import pyspark  # noqa: F401
    except ImportError:  # make the lab's Spark install importable
        home = os.environ.get("SPARK_HOME", "/opt/ibm/spark")
        sys.path[:0] = [f"{home}/python", *glob.glob(f"{home}/python/lib/py4j-*.zip")]
    from pyspark.sql import SparkSession
    return SparkSession


def connect(*names: str):
    """SparkSession with the given catalogs ("*" = all you can access). With no names, shows
    checkboxes to pick them.

    Calling it again adds catalogs to the running session (Spark loads a catalog on first use);
    restart the kernel to drop one."""
    if not names:
        return picker()
    if "*" in names:
        names = tuple(catalogs())
    names = tuple(dict.fromkeys(_state["connected"] + list(names)))
    conf = conf_for(names)
    SparkSession = _import_pyspark()
    spark = SparkSession.getActiveSession()
    if spark is None:
        _check_driver_port_free()
        _fix_java_tool_options()
        b = SparkSession.builder.appName(APP_NAME)
        for k, v in conf.items():
            b = b.config(k, v)
        try:
            spark = b.getOrCreate()
        except Exception as e:  # noqa: BLE001
            log, tail = _kernel_log_tail()
            if tail:  # the JVM's own error is in the kernel log, not in PySpark's message
                raise RuntimeError(f"Spark could not start in the lab: {e}\n\n"
                                   f"--- end of the Spark log ({log}) ---\n{tail}") from e
            raise
        # stop Spark when the kernel shuts down, or the driver can outlive it and keep the lab's executors
        import atexit
        atexit.register(spark.stop)
    else:
        hconf = spark.sparkContext._jsc.hadoopConfiguration()
        for k, v in conf.items():
            if k.startswith("spark.hadoop."):
                hconf.set(k[len("spark.hadoop."):], v)
            else:
                try:
                    spark.conf.set(k, v)
                except Exception:  # noqa: BLE001 - static confs (extensions, …) are already set
                    pass
    _state["connected"] = list(names)
    _publish(spark)
    print(f"✅ spark is connected to: {', '.join(names)}")
    if not _state.get("quiet"):
        _warn_if_no_executors(spark)
    return spark


def _fix_java_tool_options():
    """Some labs set JAVA_TOOL_OPTIONS with literal quotes, e.g. "'-Duser.home='". HotSpot JVMs strip them,
    but IBM's OpenJ9 doesn't – it rejects "'-Duser.home='" as an unknown option and Spark can't start
    (JVMJ9VM007E, then PySpark's JAVA_GATEWAY_EXITED). Drop the quotes; the options stay the same."""
    import shlex

    value = os.environ.get("JAVA_TOOL_OPTIONS")
    if not value or ("'" not in value and '"' not in value):
        return
    try:
        tokens = shlex.split(value)  # removes the quoting, keeps each option whole
    except ValueError:
        tokens = [t.strip("'\"") for t in value.split()]
    os.environ["JAVA_TOOL_OPTIONS"] = " ".join(tokens)


def _kernel_log_tail(lines: int = 40) -> tuple[str, str]:
    """(path, last lines) of this kernel's log. Kernels started by the jupyterlab-wxd sidebar write the Spark
    JVM's console output there (~/.wxd/run/kernel-<id>.log, next to the connection file)."""
    try:
        from ipykernel import get_connection_file

        path = os.path.splitext(get_connection_file())[0] + ".log"
        with open(path, encoding="utf-8", errors="replace") as f:
            keep = [x for x in f.readlines() if "Merge Aggregate rule" not in x]
        return path, "".join(keep[-lines:])
    except Exception:  # noqa: BLE001 - other kernels have no such log
        return "", ""


def _lab_driver_port() -> int | None:
    """spark.driver.port from the lab's spark-defaults.conf (labs pin it, e.g. 6067)."""
    home = os.environ.get("SPARK_HOME", "/opt/ibm/spark")
    for path in (f"{home}/conf/spark-defaults.conf", "/opt/ibm/spark/conf/spark-defaults.conf"):
        try:
            with open(path, encoding="utf-8") as f:
                for line in f:
                    parts = line.split()
                    if len(parts) >= 2 and parts[0] == "spark.driver.port":
                        return int(parts[1])
        except (OSError, ValueError):
            continue
    return None


def _check_driver_port_free():
    """A Spark lab can run one SparkSession at a time: the driver's ports are fixed in the lab's config, and a
    second driver falls back to other ports its executors can't reach (it would wait for executors forever).
    Fail fast instead."""
    import socket

    port = _lab_driver_port()
    if not port:
        return
    s = socket.socket()
    s.settimeout(1)
    try:
        in_use = s.connect_ex(("127.0.0.1", port)) == 0
    finally:
        s.close()
    if in_use:
        raise RuntimeError(
            f"Another notebook in this Spark lab already has a Spark session (driver port {port} is in use). "
            "A lab runs one Spark session at a time: shut down that notebook's kernel "
            "(Kernel ▸ Shut Down Kernel), then run this again – or use another lab.")


def _warn_if_no_executors(spark, wait: int = 15):
    """A Spark lab is a small standalone cluster: the first running SparkSession takes its executors,
    and a second one (e.g. in another notebook) waits for them with no error."""
    try:
        tracker = spark.sparkContext._jsc.sc().statusTracker()
        import time
        deadline = time.time() + wait
        while time.time() < deadline:
            if len(tracker.getExecutorInfos()) > 1:  # the driver is always listed
                return
            time.sleep(1)
        print("⚠️ No executors have joined this session yet. The lab runs one Spark application at a time – "
              "if another notebook has a running kernel with Spark, shut that kernel down "
              "(Kernel ▸ Shut Down Kernel) and queries here will start.")
    except Exception:  # noqa: BLE001 - only a hint
        pass


def _user_ns() -> dict | None:
    """The notebook's namespace. IPython's `get_ipython` builtin only exists while a cell runs (not
    when the sidebar evaluates user_expressions), so import it explicitly."""
    try:
        from IPython import get_ipython
        ip = get_ipython()
        return ip.user_ns if ip is not None else None
    except ImportError:
        return None


def _publish(spark):
    """Make `spark` available in the notebook even when connected from the picker or the sidebar."""
    ns = _user_ns()
    if ns is not None:
        ns["spark"] = spark


def picker():
    """Checkboxes for your catalogs and a Connect button (needs ipywidgets)."""
    names = catalogs()
    preset = [c for c in os.environ.get("WXD_CATALOGS", "").split(",") if c in names]
    try:
        import ipywidgets as w
        from IPython.display import display
    except ImportError:
        print("Catalogs you can access:\n  " + "\n  ".join(names) +
              '\n\nConnect with:  spark = wxd.connect("<catalog>", …)')
        return None
    boxes = [w.Checkbox(value=n in preset or n in _state["connected"], description=n, indent=False)
             for n in names]
    button = w.Button(description="Connect", button_style="primary", icon="plug")
    out = w.Output()

    def on_click(_):
        chosen = [b.description for b in boxes if b.value]
        with out:
            out.clear_output()
            if not chosen:
                print("Tick at least one catalog.")
                return
            connect(*chosen)
            print("Use `spark` in the next cell.")

    button.on_click(on_click)
    display(w.VBox([w.HTML("<b>watsonx.data catalogs</b>"), *boxes, button, out]))
    return None


def status():
    """Which catalogs the session uses and who is signed in."""
    _token()
    return {"user": _state["claims"].get("email") or _state["claims"].get("sub"),
            "instance": os.environ.get("WXD_INSTANCE_CRN"), "catalogs": _state["connected"]}


class LazySpark:
    """Stand-in for `spark` in the per-catalog kernels: the SparkSession is created on first use, so
    opening a notebook doesn't take the lab's executors. After that, `spark` is the real session."""

    def __init__(self, names: tuple[str, ...]):
        self._names, self._session = names, None

    def _get(self):
        if self._session is None:
            self._session = connect(*self._names)
        return self._session

    def __getattr__(self, attr):
        if attr.startswith("_"):  # IPython display/completion probes must not start Spark
            raise AttributeError(attr)
        return getattr(self._get(), attr)

    def __repr__(self):
        cats = "all catalogs" if self._names == ("*",) else ", ".join(self._names)
        return f"<spark: SparkSession for {cats} – starts on first use>"


def autostart():
    """Run by the kernel's IPython startup file: define `spark` for the kernel's catalogs, and %%sql."""
    names = tuple(c for c in os.environ.get("WXD_CONNECT", "").split(",") if c)
    if names:
        _publish(LazySpark(names))
    register_sql_magic()


# ------------------------------------------------------------------ %%sql
# A cell starting with %%sql runs through spark.sql(). The result is shown as an interactive table (sortable,
# filterable – rendered by the jupyterlab-wxd extension; a plain HTML table elsewhere) and, when the columns
# suit one, a chart (Vega-Lite, which JupyterLab renders natively).
SQL_MIME = "application/vnd.wxd.sqltable+json"
VEGA_MIME = "application/vnd.vegalite.v5+json"
SQL_LIMIT = 1000           # rows brought back to the notebook
MAX_CATEGORIES = 50        # more distinct x values than this: chart the first TOP_CATEGORIES rows
TOP_CATEGORIES = 30
MAX_AUTO_COLUMNS = 8       # wider results (e.g. SELECT *) get no automatic chart
MAX_SERIES = 5             # numeric columns charted together
_NUMERIC = ("byte", "short", "integer", "long", "float", "double", "decimal")
# numeric identifiers aren't measures: …_sk, …_id, id, …_key, …_number, …_num, …_no
_KEY_NAME = __import__("re").compile(r"(^|_)(id|sk|key|number|num|no)$", __import__("re").I)


def _kind(type_name: str) -> str:
    t = type_name.lower()
    if t.startswith(_NUMERIC):
        return "number"
    if t.startswith(("date", "timestamp")):
        return "temporal"
    if t.startswith("boolean"):
        return "boolean"
    return "string"


def _jsonable(v):
    import datetime as dt
    import decimal

    if v is None or isinstance(v, (bool, int, str)):
        return v
    if isinstance(v, float):
        return v if v == v and v not in (float("inf"), float("-inf")) else None
    if isinstance(v, decimal.Decimal):
        return float(v)
    if isinstance(v, (dt.date, dt.datetime)):
        return v.isoformat()
    if isinstance(v, (bytes, bytearray)):
        return v.hex()
    return str(v)


def result_payload(columns: list[dict], rows: list, *, truncated: bool = False, limit: int = SQL_LIMIT,
                   seconds: float | None = None, sql: str | None = None) -> dict:
    """columns: [{"name", "type": number|string|temporal|boolean}], rows: sequences in column order."""
    return {"columns": columns, "rows": [[_jsonable(v) for v in r] for r in rows], "truncated": truncated,
            "limit": limit, "seconds": seconds, "sql": sql}


def chart_spec(columns: list[dict], rows: list, kind: str = "auto", x: str | None = None,
               y: list[str] | None = None) -> dict | None:
    """A Vega-Lite spec for the result, or None when no chart fits. auto: text x → bar, date/time x → line,
    exactly two numbers → scatter; none for fewer than 2 rows or more than MAX_AUTO_COLUMNS columns. With more
    than MAX_CATEGORIES categories, a bar chart shows the first TOP_CATEGORIES rows (the query's order)."""
    if kind == "none" or not rows:
        return None
    if kind == "auto" and len(columns) > MAX_AUTO_COLUMNS:
        return None
    names = [c["name"] for c in columns]
    kinds = {c["name"]: c["type"] for c in columns}
    dims = [n for n in names if kinds[n] in ("string", "temporal", "boolean")]
    meas = [n for n in names if kinds[n] == "number" and not _KEY_NAME.search(n)]
    xs = x or (dims[0] if dims else (meas[0] if len(meas) == 2 or (kind != "auto" and len(meas) >= 2) else None))
    ys = [c for c in (y or [m for m in meas if m != xs][:MAX_SERIES]) if c in kinds]
    if not xs or xs not in kinds or not ys:
        return None
    title = None
    xi = names.index(xs)
    if kind == "auto":
        if len(rows) < 2:
            return None
        kind = "line" if kinds[xs] == "temporal" else "scatter" if kinds[xs] == "number" else "bar"
        n_cats = len({r[xi] for r in rows})
        if kind == "bar" and n_cats > MAX_CATEGORIES:
            if n_cats < len(rows):  # many categories and several rows each: no sensible cut
                return None
            title = f"first {TOP_CATEGORIES} of {len(rows)} (in the query's order)"
            rows = rows[:TOP_CATEGORIES]
    field = lambda n: n.replace(".", "\\.")  # noqa: E731 - dots mean nesting in Vega-Lite fields
    xtype = {"temporal": "temporal", "number": "quantitative"}.get(kinds[xs], "nominal")
    enc = {"x": {"field": field(xs), "type": xtype, "title": xs}}
    if xtype == "nominal":
        enc["x"]["sort"] = None  # keep the query's ORDER BY
    spec = {"$schema": "https://vega.github.io/schema/vega-lite/v5.json",
            "data": {"values": [dict(zip(names, [_jsonable(v) for v in r])) for r in rows]},
            # fixed size: "container" width makes Vega and the notebook output resize each other forever
            "width": max(320, min(900, 30 * len({r[names.index(xs)] for r in rows}) * (len(ys) if kind == "bar" else 1)))
            if kind == "bar" else 640, "height": 260,
            "mark": {"type": {"bar": "bar", "line": "line", "scatter": "point"}.get(kind, "bar"), "tooltip": True}}
    if title:
        spec["title"] = {"text": title, "fontSize": 11, "fontWeight": "normal", "anchor": "start"}
    if kind == "line":
        spec["mark"]["point"] = True
    if len(ys) > 1:
        spec["transform"] = [{"fold": ys, "as": ["column", "value"]}]
        enc["y"] = {"field": "value", "type": "quantitative", "title": None}
        enc["color"] = {"field": "column", "type": "nominal", "title": None}
        if kind == "bar":
            enc["xOffset"] = {"field": "column"}
    else:
        enc["y"] = {"field": field(ys[0]), "type": "quantitative", "title": ys[0]}
        other = [d for d in dims if d != xs]
        repeated_x = len({r[xi] for r in rows}) < len(rows)  # colour only splits bars that share an x
        if kind == "bar" and other and repeated_x and len({r[names.index(other[0])] for r in rows}) <= 20:
            enc["color"] = {"field": field(other[0]), "type": "nominal", "title": other[0]}
    # several rows per x value (and no colour split): one bar / point per x, summed
    if enc.get("color") is None or len(ys) > 1:
        if len({r[xi] for r in rows}) < len(rows) and kind != "scatter":
            enc["y"]["aggregate"] = "sum"
            enc["y"]["title"] = f"sum of {ys[0]}" if len(ys) == 1 else "sum"
    spec["encoding"] = enc
    return spec


def _html_table(payload: dict, max_rows: int = 50) -> str:
    import html

    cols = payload["columns"]
    head = "".join(f"<th>{html.escape(c['name'])}</th>" for c in cols)
    body = "".join("<tr>" + "".join(f"<td>{'' if v is None else html.escape(str(v))}</td>" for v in r) + "</tr>"
                   for r in payload["rows"][:max_rows])
    more = len(payload["rows"]) - max_rows
    note = f"<p>{more} more row(s) not shown.</p>" if more > 0 else ""
    return f"<table><thead><tr>{head}</tr></thead><tbody>{body}</tbody></table>{note}"


def show_rows(columns: list[dict], rows: list, *, table: bool = True, chart: str = "auto", x: str | None = None,
              y: list[str] | None = None, truncated: bool = False, limit: int = SQL_LIMIT,
              seconds: float | None = None, sql: str | None = None):
    """Display a result as an interactive table and (if one fits) a chart."""
    from IPython.display import display

    payload = result_payload(columns, rows, truncated=truncated, limit=limit, seconds=seconds, sql=sql)
    if table:
        n = len(payload["rows"])
        display({SQL_MIME: payload, "text/html": _html_table(payload),
                 "text/plain": f"<{n} row(s){', truncated' if truncated else ''} × {len(columns)} column(s)>"},
                raw=True)
    spec = chart_spec(columns, payload["rows"], chart, x, y)
    if spec:
        display({VEGA_MIME: spec, "text/plain": "<chart>"}, raw=True)


def show(df, limit: int = SQL_LIMIT, **kw):
    """Show a Spark DataFrame like %%sql does (up to `limit` rows)."""
    import time

    t0 = time.time()
    columns = [{"name": f.name, "type": _kind(f.dataType.typeName())} for f in df.schema.fields]
    rows = [tuple(r) for r in df.limit(limit + 1).collect()]
    kw.setdefault("seconds", round(time.time() - t0, 2))
    show_rows(columns, rows[:limit], truncated=len(rows) > limit, limit=limit, **kw)


def parse_sql_args(line: str) -> tuple[dict, str]:
    """'--limit 10 --chart bar SELECT …' -> ({"limit": 10, "chart": "bar", …}, "SELECT …"). Only the leading
    --options are parsed (option values have no spaces); the SQL after them is left exactly as written."""
    opts = {"limit": SQL_LIMIT, "chart": "auto", "x": None, "y": None, "var": "_sql", "table": True}
    rest = (line or "").strip()
    while rest.startswith("--"):
        parts = rest.split(None, 1)
        flag, rest = parts[0][2:], (parts[1] if len(parts) > 1 else "")
        if flag == "no-table":
            opts["table"] = False
            continue
        parts = rest.split(None, 1)
        if flag not in ("limit", "chart", "x", "y", "var") or not parts:
            raise ValueError(f"%%sql: unknown or incomplete option --{flag} (use --limit N, --chart auto|bar|line|"
                             "scatter|none, --x col, --y col[,col], --var name, --no-table)")
        val, rest = parts[0], (parts[1] if len(parts) > 1 else "")
        opts[flag] = int(val) if flag == "limit" else val.split(",") if flag == "y" else val
    if opts["chart"] not in ("auto", "bar", "line", "scatter", "none"):
        raise ValueError("%%sql: --chart must be auto, bar, line, scatter or none")
    return opts, rest.strip()


def sql(line: str = "", cell: str | None = None):
    """%%sql (cell) / %sql (line): run Spark SQL, show the result, keep the DataFrame as _sql (or --var)."""
    import time

    opts, rest = parse_sql_args(line)
    query = ((cell or "") if cell is not None else rest).strip()
    if not query:
        raise ValueError("%%sql: no SQL given")
    ns = _user_ns() or {}
    spark = ns.get("spark")
    if spark is None:
        raise RuntimeError("No `spark` in this notebook – run spark = wxd.connect('<catalog>') first.")
    t0 = time.time()
    df = spark.sql(query)
    ns[opts["var"]] = df
    if not df.schema.fields:  # DDL / DML: nothing to show
        print(f"OK ({time.time() - t0:.1f}s)")
        return None
    columns = [{"name": f.name, "type": _kind(f.dataType.typeName())} for f in df.schema.fields]
    rows = [tuple(r) for r in df.limit(opts["limit"] + 1).collect()]
    show_rows(columns, rows[:opts["limit"]], table=opts["table"], chart=opts["chart"], x=opts["x"], y=opts["y"],
              truncated=len(rows) > opts["limit"], limit=opts["limit"], seconds=round(time.time() - t0, 2),
              sql=query)
    return None


def register_sql_magic():
    try:
        from IPython import get_ipython

        ip = get_ipython()
        if ip is not None:
            ip.register_magic_function(sql, "line_cell", "sql")
    except Exception:  # noqa: BLE001 - not in IPython
        pass


# ------------------------------------------------------------------ sidebar panel
# Called by the "watsonx.data" JupyterLab sidebar (jupyterlab-wxd) as silent user_expressions in the
# active notebook's kernel. They never prompt for input: without a key the panel asks for it itself.
class _Json:
    def __init__(self, data: dict):
        self.data = data

    def _repr_json_(self):
        return self.data

    def __repr__(self):
        return json.dumps(self.data)


def _executors(spark) -> int | None:
    try:
        return len(spark.sparkContext._jsc.sc().statusTracker().getExecutorInfos()) - 1  # minus the driver
    except Exception:  # noqa: BLE001
        return None


def _panel_state() -> _Json:
    d = {"has_key": bool(_state["key"] or os.environ.get("WXD_API_KEY")), "catalogs": [], "user": None,
         "connected": list(_state["connected"]), "pending": [], "executors": None, "error": None}
    sp = (_user_ns() or {}).get("spark")
    if isinstance(sp, LazySpark) and sp._session is None:
        d["pending"] = list(sp._names)
    if d["has_key"]:
        try:
            d["catalogs"] = catalogs()
            d["user"] = _state["claims"].get("email")
        except Exception as e:  # noqa: BLE001
            d["error"] = str(e)
    if _state["connected"] and sp is not None and not isinstance(sp, LazySpark):
        d["executors"] = _executors(sp)
    return _Json(d)


def _panel_connect(names: list[str]) -> _Json:
    _state["quiet"] = True
    try:
        connect(*names)
    finally:
        _state["quiet"] = False
    return _panel_state()
