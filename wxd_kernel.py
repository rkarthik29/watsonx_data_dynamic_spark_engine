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
    """Run by the kernel's IPython startup file: define `spark` for the kernel's catalogs."""
    names = tuple(c for c in os.environ.get("WXD_CONNECT", "").split(",") if c)
    if names:
        _publish(LazySpark(names))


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
