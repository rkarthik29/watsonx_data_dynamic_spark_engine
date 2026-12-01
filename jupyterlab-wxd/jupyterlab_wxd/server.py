"""REST endpoints for the watsonx.data sidebar, under <base_url>/wxd/api/.

The browser can't call IBM Cloud directly (CORS), so the Jupyter server does it. The connection (API
key + CRN) lives in this server's memory only. When the sidebar launches Spark on a lab, the lab's
details and the credentials are put in this server's environment, where the "watsonx.data Spark (lab)"
kernels started afterwards pick them up – nothing is written to disk.
"""
from __future__ import annotations

import asyncio
import functools
import json
import os
import sys
from pathlib import Path

import tornado
from jupyter_server.base.handlers import APIHandler
from jupyter_server.utils import url_path_join

import wxd_client as wc

from . import labsession as L

STATE: dict = {"client": None, "user": None, "catalogs": [], "engines": [], "lab": None}


def _message(e: Exception) -> str:
    text = str(e)
    body = getattr(e, "body", None)
    if body:
        detail = (body.get("errorMessage") or body.get("message") or body.get("errors") or body) \
            if isinstance(body, dict) else body
        text += f": {json.dumps(detail)[:400] if not isinstance(detail, str) else detail[:400]}"
    if getattr(e, "status", None) in (401, 403):
        text = ("You don't have permission for this on the watsonx.data instance (HTTP "
                f"{e.status}) – ask an administrator for access. Details: {text}")
    key = STATE["client"].api_key if STATE["client"] else None
    return text.replace(key, "***") if key else text


def _engine(e: dict) -> dict:
    return {"id": wc.engine_id(e), "name": wc.engine_name(e), "status": wc.engine_status(e)}


def _lab(lab: dict) -> dict:
    return {"id": L.lab_id(lab), "name": L.lab_name(lab), "state": L.lab_state(lab)}


def _capacity(b: dict) -> dict:
    """Validate a capacity from the sidebar: on-demand (flavor, cores, memory) or dedicated
    (name, flavor, min_nodes, max_nodes)."""
    kind = b.get("type")
    flavor = (b.get("flavor") or "").strip()
    if kind == "ondemand":
        cores, memory = int(b.get("cores") or 0), int(b.get("memory") or 0)
        if cores < 1 or memory < 1:
            raise RuntimeError("Enter the cores and memory for the on-demand limit.")
        return {"type": "ondemand", "flavor": flavor, "cores": cores, "memory": memory}
    if kind == "dedicated":
        mn, mx = int(b.get("min_nodes") or 0), int(b.get("max_nodes") or 0)
        if not flavor or mn < 1 or mx < mn:
            raise RuntimeError("Dedicated capacity needs a flavour and 1 ≤ minimum ≤ maximum nodes.")
        return {"type": "dedicated", "name": (b.get("name") or "").strip(), "flavor": flavor,
                "min_nodes": mn, "max_nodes": mx}
    raise RuntimeError("Capacity type must be on-demand or dedicated.")


def _public_state() -> dict:
    c = STATE["client"]
    return {
        "connected": c is not None,
        "user": STATE["user"],
        "crn": c.instance_crn if c else None,
        "region": wc.region_from_crn(c.instance_crn) if c else None,
        "catalogs": STATE["catalogs"],
        "engines": STATE["engines"],
        "lab": STATE["lab"],
        "kernel": L.LAB_KERNEL,
    }


def handler(fn):
    """Run the blocking body in a thread; errors become {"error": "..."} with status 400."""
    @functools.wraps(fn)
    async def wrapper(self, *a):
        try:
            result = await asyncio.get_running_loop().run_in_executor(None, functools.partial(fn, self, *a))
            self.finish(json.dumps(result))
        except tornado.web.HTTPError:
            raise
        except Exception as e:  # noqa: BLE001
            self.log.warning("wxd: %s", _message(e))
            self.set_status(400)
            self.finish(json.dumps({"error": _message(e)}))
    return tornado.web.authenticated(wrapper)


class _Base(APIHandler):
    def client(self) -> wc.WxdClient:
        if STATE["client"] is None:
            raise RuntimeError("Not connected to watsonx.data – enter an API key and instance CRN first.")
        return STATE["client"]

    def body(self) -> dict:
        try:
            return json.loads(self.request.body or b"{}")
        except ValueError:
            return {}


class StateHandler(_Base):
    @handler
    def get(self):
        return _public_state()


class ConnectHandler(_Base):
    @handler
    def post(self):
        b = self.body()
        key, crn = (b.get("api_key") or "").strip(), (b.get("crn") or "").strip()
        if not key or not crn:
            raise RuntimeError("Enter both the API key and the instance CRN.")
        base = (b.get("base_url") or "").strip().rstrip("/")
        if not base:
            region = wc.region_from_crn(crn)
            if not region:
                raise RuntimeError("That doesn't look like a watsonx.data CRN (crn:v1:bluemix:public:lakehouse:<region>:…).")
            base = wc.base_url_for_region(region)
        client = wc.WxdClient(api_key=key, instance_crn=crn, base_url=base)
        client.token()  # checks the key
        catalogs = sorted(wc.catalog_name(c) for c in client.list_catalogs())
        engines = [_engine(e) for e in client.list_spark_engines()]
        _clear_env()
        STATE.update(client=client, user=client.identity().get("email"), catalogs=catalogs, engines=engines, lab=None)
        return _public_state()


class DisconnectHandler(_Base):
    @handler
    def post(self):
        _clear_env()
        STATE.update(client=None, user=None, catalogs=[], engines=[], lab=None)
        return _public_state()


class RefreshHandler(_Base):
    @handler
    def post(self):
        c = self.client()
        STATE["catalogs"] = sorted(wc.catalog_name(x) for x in c.list_catalogs())
        STATE["engines"] = [_engine(e) for e in c.list_spark_engines()]
        return _public_state()


MAX_LAB_EXECUTORS = 20


def _sizes(c: wc.WxdClient) -> list[dict]:
    """Driver/executor sizes watsonx.data accepts (cpu/memory pairs; labels don't always match)."""
    return [{"label": t.get("label"), "cores": int(t.get("core") or 0), "memory": int(t.get("memory") or 0),
             "type": t.get("type") or ""} for t in c.list_tshirt_sizes() if t.get("core") and t.get("memory")]


def _size(b: dict, allowed: list[dict], what: str) -> tuple[int, int]:
    cores, memory = int((b or {}).get("cores") or 1), int((b or {}).get("memory") or 4)
    if allowed and not any(t["cores"] == cores and t["memory"] == memory for t in allowed):
        raise RuntimeError(f"{cores} cores / {memory} GB is not an allowed {what} size on this instance.")
    return cores, memory


class LabOptionsHandler(_Base):
    @handler
    def get(self):
        try:
            sizes = _sizes(self.client())
        except Exception:  # noqa: BLE001 - offer the default only
            sizes = [{"label": "b-2-4", "cores": 1, "memory": 4, "type": "balanced"}]
        return {"sizes": sizes, "max_executors": MAX_LAB_EXECUTORS}


class LabsHandler(_Base):
    @handler
    def get(self):
        engine = self.get_query_argument("engine")
        return {"labs": [_lab(x) for x in self.client().list_labs(engine)]}

    @handler
    def post(self):
        """Create a Spark lab (a long-running cluster on the engine) – the sidebar confirms first."""
        b, c = self.body(), self.client()
        engine, name = b.get("engine"), (b.get("name") or "").strip()
        if not engine or not name:
            raise RuntimeError("Pick an engine and enter a lab name.")
        import base64

        try:
            allowed = _sizes(c)
        except Exception:  # noqa: BLE001 - watsonx.data validates the sizes itself
            allowed = []
        d_cores, d_mem = _size(b.get("driver"), allowed, "driver")
        e_cores, e_mem = _size(b.get("executor"), allowed, "executor")
        executors = int(b.get("executors") or 1)
        if not 1 <= executors <= MAX_LAB_EXECUTORS:
            raise RuntimeError(f"Executors must be between 1 and {MAX_LAB_EXECUTORS}.")
        cred = base64.b64encode(f"{L.sql_user(c)}:{c.api_key}".encode()).decode()
        conf = {
            "ae.spark.executor.count": str(executors),
            "spark.driver.cores": str(d_cores), "spark.driver.memory": f"{d_mem}G",
            "spark.executor.cores": str(e_cores), "spark.executor.memory": f"{e_mem}G",
            # same credential IBM's VS Code extension passes so the lab can reach watsonx.data
            "spark.hadoop.wxd.apikey": "Basic " + cred,
        }
        body = {"cluster_details": {"name": name, "runtime": {"spark_version": b.get("spark_version") or "3.5"},
                                    "conf": conf, "env": {}}}
        res = c.create_lab(engine, body) or {}
        return {"id": res.get("cluster_id") or res.get("id")}


class EngineOptionsHandler(_Base):
    @handler
    def get(self):
        """Choices for a new engine: registered storage (engine home) and capacity flavours."""
        c = self.client()
        try:
            allowed = c.list_flavors() or None
        except Exception:  # noqa: BLE001 - not every instance offers the list
            allowed = None
        return {"storage": [n for n in (wc.storage_name(x) for x in c.list_storage()) if n],
                "node_flavors": wc.NODE_FLAVORS,
                "dedicated_flavors": {f: wc.DEDICATED_FLAVORS.get(f) for f in (allowed or wc.DEDICATED_FLAVORS)}}


class EnginesHandler(_Base):
    @handler
    def post(self):
        """Create a Spark engine, then apply its capacity (watsonx.data ignores capacity at create time).
        Needs permission to create engines on the instance – the sidebar confirms first."""
        b, c = self.body(), self.client()
        name, home = (b.get("name") or "").strip(), (b.get("home") or "").strip()
        if not name or not home:
            raise RuntimeError("Enter an engine name and pick its home storage.")
        capacity = _capacity(b.get("capacity") or {})
        res = c.create_spark_engine(wc.engine_payload(name, b.get("version") or "3.5", home,
                                                      owner=(STATE["user"] or "").split("@")[0]))
        eid = wc.engine_id(res) if isinstance(res, dict) else None
        message, cap_error = "Engine requested – it takes a few minutes to start.", None
        if eid and eid != "?":
            try:
                message = f"Engine {eid} requested; " + wc.apply_capacity(c, eid, capacity) + "."
            except Exception as e:  # noqa: BLE001 - the engine exists; capacity can be retried
                cap_error = f"The engine was created, but its capacity could not be applied: {_message(e)}"
        STATE["engines"] = [_engine(e) for e in c.list_spark_engines()]
        return {**_public_state(), "new_engine": eid, "message": message, "capacity_error": cap_error}


class CapacitiesHandler(_Base):
    @handler
    def get(self):
        engine = self.get_query_argument("engine")
        return {"capacities": [wc.capacity_summary(x) for x in self.client().list_capacities(engine)]}

    @handler
    def post(self):
        """Update the engine's on-demand limit or add a dedicated capacity."""
        b, c = self.body(), self.client()
        if not b.get("engine"):
            raise RuntimeError("Pick an engine.")
        message = wc.apply_capacity(c, b["engine"], _capacity(b.get("capacity") or {}))
        return {"message": message,
                "capacities": [wc.capacity_summary(x) for x in c.list_capacities(b["engine"])]}


class UseHandler(_Base):
    @handler
    def post(self):
        """Get a running lab ready for kernels (ipykernel + the wxd helper) and make it the lab that new
        "watsonx.data Spark (lab)" kernels run on, with `spark` for the given catalogs."""
        b, c = self.body(), self.client()
        engine, lab = b.get("engine"), b.get("lab")
        catalogs = [x for x in b.get("catalogs") or [] if x in STATE["catalogs"]]
        url, detail = L.ws_url(c, engine, lab)
        if not L.is_running(detail):
            raise RuntimeError(f"The lab is {L.lab_state(detail)} – wait until it is running, then try again.")
        sess = L.open_lab(c, url, note=lambda line: self.log.info("wxd lab: %s", line))
        try:
            mode = sess.detect_exec_mode()
            python = sess.install_helpers()
            home, root = sess.home(), sess.root()
        finally:
            sess.close(stop_jupyter=False)
        env = {L.ENV_KEY: c.api_key, L.ENV_CRN: c.instance_crn, L.ENV_BASE: c.base_url,
               L.ENV_ENGINE: engine, L.ENV_LAB: lab, L.ENV_WS: url, L.ENV_MODE: mode,
               L.ENV_PYTHON: python, L.ENV_HOME: home, L.ENV_ROOT: root, L.ENV_CATALOGS: ",".join(catalogs)}
        os.environ.update(env)  # inherited by kernels started from now on
        engine_name = next((e["name"] for e in STATE["engines"] if e["id"] == engine), engine)
        name = L.lab_name(detail)
        if name == lab:  # the lab details may not carry the name; the list does
            name = next((L.lab_name(x) for x in c.list_labs(engine) if L.lab_id(x) == lab), lab)
        STATE["lab"] = {"engine": engine, "engine_name": engine_name, "id": lab, "name": name,
                        "catalogs": catalogs, "root": root}
        return _public_state()


def _clear_env():
    for k in L.ALL_ENV:
        os.environ.pop(k, None)


def install_kernelspec(log=None):
    """The "watsonx.data Spark (lab)" kernelspec, pointing at this Python."""
    from jupyter_core.paths import jupyter_data_dir

    spec = {"argv": [sys.executable, "-m", "jupyterlab_wxd.remote_kernel", "-f", "{connection_file}"],
            "display_name": L.LAB_KERNEL_TITLE, "language": "python",
            "interrupt_mode": "message",  # interrupts travel to the lab over the control channel
            "metadata": {"debugger": False}}
    path = Path(jupyter_data_dir()) / "kernels" / L.LAB_KERNEL / "kernel.json"
    text = json.dumps(spec, indent=1)
    if not path.exists() or path.read_text() != text:
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(text)
        if log:
            log.info("wxd: installed kernelspec %s", path)


def setup(server_app):
    web_app = server_app.web_app
    base = url_path_join(web_app.settings["base_url"], "wxd", "api")
    routes = [("state", StateHandler), ("connect", ConnectHandler), ("disconnect", DisconnectHandler),
              ("refresh", RefreshHandler), ("labs", LabsHandler), ("use", UseHandler),
              ("engine_options", EngineOptionsHandler), ("engines", EnginesHandler),
              ("capacities", CapacitiesHandler), ("lab_options", LabOptionsHandler)]
    web_app.add_handlers(".*$", [(url_path_join(base, p), h) for p, h in routes])
    try:
        install_kernelspec(server_app.log)
    except Exception as e:  # noqa: BLE001
        server_app.log.warning("wxd: could not install the %s kernelspec: %s", L.LAB_KERNEL, e)
    server_app.log.info("watsonx.data sidebar API at %s", base)
