"""REST endpoints for the watsonx.data sidebar, under <base_url>/wxd/api/.

The browser can't call IBM Cloud directly (CORS), so the Jupyter server does it. The connection (API
key + CRN) lives in this server's memory; with "Remember" ticked it is also saved, for your user only, in
~/.wxd/connections.json (see saved.py).

While connected, every running Spark lab gets a kernelspec "watsonx.data Spark · <lab> (<engine>)" (kept
in sync every 30 s), so it can be picked in the launcher or the kernel menu. Those kernels run in the lab
through the lab hub (hub.py), which holds the one connection per lab the gateway allows.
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

from . import hub as H
from . import labsession as L
from . import saved

STATE: dict = {"client": None, "user": None, "catalogs": [], "engines": [], "lab": None,
               "default_catalogs": [], "lab_kernels": {}}
SPEC_SYNC_SECONDS = 30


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
        "default_catalogs": STATE["default_catalogs"],
        "lab_kernels": STATE["lab_kernels"],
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
        """Connect with {api_key, crn, base_url?, remember?, name?} or a saved connection {saved: name}."""
        b = self.body()
        if b.get("saved"):
            conn = saved.get(b["saved"])
            if not conn:
                raise RuntimeError(f"No saved connection named {b['saved']!r}.")
            key, crn, base = conn.get("api_key", ""), conn.get("crn", ""), conn.get("base_url", "")
        else:
            key, crn = (b.get("api_key") or "").strip(), (b.get("crn") or "").strip()
            base = (b.get("base_url") or "").strip().rstrip("/")
        if not key or not crn:
            raise RuntimeError("Enter both the API key and the instance CRN.")
        if not base:
            region = wc.region_from_crn(crn)
            if not region:
                raise RuntimeError("That doesn't look like a watsonx.data CRN (crn:v1:bluemix:public:lakehouse:<region>:…).")
            base = wc.base_url_for_region(region)
        client = wc.WxdClient(api_key=key, instance_crn=crn, base_url=base)
        client.token()  # checks the key
        catalogs = sorted(wc.catalog_name(c) for c in client.list_catalogs())
        engines = [_engine(e) for e in client.list_spark_engines()]
        H.stop_all("connected to another instance")
        user = client.identity().get("email")
        STATE.update(client=client, user=user, catalogs=catalogs, engines=engines, lab=None, default_catalogs=[])
        if b.get("saved"):
            saved.touch(b["saved"])
        elif b.get("remember"):
            name = (b.get("name") or "").strip() or f"{user or 'watsonx.data'} · {wc.region_from_crn(crn) or base}"
            saved.save(name, key, crn, base)
        sync_lab_specs(self.log)
        return _public_state()


class SavedHandler(_Base):
    @handler
    def get(self):
        return saved.public()

    @handler
    def post(self):
        """{forget: name} removes a saved connection."""
        name = self.body().get("forget")
        if name:
            saved.forget(name)
        return saved.public()


class DisconnectHandler(_Base):
    @handler
    def post(self):
        H.stop_all("disconnected")
        STATE.update(client=None, user=None, catalogs=[], engines=[], lab=None, default_catalogs=[])
        sync_lab_specs(self.log)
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
        # watsonx.data keeps deleted labs in the list for a while
        return {"labs": [_lab(x) for x in self.client().list_labs(engine) if L.lab_state(x) != "deleted"]}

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
        """Get a running lab ready for kernels (one shared connection, ipykernel + the wxd helper) and set the
        catalogs `spark` is ready for in new lab kernels. Returns the lab's kernel name to switch to."""
        b, c = self.body(), self.client()
        engine, lab = b.get("engine"), b.get("lab")
        catalogs = [x for x in b.get("catalogs") or [] if x in STATE["catalogs"]]
        hub = H.hub_for(_client, engine, lab, self.log)
        info = hub.prepare()
        engine_name = next((e["name"] for e in STATE["engines"] if e["id"] == engine), engine)
        name = next((L.lab_name(x) for x in c.list_labs(engine) if L.lab_id(x) == lab), lab)
        kernel = write_lab_spec(engine, engine_name, lab, name)
        STATE["lab_kernels"][kernel] = {"engine": engine, "engine_name": engine_name, "id": lab, "name": name,
                                        "root": info["root"]}
        STATE["default_catalogs"] = catalogs
        STATE["lab"] = {**STATE["lab_kernels"][kernel], "catalogs": catalogs, "kernel": kernel}
        return _public_state()


class CatalogsHandler(_Base):
    @handler
    def post(self):
        """Catalogs `spark` is ready for in lab kernels started from now on (none ticked = all)."""
        STATE["default_catalogs"] = [x for x in self.body().get("catalogs") or [] if x in STATE["catalogs"]]
        return _public_state()


def _client() -> wc.WxdClient:
    if STATE["client"] is None:
        raise RuntimeError("Not connected to watsonx.data – connect in the watsonx.data sidebar.")
    return STATE["client"]


def _catalogs_for_kernel() -> str:
    return ",".join(STATE["default_catalogs"]) or "*"


def _kernels_dir() -> Path:
    from jupyter_core.paths import jupyter_data_dir

    return Path(jupyter_data_dir()) / "kernels"


def lab_kernel_name(lab: str) -> str:
    return L.LAB_KERNEL_PREFIX + "".join(ch for ch in lab.lower() if ch.isalnum())[:12]


def write_lab_spec(engine: str, engine_name: str, lab: str, name: str) -> str:
    kernel = lab_kernel_name(lab)
    spec = {"argv": [sys.executable, "-m", "jupyterlab_wxd.remote_kernel", "-f", "{connection_file}",
                     "--engine", engine, "--lab", lab],
            "display_name": f"{L.LAB_KERNEL_TITLE} · {name} ({engine_name})", "language": "python",
            "interrupt_mode": "message",  # interrupts travel to the lab over the control channel
            "metadata": {"debugger": False, "wxd": {"engine": engine, "lab": lab}}}
    path = _kernels_dir() / kernel / "kernel.json"
    text = json.dumps(spec, indent=1)
    if not path.exists() or path.read_text() != text:
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(text)
    return kernel


def sync_lab_specs(log=None):
    """One kernelspec per running lab while connected; none otherwise (also removes old ones)."""
    import shutil

    wanted: dict[str, dict] = {}
    c = STATE["client"]
    if c is not None:
        for e in STATE["engines"]:
            try:
                labs = c.list_labs(e["id"])
            except Exception:  # noqa: BLE001 - e.g. no permission, or a blip: keep what we had
                wanted.update({k: v for k, v in STATE["lab_kernels"].items() if v["engine"] == e["id"]})
                continue
            for x in labs:
                if L.is_running(x):
                    lab = L.lab_id(x)
                    kernel = write_lab_spec(e["id"], e["name"], lab, L.lab_name(x))
                    old = STATE["lab_kernels"].get(kernel, {})
                    wanted[kernel] = {"engine": e["id"], "engine_name": e["name"], "id": lab,
                                      "name": L.lab_name(x), "root": old.get("root")}
    d = _kernels_dir()
    if d.exists():
        for p in d.iterdir():
            if (p.name == L.LAB_KERNEL_PREFIX.rstrip("-") or p.name.startswith(L.LAB_KERNEL_PREFIX)) \
                    and p.name not in wanted:
                shutil.rmtree(p, ignore_errors=True)
                if log:
                    log.info("wxd: removed kernelspec %s", p.name)
    STATE["lab_kernels"] = wanted


def setup(server_app):
    web_app = server_app.web_app
    base = url_path_join(web_app.settings["base_url"], "wxd", "api")
    routes = [("state", StateHandler), ("connect", ConnectHandler), ("disconnect", DisconnectHandler),
              ("refresh", RefreshHandler), ("labs", LabsHandler), ("use", UseHandler),
              ("engine_options", EngineOptionsHandler), ("engines", EnginesHandler),
              ("capacities", CapacitiesHandler), ("lab_options", LabOptionsHandler),
              ("catalogs", CatalogsHandler), ("saved", SavedHandler)]
    web_app.add_handlers(".*$", [(url_path_join(base, p), h) for p, h in routes])
    log = server_app.log

    import atexit
    import shutil
    import tempfile

    # a private (0700) temp dir: unix socket paths are limited to ~104 characters, too short for some
    # Jupyter runtime dirs
    sock_dir = tempfile.mkdtemp(prefix="wxd-")
    try:
        broker = H.Broker(os.path.join(sock_dir, "broker.sock"), _client, _catalogs_for_kernel, log)
        os.environ["WXD_BROKER"] = broker.path  # inherited by the lab kernels' processes
        atexit.register(lambda: (broker.close(), shutil.rmtree(sock_dir, ignore_errors=True)))
    except OSError as e:
        log.error("wxd: lab kernels are unavailable – could not create the kernel socket: %s", e)

    try:
        sync_lab_specs(log)  # not connected yet: removes lab kernelspecs left from a previous run
    except Exception as e:  # noqa: BLE001
        log.warning("wxd: %s", e)

    async def periodic_sync():
        if STATE["client"] is not None:
            try:
                await asyncio.get_running_loop().run_in_executor(None, sync_lab_specs, log)
            except Exception as e:  # noqa: BLE001
                log.warning("wxd: could not refresh lab kernels: %s", e)

    tornado.ioloop.PeriodicCallback(periodic_sync, SPEC_SYNC_SECONDS * 1000).start()
    # Ctrl+C: stop the lab kernels and close their port forwards (the lab's watchdog covers a hard kill)
    atexit.register(H.stop_all, "Jupyter server stopped")
    log.info("watsonx.data sidebar API at %s", base)
