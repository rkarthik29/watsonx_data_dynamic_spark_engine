"""watsonx.data – Dynamic Spark Engine per user (Streamlit demo).

Layout
  ┌──────────────────────────────────────────────── [Connection ▾] ─┐
  │ ┌ Catalogs ─┐   [ Spark ] [ SQL ]                              │
  │ │ ☑ cat_a   │   Spark: engine ▾ (+ create new) → submit / runs  │
  │ │ ☐ cat_b   │   SQL:   Presto | Spark query server → run SQL    │
  │ └───────────┘                                                   │
  └─────────────────────────────────────────────────────────────────┘

Connections (name, API key, CRN, base URL) are saved in each user's own browser
localStorage – never on the server. Every API call runs as that user's IAM identity.

Run:  streamlit run app.py
"""
from __future__ import annotations

import copy
import hmac
import json
import os
import re
import time

import logging

import pandas as pd
import streamlit as st
from streamlit_js_eval import streamlit_js_eval

import base64
import hashlib

import wxd_client as wxd
import wxd_lab
import wxd_sql
import wxd_storage
import spark_templates
import capacity_plan
import engine_auto
from wxd_client import WxdClient, WxdError

st.set_page_config(page_title="watsonx.data · Dynamic Spark", page_icon="⚡", layout="wide")
logging.basicConfig(level=logging.WARNING, format="%(asctime)s %(name)s %(message)s")
logging.getLogger("wxd_lab").setLevel(logging.INFO)

LS_KEY = "wxd_dynamic_spark_connections"  # list of saved connections
OLD_LS_KEY = "wxd_dynamic_spark_conn"      # single connection, from the earlier version
ADD_CONN = "➕ Add new connection"
NEW_ENGINE = "__new_engine__"
SECRET_KEYS = ("password", "apikey", "api_key", "secret", "access.key", "access_key")

# NOTE: no st.cache_data / st.cache_resource here – those are shared by every user
# of the server, and all calls use a user's personal API key.
ss = st.session_state
for k, v in {
    "connections": None,   # None = not yet loaded from the browser
    "active": None,        # active connection name
    "clients": {},         # name -> WxdClient
    "cache": {},           # name -> {"catalogs": [...], "engines": [...], ...}
    "submissions": [],
    "ls_seq": 0,
}.items():
    ss.setdefault(k, v)


# ============================================================ deployment settings
# Set as environment variables (e.g. from an IBM Code Engine secret) – never commit them.
#   APP_PASSWORD           if set, everyone must enter it before seeing the app
#   WXD_SHARED_API_KEY     with WXD_SHARED_CRN: a connection offered to every visitor; the key stays on
#   WXD_SHARED_CRN         the server (it is never sent to the browser) and every call runs as its owner
#   WXD_SHARED_NAME        name shown in the connection list (default "shared demo")
#   WXD_SHARED_BASE_URL    optional API base URL override
#   WXD_SHARED_RUNNER_PATH optional s3a:// path of runner.py for the shared connection
def password_gate() -> None:
    expected = os.environ.get("APP_PASSWORD", "")
    if not expected or ss.get("_authed"):
        return
    _, mid, _ = st.columns([1, 1.2, 1])
    with mid, st.form("login"):
        st.subheader("⚡ watsonx.data — Dynamic Spark")
        given = st.text_input("Password", type="password")
        if st.form_submit_button("Enter", type="primary", width="stretch"):
            if hmac.compare_digest(given.encode(), expected.encode()):
                ss["_authed"] = True
                st.rerun()
            time.sleep(1)  # slow down guessing
            st.error("Wrong password.")
    st.stop()


def shared_connection() -> dict | None:
    key = os.environ.get("WXD_SHARED_API_KEY", "").strip()
    crn = os.environ.get("WXD_SHARED_CRN", "").strip()
    if not (key and crn):
        return None
    return {"name": os.environ.get("WXD_SHARED_NAME", "").strip() or "shared demo",
            "api_key": key, "crn": crn, "shared": True,
            "base_url": os.environ.get("WXD_SHARED_BASE_URL", "").strip().rstrip("/"),
            "runner_path": os.environ.get("WXD_SHARED_RUNNER_PATH", "").strip()}


def with_shared(conns: list[dict]) -> list[dict]:
    """The shared connection (a fresh copy per visitor) first, then the visitor's own."""
    shared = shared_connection()
    if not shared:
        return conns
    return [shared] + [c for c in conns if c["name"] != shared["name"] and not c.get("shared")]


password_gate()


# =================================================================== helpers
def show_error(e: Exception) -> None:
    if isinstance(e, WxdError):
        st.error(str(e))
        if e.status in (521, 522, 523, 530):
            st.info(
                "This status comes from Cloudflare, not watsonx.data: the API host is not "
                "reachable. Re-add the connection with the instance's API endpoint as base URL."
            )
        if e.body:
            with st.expander("Response body"):
                if isinstance(e.body, (dict, list)):
                    st.json(e.body)
                else:
                    st.code(str(e.body))
    else:
        st.error(f"{type(e).__name__}: {e}")


def masked(obj):
    """Copy with secret values blanked out, for display only."""
    if isinstance(obj, dict):
        return {
            k: ("••••••••" if any(s in k.lower() for s in SECRET_KEYS) and v else masked(v))
            for k, v in obj.items()
        }
    if isinstance(obj, list):
        return [masked(x) for x in obj]
    return obj


def slug(text: str) -> str:
    return re.sub(r"[^a-z0-9]+", "-", (text or "user").split("@")[0].lower()).strip("-") or "user"


def conn_by_name(name: str | None) -> dict | None:
    return next((c for c in ss.connections or [] if c["name"] == name), None)


def get_client(conn: dict) -> WxdClient:
    base = conn.get("base_url") or wxd.base_url_for_region(wxd.region_from_crn(conn["crn"]) or "us-south")
    c = ss.clients.get(conn["name"])
    if not c or (c.api_key, c.instance_crn, c.base_url) != (conn["api_key"], conn["crn"], base):
        c = WxdClient(api_key=conn["api_key"], instance_crn=conn["crn"], base_url=base)
        ss.clients[conn["name"]] = c
    return c


def cache() -> dict:
    return ss.cache.setdefault(ss.active, {})


def cached(key: str, loader, refresh: bool = False):
    """Load-once-per-connection data, with an explicit refresh."""
    data = cache()
    if refresh or key not in data:
        try:
            data[key] = loader()
            data.pop(f"{key}_error", None)
        except Exception as e:  # noqa: BLE001
            data.setdefault(key, [])
            data[f"{key}_error"] = e
    if data.get(f"{key}_error"):
        show_error(data[f"{key}_error"])
    return data[key]


# ============================================================ browser storage
def queue_save() -> None:
    ss.ls_seq += 1
    ss["_ls_pending"] = json.dumps([c for c in ss.connections if not c.get("shared")])  # shared key stays here


def browser_sync() -> None:
    """Load saved connections once; flush pending saves. Must run before widgets."""
    pending = ss.pop("_ls_pending", None)
    if pending is not None:
        streamlit_js_eval(
            js_expressions=(
                f"localStorage.setItem({json.dumps(LS_KEY)}, {json.dumps(pending)});"
                f"localStorage.removeItem({json.dumps(OLD_LS_KEY)})"
            ),
            key=f"ls_save_{ss.ls_seq}",
        )
    if ss.connections is not None:
        return

    raw = streamlit_js_eval(
        js_expressions=(
            f"JSON.stringify({{list: localStorage.getItem({json.dumps(LS_KEY)}),"
            f" old: localStorage.getItem({json.dumps(OLD_LS_KEY)})}})"
        ),
        key="ls_load",
    )
    if raw is None:  # component hasn't reported back yet
        st.caption("Loading saved connections from this browser…")
        if st.button("Continue without saved connections"):
            ss.connections = with_shared([])
            st.rerun()
        st.stop()

    conns, migrated = [], False
    try:
        data = json.loads(raw)
        conns = json.loads(data.get("list") or "[]")
        if not conns and data.get("old"):  # migrate the earlier single-connection format
            old = json.loads(data["old"])
            if old.get("api_key") and old.get("crn"):
                conns = [{"name": wxd.region_from_crn(old["crn"]) or "default", **old}]
                migrated = True
    except (TypeError, ValueError):
        conns = []
    ss.connections = with_shared([c for c in conns if isinstance(c, dict) and c.get("name")])
    ss.active = ss.connections[0]["name"] if ss.connections else None
    if migrated:
        queue_save()
    st.rerun()


# ======================================================= add-connection dialog
def _close_dialog():
    ss["_dialog_open"] = False


@st.dialog("Add watsonx.data connection", on_dismiss=_close_dialog)
def add_connection_dialog():
    name = st.text_input("Connection name", placeholder="e.g. sydney-prod")
    api_key = st.text_input("IBM Cloud API key", type="password")
    crn = st.text_input("Instance CRN", placeholder="crn:v1:bluemix:public:lakehouse:<region>:a/…::")
    crn_region = wxd.region_from_crn(crn)
    region_codes = list(wxd.REGIONS.values())
    if crn_region in region_codes:
        ss["dlg_region"] = next(k for k, v in wxd.REGIONS.items() if v == crn_region)
    region_label = st.selectbox(
        "Region", list(wxd.REGIONS), key="dlg_region", disabled=crn_region in region_codes,
        help="Detected from the CRN when possible.",
    )
    region_url = wxd.base_url_for_region(wxd.REGIONS[region_label])
    base = st.text_input("API base URL (optional override)", placeholder=region_url)
    base_url = base.strip().rstrip("/") or region_url
    st.caption(f"Will connect to `{base_url}`")
    st.caption("Saved only in this browser's localStorage.")

    if st.button("Test & save", type="primary", width="stretch"):
        name = name.strip()
        if not (name and api_key.strip() and crn.strip()):
            st.warning("Name, API key and CRN are required.")
            return
        if conn_by_name(name):
            st.warning(f"A connection named '{name}' already exists.")
            return
        try:
            with st.spinner("Authenticating with IBM Cloud IAM…"):
                WxdClient(api_key=api_key.strip(), instance_crn=crn.strip(), base_url=base_url).token()
        except Exception as e:  # noqa: BLE001
            show_error(e)
            return
        ss.connections.append(
            {"name": name, "api_key": api_key.strip(), "crn": crn.strip(), "base_url": base.strip().rstrip("/")}
        )
        ss.active = name
        ss["conn_select"] = name
        ss["_dialog_open"] = False
        queue_save()
        st.rerun()


def on_connection_change():
    choice = ss.conn_select
    if choice == ADD_CONN:
        ss["_dialog_open"] = True
        ss.conn_select = ss.active  # snap back; the dialog decides what's next
    else:
        ss.active = choice


# ============================================================== top bar
browser_sync()

top_l, top_r = st.columns([3, 1.2], vertical_alignment="bottom")
top_l.title("⚡ watsonx.data — Dynamic Spark")

with top_r:
    names = [c["name"] for c in ss.connections]
    if names:
        if ss.get("conn_select") not in names:
            ss["conn_select"] = ss.active if ss.active in names else names[0]
            ss.active = ss["conn_select"]
        sel_col, gear_col = st.columns([5, 1], vertical_alignment="bottom")
        sel_col.selectbox("Connection", names + [ADD_CONN], key="conn_select", on_change=on_connection_change)
        with gear_col.popover("⚙️"):
            conn = conn_by_name(ss.active)
            st.markdown(f"**{conn['name']}**")
            st.caption(f"CRN `…{conn['crn'][-36:]}`")
            st.caption(f"URL `{get_client(conn).base_url}`")
            if conn.get("shared"):
                st.caption("Shared connection set up by the host – everyone using it acts as the same "
                           "IBM Cloud identity. Add your own connection to use your own access.")
            elif st.button("Remove this connection", type="primary"):
                ss.connections = [c for c in ss.connections if c["name"] != ss.active]
                ss.clients.pop(ss.active, None)
                ss.cache.pop(ss.active, None)
                ss.active = ss.connections[0]["name"] if ss.connections else None
                ss.pop("conn_select", None)
                queue_save()
                st.rerun()
    else:
        if st.button(ADD_CONN, type="primary", width="stretch"):
            ss["_dialog_open"] = True

# kept open across reruns until saved or dismissed
if ss.get("_dialog_open"):
    add_connection_dialog()

if not ss.connections:
    st.info(
        "Add a connection (top right) with your IBM Cloud API key and watsonx.data instance CRN. "
        "Everything here runs under **your own** IAM identity; connections are saved only in this browser."
    )
    st.stop()

conn = conn_by_name(ss.active)
client = get_client(conn)
try:
    client.token()
except Exception as e:  # noqa: BLE001
    show_error(e)
    st.stop()
engine_auto.WATCHER.watch(client)  # pauses this connection's engines after WXD_IDLE_PAUSE_MINUTES idle
email = client.identity().get("email")
top_r.caption(f"Signed in as **{email or 'unknown'}**")
user_slug = slug(email or "")

# ============================================================== body
left, right = st.columns([1, 3.2], gap="large")

# ----------------------------------------------------------------- catalogs
with left, st.container(border=True):
    h1, h2 = st.columns([3, 1], vertical_alignment="center")
    h1.subheader("Catalogs")
    refresh = h2.button("🔄", key="ref_cat", help="Refresh catalogs")
    catalogs = cached("catalogs", client.list_catalogs, refresh)
    if not catalogs:
        st.caption("No catalogs visible for this connection.")
    for c in catalogs:
        name = wxd.catalog_name(c)
        st.checkbox(
            f"**{name}** · {wxd.catalog_type(c)}",
            key=f"cat::{ss.active}::{name}",
            help=f"Metastore: {wxd.catalog_thrift_uri(c) or 'n/a'}",
        )
    selected = [wxd.catalog_name(c) for c in catalogs if ss.get(f"cat::{ss.active}::{wxd.catalog_name(c)}")]
    st.caption(f"{len(selected)} selected – used by Spark jobs and as SQL context.")

# ----------------------------------------------------------------- tabs
with right:
    tab_spark, tab_sql, tab_nb = st.tabs(["Spark", "SQL", "Notebook"])


def engine_label(e: dict) -> str:
    return f"{wxd.engine_name(e)} · {wxd.engine_status(e)}"


# =================================================================== Spark tab
NODE_FLAVORS, DEDICATED_FLAVORS = wxd.NODE_FLAVORS, wxd.DEDICATED_FLAVORS
flavor_shape = wxd.flavor_shape


def dedicated_label(f: str) -> str:
    if f == OTHER:
        return "Other…"
    ru = DEDICATED_FLAVORS.get(f)
    return f"{f} ({ru:g} RUs/hour)" if ru is not None else f


def dedicated_cost(flavor: str, min_nodes: int, max_nodes: int) -> str:
    ru = DEDICATED_FLAVORS.get(flavor)
    if ru is None:
        return ""
    lo, hi = ru * min_nodes, ru * max_nodes
    per_h = f"{lo:g}" if lo == hi else f"{lo:g}–{hi:g}"
    per_m = f"{lo * 730:,.0f}" if lo == hi else f"{lo * 730:,.0f}–{hi * 730:,.0f}"
    return f"Total cost: **{per_h} RUs/hour** · **{per_m} RUs/month**"


def create_engine_form():
    storage = cached("storage", client.list_storage)
    # value: the bucket (what engine_home needs); shown with the registration's name when that differs
    homes = {wxd.storage_bucket(s): wxd.storage_name(s) for s in storage if wxd.storage_bucket(s)}

    f1, f2 = st.columns(2)
    display_name = f1.text_input("Engine name", value=f"{user_slug}-spark")
    version = f2.selectbox("Spark version", ["3.5", "3.4"])
    f3, f4 = st.columns(2)
    cap_type = f3.radio("Capacity", ["On-demand", "Dedicated"], horizontal=True,
                        help="On-demand: compute is provisioned per application and you pay while it runs. "
                             "Dedicated: compute reserved for this engine.")
    try:
        allowed = cached("flavors", client.list_flavors)
    except Exception:  # noqa: BLE001
        allowed = None
    if cap_type == "Dedicated":
        flavor = f4.selectbox("Flavour", (allowed or list(DEDICATED_FLAVORS)) + [OTHER], format_func=dedicated_label,
                              key="new_eng_dfl")
        if flavor == OTHER:
            flavor = f4.text_input("Flavour name", placeholder="ibm.mx2.16x128", key="new_eng_dflo").strip()
    else:
        flavor = f4.selectbox("Node flavour", list(NODE_FLAVORS) + [OTHER], key="new_eng_ofl",
                              format_func=lambda f: "Other…" if f == OTHER else NODE_FLAVORS.get(f, f))
        if flavor == OTHER:
            flavor = f4.text_input("Flavour name", placeholder="e.g. mx2.16x128", key="new_eng_oflo").strip()
    vcpu, mem = flavor_shape(flavor)
    f5, f6 = st.columns(2)
    if cap_type == "On-demand":
        cores = f5.number_input("Cores", min_value=1, max_value=1024, value=2 * vcpu if vcpu else 16, step=1,
                                help="Limit on total cores across the engine's running applications.")
        ratio = (mem // vcpu) if vcpu and mem else 4
        memory = f6.number_input("Memory (GB)", min_value=1, max_value=8192, value=int(cores * ratio), step=1,
                                 help=f"Defaults to the flavour's {ratio} GB per core.")
        capacity = {"type": "ondemand", "flavor": flavor, "cores": int(cores), "memory": int(memory)}
    else:
        min_nodes = f5.number_input("Minimum nodes", min_value=1, max_value=100, value=1, step=1,
                                    help="Nodes kept reserved for this engine.")
        max_nodes = f6.number_input("Maximum nodes", min_value=int(min_nodes), max_value=100,
                                    value=max(int(min_nodes), 2), step=1, help="Upper bound the engine can scale to.")
        cap_name = st.text_input("Capacity name", value=f"{display_name}-dedicated"[:60])
        parts = []
        if vcpu:
            parts.append(f"{int(min_nodes) * vcpu}–{int(max_nodes) * vcpu} cores, "
                         f"{int(min_nodes) * mem}–{int(max_nodes) * mem} GB")
        cost = dedicated_cost(flavor, int(min_nodes), int(max_nodes))
        if cost:
            parts.append(cost)
        if parts:
            st.caption(" · ".join(parts))
        capacity = {"type": "dedicated", "name": cap_name.strip(), "flavor": flavor,
                    "min_nodes": int(min_nodes), "max_nodes": int(max_nodes)}
    if homes:
        home = st.selectbox("Engine home storage (logs, staging)", list(homes),
                            format_func=lambda b: b if homes[b] in (None, b) else f"{homes[b]} (bucket {b})")
    else:
        home = st.text_input("Engine home storage (registered storage name)")
    st.caption("No catalogs are associated with the engine – jobs get catalog access through their Spark conf. "
               "watsonx.data creates every engine with its default on-demand capacity; the capacity chosen above "
               "is applied right after creation (and can be changed later under **Capacity**).")

    payload = wxd.engine_payload(display_name, version, home, owner=user_slug)
    with st.expander("Request body (editable)"):
        payload_text = st.text_area(
            "JSON", value=json.dumps(payload, indent=2), height=280,
            key=f"engine_payload_{hash(json.dumps(payload, sort_keys=True))}",
            label_visibility="collapsed",
        )
    if st.button("Create engine", type="primary", disabled=not flavor):
        try:
            body = json.loads(payload_text)
            with st.spinner("Requesting Spark engine…"):
                res = client.create_spark_engine(body)
            new_id = wxd.engine_id(res) if isinstance(res, dict) else None
            cache().pop("engines", None)
            if new_id and new_id != "?":
                ss["_select_engine"] = new_id
                with st.spinner("Applying capacity…"):
                    msg = apply_capacity(new_id, capacity)
                st.toast(f"Engine {new_id} created – {msg}", icon="⚡")
            else:
                st.toast("Engine creation requested – it takes a few minutes to start.", icon="⚡")
            ss.pop("_spark_dlg", None)
            st.rerun()
        except json.JSONDecodeError as e:
            st.error(f"Invalid JSON: {e}")
        except Exception as e:  # noqa: BLE001
            show_error(e)


def apply_capacity(eid: str, capacity: dict) -> str:
    """On-demand: update the engine's default on-demand capacity. Dedicated: add a dedicated capacity.
    Returns a short status line; failures are kept so the user can retry under **Capacity**."""
    try:
        msg = wxd.apply_capacity(client, eid, capacity)
        ss.pop(f"_cap_error::{eid}", None)
        return msg
    except Exception as e:  # noqa: BLE001
        ss[f"_cap_error::{eid}"] = (capacity, str(e), getattr(e, "body", None))
        return "capacity could not be applied – see Capacity"


def _fmt(x: float) -> str:
    return f"{x:g}" if x == int(x) else f"{x:.1f}"


@st.fragment
def engine_availability(eid: str):
    """Free cores / memory and running jobs, live from GET /v3/spark_engines/{id}/metrics. A fragment: its
    🔄 re-fetches only this section."""
    try:
        raw = client.engine_metrics(eid)
        fetched = time.strftime("%H:%M:%S")
        avail = wxd.capacity_availability(raw)
    except Exception as e:  # noqa: BLE001 - only informational
        st.caption(f"Capacity usage unavailable: {e}")
        return
    o = avail["overall"]
    if not o:
        return
    m1, m2, m3, m4 = st.columns([3, 3, 3, 1], vertical_alignment="center")
    # clicking a button re-runs this fragment, which fetches the metrics again
    m4.button("🔄", key=f"ref_metrics::{eid}", help="Fetch the capacity usage from the API again")
    m4.caption(fetched)
    m1.metric("Cores free", f"{_fmt(o['cores_free'])} of {_fmt(o['cores'])}",
              help=f"{_fmt(o['cores_used'])} in use across the engine's capacities")
    m2.metric("Memory free", f"{_fmt(o['memory_free'])} of {_fmt(o['memory'])} GB",
              help=f"{_fmt(o['memory_used'])} GB in use")
    m3.metric("Running jobs", o["jobs"])
    with st.expander("How these are calculated – API response"):
        st.caption(f"Fetched at {fetched} (🔄 above fetches again). "
                   f"`GET /v3/spark_engines/{eid}/metrics` returns the limit (`resource_limit`), what is in use "
                   "(`resource_consumption`) and `active_spark_jobs`. *Free* is not in the response – the app "
                   "calculates it as limit − in use.")
        rows = [("Overall (overall_usage)", o)] + [
            (f"{u.get('name') or cid} ({u.get('type')})", u) for cid, u in avail["capacities"].items()]
        st.dataframe(pd.DataFrame([{
            "Capacity": name,
            "Cores limit (API)": _fmt(u["cores"]), "Cores in use (API)": _fmt(u["cores_used"]),
            "Cores free (calc.)": f"{_fmt(u['cores'])} − {_fmt(u['cores_used'])} = {_fmt(u['cores_free'])}",
            "Memory limit GB (API)": _fmt(u["memory"]), "Memory in use GB (API)": _fmt(u["memory_used"]),
            "Memory free GB (calc.)": f"{_fmt(u['memory'])} − {_fmt(u['memory_used'])} = {_fmt(u['memory_free'])}",
            "Running jobs (API)": u["jobs"],
        } for name, u in rows]), hide_index=True, width="stretch")
        st.json(raw, expanded=False)


def capacity_panel(eng: dict):
    eid = wxd.engine_id(eng)
    if True:  # rendered inside the "Capacity" pop-up
        failed = ss.get(f"_cap_error::{eid}")
        if failed:
            st.error(f"Applying {failed[0]['type']} capacity failed: {failed[1]}")
            if failed[2]:
                st.json(failed[2], expanded=False)
        try:
            caps = client.list_capacities(eid)
        except Exception as e:  # noqa: BLE001
            show_error(e)
            return
        try:
            usage = wxd.capacity_availability(client.engine_metrics(eid))["capacities"]
        except Exception:  # noqa: BLE001 - usage columns stay empty
            usage = {}
        rows = []
        for c in caps:
            d = c.get("ondemand_details") or c.get("dedicated_details") or {}
            lim = d.get("resource_limit") or {}
            size = (f"{lim.get('cores', '?')} cores / {lim.get('memory', '?')} GB" if lim else
                    f"{d.get('min_nodes', '?')}–{d.get('max_nodes', '?')} nodes")
            u = usage.get(c.get("id"))
            rows.append({"Type": c.get("type"), "Flavour": d.get("flavor"), "Size": size,
                         "In use": f"{_fmt(u['cores_used'])} cores / {_fmt(u['memory_used'])} GB" if u else "",
                         "Free": f"{_fmt(u['cores_free'])} cores / {_fmt(u['memory_free'])} GB" if u else "",
                         "Jobs": u["jobs"] if u else None,
                         "Status": c.get("status"), "Default": bool(c.get("is_default"))})
        if rows:
            st.dataframe(pd.DataFrame(rows), hide_index=True, width="stretch")
        t_od, t_ded = st.tabs(["On-demand limit", "Add dedicated capacity"])
        od = next((c for c in caps if c.get("type") == "ondemand"), None)
        with t_od:
            if not od:
                st.caption("This engine has no on-demand capacity.")
            else:
                lim = (od.get("ondemand_details") or {}).get("resource_limit") or {}
                o1, o2 = st.columns(2)
                cores = o1.number_input("Cores", 1, 1024, int(float(lim.get("cores") or 8)), key=f"odc::{eid}")
                mem = o2.number_input("Memory (GB)", 1, 8192, int(float(lim.get("memory") or 32)), key=f"odm::{eid}")
                if st.button("Update on-demand limit", key=f"odb::{eid}"):
                    flavor = (od.get("ondemand_details") or {}).get("flavor")
                    msg = apply_capacity(eid, {"type": "ondemand", "flavor": flavor, "cores": int(cores),
                                               "memory": int(mem)})
                    st.toast(msg)
                    st.rerun()
        with t_ded:
            try:
                allowed = cached("flavors", client.list_flavors)
            except Exception:  # noqa: BLE001
                allowed = None
            cap_name = st.text_input("Capacity name", value=f"{user_slug}-dedicated", key=f"dname::{eid}")
            d1, d2, d3 = st.columns(3)
            opts = (allowed or list(DEDICATED_FLAVORS)) + [OTHER]
            flavor = d1.selectbox("Flavour", opts, key=f"dfl::{eid}", format_func=dedicated_label)
            if flavor == OTHER:
                flavor = d1.text_input("Flavour name", key=f"dflo::{eid}", placeholder="ibm.mx2.16x128").strip()
            mn = d2.number_input("Minimum nodes", 1, 100, 1, key=f"dmn::{eid}")
            mx = d3.number_input("Maximum nodes", int(mn), 100, max(int(mn), 2), key=f"dmx::{eid}")
            cost = dedicated_cost(flavor, int(mn), int(mx))
            st.caption((cost + " · " if cost else "") + "Reserved for this engine and billed while it exists.")
            if st.button("Add dedicated capacity", key=f"ddb::{eid}", disabled=not (flavor and cap_name.strip())):
                msg = apply_capacity(eid, {"type": "dedicated", "name": cap_name.strip(), "flavor": flavor,
                                           "min_nodes": int(mn), "max_nodes": int(mx)})
                st.toast(msg)
                st.rerun()


def engine_actions(eng: dict):
    eid = wxd.engine_id(eng)
    status = wxd.engine_status(eng).lower()
    a1, a2, a3, a4 = st.columns([1.2, 2.2, 1.2, 1.2])
    a1.metric("Status", status)
    cap = (eng.get("configuration") or {}).get("default_capacity") or {}
    det = cap.get("ondemand_details") or cap.get("dedicated_details") or {}
    idle_note = ""
    if engine_auto.WATCHER.minutes > 0 and status in engine_auto.RUNNING:
        since = engine_auto.WATCHER.idle_since(client, eid)
        idle_note = (f"  \nIdle for {int((time.time() - since) // 60)} min – pauses automatically after "
                     f"{engine_auto.WATCHER.minutes:g} idle minutes." if since else
                     f"  \nPauses automatically after {engine_auto.WATCHER.minutes:g} minutes with no jobs.")
    a2.caption(f"Default capacity: **{cap.get('type', '?')}** · {det.get('flavor', '?')}  \n"
               "Catalogs reach jobs through their Spark conf (no association)." + idle_note)
    if status == "paused":
        if a3.button("▶️ Resume"):
            try:
                client.resume_spark_engine(eid)
                cache().pop("engines", None)
                st.rerun()
            except Exception as e:  # noqa: BLE001
                show_error(e)
    elif a3.button("⏸ Pause", help="Stop paying for idle compute; resume later."):
        try:
            client.pause_spark_engine(eid)
            cache().pop("engines", None)
            st.rerun()
        except Exception as e:  # noqa: BLE001
            show_error(e)
    if a4.button("🗑️ Delete", key=f"del::{eid}"):
        open_dialog("delete", eid=eid)


CB_MODES = {"hmac": "HMAC keys (S3-compatible)", "iam": "IBM Cloud API key (IBM COS, IAM)"}


def code_bucket_ready(cfg: dict) -> bool:
    if not (cfg.get("bucket") and cfg.get("endpoint")):
        return False
    return cfg.get("mode") == "iam" or bool(cfg.get("access_key") and cfg.get("secret_key"))


OTHER = "__other__"
COS_REGIONS = ["us-south", "us-east", "ca-tor", "br-sao", "eu-de", "eu-gb", "eu-es",
               "jp-tok", "jp-osa", "au-syd"]


def cos_endpoints(region: str) -> dict[str, str]:
    """IBM COS regional endpoints -> label."""
    if region not in COS_REGIONS:
        return {}
    return {f"s3.{region}.cloud-object-storage.appdomain.cloud": "public",
            f"s3.private.{region}.cloud-object-storage.appdomain.cloud": "private",
            f"s3.direct.{region}.cloud-object-storage.appdomain.cloud": "direct"}


def code_bucket_settings(optional: bool = False) -> dict | None:
    """Per-connection bucket where editor code is uploaded (saved in the browser)."""
    cfg = conn.get("code_bucket") or {}
    ready = code_bucket_ready(cfg)
    k = lambda f: f"cb_{f}::{ss.active}"  # noqa: E731
    storage = cached("storage", client.list_storage)
    regs = {}
    for st_ in storage:
        d = wxd_storage.bucket_defaults(st_)
        if d["bucket"]:
            regs[d["bucket"]] = {**d, "label": wxd.storage_name(st_) or d["bucket"],
                                 "endpoint": wxd_storage._host(d["endpoint"])}

    def apply_location(region: str, endpoint: str):
        """Point the region/endpoint dropdowns at a location (falls back to 'Other')."""
        if region in COS_REGIONS:
            ss[k("region_sel")] = region
        elif region:
            ss[k("region_sel")], ss[k("region")] = OTHER, region
        if endpoint and endpoint in cos_endpoints(ss.get(k("region_sel"), "")):
            ss[k("endpoint_sel")] = endpoint
        elif endpoint:
            ss[k("endpoint_sel")], ss[k("endpoint")] = OTHER, endpoint

    # ---- first render: initialise the dropdowns from the saved config (or first registered bucket)
    if k("bucket_sel") not in ss:
        ss[k("mode")] = cfg.get("mode", "hmac")
        ss[k("access_key")] = cfg.get("access_key", "")
        ss[k("secret_key")] = cfg.get("secret_key", "")
        ss[k("prefix")] = cfg.get("prefix", f"dynamic-spark/{user_slug}")
        saved = cfg.get("bucket", "")
        if saved in regs or (not saved and regs):
            ss[k("bucket_sel")] = saved or next(iter(regs))
        else:
            ss[k("bucket_sel")], ss[k("bucket")] = OTHER, saved
        sel = regs.get(ss[k("bucket_sel")], {})
        apply_location(cfg.get("region") or sel.get("region", ""),
                       wxd_storage._host(cfg.get("endpoint", "")) or sel.get("endpoint", ""))
        ss.setdefault(k("region_sel"), COS_REGIONS[0])

    def on_bucket():
        reg = regs.get(ss[k("bucket_sel")])
        if reg:
            apply_location(reg["region"], reg["endpoint"])

    def on_region():
        eps = list(cos_endpoints(ss[k("region_sel")]))
        ss[k("endpoint_sel")] = eps[0] if eps else OTHER

    title = (f"Code bucket: **{cfg['bucket']}** · {'HMAC' if cfg.get('mode') != 'iam' else 'IAM'}"
             if ready else "Code bucket: not configured")
    if optional:
        title += " · optional (installs runner.py, or for large scripts)"
    with st.expander(title, expanded=not ready and not optional):
        st.caption("Where code from the editor is uploaded before the job runs. Saved in this browser "
                   "with the connection.")
        st.radio("Upload with", list(CB_MODES), format_func=CB_MODES.get, horizontal=True, key=k("mode"))

        b1, b2, b3 = st.columns([2, 1.3, 3])
        with b1:
            st.selectbox("Bucket", [*regs, OTHER], key=k("bucket_sel"), on_change=on_bucket,
                         format_func=lambda b: "Other bucket…" if b == OTHER
                         else (f"{b} · {regs[b]['label']}" if regs[b]["label"] != b else b),
                         help="Buckets registered in watsonx.data for this connection.")
            if ss[k("bucket_sel")] == OTHER:
                st.text_input("Bucket name", key=k("bucket"), label_visibility="collapsed",
                              placeholder="bucket name")
        with b2:
            st.selectbox("Region", [*COS_REGIONS, OTHER], key=k("region_sel"), on_change=on_region,
                         format_func=lambda r: "Other…" if r == OTHER else r)
            if ss[k("region_sel")] == OTHER:
                st.text_input("Region name", key=k("region"), label_visibility="collapsed",
                              placeholder="e.g. us-east-1")
        with b3:
            eps = cos_endpoints(ss[k("region_sel")])
            if ss.get(k("endpoint_sel")) not in [*eps, OTHER]:
                ss[k("endpoint_sel")] = next(iter(eps), OTHER)
            st.selectbox("Endpoint", [*eps, OTHER], key=k("endpoint_sel"),
                         format_func=lambda e: "Custom endpoint…" if e == OTHER else f"{eps[e]} · {e}")
            if ss[k("endpoint_sel")] == OTHER:
                st.text_input("Endpoint host", key=k("endpoint"), label_visibility="collapsed",
                              placeholder="s3.amazonaws.com or minio.example.com")

        if ss[k("mode")] == "hmac":
            h1, h2 = st.columns(2)
            h1.text_input("Access key ID", key=k("access_key"))
            h2.text_input("Secret access key", key=k("secret_key"), type="password")
            st.caption("The keys are also passed in the job's Spark conf so the engine can read the script.")
        else:
            st.caption("Uploads with your IAM token (needs Writer on the bucket). The engine reads the script "
                       "with its own access, e.g. a bucket registered in watsonx.data and associated with "
                       "the engine's catalogs.")
        st.text_input("Path prefix", key=k("prefix"))

        pick = lambda sel, txt: (ss.get(k(txt), "") if ss[k(sel)] == OTHER else ss[k(sel)]).strip()  # noqa: E731
        if st.button("Save code bucket"):
            new = {"mode": ss[k("mode")], "bucket": pick("bucket_sel", "bucket"),
                   "region": pick("region_sel", "region"), "endpoint": pick("endpoint_sel", "endpoint"),
                   "prefix": ss[k("prefix")].strip()}
            if new["mode"] == "hmac":
                new |= {"access_key": ss[k("access_key")].strip(), "secret_key": ss[k("secret_key")].strip()}
            conn["code_bucket"] = new
            queue_save()
            st.rerun()
    return cfg if ready else None


def runner_settings(code_cfg: dict | None) -> str | None:
    """Location of runner.py (uploaded once) used to run editor code sent inline."""
    path = (conn.get("runner_path") or "").strip()
    ready = bool(wxd_storage.bucket_of(path))
    with st.expander(f"Runner: `{path}`" if ready else "Runner: not configured", expanded=not ready):
        st.caption("Editor code is sent inside the API request and executed by a small fixed script, "
                   "`runner.py`, that every Spark engine can read. It only needs to be uploaded once.")
        def save_path():
            value = (ss[f"runner_path::{ss.active}"] or "").strip()
            if wxd_storage.bucket_of(value) or not value:
                conn["runner_path"] = value
                queue_save()

        ss.setdefault(f"runner_path::{ss.active}", path)
        st.text_input("Runner path (saved as you type)", key=f"runner_path::{ss.active}",
                      placeholder="s3a://<bucket>/dynamic-spark/runner.py", on_change=save_path)
        typed = (ss[f"runner_path::{ss.active}"] or "").strip()
        if typed and not wxd_storage.bucket_of(typed):
            st.caption("⚠️ Use a full object path like `s3a://<bucket>/dynamic-spark/runner.py`.")
        r1, r2 = st.columns(2)
        if code_cfg:
            if r2.button(f"Install runner.py into {code_cfg['bucket']}"):
                try:
                    with st.spinner("Uploading runner.py…"):
                        conn["runner_path"] = wxd_storage.upload_code(
                            client, code_cfg, wxd_storage.RUNNER_KEY, wxd_storage.runner_source())
                    ss.pop(f"runner_path::{ss.active}", None)  # let the field pick up the new path
                    queue_save()
                    st.rerun()
                except Exception as e:  # noqa: BLE001
                    show_error(e)
        else:
            r2.caption("To install it from here, configure the code bucket below – or upload "
                       "`runner.py` from this repo yourself and paste its path.")
    return path if ready else None


def registered_buckets() -> dict[str, str]:
    """{bucket: endpoint host} for every bucket registered in watsonx.data."""
    out = {}
    for s_ in cached("storage", client.list_storage) or []:
        d = wxd_storage.bucket_defaults(s_)
        if d["bucket"]:
            out[d["bucket"]] = re.sub(r"^https?://", "", d["endpoint"] or "").rstrip("/")
    return out


def das_conf(cat_objs: list[dict], extra_paths: list[str] = (), include_key: bool = True) -> dict[str, str]:
    """Bucket access for the checked catalogs (and e.g. runner.py's bucket) through
    watsonx.data's data access service – no catalog association with the engine."""
    buckets: dict[str, str] = {}
    for c in cat_objs:
        buckets.update(wxd.catalog_buckets(c))
    reg = registered_buckets()
    for path in extra_paths:
        b = wxd_storage.bucket_of(path or "")
        if b and b in reg:
            buckets.setdefault(b, reg[b])
    conf = wxd.bucket_access_conf(buckets, api_key=client.api_key, user=wxd_sql.default_sql_user(email),
                                  base_url=client.base_url, crn=client.instance_crn)
    if not include_key:
        conf.pop("spark.hadoop.wxd.apikey", None)
    return conf


# used only if the sizes API can't be read; same pairs watsonx.data SaaS returns
FALLBACK_SIZES = [{"core": c, "memory": c * r, "type": t} for t, r, cs in (
    ("balanced", 4, (1, 2, 3, 4, 5, 6, 7, 8, 10, 12)), ("cpu_optimized", 2, (1, 2, 3, 4, 5, 6, 7, 8, 10, 12)),
    ("memory_optimized", 8, (1, 2, 3, 4, 6))) for c in cs]
SIZE_TYPES = {"balanced": "balanced", "cpu_optimized": "CPU optimised", "memory_optimized": "memory optimised"}


def size_id(t: dict) -> str:
    return f"{t['core']}-{t['memory']}"


def size_label(t: dict) -> str:
    return f"{t['core']} core{'s' if t['core'] != 1 else ''} · {t['memory']} GB  ({SIZE_TYPES.get(t.get('type'), t.get('type', ''))})"


CAPACITY_MODES = {"auto": "Auto – dedicated first, on-demand if full",
                  "dedicated": "Dedicated only", "ondemand": "On-demand only"}


def unique_app_name(base: str) -> str:
    """watsonx.data: unique, <= 32 chars, letters/digits/spaces/hyphens/underscores."""
    clean = re.sub(r"[^A-Za-z0-9 _-]+", "-", base or "job").strip("-") or "job"
    return f"{clean[:18].rstrip('-')}-{time.strftime('%y%m%d-%H%M%S')}"


def plan_capacity(eid: str, request: tuple[int, float], mode: str):
    """Choose the capacity for a job (see capacity_plan). Reads active jobs' resources for dedicated capacities."""
    caps = client.list_capacities(eid)
    ded_ids = {c["id"] for c in caps if c.get("type") == "dedicated"}
    details = []
    if ded_ids and mode != "ondemand":
        for a in client.list_applications(eid):
            if (str(a.get("state", "")).lower() in capacity_plan.ACTIVE_STATES
                    and (a.get("capacity") or {}).get("id") in ded_ids):
                details.append(client.get_application(eid, a.get("id")))
    return capacity_plan.choose(caps, details, request, mode)


def auto_engine_body() -> dict:
    """A new engine for Auto submit: Spark 3.5, the first registered storage as home, default on-demand capacity."""
    storage = cached("storage", client.list_storage, refresh=True)
    home = next((wxd.storage_bucket(s) for s in storage if wxd.storage_bucket(s)
                 and str(s.get("state") or s.get("status") or "active").lower() == "active"), None)
    if not home:
        raise WxdError("No registered storage to use as the new engine's home – create an engine with ➕ New engine")
    return wxd.engine_payload(f"{user_slug}-auto-{time.strftime('%m%d-%H%M')}", "3.5", home, owner=user_slug)


def resolve_auto_engine(eng: dict | None = None) -> dict:
    """A running engine for the job. eng None (Auto submit): a running engine at random, else resume a paused one,
    else create one. eng given: that engine, resumed if paused (a paused engine rejects jobs with 409 Conflict).
    Waits until it is running."""
    with st.status("Finding an engine…" if eng is None else "Checking the engine…", expanded=True) as box:
        report = lambda msg: box.write(f"{time.strftime('%H:%M:%S')} · {msg}")  # noqa: E731
        if eng is None:
            engines = [e for e in client.list_spark_engines()
                       if wxd.engine_id(e) not in (ss.get("_deleted_engines") or set())]
            eng, done = engine_auto.ensure_engine(client, engines, auto_engine_body, report=report)
        else:  # its current state: the cached one may be stale (e.g. paused by the idle watcher since)
            eng, done = engine_auto.make_ready(client, client.get_spark_engine(wxd.engine_id(eng)), report=report)
        box.update(label=f"Engine {wxd.engine_name(eng)} is running ({done})", state="complete",
                   expanded=done != "used")
    eid = wxd.engine_id(eng)
    engine_auto.WATCHER.touch(client, eid)
    if done != "used":
        cache().pop("engines", None)
    ss["_select_engine"] = eid
    return eng


def submit_job(eng: dict | None):
    """eng None = Auto submit: the engine is chosen (or started) when the job is submitted."""
    auto = eng is None
    eid = None if auto else wxd.engine_id(eng)
    if not selected:
        st.info("Check at least one catalog on the left – it is passed to the job's Spark conf.")
        return
    if not auto and wxd.engine_status(eng).lower() not in ("running", "active"):
        st.info(f"Engine is `{wxd.engine_status(eng)}` – it is resumed (or waited for) when you submit; "
                "that can take a few minutes.")
    cat_objs = [c for c in catalogs if wxd.catalog_name(c) in selected]

    j1, j2 = st.columns(2)
    source = j1.radio("Code", ["Write code", "Templates (batch)", "Existing file"], horizontal=True, key="spark_src",
                      help="Templates (batch): tick several template jobs and submit them together, one application "
                           "each, with the same sizes and capacity.")
    batch = source == "Templates (batch)"
    app_name = j2.text_input("Application name", value=f"{user_slug}-job", disabled=batch,
                             help="Batch jobs are named after their template, e.g. tpcds-q5-<timestamp>." if batch else None)
    app_path, code, code_cfg, runner, delivery = "", "", None, None, None
    picks: list[str] = []
    if batch:
        # one query per job: the all-in-one TPC-DS template is left out here
        options = [t for t in spark_templates.TEMPLATES if not t.startswith("TPC-DS:")]
        tpcds = [t for t in options if t.startswith("TPC-DS Q")]

        def select_all_tpcds():
            ss["batch_templates"] = tpcds

        b1, b2 = st.columns([4, 1.4], vertical_alignment="bottom")
        picks = b1.multiselect(
            "Templates to submit (one job each)", options, key="batch_templates",
            placeholder="Choose one or more template jobs",
            help="Each becomes its own application, so each query's resource use shows separately. The TPC-DS "
                 f"jobs run against the first checked catalog, schema `{spark_templates.TPCDS_SCHEMA}`.")
        b2.button(f"Select all {len(tpcds)} TPC-DS queries", on_click=select_all_tpcds, width="stretch")
        code = spark_templates.TEMPLATES[picks[0]] if picks else ""
        delivery = "Inline in the request"
        cfg = conn.get("code_bucket") or {}
        runner = runner_settings(cfg if code_bucket_ready(cfg) else None)
        code_cfg = code_bucket_settings(optional=True)
    elif source == "Write code":
        code_key = f"spark_code::{ss.active}"
        ss.setdefault(code_key, wxd_storage.SPARK_TEMPLATE)

        def load_template():
            ss[code_key] = spark_templates.TEMPLATES[ss["spark_template"]]

        st.selectbox("Template", list(spark_templates.TEMPLATES), key="spark_template", on_change=load_template,
                     help="Loads a ready-made job into the editor (replaces what is there). The TPC-DS jobs run "
                          f"against the first checked catalog, schema `{spark_templates.TPCDS_SCHEMA}` by default.")
        code = st.text_area("PySpark code", height=320, key=code_key)
        delivery = st.radio(
            "Send code", ["Inline in the request", "Upload to code bucket"], horizontal=True, key="spark_delivery",
            help="Inline: code travels in the API payload and runs via runner.py. "
                 "Upload: code is written to the code bucket as its own file (for very large scripts).",
        )
        if delivery == "Inline in the request":
            cfg = conn.get("code_bucket") or {}
            runner = runner_settings(cfg if code_bucket_ready(cfg) else None)
        code_cfg = code_bucket_settings(optional=delivery == "Inline in the request")
    else:
        app_path = st.text_input(
            "Application file", placeholder="s3a://<bucket>/jobs/sample_job.py",
            help="A .py / .jar the engine can read. See sample_job.py in this repo.",
        )
    args_text = st.text_input("Arguments (space separated)", value=" ".join(selected))
    st.markdown("##### Resources & capacity")
    try:
        sizes = cached("tshirt_sizes", client.list_tshirt_sizes) or FALLBACK_SIZES
    except Exception:  # noqa: BLE001
        sizes = FALLBACK_SIZES
    size_ids = [size_id(t) for t in sizes]
    by_id = {size_id(t): t for t in sizes}
    default = next((i for i in size_ids if i == "1-4"), size_ids[0])
    r1, r2, r3 = st.columns([2, 1, 2])
    drv = by_id[r1.selectbox("Driver size", size_ids, index=size_ids.index(default), key="job_drv_size",
                             format_func=lambda i: size_label(by_id[i]),
                             help="watsonx.data only accepts these cpu/memory pairs (GET spark_tshirt_sizes).")]
    n_exe = r2.number_input("Executors", 1, 200, 2, key="job_n_exe")
    exe = by_id[r3.selectbox("Executor size", size_ids, index=size_ids.index(default), key="job_exe_size",
                             format_func=lambda i: size_label(by_id[i]))]
    drv_c, drv_m, exe_c, exe_m = drv["core"], drv["memory"], exe["core"], exe["memory"]
    st.caption(f"Total: **{drv_c + n_exe * exe_c} cores · {drv_m + n_exe * exe_m} GB** "
               f"(driver + {n_exe} × executor)")
    cap_mode = st.radio("Capacity", list(CAPACITY_MODES), horizontal=True, key="job_cap_mode",
                        format_func=CAPACITY_MODES.get,
                        help="Auto runs on the engine's dedicated capacity when this job fits in what is free, "
                             "otherwise on on-demand capacity.")
    with st.expander("Catalog / metastore settings"):
        include_creds = st.toggle(
            "Pass metastore credentials (your API key) in Spark conf", value=True,
            help="Needed if the catalog is NOT associated with the engine.",
        )
        ms_user = st.text_input("Metastore username", value="ibmlhapikey")
        use_das = st.toggle(
            "Bucket access through watsonx.data (no engine association needed)", value=True,
            help="Adds Spark conf so the engine reads the catalogs' buckets (and runner.py) via watsonx.data's "
                 "data access service with your API key. Nothing is changed in watsonx.data.",
        )
        ms_override = st.text_input("Metastore thrift URI override", placeholder="auto-detected from catalog")
    extra_conf_text = st.text_area(
        "Extra Spark conf (JSON, merged last)", value=json.dumps({"spark.app.name": app_name}, indent=2), height=100
    )

    conf: dict[str, str] = {}
    for c in cat_objs:
        conf.update(wxd.build_catalog_conf(
            c, client.api_key, metastore_uri=ms_override.strip() or None,
            metastore_user=ms_user.strip(), include_credentials=include_creds,
        ))
    conf["spark.wxd.catalog"] = ",".join(selected)
    conf.pop("spark.wxd.catalog.type", None)
    conf.update({
        "spark.driver.cores": str(int(drv_c)), "spark.driver.memory": f"{int(drv_m)}g",
        "spark.executor.instances": str(int(n_exe)),
        "spark.executor.cores": str(int(exe_c)), "spark.executor.memory": f"{int(exe_m)}g",
    })
    try:
        conf.update({k: str(v) for k, v in json.loads(extra_conf_text or "{}").items()})
        conf_ok = True
    except json.JSONDecodeError as e:
        st.error(f"Extra conf is not valid JSON: {e}")
        conf_ok = False

    args = args_text.split()
    inline = (source == "Write code" and delivery == "Inline in the request") or batch
    if use_das:
        das = das_conf(cat_objs, [runner or "", app_path or ""])
        conf = {**das, **conf}  # explicit / extra conf wins
    if inline:
        application = runner or "<runner path>"
        encoded = wxd_storage.encode_code(code)
        args = [encoded, *args]
        # if runner.py sits in the HMAC code bucket, the engine needs those keys to read it
        if code_cfg and code_cfg.get("mode") == "hmac" and wxd_storage.bucket_of(runner or "") == code_cfg["bucket"]:
            conf.update(wxd_storage.read_conf(code_cfg))
        if len(encoded) > wxd_storage.INLINE_WARN_BYTES:
            st.warning(f"Encoded code is {len(encoded) // 1024} KB – if the API rejects it, "
                       "switch to *Upload to code bucket*.")
    elif source == "Write code":
        application = f"s3a://{(code_cfg or {}).get('bucket', '<code bucket>')}/<uploaded on submit>"
        if code_cfg:
            conf.update(wxd_storage.read_conf(code_cfg))
    else:
        application = app_path

    payload = {"application_details": {"name": app_name, "application": application,
                                       "arguments": args, "conf": conf}}
    request = capacity_plan.job_request(conf)
    if auto:
        cap, why = None, ""
        st.info("**Engine:** chosen when you submit – a running engine (at random if there are several), else a "
                "paused one is resumed, else a new on-demand engine is created. Starting or resuming an engine "
                "takes a few minutes; the job is submitted as soon as it is running. Capacity is then chosen on it.")
    else:
        try:
            cap, why = plan_capacity(eid, request, cap_mode)
        except Exception as e:  # noqa: BLE001
            cap, why = None, f"could not read capacities: {e}"
        (st.info if cap else st.warning)(f"**Capacity:** {why}")
    if cap and cap.get("type") == "dedicated" and cap_mode == "auto":
        st.caption("If watsonx.data can't start it on dedicated capacity (e.g. nodes not available in its wait "
                   "period, ~5 min), the app resubmits it on on-demand when you view **Applications**.")
    if cap:
        payload["capacity"] = {"id": cap["id"]}
    st.caption("A timestamp is added to the application name on submit – watsonx.data needs unique names "
               "(max 32 characters). The capacity is re-checked at submit time.")
    with st.expander("Request preview (secrets masked)"):
        preview = masked(copy.deepcopy(payload))
        if inline:
            preview["application_details"]["arguments"][0] = f"<editor code: {len(encoded)} chars gzip+base64>"
        st.json(preview)
    if any("<" in v for v in conf.values() if isinstance(v, str)):
        st.warning("Metastore URI could not be detected from the catalog – set the override.")

    if source == "Existing file":
        can_submit = bool(app_path.strip())
    elif batch:
        can_submit = bool(picks and runner)
        if not runner:
            st.caption("⬆️ Submit is disabled until the **Runner** section has a path to runner.py.")
        elif picks:
            st.caption(f"{len(picks)} job(s), each {drv_c + n_exe * exe_c} cores · {drv_m + n_exe * exe_m} GB – "
                       f"**{len(picks) * (drv_c + n_exe * exe_c)} cores · {len(picks) * (drv_m + n_exe * exe_m)} GB** "
                       "if they all run at once. The preview shows the first one.")
    elif inline:
        can_submit = bool(code.strip() and runner)
        if not runner:
            st.caption("⬆️ Submit is disabled until the **Runner** section (under the code editor) "
                       "has a path to runner.py.")
    else:
        can_submit = bool(code.strip() and code_cfg)
        if not code_cfg:
            st.caption("Configure the code bucket above to upload code from the editor.")
    if batch:
        label = f"🚀 Submit {len(picks)} job{'s' if len(picks) != 1 else ''}" if picks else "🚀 Submit jobs"
        if st.button(label, type="primary", disabled=not (can_submit and conf_ok)):
            try:
                eng = resolve_auto_engine(eng)
            except Exception as e:  # noqa: BLE001
                show_error(e)
                return
            eid = wxd.engine_id(eng)
            submit_batch(eng, eid, payload, picks, args[1:], request, cap_mode)
        return
    if st.button("🚀 Submit application", type="primary", disabled=not (can_submit and conf_ok)):
        try:
            body = copy.deepcopy(payload)
            # watsonx.data requires a unique application name per instance
            body["application_details"]["name"] = unique_app_name(app_name)
            body["application_details"]["conf"]["spark.app.name"] = body["application_details"]["name"]
            eng = resolve_auto_engine(eng)  # Auto submit: pick/start one; else resume this one if paused
            eid = wxd.engine_id(eng)
            cap, why = plan_capacity(eid, request, cap_mode)  # fresh: other jobs may have started
            if not cap:
                raise WxdError(f"Not submitted – {why}")
            body["capacity"] = {"id": cap["id"]}
            if source == "Write code" and not inline:
                with st.spinner("Uploading code…"):
                    key = wxd_storage.object_key(code_cfg.get("prefix", ""), app_name)
                    body["application_details"]["application"] = wxd_storage.upload_code(client, code_cfg, key, code)
                st.caption(f"Uploaded to `{body['application_details']['application']}`")
            with st.spinner("Submitting…"):
                res = client.submit_application(eid, body)
            app_id = res.get("id") or res.get("application_id") or "?"
            ss.submissions.insert(0, {"connection": ss.active, "engine": wxd.engine_name(eng),
                                      "app_id": app_id, "name": app_name, "catalogs": ",".join(selected)})
            if cap_mode == "auto" and cap.get("type") == "dedicated":
                # kept in this session only, to resubmit on on-demand if dedicated can't start it
                ss.setdefault("fallback_bodies", {})[app_id] = {"eid": eid, "body": body, "base": app_name}
            st.toast(f"Submitted `{app_id}` on {cap.get('type')} capacity {cap.get('name')}.", icon="🚀")
            ss[f"_apps_active::{eid}"] = True
            ss.pop("_spark_dlg", None)
            st.rerun()
        except Exception as e:  # noqa: BLE001
            show_error(e)


def template_job_name(template: str) -> str:
    """"TPC-DS Q5: sales, …" -> "tpcds-q5"; "TPC-DS: all six …" -> "tpcds-all"; others: first words."""
    m = re.match(r"TPC-DS (Q\d+[AB]?)", template)
    if m:
        return f"tpcds-{m.group(1).lower()}"
    if template.startswith("TPC-DS"):
        return "tpcds-all"
    return re.sub(r"[^a-z0-9]+", "-", template.split("(")[0].lower()).strip("-")[:16] or "job"


def submit_batch(eng: dict, eid: str, payload: dict, picks: list[str], args: list[str], request, cap_mode: str):
    """One application per picked template, same conf/sizes; capacity chosen per job at submit time (jobs
    submitted earlier in the batch count)."""
    results, submitted = [], 0
    progress = st.progress(0.0, text="Submitting…")
    for i, tpl in enumerate(picks, 1):
        name = unique_app_name(template_job_name(tpl))
        try:
            body = copy.deepcopy(payload)
            body["application_details"]["name"] = name
            body["application_details"]["conf"]["spark.app.name"] = name
            body["application_details"]["arguments"] = [wxd_storage.encode_code(spark_templates.TEMPLATES[tpl]), *args]
            cap, why = plan_capacity(eid, request, cap_mode)
            if not cap:
                raise WxdError(f"not submitted – {why}")
            body["capacity"] = {"id": cap["id"]}
            res = client.submit_application(eid, body)
            app_id = res.get("id") or res.get("application_id") or "?"
            ss.submissions.insert(0, {"connection": ss.active, "engine": wxd.engine_name(eng),
                                      "app_id": app_id, "name": name, "catalogs": ",".join(selected)})
            if cap_mode == "auto" and cap.get("type") == "dedicated":
                ss.setdefault("fallback_bodies", {})[app_id] = {"eid": eid, "body": body,
                                                                "base": template_job_name(tpl)}
            results.append({"Template": tpl, "Application": name, "ID": app_id,
                            "Capacity": f"{cap.get('type')} · {cap.get('name') or ''}", "Result": "✅ submitted"})
            submitted += 1
        except Exception as e:  # noqa: BLE001 - keep going with the rest of the batch
            results.append({"Template": tpl, "Application": name, "ID": "", "Capacity": "",
                            "Result": f"❌ {str(e)[:200]}"})
        progress.progress(i / len(picks), text=f"Submitted {submitted} of {len(picks)}…")
        if i < len(picks):
            time.sleep(1.1)  # names carry a seconds timestamp; also spaces out the capacity checks
    progress.empty()
    st.dataframe(pd.DataFrame(results), hide_index=True, width="stretch")
    if submitted:
        ss[f"_apps_active::{eid}"] = True
        st.success(f"Submitted {submitted} of {len(picks)} job(s). Close this pop-up to follow them under "
                   "**Applications**.")
    else:
        st.error("No job was submitted – see the results above.")


NO_RESOURCES = ("sufficient resources were not available", "could not be queued")


def resubmit_failed_dedicated(eid: str, apps: list[dict], caps: list[dict]):
    """Auto mode, second safety net: a job sent to dedicated capacity that watsonx.data could not start
    ("sufficient resources were not available within the configured wait period") is resubmitted once on
    on-demand capacity. The capacity-usage check can't see this case (e.g. dedicated nodes still provisioning)."""
    pending = ss.get("fallback_bodies") or {}
    if not pending:
        return
    ondemand = next((c for c in caps if c.get("type") == "ondemand"), None)
    for a in apps:
        aid = a.get("id")
        item = pending.get(aid)
        if not item or item["eid"] != eid or str(a.get("state")).lower() != "failed":
            continue
        try:
            detail = client.get_application(eid, aid)
            reason = " ".join(str(x.get("message", "")) for x in detail.get("state_details") or [])
            if not any(k in reason for k in NO_RESOURCES):
                pending.pop(aid, None)  # failed for another reason: leave it to the user
                continue
            if not ondemand:
                st.warning(f"`{aid}` could not start on dedicated capacity and the engine has no on-demand capacity.")
                pending.pop(aid, None)
                continue
            body = copy.deepcopy(item["body"])
            body["capacity"] = {"id": ondemand["id"]}
            body["application_details"]["name"] = unique_app_name(item["base"])
            body["application_details"]["conf"]["spark.app.name"] = body["application_details"]["name"]
            res = client.submit_application(eid, body)
            new_id = res.get("id") or res.get("application_id") or "?"
            pending.pop(aid, None)
            ss.setdefault("fallback_log", []).insert(0, (aid, new_id))
            st.info(f"`{aid}` could not start on dedicated capacity (not enough resources) – resubmitted on "
                    f"on-demand capacity as `{new_id}`.")
        except Exception as e:  # noqa: BLE001
            show_error(e)


def capacity_label(cap: dict | None, names: dict) -> str:
    if not cap:
        return ""
    kind = {"dedicated": "🟦 dedicated", "ondemand": "🟩 on-demand"}.get(cap.get("type"), cap.get("type") or "?")
    name = names.get(cap.get("id"))
    return f"{kind} · {name}" if name and cap.get("type") == "dedicated" else f"{kind} · {cap.get('flavor', '')}"


def open_dialog(kind: str, **kw):
    if kind in ("new_engine", "auto_submit"):
        cache().pop("storage", None)  # storage registrations change (e.g. a bucket re-registered): fetch fresh
    ss["_spark_dlg"] = {"kind": kind, **kw}


def close_dialog():
    """on_dismiss for the Spark pop-ups; also resets the table selection so a row can be clicked again."""
    dlg = ss.pop("_spark_dlg", None)
    if dlg and dlg.get("kind") == "app":
        ss["_apps_tbl_v"] = ss.get("_apps_tbl_v", 0) + 1


@st.dialog("Create a new Spark engine", width="large", on_dismiss=close_dialog)
def new_engine_dialog():
    create_engine_form()


@st.dialog("Submit a Spark job", width="large", on_dismiss=close_dialog)
def submit_dialog(eng: dict):
    st.caption(f"Engine: **{engine_label(eng)}**")
    submit_job(eng)


@st.dialog("Auto submit a Spark job", width="large", on_dismiss=close_dialog)
def auto_submit_dialog():
    submit_job(None)


@st.dialog("Engine capacity", width="large", on_dismiss=close_dialog)
def capacity_dialog(eng: dict):
    st.caption(f"Engine: **{engine_label(eng)}**")
    capacity_panel(eng)


@st.dialog("Delete Spark engine", on_dismiss=close_dialog)
def delete_dialog(eng: dict):
    eid, name = wxd.engine_id(eng), wxd.engine_name(eng)
    st.warning(f"Delete **{name}** (`{eid}`)? Its capacities go with it, and running applications are stopped. "
               "This cannot be undone.")
    typed = st.text_input(f"Type the engine name **{name}** to confirm", key=f"del_confirm::{eid}")
    c1, c2 = st.columns(2)
    if c1.button("Cancel", width="stretch"):
        ss.pop("_spark_dlg", None)
        st.rerun()
    if c2.button("Delete engine", type="primary", width="stretch", disabled=typed.strip() != name):
        try:
            client.delete_spark_engine(eid)
        except Exception as e:  # noqa: BLE001
            show_error(e)
            return
        ss.setdefault("_deleted_engines", set()).add(eid)  # hide while watsonx.data finishes deleting
        ss["_flash"] = ("success", f"Engine **{name}** (`{eid}`) deleted.", time.time())
        cache().pop("engines", None)
        ss.pop("_spark_dlg", None)
        st.rerun()


@st.dialog("Application", width="large", on_dismiss=close_dialog)
def app_dialog(eng: dict, app_id: str):
    app_detail_body(eng, app_id)


APPS_REFRESH_SECONDS = 60


def applications(eng: dict):
    """The engine's applications, refreshed automatically while any job is active (see apps_fragment)."""
    h1, h2, h3 = st.columns([5, 1.6, 1], vertical_alignment="bottom")
    h1.markdown("### Applications")
    auto = h2.toggle("Auto-refresh", value=True, key="apps_auto",
                     help=f"Reload the list every {APPS_REFRESH_SECONDS}s while jobs are queued or running.")
    h3.button("🔄 Refresh", key="ref_apps", width="stretch")
    active = ss.get(f"_apps_active::{wxd.engine_id(eng)}", True)
    every = APPS_REFRESH_SECONDS if (auto and active and not ss.get("_spark_dlg")) else None
    st.fragment(run_every=every)(apps_list)(eng)


def apps_list(eng: dict):
    """Clicking a row opens its details (code, output, JSON) in a pop-up."""
    eid = wxd.engine_id(eng)
    try:
        apps = client.list_applications(eid)
    except Exception as e:  # noqa: BLE001
        show_error(e)
        return
    if not apps:
        if ss.get(f"_apps_active::{eid}", True):
            ss[f"_apps_active::{eid}"] = False
            st.rerun()  # nothing to watch: stop the auto-refresh timer
        st.info("No applications on this engine yet – use **🚀 Submit job**.")
        return
    try:
        caps = client.list_capacities(eid)
    except Exception:  # noqa: BLE001
        caps = []
    cap_names = {c["id"]: c.get("name") for c in caps}
    resubmit_failed_dedicated(eid, apps, caps)
    apps = sorted(apps, key=lambda a: a.get("submission_time") or a.get("creation_time") or "", reverse=True)
    was_active = ss.get(f"_apps_active::{eid}", True)
    now_active = any(str(a.get("state", "")).lower() in capacity_plan.ACTIVE_STATES for a in apps)
    ss[f"_apps_active::{eid}"] = now_active
    if was_active != now_active:
        st.rerun()  # start/stop the auto-refresh timer
    rows = [{
        "State": state_badge(a.get("state") or a.get("status", "")),
        "Name": (a.get("application_details") or {}).get("name") or a.get("spark_application_name", ""),
        "Capacity": capacity_label(a.get("capacity"), cap_names),
        "Submitted": short_time(a.get("submission_time") or a.get("creation_time")),
        "Finished": short_time(a.get("finish_time") or a.get("end_time") or a.get("failed_time")),
        "CPU hours": a.get("cpu_hours_used"),
        "ID": a.get("id") or a.get("application_id"),
    } for a in apps]
    st.caption("Click a row to see its details and output.")
    event = st.dataframe(pd.DataFrame(rows), hide_index=True, width="stretch", on_select="rerun",
                         selection_mode="single-row", key=f"apps_tbl::{eid}::{ss.get('_apps_tbl_v', 0)}",
                         height=min(38 * (len(rows) + 1) + 4, 640))
    sel = (event.selection.rows if event and getattr(event, "selection", None) else []) or []
    if sel:
        want = {"kind": "app", "eid": eid, "app_id": rows[sel[0]]["ID"]}
        if ss.get("_spark_dlg") != want:  # the row stays selected across reruns: only rerun once
            ss["_spark_dlg"] = want
            st.rerun()  # pop-ups are drawn by the full page, not by this fragment
    st.caption(f"Updated {time.strftime('%H:%M:%S')}" + (" · refreshing automatically while jobs are active"
                                                        if now_active else ""))
    query_timings(eng, apps)


# ------------------------------------------------------------------ TPC-DS timings
TPCDS_APP = re.compile(r"^tpcds-(q\d+[ab]?)-", re.I)
QUERY_TIME = re.compile(r"TPC-DS (Q\d+[AB]?) finished in ([\d.]+)s")
BATCH_GAP_SECONDS = 300  # submissions further apart than this start a new batch


def _ts(v):
    import datetime as dt
    try:
        return dt.datetime.fromisoformat(str(v).replace("Z", "+00:00")) if v else None
    except ValueError:
        return None


def _qorder(q: str) -> tuple[int, str]:
    return int(re.sub(r"\D", "", q) or 0), q[-1] if q[-1] in "ab" else ""


def tpcds_batches(apps: list[dict]) -> list[list[dict]]:
    """TPC-DS template jobs (named tpcds-<query>-<timestamp>) grouped into batches, newest first."""
    jobs = []
    for a in apps:
        name = (a.get("application_details") or {}).get("name") or a.get("spark_application_name") or ""
        m = TPCDS_APP.match(name)
        sub = _ts(a.get("submission_time") or a.get("creation_time"))
        if m and sub:
            jobs.append({"app": a, "query": m.group(1).lower(), "submitted": sub, "name": name})
    jobs.sort(key=lambda j: j["submitted"])
    batches: list[list[dict]] = []
    for j in jobs:
        if batches and (j["submitted"] - batches[-1][-1]["submitted"]).total_seconds() <= BATCH_GAP_SECONDS:
            batches[-1].append(j)
        else:
            batches.append([j])
    return batches[::-1]


def query_timings(eng: dict, apps: list[dict]):
    """How long each TPC-DS query job took: waiting for resources (submitted → started) and running
    (started → finished), from the applications API; optionally split into Spark start-up and the query
    itself, using the time each job prints ("TPC-DS Q5 finished in 12.3s")."""
    import datetime as dt

    import altair as alt

    batches = tpcds_batches(apps)
    if not batches:
        return
    eid = wxd.engine_id(eng)
    with st.expander("⏱ Query timings", expanded=True):
        def label(i):
            b = batches[i]
            done = sum(str(j["app"].get("state")).lower() in ("finished", "failed", "stopped", "killed") for j in b)
            return f"{b[0]['submitted']:%Y-%m-%d %H:%M} UTC · {len(b)} quer{'y' if len(b) == 1 else 'ies'} · {done} done"
        c1, c2 = st.columns([3, 2], vertical_alignment="bottom")
        pick = c1.selectbox("Batch", range(len(batches)), format_func=label, key=f"qt_batch::{eid}")
        split = c2.toggle("Split out the query time", key=f"qt_split::{eid}",
                          help="Reads each finished job's output for the time the query itself took (printed by the "
                               "template), so the bar shows Spark start-up and the query separately. One log read "
                               "per job, kept for later.")
        now = dt.datetime.now(dt.timezone.utc)
        rows, bars = [], []
        for j in sorted(batches[pick], key=lambda j: _qorder(j["query"])):
            a, q = j["app"], j["query"].upper()
            state = str(a.get("state") or "").lower()
            start = _ts(a.get("start_time"))
            end = _ts(a.get("end_time") or a.get("finish_time") or a.get("failed_time"))
            waiting = ((start or end or now) - j["submitted"]).total_seconds()
            running = ((end or now) - start).total_seconds() if start else 0.0
            query_s = None
            if split and start and end and state == "finished":
                key = f"qtime::{a.get('id')}"
                if key not in ss:
                    ss[key] = None
                    try:
                        bucket, endpoint = engine_home(eng)
                        res = wxd_storage.driver_log(client, endpoint, bucket, eid, a.get("id")) if endpoint else None
                        m = QUERY_TIME.search(res[1]) if res else None
                        ss[key] = float(m.group(2)) if m else None
                    except Exception:  # noqa: BLE001 - the bar just isn't split
                        pass
                query_s = ss.get(key)
            rows.append({"Query": q, "State": state_badge(state), "Waiting (s)": round(waiting),
                         "Running (s)": round(running), "Query only (s)": round(query_s, 1) if query_s else None,
                         "Total (s)": round(waiting + running), "CPU hours": a.get("cpu_hours_used"),
                         "Application": j["name"]})
            parts = [("waiting for resources", waiting)]
            if query_s is not None and query_s <= running:
                parts += [("Spark start-up & other", running - query_s), ("query", query_s)]
            else:
                parts += [("running" + (" (so far)" if state not in ("finished", "failed") else ""), running)]
            bars += [{"Query": q, "Phase": ph, "Seconds": round(sec, 1), "Order": n, "State": state}
                     for n, (ph, sec) in enumerate(parts)]

        df = pd.DataFrame(rows)
        first = min(j["submitted"] for j in batches[pick])
        ends = [_ts(j["app"].get("end_time") or j["app"].get("finish_time") or j["app"].get("failed_time"))
                for j in batches[pick]]
        m1, m2, m3, m4 = st.columns(4)
        m1.metric("Queries", len(rows))
        if all(ends):
            m2.metric("Batch wall-clock", f"{(max(ends) - first).total_seconds() / 60:.1f} min",
                      help="First submission to last finish")
        slow = max(rows, key=lambda r: r["Running (s)"])
        m3.metric("Slowest (running)", f"{slow['Query']} · {slow['Running (s)']} s")
        m4.metric("CPU hours", f"{sum(r['CPU hours'] or 0 for r in rows):.3f}")

        colors = {"waiting for resources": "#c6c6c6", "Spark start-up & other": "#8ab4f8", "query": "#1a73e8",
                  "running": "#1a73e8", "running (so far)": "#f9ab00"}
        phases = [p for p in colors if p in {b["Phase"] for b in bars}]
        chart = alt.Chart(pd.DataFrame(bars)).mark_bar().encode(
            y=alt.Y("Query:N", sort=[r["Query"] for r in rows], title=None),
            x=alt.X("sum(Seconds):Q", title="seconds"),
            color=alt.Color("Phase:N", scale=alt.Scale(domain=phases, range=[colors[p] for p in phases]),
                            legend=alt.Legend(orient="bottom", title=None)),
            order=alt.Order("Order:Q"),
            tooltip=["Query", "Phase", "Seconds", "State"],
        ).properties(height=max(26 * len(rows), 120))
        st.altair_chart(chart, width="stretch")
        st.caption("Waiting = submitted → started (queued for resources). Running = started → finished, including "
                   "Spark start-up" + ("; the darker part is the query itself, as timed by the job."
                                       if split else ". Turn on *Split out the query time* to see the query alone."))
        st.dataframe(df, hide_index=True, width="stretch")


STATE_ICONS = {"finished": "✅", "failed": "❌", "running": "🏃", "accepted": "⏳", "waiting": "⏳",
               "queued": "⏳", "submitted": "⏳", "stopped": "⏹", "killed": "⏹"}


def state_badge(state: str) -> str:
    return f"{STATE_ICONS.get(str(state).lower(), '•')} {state}"


def short_time(ts) -> str:
    """'2026-11-30T04:36:13.234Z' -> '2026-11-30 04:36 UTC'."""
    if not ts:
        return ""
    t = str(ts)
    return f"{t[:10]} {t[11:16]} UTC" if len(t) >= 16 and t[10] == "T" else t


def app_detail_body(eng: dict, app_id: str):
    eid = wxd.engine_id(eng)
    try:
        detail = client.get_application(eid, app_id)
    except Exception as e:  # noqa: BLE001
        show_error(e)
        return
    state = str(detail.get("state") or "")
    cap = detail.get("capacity") or {}
    m1, m2, m3, m4 = st.columns(4)
    m1.metric("State", state_badge(state))
    m2.metric("Capacity", {"dedicated": "Dedicated", "ondemand": "On-demand"}.get(cap.get("type"), "–"),
              help=cap.get("flavor"))
    m3.metric("CPU hours", detail.get("cpu_hours_used") if detail.get("cpu_hours_used") is not None else "–")
    m4.metric("Return code", detail.get("return_code") if detail.get("return_code") is not None else "–")
    st.caption(f"`{app_id}` · submitted {short_time(detail.get('submission_time'))}"
               + (f" · started {short_time(detail.get('start_time'))}" if detail.get("start_time") else "")
               + (f" · ended {short_time(detail.get('end_time') or detail.get('failed_time'))}"
                  if detail.get("end_time") or detail.get("failed_time") else ""))
    for d in detail.get("state_details") or []:
        if d.get("message"):
            (st.error if state.lower() == "failed" else st.info)(d["message"])
    if state.lower() not in TERMINAL_STATES:
        if st.button("⏹ Stop application", key=f"stop::{app_id}"):
            try:
                client.stop_application(eid, app_id)
                st.toast("Stop requested.")
            except Exception as e:  # noqa: BLE001
                show_error(e)
    app_args = (detail.get("application_details") or {}).get("arguments") or []
    src = wxd_storage.decode_code(app_args[0]) if app_args else None
    if src:
        with st.expander("Submitted code"):
            st.code(src, language="python")
        detail = copy.deepcopy(detail)
        detail["application_details"]["arguments"][0] = "<editor code – shown above>"
    job_output(eng, app_id, detail)
    with st.expander("Application details (JSON)"):
        st.json(masked(detail), expanded=False)


TERMINAL_STATES = ("finished", "failed", "stopped", "killed", "error", "completed")


def engine_home(eng: dict) -> tuple[str | None, str | None]:
    """(bucket, endpoint) of the engine home, where watsonx.data writes driver logs."""
    home = ((eng.get("configuration") or {}).get("engine_home") or {}).get("storage_name")
    if not home:
        home = ((client.get_spark_engine(wxd.engine_id(eng)).get("configuration") or {})
                .get("engine_home") or {}).get("storage_name")
    for s_ in cached("storage", client.list_storage) or []:
        d = wxd_storage.bucket_defaults(s_)
        if home in (d["bucket"], wxd.storage_name(s_)):
            return d["bucket"], d["endpoint"]
    return home, None


def job_output(eng: dict, app_id: str, detail: dict):
    """Show what the job printed, read from its driver log in the engine home bucket."""
    eid = wxd.engine_id(eng)
    st.markdown("#### Output")
    state = str(detail.get("state") or "").lower()
    okey = f"out::{ss.active}::{eid}::{app_id}"
    loaded = okey in ss
    clicked = st.button("🔄 Reload output" if loaded else "📄 Load output", key=f"btn::{okey}",
                        help="Reads the driver log from the engine home bucket with your IAM token.")
    if clicked or (state in TERMINAL_STATES and not loaded):
        try:
            bucket, endpoint = engine_home(eng)
            if not bucket or not endpoint:
                st.warning(f"Engine home bucket `{bucket}` is not a registered storage, so its endpoint is unknown.")
                return
            with st.spinner("Reading driver log…"):
                res = wxd_storage.driver_log(client, endpoint, bucket, eid, app_id)
            ss[okey] = (bucket, *res) if res else None
        except Exception as e:  # noqa: BLE001
            show_error(e)
            st.caption("Reading the log needs read access (e.g. Reader / Content Reader) on the engine home bucket.")
            return
    if okey not in ss:
        st.caption("The job is still running – load the output to see what it has printed so far.")
        return
    res = ss[okey]
    if res is None:
        st.info("No driver log yet. It appears once the driver starts, and is complete when the job ends.")
        return
    bucket, key, text = res
    view = st.radio("Show", ["Program output", "Full driver log"], horizontal=True, key=f"view::{okey}",
                    help="Program output keeps what the job printed (prints, DataFrame.show(), tracebacks) "
                         "and hides Spark's own logging.")
    if view == "Program output":
        body = wxd_storage.program_output(text) or "(the job printed nothing)"
    else:
        body = text if len(text) <= 400_000 else "… (start trimmed – download for the full log)\n" + text[-400_000:]
    with st.container(height=520):
        st.code(body, language=None)
    c1, c2 = st.columns([3, 1], vertical_alignment="center")
    c1.caption(f"`s3a://{bucket}/{key}` · {len(text) // 1024} KB" +
               ("" if state in TERMINAL_STATES else " · job still running, reload for more"))
    c2.download_button("⬇️ Full log", text, file_name=f"{app_id}-driver.log", key=f"dl::{okey}")


with tab_spark:
    flash = ss.get("_flash")
    if flash:
        if time.time() - flash[2] < 10:  # survives the extra reruns that follow an action
            getattr(st, flash[0])(flash[1])
        else:
            ss.pop("_flash", None)
    engines = cached("engines", client.list_spark_engines, ss.pop("_refresh_engines", False))
    gone = ss.get("_deleted_engines") or set()
    engines = [e for e in engines if wxd.engine_id(e) not in gone
               and wxd.engine_status(e).lower() not in ("deleting", "deleted")]
    if not engines:
        st.info("No Spark engines yet. **⚡ Auto submit** creates one for the job (it takes a few minutes to start).")
        n1, n2, _ = st.columns([1.4, 1.6, 3])
        if n1.button("⚡ Auto submit", type="primary", width="stretch"):
            open_dialog("auto_submit")
        if n2.button("➕ Create a Spark engine", width="stretch"):
            open_dialog("new_engine")
    else:
        ids = [wxd.engine_id(e) for e in engines]
        labels = {wxd.engine_id(e): engine_label(e) for e in engines}
        eng_key = f"eng::{ss.active}"
        pending = ss.pop("_select_engine", None)
        if pending in ids:
            ss[eng_key] = pending
        if ss.get(eng_key) not in ids:
            ss[eng_key] = ids[0]
        s1, s2, s6, s3, s4, s5 = st.columns([3.6, 1.3, 1.3, 1.3, 1.3, 0.6], vertical_alignment="bottom")
        chosen = s1.selectbox("Spark engine", ids, format_func=labels.get, key=eng_key)
        eng = next(e for e in engines if wxd.engine_id(e) == chosen)
        if s2.button("🚀 Submit job", type="primary", width="stretch"):
            open_dialog("submit", eid=chosen)
        if s6.button("⚡ Auto submit", width="stretch",
                     help="Submit to any running engine (picked at random), resuming or creating one if needed."):
            open_dialog("auto_submit")
        if s3.button("⚙️ Capacity", width="stretch"):
            open_dialog("capacity", eid=chosen)
        if s4.button("➕ New engine", width="stretch"):
            open_dialog("new_engine")
        if s5.button("🔄", key="ref_eng", help="Refresh engines", width="stretch"):
            ss["_refresh_engines"] = True
            st.rerun()
        paused = [ev for ev in engine_auto.WATCHER.events if ev["crn"] == client.instance_crn
                  and time.time() - ev["time"] < 3600]
        for ev in paused:
            st.caption(f"⏸ {time.strftime('%H:%M', time.localtime(ev['time']))} – paused **{ev['engine']}** "
                       f"automatically after {ev['idle_minutes']} idle minutes.")
        engine_availability(chosen)
        engine_actions(eng)
        st.divider()
        applications(eng)

    # ---- pop-ups (one at a time)
    dlg = ss.get("_spark_dlg")
    if dlg:
        kind = dlg["kind"]
        dlg_eng = next((e for e in engines if wxd.engine_id(e) == dlg.get("eid")), None)
        if kind == "new_engine":
            new_engine_dialog()
        elif kind == "auto_submit":
            auto_submit_dialog()
        elif kind == "submit" and dlg_eng:
            submit_dialog(dlg_eng)
        elif kind == "capacity" and dlg_eng:
            capacity_dialog(dlg_eng)
        elif kind == "app" and dlg_eng:
            app_dialog(dlg_eng, dlg["app_id"])
        elif kind == "delete" and dlg_eng:
            delete_dialog(dlg_eng)
        else:
            close_dialog()


# ===================================================================== SQL tab
with tab_sql:
    mode = st.radio("Query engine", ["Presto", "Spark query server"], horizontal=True, key="sql_mode")
    target = None  # callable(sql, catalog, user, max_rows) -> (cols, rows)

    if mode == "Presto":
        p1, p2 = st.columns([5, 1], vertical_alignment="bottom")
        refresh_p = p2.button("🔄", key="ref_presto", help="Refresh Presto engines")
        presto = cached("presto", client.list_presto_engines, refresh_p)
        if not presto:
            st.info("No Presto engines on this connection.")
        else:
            p_ids = [e.get("id") for e in presto]
            p_lbl = {e.get("id"): f"{e.get('display_name') or e.get('id')} · {e.get('_kind')} · {e.get('status', '?')}"
                     for e in presto}
            pid = p1.selectbox("Presto engine", p_ids, format_func=p_lbl.get, key=f"presto::{ss.active}")
            peng = next(e for e in presto if e.get("id") == pid)
            host, port = wxd_sql.presto_host(peng)
            st.caption(f"Host `{host or 'n/a'}:{port}` · catalogs must be associated with this engine to be queryable.")

            def target(sql, catalog, user, max_rows, _e=peng):
                return wxd_sql.run_presto(_e, sql, user=user, api_key=client.api_key,
                                          catalog=catalog, max_rows=max_rows)
    else:
        spark_engines = cached("engines", client.list_spark_engines)
        if not spark_engines:
            st.info("No Spark engines on this connection – create one on the Spark tab.")
        else:
            q1, q2 = st.columns(2)
            s_ids = [wxd.engine_id(e) for e in spark_engines]
            seid = q1.selectbox("Spark engine", s_ids,
                                format_func={wxd.engine_id(e): engine_label(e) for e in spark_engines}.get,
                                key=f"qs_eng::{ss.active}")
            servers, qs_err = [], None
            try:
                servers = client.list_query_servers(seid)
            except Exception as e:  # noqa: BLE001
                qs_err = e
            MANUAL = "__manual__"
            sv_ids = [s.get("id") or s.get("query_server_id") for s in servers] + [MANUAL]
            sv_lbl = {(s.get("id") or s.get("query_server_id")):
                      f"{s.get('display_name') or s.get('name') or s.get('id')} · {s.get('state') or s.get('status', '?')}"
                      for s in servers} | {MANUAL: "Enter ID / connection URI…"}
            sid = q2.selectbox("Query server", sv_ids, format_func=sv_lbl.get, key=f"qs::{ss.active}::{seid}")
            if sid == MANUAL:
                if qs_err:
                    st.caption("Couldn't list query servers automatically – start one in the watsonx.data "
                               "console (Spark engine → Query servers) and paste its ID or connection URI.")
                manual = st.text_input("Query server ID or connection URI",
                                       placeholder="ID, or /lakehouse/api/v3/spark_engines/…/connect/cliservice")
                uri = (manual.strip() if "/" in manual else
                       wxd_sql.query_server_uri(seid, manual.strip()) if manual.strip() else None)
            else:
                uri = wxd_sql.query_server_uri(seid, sid)
            if uri:
                st.caption(f"Endpoint `{uri}`")

                def target(sql, catalog, user, max_rows, _uri=uri):
                    return wxd_sql.run_spark_query_server(client, _uri, sql, user=user,
                                                          catalog=catalog, max_rows=max_rows)

    if target is not None:
        c1, c2, c3 = st.columns([2, 2, 1])
        ctx_catalog = c1.selectbox("Catalog context", selected or [None],
                                   format_func=lambda x: x or "— check a catalog on the left —")
        sql_user = c2.text_input("SQL username", value=wxd_sql.default_sql_user(email),
                                 help="SaaS expects ibmlhapikey_<your IBM id email>; the password is your API key.")
        max_rows = c3.number_input("Max rows", 10, 100000, 1000, step=100)

        if ctx_catalog:
            default_sql = (f"SHOW SCHEMAS FROM {ctx_catalog}" if mode == "Presto"
                           else f"SHOW NAMESPACES IN {ctx_catalog}")
        else:
            default_sql = "SELECT 1"
        sql = st.text_area("SQL", value=default_sql, height=160, key=f"sql::{ss.active}::{mode}::{ctx_catalog}")

        if st.button("▶ Run", type="primary", disabled=not sql.strip()):
            t0 = time.time()
            try:
                with st.spinner("Running query…"):
                    cols, rows = target(sql, ctx_catalog, sql_user.strip(), int(max_rows))
                cache()["sql_result"] = (cols, rows, time.time() - t0, mode)
            except Exception as e:  # noqa: BLE001
                cache().pop("sql_result", None)
                show_error(e)

        res = cache().get("sql_result")
        if res:
            cols, rows, secs, rmode = res
            st.caption(f"{len(rows)} row(s) · {secs:.1f}s · {rmode}")
            st.dataframe(pd.DataFrame(rows, columns=cols or None), hide_index=True, width="stretch")


# ================================================================ Notebook tab
NEW_LAB = "__new_lab__"
# Lab sessions outlive a browser refresh; keyed per user (API key hash) so users never share one.
LAB_SESSIONS: dict = wxd_lab.SESSIONS


def lab_id(lab: dict) -> str:
    return lab.get("id") or lab.get("cluster_id") or "?"


def lab_state(lab: dict) -> str:
    return str(lab.get("state") or lab.get("status") or "unknown").lower()


def session_key(eid: str, lid: str) -> str:
    who = hashlib.sha256(client.api_key.encode()).hexdigest()[:16]
    return f"{who}:{client.instance_crn}:{eid}:{lid}"


def create_lab_form(eid: str):
    st.markdown("#### Create a Spark lab")
    st.caption("A Spark lab is a long-running interactive Spark cluster on this engine. "
               "JupyterLab runs inside it and is embedded here through watsonx.data's gateway.")
    c1, c2, c3 = st.columns(3)
    name = c1.text_input("Lab name", value=f"{user_slug}-lab"[:32])
    version = c2.selectbox("Spark version", ["3.5", "3.4"], key="lab_ver")
    executors = c3.number_input("Executors", 1, 50, 1)
    d1, d2, d3, d4 = st.columns(4)
    drv_cores = d1.number_input("Driver cores", 1, 16, 1)
    drv_mem = d2.number_input("Driver memory (GB)", 1, 64, 4)
    exe_cores = d3.number_input("Executor cores", 1, 16, 1)
    exe_mem = d4.number_input("Executor memory (GB)", 1, 64, 4)
    with_catalogs = st.toggle(f"Pre-configure checked catalogs ({', '.join(selected) or 'none'})", value=bool(selected))

    sql_user = wxd_sql.default_sql_user(email)
    conf = {
        "ae.spark.executor.count": str(executors),
        "spark.driver.cores": str(drv_cores), "spark.driver.memory": f"{drv_mem}G",
        "spark.executor.cores": str(exe_cores), "spark.executor.memory": f"{exe_mem}G",
        # same credential the IBM VS Code extension passes so the lab can reach watsonx.data
        "spark.hadoop.wxd.apikey": "Basic " + base64.b64encode(f"{sql_user}:{client.api_key}".encode()).decode(),
    }
    if with_catalogs:
        for c in catalogs:
            if wxd.catalog_name(c) in selected:
                conf.update(wxd.build_catalog_conf(c, client.api_key, include_credentials=True))
        conf.update(das_conf([c for c in catalogs if wxd.catalog_name(c) in selected]))
        conf["spark.wxd.catalog"] = ",".join(selected)
        conf.pop("spark.wxd.catalog.type", None)
    body = {"cluster_details": {"name": name, "runtime": {"spark_version": version}, "conf": conf, "env": {}}}
    with st.expander("Request preview (secrets masked)"):
        st.json(masked(body))
    if st.button("Create lab", type="primary", disabled=not name.strip()):
        try:
            with st.spinner("Creating Spark lab…"):
                res = client.create_lab(eid, body)
            new_id = (res or {}).get("cluster_id") or (res or {}).get("id")
            cache().pop(f"labs::{eid}", None)
            if new_id:
                ss["_select_lab"] = new_id
            st.toast("Lab requested – it takes a few minutes to start.", icon="🧪")
            st.rerun()
        except Exception as e:  # noqa: BLE001
            show_error(e)


def start_jupyter(eid: str, lab: dict, password: str):
    key = session_key(eid, lab_id(lab))
    old = LAB_SESSIONS.pop(key, None)
    if old:
        old.close()
    sql_user = wxd_sql.default_sql_user(email)
    # Fresh details, like IBM's extension: current state + connect_endpoint (newer backends need it)
    try:
        detail = client.get_lab(eid, lab_id(lab)) or {}
    except Exception as e:  # noqa: BLE001
        show_error(e)
        return
    state = lab_state(detail) if (detail.get("state") or detail.get("status")) else lab_state(lab)
    if state not in ("running", "active"):
        st.warning(f"The lab is `{state}` right now – wait until it is running, then try again.")
        cache().pop(f"labs::{eid}", None)
        return
    endpoint = client.find_connect_endpoint(detail)
    ws_url = client.lab_ws_url(eid, lab_id(lab), endpoint)
    sess = wxd_lab.LabSession(
        ws_url,
        lambda: {"Authorization": f"Bearer {client.lakehouse_token(sql_user)}",
                 "AuthInstanceId": client.instance_crn},
        password=password or client.api_key,
    )
    with st.status("Starting JupyterLab on the Spark lab…", expanded=True) as status:
        try:
            sess.progress = lambda line: st.caption(line)
            st.write("Opening watsonx.data gateway (WebSocket)…")
            port = sess.open_gateway()
            st.write(f"Gateway listening on `127.0.0.1:{port}` – logging in over SSH as `spark`…")
            candidates = [("your password" if password else "API key", password or client.api_key)]
            if password:
                candidates.append(("API key", client.api_key))
            candidates.append(("watsonx.data token", client.lakehouse_token(sql_user)))
            try:
                sess.ssh_login(candidates=candidates)
            except Exception as e:  # noqa: BLE001
                hint = sess.gateway.last_error or str(e)
                raise RuntimeError(f"SSH login through the gateway failed: {hint}") from e
            st.write(f"Logged in ({next((x for x in sess.auth_log if x.endswith('OK')), 'ok')}).")
            st.write("Checking how the lab accepts commands…")
            sess.detect_exec_mode()
            st.write("Checking for JupyterLab in the lab…")
            launcher = sess.ensure_jupyter()
            st.write(f"Installing the **{wxd_lab.KERNEL_DISPLAY_NAME}** kernel…")
            sess.install_kernel([wxd.catalog_name(c) for c in catalogs])
            st.write("Installing the **watsonx.data** sidebar…")
            sess.install_labextension()
            st.write(f"Starting JupyterLab (`{launcher}`)…")
            # passed to JupyterLab's environment (inherited by its kernels), never written to disk
            sess.start_jupyter(launcher, env={
                "WXD_INSTANCE_CRN": client.instance_crn,
                "WXD_BASE_URL": client.base_url,
                "WXD_CATALOGS": ",".join(selected),
                "WXD_API_KEY": client.api_key,
            }, secret_env=("WXD_API_KEY",))
            sess.write_notebook("wxd_quickstart.ipynb", wxd_lab.quickstart_notebook(list(selected)))
            st.write("Forwarding JupyterLab to this machine…")
            sess.start_forward()
            LAB_SESSIONS[key] = sess
            status.update(label="JupyterLab is running", state="complete", expanded=False)
            st.rerun()
        except Exception as e:  # noqa: BLE001
            sess.close(stop_jupyter=False)
            status.update(label="Could not start JupyterLab", state="error", expanded=True)
            st.error(str(e))
            with st.expander("Diagnostics", expanded=True):
                st.markdown(
                    f"- Gateway: `{ws_url}` ({'connect_endpoint from lab details' if endpoint else 'default path'})\n"
                    f"- Token: {getattr(client, 'lakehouse_token_source', 'n/a')}\n"
                    f"- Token error: {getattr(client, 'lakehouse_token_error', None) or '—'}\n"
                    f"- SSH: user `spark`, password = {'custom' if password else 'your API key'}"
                )
                if getattr(sess, "auth_log", None):
                    st.caption("SSH login steps:")
                    st.code("\n".join(sess.auth_log), language=None)
                if getattr(sess, "exec_log", None):
                    st.caption("Remote command attempts:")
                    st.code("\n".join(sess.exec_log), language=None)
                st.caption("Lab details returned by watsonx.data:")
                st.json(masked(detail), expanded=False)


with tab_nb:
    if not engines:
        st.info("No Spark engines on this connection – create one on the Spark tab.")
    else:
        n1, n2, n3 = st.columns([3, 3, 0.6], vertical_alignment="bottom")
        e_ids = [wxd.engine_id(e) for e in engines]
        nb_eid = n1.selectbox("Spark engine", e_ids, key=f"nb_eng::{ss.active}",
                              format_func={wxd.engine_id(e): engine_label(e) for e in engines}.get)
        refresh_labs = n3.button("🔄", key="ref_labs", help="Refresh labs")
        labs = cached(f"labs::{nb_eid}", lambda: client.list_labs(nb_eid), refresh_labs)
        l_ids = [lab_id(lab) for lab in labs] + [NEW_LAB]
        l_lbl = {lab_id(lab): f"{lab.get('name') or lab_id(lab)[:8]} · {lab_state(lab)}" for lab in labs} | \
                {NEW_LAB: "➕ Create new Spark lab"}
        lab_key = f"nb_lab::{ss.active}::{nb_eid}"
        pending_lab = ss.pop("_select_lab", None)
        if pending_lab in l_ids:
            ss[lab_key] = pending_lab
        if ss.get(lab_key) not in l_ids:
            ss[lab_key] = l_ids[0]
        lid = n2.selectbox("Spark lab", l_ids, key=lab_key, format_func=l_lbl.get)

        if lid == NEW_LAB:
            create_lab_form(nb_eid)
        else:
            lab = next(x for x in labs if lab_id(x) == lid)
            state = lab_state(lab)
            sess = LAB_SESSIONS.get(session_key(nb_eid, lid))
            connected = bool(sess and sess.alive() and sess.url)

            a1, a2, a3, a4 = st.columns([1.4, 1.2, 1.2, 3])
            a1.metric("Lab", state)
            if state == "paused":
                if a2.button("▶️ Resume", key="lab_resume"):
                    try:
                        client.resume_lab(nb_eid, lid)
                        cache().pop(f"labs::{nb_eid}", None)
                        st.rerun()
                    except Exception as e:  # noqa: BLE001
                        show_error(e)
            elif a2.button("⏸ Pause", key="lab_pause", disabled=state not in ("running", "active")):
                try:
                    if sess:
                        sess.close()
                        LAB_SESSIONS.pop(session_key(nb_eid, lid), None)
                    client.pause_lab(nb_eid, lid)
                    cache().pop(f"labs::{nb_eid}", None)
                    st.rerun()
                except Exception as e:  # noqa: BLE001
                    show_error(e)
            with a3.popover("🗑️ Delete"):
                st.write("Delete this lab? Notebooks saved only in the lab are lost.")
                if st.button("Yes, delete lab", type="primary"):
                    try:
                        if sess:
                            sess.close(stop_jupyter=False)
                            LAB_SESSIONS.pop(session_key(nb_eid, lid), None)
                        client.delete_lab(nb_eid, lid)
                        cache().pop(f"labs::{nb_eid}", None)
                        st.rerun()
                    except Exception as e:  # noqa: BLE001
                        show_error(e)

            if connected:
                with a4:
                    st.caption("JupyterLab is running on the lab, embedded below.")
                    b1, b2 = st.columns(2)
                    b1.link_button("Open in new tab ↗", sess.url)
                    if b2.button("Disconnect", key="lab_disconnect"):
                        sess.close()
                        LAB_SESSIONS.pop(session_key(nb_eid, lid), None)
                        st.rerun()
                st.iframe(sess.url, height=820)
            elif state not in ("running", "active"):
                st.info(f"The lab is `{state}`. JupyterLab can start once it is running – refresh with 🔄.")
            else:
                st.markdown("##### Start JupyterLab")
                st.caption("Opens watsonx.data's gateway to the lab, starts JupyterLab inside it and embeds it "
                           "here, with **watsonx.data Spark** kernels: pick *watsonx.data Spark · <catalog>* in the launcher and "
                           "`spark` is ready for that catalog, or *(pick catalogs)* to choose with checkboxes. Your API key is passed to "
                           "JupyterLab's environment, not written to disk; without it the kernel asks for it. "
                           "Works when this app runs on your machine (the page is served from localhost).")
                pw = st.text_input("Lab SSH password", type="password", key="lab_pw",
                                   placeholder="leave empty to use your API key",
                                   help="The lab's SSH login for user 'spark'. watsonx.data uses your API key "
                                        "by default.")
                if st.button("🚀 Start JupyterLab", type="primary"):
                    start_jupyter(nb_eid, lab, pw)
