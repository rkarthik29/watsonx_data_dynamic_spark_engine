"""Smoke test: render the app against a mocked watsonx.data and check the Spark job
request carries catalog access through job conf only (no engine association).

    .venv/bin/python -m pytest tests/ -q      (or: .venv/bin/python tests/test_app_smoke.py)
"""
from __future__ import annotations

import json
import os
import sys
from unittest import mock

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, ROOT)

import wxd_client as wxd  # noqa: E402
import engine_auto  # noqa: E402

engine_auto.WATCHER.minutes = 0  # no background idle checks against the mocks
# submit checks the engine's current state; by default it is whatever the (patched) engine list says
wxd.WxdClient.get_spark_engine = lambda self, eid: next(e for e in self.list_spark_engines() if wxd.engine_id(e) == eid)

CRN = "crn:v1:bluemix:public:lakehouse:eu-gb:a/acct:inst-guid::"
BUCKET = "wxd-bucket"
CATALOG = {
    "name": "iceberg_demo", "type": "iceberg", "associated_engines": ["presto1"],
    "associated_storage": [BUCKET], "storage_endpoint": "https://s3.eu-gb.cloud-object-storage.appdomain.cloud",
    "mds_connection_information": {
        "thrift_uri": f"https://eu-gb.lakehouse.cloud.ibm.com:443/api/v1/metadata/thrift?instanceId={CRN}&catalog=iceberg_demo"},
}
STORAGE = [{"display_name": BUCKET, "connection": {
    "name": BUCKET, "endpoint": "https://s3.eu-gb.cloud-object-storage.appdomain.cloud", "region": "eu-gb"}}]
ENGINE = {"id": "spark1", "display_name": "spark1", "status": "running"}
CONN = {"name": "test", "api_key": "KEY123", "crn": CRN, "runner_path": f"s3a://{BUCKET}/dynamic-spark/runner.py"}


def test_conf_helpers():
    conf = wxd.build_catalog_conf(CATALOG, "KEY123")
    assert conf["spark.hadoop.metastore.client.thrift.transport.mode"] == "http"
    assert conf["spark.hadoop.metastore.client.thrift.http.path"].startswith("api/v1/metadata/thrift?instanceId=")
    assert conf["spark.sql.catalog.iceberg_demo.hadoop.metastore.client.thrift.transport.mode"] == "http"
    das = wxd.bucket_access_conf(wxd.catalog_buckets(CATALOG), api_key="KEY123", user="ibmlhapikey_a@b.c",
                                 base_url="https://eu-gb.lakehouse.cloud.ibm.com/lakehouse/api", crn=CRN)
    assert das["spark.hadoop.wxd.cas.endpoint"] == "https://eu-gb.lakehouse.cloud.ibm.com/cas/v1/signature"
    assert das[f"spark.hadoop.fs.s3a.bucket.{BUCKET}.endpoint"] == "s3.eu-gb.cloud-object-storage.appdomain.cloud"
    assert "WatsonxCredentialsProvider" in das[f"spark.hadoop.fs.s3a.bucket.{BUCKET}.aws.credentials.provider"]
    # thrift:// metastores keep the binary transport
    assert wxd.metastore_http_conf("x", "thrift://host:9083") == {}


def test_app_spark_tab_payload(engine=None, extra=()):
    from streamlit.testing.v1 import AppTest
    engine = engine or ENGINE

    def js_eval(js_expressions="", key=None, **_):
        if key == "ls_load":
            return json.dumps({"list": json.dumps([CONN]), "old": None})
        return None

    submitted = {}
    patches = [
        mock.patch("streamlit_js_eval.streamlit_js_eval", side_effect=js_eval),
        mock.patch.object(wxd.WxdClient, "token", return_value="tok"),
        mock.patch.object(wxd.WxdClient, "identity", return_value={"email": "a@b.c"}),
        mock.patch.object(wxd.WxdClient, "list_catalogs", return_value=[CATALOG]),
        mock.patch.object(wxd.WxdClient, "list_storage", return_value=STORAGE),
        mock.patch.object(wxd.WxdClient, "list_spark_engines", return_value=[engine]),
        mock.patch.object(wxd.WxdClient, "list_presto_engines", return_value=[]),
        *extra,
        mock.patch.object(wxd.WxdClient, "list_tshirt_sizes", return_value=[{"label": "b-2-4", "core": 1, "memory": 4, "type": "balanced"}, {"label": "b-2-8", "core": 2, "memory": 8, "type": "balanced"}, {"label": "c-5-10", "core": 5, "memory": 10, "type": "cpu_optimized"}]),
        mock.patch.object(wxd.WxdClient, "list_query_servers", return_value=[]),
        mock.patch.object(wxd.WxdClient, "list_labs", return_value=[]),
        mock.patch.object(wxd.WxdClient, "list_applications", return_value=[]),
        mock.patch.object(wxd.WxdClient, "list_capacities", return_value=DEFAULT_OD),
        mock.patch.object(wxd.WxdClient, "list_flavors", return_value=[]),
        mock.patch.object(wxd.WxdClient, "associate_catalogs", side_effect=AssertionError("must not associate")),
        mock.patch.object(wxd.WxdClient, "submit_application",
                          side_effect=lambda eid, body: submitted.update(eid=eid, body=body) or {"id": "app-1"}),
    ]
    for p in patches:
        p.start()
    try:
        at = AppTest.from_file(os.path.join(ROOT, "app.py"), default_timeout=60)
        at.run()
        assert not at.exception, at.exception
        for cb in at.checkbox:
            if "iceberg_demo" in (cb.key or ""):
                cb.check()
        at.run()
        assert not at.exception, at.exception
        next(b for b in at.button if b.label == "🚀 Submit job").click()
        at.run()
        assert not at.exception, at.exception
        tpl = [sb for sb in at.selectbox if sb.key == "spark_template"]
        assert tpl, "template selector not rendered"
        q3 = next(o for o in tpl[0].options if o.startswith("TPC-DS Q3"))
        tpl[0].select(q3)
        at.run()
        assert not at.exception, at.exception
        btn = [b for b in at.button if "Submit application" in b.label]
        assert btn, "submit button not rendered"
        btn[0].click()
        at.run()
        assert not at.exception, at.exception
    finally:
        for p in patches:
            p.stop()

    assert submitted, "submit_application was not called"
    det = submitted["body"]["application_details"]
    conf = det["conf"]
    assert submitted["eid"] == "spark1"
    assert det["application"] == CONN["runner_path"]
    assert det["name"].startswith("a-b-c-job-") or "-job-" in det["name"], det["name"]
    assert conf["spark.wxd.catalog"] == "iceberg_demo"
    assert conf["spark.hadoop.metastore.client.thrift.transport.mode"] == "http"
    assert conf["spark.hadoop.wxd.cas.endpoint"].endswith("/cas/v1/signature")
    assert conf["spark.hadoop.wxd.apikey"].startswith("Basic ")
    assert f"spark.hadoop.fs.s3a.bucket.{BUCKET}.aws.credentials.provider" in conf
    assert submitted["body"]["capacity"] == {"id": "cap-od"}  # engine has only on-demand
    assert conf["spark.executor.instances"] == "2" and conf["spark.executor.memory"] == "4g"
    assert len(det["name"]) <= 32
    # the selected TPC-DS template is what was sent (inline, gzip+base64 in argument 0)
    import wxd_storage
    sent = wxd_storage.decode_code(det["arguments"][0])
    assert sent and "i_manufact_id = 128" in sent and 'createOrReplaceTempView' in sent, sent[:200]


LOG = """03:02:42.458 [Thread-8] INFO org.apache.spark.SparkContext -- Running Spark version 3.5.4
SLF4J: Defaulting to no-operation (NOP) logger implementation
===== iceberg_demo =====
+----------+
|namespace |
+----------+
|tpcds_sf10|
+----------+
03:02:50.001 [Thread-8] WARN hive.metastore -- something
\tat org.example.Foo.bar(Foo.java:1)
E2E_OK
"""


def test_submit_resumes_a_paused_engine_first():
    """A paused engine answers a submission with a bare 409 Conflict: Submit resumes it first."""
    paused = {**ENGINE, "status": "paused"}
    states, calls = ["paused", "running"], []

    def get(self, eid):
        return {**ENGINE, "status": states.pop(0) if len(states) > 1 else states[0]}
    test_app_spark_tab_payload(paused, (
        mock.patch.object(wxd.WxdClient, "get_spark_engine", get),
        mock.patch.object(wxd.WxdClient, "resume_spark_engine", side_effect=lambda eid: calls.append(eid) or {}),
    ))
    assert calls == ["spark1"], calls


def test_applications_output_viewer():
    from streamlit.testing.v1 import AppTest
    import wxd_storage

    def js_eval(js_expressions="", key=None, **_):
        return json.dumps({"list": json.dumps([CONN]), "old": None}) if key == "ls_load" else None

    app = {"id": "app-9", "state": "finished", "application_details": {"name": "x", "arguments": []}}
    eng = dict(ENGINE, configuration={"engine_home": {"storage_name": BUCKET}})
    patches = [
        mock.patch("streamlit_js_eval.streamlit_js_eval", side_effect=js_eval),
        mock.patch.object(wxd.WxdClient, "token", return_value="tok"),
        mock.patch.object(wxd.WxdClient, "identity", return_value={"email": "a@b.c"}),
        mock.patch.object(wxd.WxdClient, "list_catalogs", return_value=[CATALOG]),
        mock.patch.object(wxd.WxdClient, "list_storage", return_value=STORAGE),
        mock.patch.object(wxd.WxdClient, "list_spark_engines", return_value=[eng]),
        mock.patch.object(wxd.WxdClient, "list_presto_engines", return_value=[]),
        mock.patch.object(wxd.WxdClient, "list_tshirt_sizes", return_value=[{"label": "b-2-4", "core": 1, "memory": 4, "type": "balanced"}, {"label": "b-2-8", "core": 2, "memory": 8, "type": "balanced"}, {"label": "c-5-10", "core": 5, "memory": 10, "type": "cpu_optimized"}]),
        mock.patch.object(wxd.WxdClient, "list_query_servers", return_value=[]),
        mock.patch.object(wxd.WxdClient, "list_labs", return_value=[]),
        mock.patch.object(wxd.WxdClient, "list_applications", return_value=[app]),
        mock.patch.object(wxd.WxdClient, "get_application", return_value=app),
        mock.patch.object(wxd.WxdClient, "list_capacities", return_value=DEFAULT_OD),
        mock.patch.object(wxd.WxdClient, "list_flavors", return_value=[]),
        mock.patch.object(wxd_storage, "driver_log", return_value=("spark/spark1/logs/app-9/spark-driver-0", LOG)),
    ]
    for p in patches:
        p.start()
    try:
        at = AppTest.from_file(os.path.join(ROOT, "app.py"), default_timeout=60)
        at.run()
        assert not at.exception, at.exception
        assert any("app-9" in str(df.value.get("ID", [])) for df in at.dataframe)  # list only, no details
        assert not any("E2E_OK" in c.value for c in at.code)
        at.session_state["_spark_dlg"] = {"kind": "app", "eid": "spark1", "app_id": "app-9"}  # = row click
        at.run()
        assert not at.exception, at.exception
        codes = [c.value for c in at.code]
        out = next((c for c in codes if "E2E_OK" in c), None)
        assert out, "program output not shown"
        assert "|tpcds_sf10|" in out and "INFO org.apache" not in out and "SLF4J" not in out, out
        radio = next(r for r in at.radio if (r.key or "").startswith("view::"))
        radio.set_value("Full driver log")
        at.run()
        assert any("INFO org.apache.spark.SparkContext" in c.value for c in at.code)
    finally:
        for p in patches:
            p.stop()


def _engine_app(engines, calls, caps):
    def js_eval(js_expressions="", key=None, **_):
        return json.dumps({"list": json.dumps([CONN]), "old": None}) if key == "ls_load" else None
    return [
        mock.patch("streamlit_js_eval.streamlit_js_eval", side_effect=js_eval),
        mock.patch.object(wxd.WxdClient, "token", return_value="tok"),
        mock.patch.object(wxd.WxdClient, "identity", return_value={"email": "a@b.c"}),
        mock.patch.object(wxd.WxdClient, "list_catalogs", return_value=[CATALOG]),
        mock.patch.object(wxd.WxdClient, "list_storage", return_value=STORAGE),
        mock.patch.object(wxd.WxdClient, "list_spark_engines", return_value=engines),
        mock.patch.object(wxd.WxdClient, "list_presto_engines", return_value=[]),
        mock.patch.object(wxd.WxdClient, "list_tshirt_sizes", return_value=[{"label": "b-2-4", "core": 1, "memory": 4, "type": "balanced"}, {"label": "b-2-8", "core": 2, "memory": 8, "type": "balanced"}, {"label": "c-5-10", "core": 5, "memory": 10, "type": "cpu_optimized"}]),
        mock.patch.object(wxd.WxdClient, "list_query_servers", return_value=[]),
        mock.patch.object(wxd.WxdClient, "list_labs", return_value=[]),
        mock.patch.object(wxd.WxdClient, "list_applications", return_value=[]),
        mock.patch.object(wxd.WxdClient, "list_capacities", return_value=caps),
        mock.patch.object(wxd.WxdClient, "list_flavors", return_value=[]),
        mock.patch.object(wxd.WxdClient, "create_spark_engine",
                          side_effect=lambda body: calls.append(("create", body)) or {"id": "spark9"}),
        mock.patch.object(wxd.WxdClient, "update_capacity",
                          side_effect=lambda e, c, b: calls.append(("update", e, c, b)) or {}),
        mock.patch.object(wxd.WxdClient, "add_capacity",
                          side_effect=lambda e, b: calls.append(("add", e, b)) or {}),
    ]


DEFAULT_OD = [{"id": "cap-od", "type": "ondemand", "status": "active", "is_default": True,
               "ondemand_details": {"flavor": "mx2.16x128", "resource_limit": {"cores": "8", "memory": "32"}}}]


def _run(patches, steps):
    from streamlit.testing.v1 import AppTest
    for p in patches:
        p.start()
    try:
        at = AppTest.from_file(os.path.join(ROOT, "app.py"), default_timeout=60)
        at.run()
        assert not at.exception, at.exception
        for step in steps:
            step(at)
            at.run()
            assert not at.exception, at.exception
        return at
    finally:
        for p in patches:
            p.stop()


def test_create_engine_dedicated_then_adds_capacity():
    """Create ignores capacity, so the app creates the engine, then adds the dedicated capacity."""
    calls = []
    _run(_engine_app([], calls, DEFAULT_OD), [
        lambda at: next(b for b in at.button if "Create a Spark engine" in b.label).click(),
        lambda at: next(r for r in at.radio if r.label == "Capacity").set_value("Dedicated"),
        lambda at: next(n for n in at.number_input if n.label == "Maximum nodes").set_value(3),
        lambda at: next(b for b in at.button if b.label == "Create engine").click(),
    ])
    create = next(c for c in calls if c[0] == "create")[1]
    assert "associated_catalogs" not in create and "default_capacity" not in create["configuration"], create
    add = next(c for c in calls if c[0] == "add")
    assert add[1] == "spark9"
    # dedicated flavours carry the "ibm." prefix (console list); capacity name sent at top level
    assert add[2] == {"type": "dedicated", "name": "a-spark-dedicated",
                      "dedicated_details": {"flavor": "ibm.bx2.16x64", "min_nodes": 1, "max_nodes": 3}}, add[2]


def test_create_engine_ondemand_updates_limit():
    calls = []
    _run(_engine_app([], calls, DEFAULT_OD), [
        lambda at: next(b for b in at.button if "Create a Spark engine" in b.label).click(),
        lambda at: next(n for n in at.number_input if n.label == "Cores").set_value(24),
        lambda at: next(b for b in at.button if b.label == "Create engine").click(),
    ])
    upd = next(c for c in calls if c[0] == "update")
    assert upd[1:3] == ("spark9", "cap-od")
    # memory carries a unit (the API rejects a bare number); flavour unchanged so not sent
    assert upd[3] == {"ondemand_details": {"resource_limit": {"cores": "24", "memory": "192G"}}}, upd[3]


def test_capacity_panel_updates_existing_engine():
    calls = []
    eng = dict(ENGINE, configuration={"default_capacity": DEFAULT_OD[0]})
    _run(_engine_app([eng], calls, DEFAULT_OD), [
        lambda at: next(b for b in at.button if b.label == "⚙️ Capacity").click(),
        lambda at: next(n for n in at.number_input if n.key == "odc::spark1").set_value(16),
        lambda at: next(b for b in at.button if b.key == "odb::spark1").click(),
    ])
    upd = next(c for c in calls if c[0] == "update")
    assert upd[3]["ondemand_details"]["resource_limit"] == {"cores": "16", "memory": "32G"}


def test_dedicated_uses_instance_flavor_list():
    """When the instance lists flavours, the dedicated tab offers those."""
    calls = []
    eng = dict(ENGINE, configuration={"default_capacity": DEFAULT_OD[0]})
    patches = _engine_app([eng], calls, DEFAULT_OD)
    patches = [p for p in patches if getattr(p, "attribute", "") != "list_flavors"]
    patches.append(mock.patch.object(wxd.WxdClient, "list_flavors", return_value=["bx3d.16x80"]))
    at = _run(patches, [lambda at: next(b for b in at.button if b.label == "⚙️ Capacity").click(),
                        lambda at: next(b for b in at.button if b.key == "ddb::spark1").click()])
    add = next(c for c in calls if c[0] == "add")
    assert add[2]["dedicated_details"]["flavor"] == "bx3d.16x80"
    assert add[2]["name"] == "a-dedicated"


DED_CAP = {"id": "cap-ded", "type": "dedicated", "name": "team-dedicated", "status": "active",
           "dedicated_details": {"flavor": "bx2.16x64", "min_nodes": 1, "max_nodes": 1}}  # 16 cores / 64 GB


def _submit_with(running_apps, details):
    submitted = {}
    patches = _engine_app([ENGINE], [], DEFAULT_OD + [DED_CAP])
    patches = [p for p in patches if getattr(p, "attribute", "") != "list_applications"]
    patches += [
        mock.patch.object(wxd.WxdClient, "list_applications", return_value=running_apps),
        mock.patch.object(wxd.WxdClient, "get_application", side_effect=lambda e, a: details[a]),
        mock.patch.object(wxd.WxdClient, "submit_application",
                          side_effect=lambda eid, body: submitted.update(body=body) or {"id": "app-2"}),
    ]
    def check_catalog(at):
        for cb in at.checkbox:
            if "iceberg_demo" in (cb.key or ""):
                cb.check()
    at = _run(patches, [check_catalog,
                        lambda at: next(b for b in at.button if b.label == "🚀 Submit job").click(),
                        lambda at: next(b for b in at.button if "Submit application" in b.label).click()])
    return submitted["body"], at


def test_submit_routes_to_dedicated_when_free():
    body, at = _submit_with([], {})
    assert body["capacity"] == {"id": "cap-ded"}, body.get("capacity")


def test_submit_falls_back_to_ondemand_when_dedicated_busy():
    busy = {"state": "running", "id": "busy", "capacity": {"id": "cap-ded", "type": "dedicated"}}
    detail = dict(busy, application_details={"conf": {"spark.driver.cores": "2", "spark.executor.instances": "3",
                                                      "spark.executor.cores": "4", "spark.executor.memory": "8g"}})
    body, at = _submit_with([busy], {"busy": detail})  # 14 of 16 cores used; job needs 3
    assert body["capacity"] == {"id": "cap-od"}, body.get("capacity")
    # the applications list shows which capacity each job used
    assert any("dedicated" in str(v) for df in at.dataframe for v in df.value.get("Capacity", []))


def test_failed_dedicated_job_is_resubmitted_on_ondemand():
    """A dedicated job that watsonx.data couldn't start (no resources) is resubmitted on on-demand."""
    calls = []
    failed = {"id": "app-2", "state": "failed", "capacity": {"id": "cap-ded", "type": "dedicated"}}
    failed_detail = dict(failed, state_details=[{"code": "server_error", "message":
        "The application could not be queued and didn't managed to start because sufficient resources were "
        "not available within the configured wait period."}])
    state = {"apps": []}
    patches = _engine_app([ENGINE], calls, DEFAULT_OD + [DED_CAP])
    patches = [p for p in patches if getattr(p, "attribute", "") not in ("list_applications",)]
    patches += [
        mock.patch.object(wxd.WxdClient, "list_applications", side_effect=lambda e: state["apps"]),
        mock.patch.object(wxd.WxdClient, "get_application", side_effect=lambda e, a: failed_detail),
        mock.patch.object(wxd.WxdClient, "submit_application",
                          side_effect=lambda eid, body: calls.append(("submit", body)) or
                          {"id": "app-2" if len([c for c in calls if c[0] == "submit"]) == 1 else "app-3"}),
    ]
    def check_catalog(at):
        for cb in at.checkbox:
            if "iceberg_demo" in (cb.key or ""):
                cb.check()
    def fail_it(at):
        state["apps"] = [failed]
        next(b for b in at.button if b.key == "ref_apps").click()
    _run(patches, [check_catalog,
                   lambda at: next(b for b in at.button if b.label == "🚀 Submit job").click(),
                   lambda at: next(b for b in at.button if "Submit application" in b.label).click(),
                   fail_it])
    subs = [c[1] for c in calls if c[0] == "submit"]
    assert len(subs) == 2, subs
    assert subs[0]["capacity"] == {"id": "cap-ded"} and subs[1]["capacity"] == {"id": "cap-od"}
    assert subs[1]["application_details"]["application"] == subs[0]["application_details"]["application"]


def test_delete_engine_confirms_and_reports():
    """Delete asks for the engine name in a pop-up, deletes only that engine, then reports it –
    it must not offer to delete the next engine."""
    calls = []
    other = {"id": "spark2", "display_name": "other", "status": "running"}
    patches = _engine_app([ENGINE, other], calls, DEFAULT_OD)
    patches.append(mock.patch.object(wxd.WxdClient, "delete_spark_engine",
                                     side_effect=lambda e: calls.append(("delete", e)) or {}))
    def type_name(at):
        next(t_ for t_ in at.text_input if (t_.key or "").startswith("del_confirm::")).input("spark1")
    at = _run(patches, [lambda at: next(b for b in at.button if b.key == "del::spark1").click(),
                        type_name,
                        lambda at: next(b for b in at.button if b.label == "Delete engine").click()])
    assert ("delete", "spark1") in calls and len([c for c in calls if c[0] == "delete"]) == 1
    assert any("deleted" in s_.value for s_ in at.success), [s_.value for s_ in at.success]
    assert not any(b.label == "Delete engine" for b in at.button)  # no new confirmation for spark2
    assert at.selectbox(key="eng::test").value == "spark2"


def test_job_sizes_are_valid_pairs():
    """Driver/executor sizes come from the allowed t-shirt sizes (an arbitrary cpu/memory pair is rejected)."""
    submitted = {}
    patches = _engine_app([ENGINE], [], DEFAULT_OD)
    patches.append(mock.patch.object(wxd.WxdClient, "submit_application",
                                     side_effect=lambda eid, body: submitted.update(body=body) or {"id": "a"}))
    def check_catalog(at):
        for cb in at.checkbox:
            if "iceberg_demo" in (cb.key or ""):
                cb.check()
    _run(patches, [check_catalog,
                   lambda at: next(b for b in at.button if b.label == "🚀 Submit job").click(),
                   lambda at: at.selectbox(key="job_drv_size").select("5-10"),
                   lambda at: at.selectbox(key="job_exe_size").select("2-8"),
                   lambda at: next(b for b in at.button if "Submit application" in b.label).click()])
    conf = submitted["body"]["application_details"]["conf"]
    assert (conf["spark.driver.cores"], conf["spark.driver.memory"]) == ("5", "10g")
    assert (conf["spark.executor.cores"], conf["spark.executor.memory"]) == ("2", "8g")


def test_clicking_application_row_opens_details():
    """Row click -> pop-up with the job output. The table keeps the row selected across reruns,
    so this must not loop (the pop-up must actually render)."""
    import streamlit as st_mod
    import wxd_storage
    real_df = st_mod.dataframe

    class Sel:  # what st.dataframe(on_select="rerun") returns once a row is clicked
        def __init__(self):
            self.selection = type("S", (), {"rows": [0], "columns": []})()

    def fake_df(data=None, *a, **kw):
        real_df(data, *a, **{k: v for k, v in kw.items() if k not in ("on_select", "selection_mode", "key")})
        return Sel() if str(kw.get("key", "")).startswith("apps_tbl::") else None

    app = {"id": "app-9", "state": "finished", "capacity": {"id": "cap-od", "type": "ondemand"},
           "application_details": {"name": "x", "arguments": []}}
    eng = dict(ENGINE, configuration={"engine_home": {"storage_name": BUCKET}})
    patches = _engine_app([eng], [], DEFAULT_OD)
    patches = [p for p in patches if getattr(p, "attribute", "") != "list_applications"]
    patches += [
        mock.patch.object(wxd.WxdClient, "list_applications", return_value=[app]),
        mock.patch.object(wxd.WxdClient, "get_application", return_value=app),
        mock.patch.object(wxd_storage, "driver_log", return_value=("spark/spark1/logs/app-9/spark-driver-0", LOG)),
        mock.patch("streamlit.dataframe", side_effect=fake_df),
    ]
    at = _run(patches, [])
    assert any("E2E_OK" in c.value for c in at.code), [c.value[:60] for c in at.code]


def test_batch_submits_one_job_per_template():
    """Templates (batch): tick two TPC-DS templates, one click submits two applications with the same sizes."""
    from streamlit.testing.v1 import AppTest
    import wxd_storage

    def js_eval(js_expressions="", key=None, **_):
        return json.dumps({"list": json.dumps([CONN]), "old": None}) if key == "ls_load" else None

    calls = []
    patches = [
        mock.patch("streamlit_js_eval.streamlit_js_eval", side_effect=js_eval),
        mock.patch.object(wxd.WxdClient, "token", return_value="tok"),
        mock.patch.object(wxd.WxdClient, "identity", return_value={"email": "a@b.c"}),
        mock.patch.object(wxd.WxdClient, "list_catalogs", return_value=[CATALOG]),
        mock.patch.object(wxd.WxdClient, "list_storage", return_value=STORAGE),
        mock.patch.object(wxd.WxdClient, "list_spark_engines", return_value=[ENGINE]),
        mock.patch.object(wxd.WxdClient, "list_presto_engines", return_value=[]),
        mock.patch.object(wxd.WxdClient, "list_tshirt_sizes", return_value=[{"label": "b-2-4", "core": 1, "memory": 4, "type": "balanced"}, {"label": "c-4-8", "core": 2, "memory": 4, "type": "cpu_optimized"}]),
        mock.patch.object(wxd.WxdClient, "list_query_servers", return_value=[]),
        mock.patch.object(wxd.WxdClient, "list_labs", return_value=[]),
        mock.patch.object(wxd.WxdClient, "list_applications", return_value=[]),
        mock.patch.object(wxd.WxdClient, "list_capacities", return_value=DEFAULT_OD),
        mock.patch.object(wxd.WxdClient, "list_flavors", return_value=[]),
        mock.patch.object(wxd.WxdClient, "engine_metrics", return_value={}),
        mock.patch.object(wxd.WxdClient, "submit_application",
                          side_effect=lambda eid, body: calls.append(body) or {"id": f"app-{len(calls)}"}),
    ]
    for p in patches:
        p.start()
    try:
        at = AppTest.from_file(os.path.join(ROOT, "app.py"), default_timeout=90)
        at.run()
        for cb in at.checkbox:
            if "iceberg_demo" in (cb.key or ""):
                cb.check()
        at.run()
        next(b for b in at.button if b.label == "🚀 Submit job").click()
        at.run()
        next(r for r in at.radio if r.key == "spark_src").set_value("Templates (batch)")
        at.run()
        assert not at.exception, at.exception
        ms = next(m for m in at.multiselect if m.key == "batch_templates")
        assert not any(o.startswith("TPC-DS:") for o in ms.options), "all-in-one template offered in batch"
        next(b for b in at.button if b.label.startswith("Select all") and "TPC-DS" in b.label).click()
        at.run()
        ms = next(m for m in at.multiselect if m.key == "batch_templates")
        assert len(ms.value) == 22 and all(v.startswith("TPC-DS Q") for v in ms.value), ms.value
        assert any(v.startswith("TPC-DS Q14A") for v in ms.value) and any(v.startswith("TPC-DS Q21") for v in ms.value)
        q3 = next(o for o in ms.options if o.startswith("TPC-DS Q3"))
        q5 = next(o for o in ms.options if o.startswith("TPC-DS Q5"))
        ms.set_value([q3, q5])
        next(n for n in at.number_input if n.key == "job_n_exe").set_value(3)
        at.run()
        assert not at.exception, at.exception
        btn = next(b for b in at.button if b.label.startswith("🚀 Submit 2 jobs"))
        btn.click()
        at.run()
        assert not at.exception, at.exception
    finally:
        for p in patches:
            p.stop()

    assert len(calls) == 2, f"expected 2 submissions, got {len(calls)}"
    names = [c["application_details"]["name"] for c in calls]
    assert names[0].startswith("tpcds-q3-") and names[1].startswith("tpcds-q5-") and len(set(names)) == 2, names
    codes = [wxd_storage.decode_code(c["application_details"]["arguments"][0]) for c in calls]
    assert "i_manufact_id = 128" in codes[0] and "ROLLUP" in codes[1].upper(), "wrong template sent"
    for c in calls:
        conf = c["application_details"]["conf"]
        assert c["application_details"]["application"] == CONN["runner_path"]
        assert conf["spark.executor.instances"] == "3" and conf["spark.wxd.catalog"] == "iceberg_demo"
        assert conf["spark.app.name"] == c["application_details"]["name"]
        assert c["capacity"] == {"id": "cap-od"}
        assert c["application_details"]["arguments"][1:] == ["iceberg_demo"]


def test_query_timings_chart():
    """Applications: TPC-DS jobs of one batch are charted as waiting (submit → start) + running (start → end)."""
    from streamlit.testing.v1 import AppTest

    def js_eval(js_expressions="", key=None, **_):
        return json.dumps({"list": json.dumps([CONN]), "old": None}) if key == "ls_load" else None

    def app(i, q, sub, start, end, state="finished"):
        return {"id": f"app-{i}", "state": state, "spark_application_name": f"tpcds-{q}-261203-1004{i:02d}",
                "submission_time": sub, "start_time": start, "end_time": end, "cpu_hours_used": 0.05}
    apps = [
        app(1, "q1", "2026-12-03T15:04:09Z", "2026-12-03T15:04:43Z", "2026-12-03T15:05:48Z"),   # wait 34, run 65
        app(2, "q14a", "2026-12-03T15:04:12Z", "2026-12-03T15:06:12Z", "2026-12-03T15:08:12Z"), # wait 120, run 120
        app(3, "q2", "2026-12-03T15:04:15Z", "2026-12-03T15:04:46Z", "2026-12-03T15:05:50Z"),   # wait 31, run 64
        app(4, "q1", "2026-12-02T10:00:00Z", "2026-12-02T10:00:30Z", "2026-12-02T10:01:30Z"),   # an older batch
        {"id": "other", "state": "finished", "spark_application_name": "karthikn-job-261203", "submission_time": "2026-12-03T15:04:20Z"},
    ]
    patches = [
        mock.patch("streamlit_js_eval.streamlit_js_eval", side_effect=js_eval),
        mock.patch.object(wxd.WxdClient, "token", return_value="tok"),
        mock.patch.object(wxd.WxdClient, "identity", return_value={"email": "a@b.c"}),
        mock.patch.object(wxd.WxdClient, "list_catalogs", return_value=[CATALOG]),
        mock.patch.object(wxd.WxdClient, "list_storage", return_value=STORAGE),
        mock.patch.object(wxd.WxdClient, "list_spark_engines", return_value=[ENGINE]),
        mock.patch.object(wxd.WxdClient, "list_presto_engines", return_value=[]),
        mock.patch.object(wxd.WxdClient, "list_tshirt_sizes", return_value=[{"label": "b-2-4", "core": 1, "memory": 4, "type": "balanced"}]),
        mock.patch.object(wxd.WxdClient, "list_query_servers", return_value=[]),
        mock.patch.object(wxd.WxdClient, "list_labs", return_value=[]),
        mock.patch.object(wxd.WxdClient, "list_applications", return_value=apps),
        mock.patch.object(wxd.WxdClient, "list_capacities", return_value=DEFAULT_OD),
        mock.patch.object(wxd.WxdClient, "list_flavors", return_value=[]),
        mock.patch.object(wxd.WxdClient, "engine_metrics", return_value={}),
    ]
    for p in patches:
        p.start()
    try:
        at = AppTest.from_file(os.path.join(ROOT, "app.py"), default_timeout=60)
        at.run()
        assert not at.exception, at.exception
        batch = next(sb for sb in at.selectbox if (sb.key or "").startswith("qt_batch::"))
        assert len(batch.options) == 2 and "3 queries" in batch.options[0], batch.options
        table = next(df.value for df in at.dataframe if "Waiting (s)" in df.value.columns)
        got = {r["Query"]: (r["Waiting (s)"], r["Running (s)"]) for _, r in table.iterrows()}
        assert got == {"Q1": (34, 65), "Q2": (31, 64), "Q14A": (120, 120)}, got
        assert list(table["Query"]) == ["Q1", "Q2", "Q14A"], list(table["Query"])  # query order
        def walk(node):
            yield node
            for ch in getattr(node, "children", {}).values() if isinstance(getattr(node, "children", None), dict) else []:
                yield from walk(ch)
        assert any(getattr(n, "type", "") == "vega_lite_chart" for n in walk(at._tree)), "no chart rendered"
    finally:
        for p in patches:
            p.stop()


def test_password_gate_and_shared_connection():
    """APP_PASSWORD blocks the app until entered; WXD_SHARED_* adds a connection whose key never
    goes to browser storage, next to the visitor's own saved connections."""
    from streamlit.testing.v1 import AppTest

    saved = []

    def js_eval(js_expressions="", key=None, **_):
        if key == "ls_load":
            return json.dumps({"list": json.dumps([CONN]), "old": None})
        if key and key.startswith("ls_save"):
            saved.append(js_expressions)
        return None

    env = {"APP_PASSWORD": "pw-123", "WXD_SHARED_API_KEY": "SHAREDKEY999",
           "WXD_SHARED_CRN": CRN, "WXD_SHARED_NAME": "training"}
    patches = [
        mock.patch.dict(os.environ, env),
        mock.patch("streamlit_js_eval.streamlit_js_eval", side_effect=js_eval),
        mock.patch.object(wxd.WxdClient, "token", return_value="tok"),
        mock.patch.object(wxd.WxdClient, "identity", return_value={"email": "a@b.c"}),
        mock.patch.object(wxd.WxdClient, "list_catalogs", return_value=[CATALOG]),
        mock.patch.object(wxd.WxdClient, "list_storage", return_value=STORAGE),
        mock.patch.object(wxd.WxdClient, "list_spark_engines", return_value=[ENGINE]),
        mock.patch.object(wxd.WxdClient, "list_presto_engines", return_value=[]),
        mock.patch.object(wxd.WxdClient, "list_query_servers", return_value=[]),
        mock.patch.object(wxd.WxdClient, "list_labs", return_value=[]),
        mock.patch.object(wxd.WxdClient, "list_applications", return_value=[]),
        mock.patch.object(wxd.WxdClient, "list_capacities", return_value=DEFAULT_OD),
        mock.patch.object(wxd.WxdClient, "list_flavors", return_value=[]),
    ]
    for p in patches:
        p.start()
    try:
        at = AppTest.from_file(os.path.join(ROOT, "app.py"), default_timeout=60)
        at.run()
        assert not at.exception, at.exception
        assert not at.selectbox, "app visible before the password"
        at.text_input[0].input("wrong")
        at.button[0].click()
        at.run()
        assert any("Wrong password" in e.value for e in at.error)
        assert not at.selectbox
        at.text_input[0].input("pw-123")
        at.button[0].click()
        at.run()
        assert not at.exception, at.exception
        conn = next(sb for sb in at.selectbox if sb.key == "conn_select")
        assert conn.options[:2] == ["training", "test"], conn.options
        assert conn.value == "training"
        assert not any(b.label == "Remove this connection" for b in at.button), "shared one is removable"
        # removing the visitor's own connection saves to the browser – without the shared key
        conn.select("test")
        at.run()
        next(b for b in at.button if b.label == "Remove this connection").click()
        at.run()
        at.run()
        assert not at.exception, at.exception
        assert saved, "nothing saved"
        assert "SHAREDKEY999" not in saved[-1] and "training" not in saved[-1], saved[-1]
        assert next(sb for sb in at.selectbox if sb.key == "conn_select").options[0] == "training"
    finally:
        for p in patches:
            p.stop()


def test_auto_submit_creates_engine_when_none():
    """No engines: ⚡ Auto submit creates one (home = first registered storage), waits for it to run, submits."""
    from streamlit.testing.v1 import AppTest

    def js_eval(js_expressions="", key=None, **_):
        if key == "ls_load":
            return json.dumps({"list": json.dumps([CONN]), "old": None})
        return None

    engines, created, submitted, polls = [], [], {}, []

    def create(body):
        created.append(body)
        engines.append({"id": "auto1", "display_name": body["display_name"], "status": "provisioning"})
        return {"id": "auto1", "status": "provisioning"}

    def get(eid):
        polls.append(eid)
        engines[0]["status"] = "running" if len(polls) > 1 else "starting"
        return dict(engines[0])

    patches = [
        mock.patch("streamlit_js_eval.streamlit_js_eval", side_effect=js_eval),
        mock.patch("time.sleep"),
        mock.patch.object(wxd.WxdClient, "token", return_value="tok"),
        mock.patch.object(wxd.WxdClient, "identity", return_value={"email": "a@b.c"}),
        mock.patch.object(wxd.WxdClient, "list_catalogs", return_value=[CATALOG]),
        mock.patch.object(wxd.WxdClient, "list_storage", return_value=STORAGE),
        mock.patch.object(wxd.WxdClient, "list_spark_engines", side_effect=lambda: [dict(e) for e in engines]),
        mock.patch.object(wxd.WxdClient, "create_spark_engine", side_effect=create),
        mock.patch.object(wxd.WxdClient, "get_spark_engine", side_effect=get),
        mock.patch.object(wxd.WxdClient, "resume_spark_engine", side_effect=AssertionError("nothing to resume")),
        mock.patch.object(wxd.WxdClient, "list_presto_engines", return_value=[]),
        mock.patch.object(wxd.WxdClient, "list_tshirt_sizes", return_value=[{"label": "b-2-4", "core": 1, "memory": 4, "type": "balanced"}]),
        mock.patch.object(wxd.WxdClient, "list_query_servers", return_value=[]),
        mock.patch.object(wxd.WxdClient, "list_labs", return_value=[]),
        mock.patch.object(wxd.WxdClient, "list_applications", return_value=[]),
        mock.patch.object(wxd.WxdClient, "list_capacities", return_value=DEFAULT_OD),
        mock.patch.object(wxd.WxdClient, "engine_metrics", return_value={}),
        mock.patch.object(wxd.WxdClient, "list_flavors", return_value=[]),
        mock.patch.object(wxd.WxdClient, "submit_application",
                          side_effect=lambda eid, body: submitted.update(eid=eid, body=body) or {"id": "app-1"}),
    ]
    for p in patches:
        p.start()
    try:
        at = AppTest.from_file(os.path.join(ROOT, "app.py"), default_timeout=60)
        at.run()
        assert not at.exception, at.exception
        for cb in at.checkbox:
            if "iceberg_demo" in (cb.key or ""):
                cb.check()
        at.run()
        next(b for b in at.button if b.label == "⚡ Auto submit").click()
        at.run()
        assert not at.exception, at.exception
        assert any("chosen when you submit" in i.value for i in at.info)
        tpl = next(sb for sb in at.selectbox if sb.key == "spark_template")
        tpl.select(next(o for o in tpl.options if o.startswith("TPC-DS Q3")))
        at.run()
        next(b for b in at.button if "Submit application" in b.label).click()
        at.run()
        assert not at.exception, at.exception
        assert len(created) == 1 and created[0]["configuration"]["engine_home"]["storage_name"] == BUCKET
        assert created[0]["display_name"].startswith("a-auto-"), created[0]["display_name"]
        assert submitted.get("eid") == "auto1", submitted
        assert submitted["body"]["capacity"]["id"]
    finally:
        for p in patches:
            p.stop()


def test_engine_home_is_the_bucket_not_the_display_name():
    reg = {"display_name": "iceberg_demo_bucket", "id": "iceberg_demo_bucket", "state": "active",
           "connection": {"name": "wx-data-bucket-qpgnqmn2m1eh1dc", "endpoint": "https://s3.eu-gb…"}}
    assert wxd.storage_bucket(reg) == "wx-data-bucket-qpgnqmn2m1eh1dc"
    assert wxd.storage_bucket({"display_name": "only-name"}) == "only-name"


if __name__ == "__main__":
    test_conf_helpers()
    test_engine_home_is_the_bucket_not_the_display_name()
    test_app_spark_tab_payload()
    test_submit_resumes_a_paused_engine_first()
    test_applications_output_viewer()
    test_create_engine_dedicated_then_adds_capacity()
    test_create_engine_ondemand_updates_limit()
    test_capacity_panel_updates_existing_engine()
    test_dedicated_uses_instance_flavor_list()
    test_submit_routes_to_dedicated_when_free()
    test_submit_falls_back_to_ondemand_when_dedicated_busy()
    test_failed_dedicated_job_is_resubmitted_on_ondemand()
    test_delete_engine_confirms_and_reports()
    test_job_sizes_are_valid_pairs()
    test_batch_submits_one_job_per_template()
    test_query_timings_chart()
    test_clicking_application_row_opens_details()
    test_password_gate_and_shared_connection()
    test_auto_submit_creates_engine_when_none()
    print("all passed")
