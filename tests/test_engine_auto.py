"""Auto submit engine choice and idle pausing (engine_auto), against a fake client.

    .venv/bin/python tests/test_engine_auto.py
"""
from __future__ import annotations

import os
import random
import sys

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

import engine_auto as ea  # noqa: E402
import wxd_client as wxd  # noqa: E402


def eng(eid, st):
    return {"id": eid, "display_name": eid, "status": st}


class FakeClient:
    api_key, instance_crn, base_url = "K", "crn:x", "https://x"

    def __init__(self, engines, apps=None, labs=None, states=None):
        self.engines = {e["id"]: e for e in engines}
        self.apps, self.labs = apps or {}, labs or {}
        self.states = states or {}      # eid -> list of statuses get_spark_engine returns in turn
        self.calls = []

    def list_spark_engines(self):
        return list(self.engines.values())

    def get_spark_engine(self, eid):
        seq = self.states.get(eid)
        if seq:
            self.engines[eid]["status"] = seq.pop(0) if len(seq) > 1 else seq[0]
        return self.engines[eid]

    def resume_spark_engine(self, eid):
        self.calls.append(("resume", eid))

    def pause_spark_engine(self, eid):
        self.calls.append(("pause", eid))
        self.engines[eid]["status"] = "paused"

    def create_spark_engine(self, body):
        self.calls.append(("create", body["display_name"]))
        self.engines["new1"] = eng("new1", "provisioning")
        return {"id": "new1", "status": "provisioning"}

    def list_applications(self, eid):
        return self.apps.get(eid, [])

    def list_labs(self, eid):
        return self.labs.get(eid, [])


def test_pick_prefers_running_then_starting_then_paused():
    rng = random.Random(1)
    two = [eng("a", "running"), eng("b", "running"), eng("c", "paused")]
    seen = {ea.pick_engine(two, rng)[0]["id"] for _ in range(40)}
    assert seen == {"a", "b"}, seen                                      # random among running only
    assert ea.pick_engine([eng("c", "paused"), eng("d", "resuming")])[1] == "wait"
    e, act = ea.pick_engine([eng("c", "paused"), eng("x", "failed"), eng("y", "deleting")])
    assert (e["id"], act) == ("c", "resume")
    assert ea.pick_engine([eng("x", "failed")]) == (None, "create")
    assert ea.pick_engine([]) == (None, "create")


def test_ensure_engine_paths():
    body = lambda: {"display_name": "me-auto"}  # noqa: E731
    c = FakeClient([eng("a", "running")])
    e, done = ea.ensure_engine(c, c.list_spark_engines(), body)
    assert (e["id"], done, c.calls) == ("a", "used", [])

    c = FakeClient([eng("p", "paused")], states={"p": ["resuming", "resuming", "running"]})
    e, done = ea.ensure_engine(c, c.list_spark_engines(), body, sleep=lambda s: None)
    assert (e["id"], done) == ("p", "resumed") and c.calls == [("resume", "p")]

    c = FakeClient([], states={"new1": ["provisioning", "starting", "running"]})
    msgs = []
    e, done = ea.ensure_engine(c, [], body, report=msgs.append, sleep=lambda s: None)
    assert (e["id"], done) == ("new1", "created") and c.calls == [("create", "me-auto")]
    assert any("running" in m for m in msgs), msgs

    c = FakeClient([], states={"new1": ["provisioning", "failed"]})
    try:
        ea.ensure_engine(c, [], body, sleep=lambda s: None)
        raise AssertionError("expected failure")
    except wxd.WxdError as err:
        assert "failed" in str(err)

    c = FakeClient([eng("s", "starting")], states={"s": ["starting"]})
    try:
        ea.ensure_engine(c, c.list_spark_engines(), body, sleep=lambda s: None, timeout=-1)
        raise AssertionError("expected timeout")
    except wxd.WxdError as err:
        assert "still starting" in str(err)


def test_make_ready_resumes_a_paused_engine():
    c = FakeClient([eng("p", "paused")], states={"p": ["resuming", "running"]})
    e, done = ea.make_ready(c, c.engines["p"], sleep=lambda s: None)
    assert (e["id"], done, c.calls) == ("p", "resumed", [("resume", "p")])
    c = FakeClient([eng("r", "running")])
    assert ea.make_ready(c, c.engines["r"])[1] == "used" and c.calls == []
    c = FakeClient([eng("x", "failed")])
    try:
        ea.make_ready(c, c.engines["x"])
        raise AssertionError("expected failure")
    except wxd.WxdError as err:
        assert "failed" in str(err) and c.calls == []


def test_idle_watcher_pauses_after_limit():
    clock = [1_800_000_000.0]
    w = ea.IdleWatcher(30, now=lambda: clock[0])
    c = FakeClient([eng("idle", "running"), eng("busy", "running"), eng("lab", "running"), eng("off", "paused")],
                   apps={"busy": [{"state": "running"}],
                         "idle": [{"state": "finished", "end_time": "2000-01-01T00:00:00Z"}]},
                   labs={"lab": [{"state": "running"}]})
    key = w.conn_key(c)
    assert w.check(key, c) is True and c.calls == []                     # first sight: idle clock starts
    clock[0] += 29 * 60
    w.check(key, c)
    assert c.calls == []
    clock[0] += 61
    assert w.check(key, c) is True                                       # busy + lab engines still running
    assert c.calls == [("pause", "idle")], c.calls
    assert w.events[0]["engine"] == "idle" and w.events[0]["idle_minutes"] == 30


def test_idle_clock_restarts_when_engine_gets_work():
    clock = [1_800_000_000.0]
    w = ea.IdleWatcher(30, now=lambda: clock[0])
    c = FakeClient([eng("e", "running")])
    key = w.conn_key(c)
    w.check(key, c)
    clock[0] += 20 * 60
    c.apps["e"] = [{"state": "running"}]
    w.check(key, c)                                                      # busy: idle clock reset
    clock[0] += 20 * 60
    c.apps["e"] = [{"state": "finished", "end_time": clock[0] - 60}]     # ended a minute ago (epoch s)
    w.check(key, c)
    clock[0] += 25 * 60
    w.check(key, c)
    assert c.calls == []                                                 # 26 idle minutes
    clock[0] += 5 * 60
    w.check(key, c)
    assert c.calls == [("pause", "e")]
    # recently finished job counts even if this process saw it idle earlier
    w2 = ea.IdleWatcher(30, now=lambda: clock[0])
    c2 = FakeClient([eng("f", "running")])
    w2.check(key, c2)
    clock[0] += 31 * 60
    c2.apps["f"] = [{"state": "finished", "end_time": (clock[0] - 120) * 1000}]  # epoch ms, 2 min ago
    w2.check(key, c2)
    assert c2.calls == []


def test_touch_and_forget():
    clock = [1_800_000_000.0]
    w = ea.IdleWatcher(30, now=lambda: clock[0])
    c = FakeClient([eng("e", "running")])
    key = w.conn_key(c)
    w.clients[key] = c
    w.check_all()
    clock[0] += 29 * 60
    w.touch(c, "e")                                                      # a job is about to go to it
    w.check_all()
    clock[0] += 29 * 60
    w.check_all()
    assert c.calls == [] and key in w.clients
    clock[0] += 2 * 60
    w.check_all()
    assert c.calls == [("pause", "e")]
    w.check_all()                                                        # nothing running: key dropped
    assert key not in w.clients


def test_disabled_watcher_does_nothing():
    w = ea.IdleWatcher(0)
    w.watch(FakeClient([eng("e", "running")]))
    assert not w.clients and w._thread is None


if __name__ == "__main__":
    test_pick_prefers_running_then_starting_then_paused()
    test_ensure_engine_paths()
    test_make_ready_resumes_a_paused_engine()
    test_idle_watcher_pauses_after_limit()
    test_idle_clock_restarts_when_engine_gets_work()
    test_touch_and_forget()
    test_disabled_watcher_does_nothing()
    print("all passed")
