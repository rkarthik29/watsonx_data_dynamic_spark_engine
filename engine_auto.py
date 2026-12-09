"""Engines on demand: pick an engine for a job (or start one), and pause engines nobody is using.

pick_engine / ensure_engine – "Auto submit":
  1. a running engine, chosen at random when there are several
  2. else an engine that is already starting or resuming (waited for)
  3. else a paused engine, chosen at random, which is resumed
  4. else a new engine is created
  …and the caller submits once ensure_engine returns a running engine.

IdleWatcher – a background thread in the app's server process. Every minute it looks at the running engines
of every connection that has used the app, and pauses an engine once it has had no active application and no
running Spark lab for WXD_IDLE_PAUSE_MINUTES (default 30; 0 turns it off). Pausing keeps the engine, so
the next Auto submit resumes it instead of creating a new one.

The watcher holds each connection's client (and so its API key) in memory only, and forgets it once that
connection has no running engine left. It only works while the app's server process is running.
"""
from __future__ import annotations

import datetime as dt
import logging
import os
import random
import threading
import time
from typing import Callable

import capacity_plan
import wxd_client as wxd

log = logging.getLogger("engine_auto")

RUNNING = {"running", "active"}
PAUSED = {"paused"}
STARTING = {"provisioning", "pending", "starting", "resuming", "creating", "initializing", "updating"}
GONE = {"deleting", "deleted"}
FAILED = {"failed", "error"}
LAB_ACTIVE = {"running", "active", "starting", "pending", "provisioning", "resuming", "deploying"}


def status(e: dict) -> str:
    return wxd.engine_status(e).lower()


def pick_engine(engines: list[dict], rng: random.Random | None = None) -> tuple[dict | None, str]:
    """(engine, action) with action "use" | "wait" | "resume" | "create" (engine None for "create")."""
    rng = rng or random
    live = [e for e in engines if status(e) not in GONE | FAILED]
    for states, action in ((RUNNING, "use"), (STARTING, "wait"), (PAUSED, "resume")):
        found = [e for e in live if status(e) in states]
        if found:
            return rng.choice(found), action
    return None, "create"


def wait_until_running(client, eid: str, report: Callable[[str], None] = lambda s: None,
                       timeout: float = 1800, every: float = 10, sleep=None) -> dict:
    """Poll GET /v3/spark_engines/{id} until it is running. Raises on failure or after `timeout` seconds."""
    start = time.monotonic()
    last = None
    while True:
        eng = client.get_spark_engine(eid)
        s = status(eng)
        if s != last:
            report(s)
            last = s
        if s in RUNNING:
            return eng
        if s in FAILED | GONE:
            raise wxd.WxdError(f"Engine {eid} is {s} – not submitted")
        if time.monotonic() - start > timeout:
            raise wxd.WxdError(f"Engine {eid} still {s} after {int(timeout // 60)} minutes – not submitted")
        (sleep or time.sleep)(every)


def ensure_engine(client, engines: list[dict], new_engine_body: Callable[[], dict],
                  report: Callable[[str], None] = lambda s: None, rng: random.Random | None = None,
                  **wait_kw) -> tuple[dict, str]:
    """A running engine for the next job: (engine, what was done – "used" | "waited" | "resumed" | "created")."""
    eng, action = pick_engine(engines, rng)
    if action != "create":
        return make_ready(client, eng, report, **wait_kw)
    body = new_engine_body()
    report(f"No engine – creating {body.get('display_name')}")
    res = client.create_spark_engine(body)
    eid = wxd.engine_id(res) if isinstance(res, dict) else "?"
    if eid == "?":
        raise wxd.WxdError("Engine creation returned no id – not submitted", body=res)
    eng = {**res, "id": eid}
    return wait_until_running(client, eid, lambda s: report(f"Engine {wxd.engine_name(eng)}: {s}"), **wait_kw), "created"


def make_ready(client, eng: dict, report: Callable[[str], None] = lambda s: None,
               **wait_kw) -> tuple[dict, str]:
    """This engine, running: resumed if paused, waited for if starting. (engine, "used" | "waited" | "resumed").
    A paused engine rejects submissions with a bare 409 Conflict, so submit paths call this first."""
    eid = wxd.engine_id(eng)
    s = status(eng)
    if s in RUNNING:
        report(f"Using running engine {wxd.engine_name(eng)}")
        return eng, "used"
    if s in FAILED | GONE:
        raise wxd.WxdError(f"Engine {wxd.engine_name(eng)} is {s} – not submitted")
    if s in PAUSED:
        report(f"Resuming paused engine {wxd.engine_name(eng)}")
        client.resume_spark_engine(eid)
        done = "resumed"
    else:
        report(f"Engine {wxd.engine_name(eng)} is {s} – waiting for it")
        done = "waited"
    return wait_until_running(client, eid, lambda st: report(f"Engine {wxd.engine_name(eng)}: {st}"), **wait_kw), done


# ---------------------------------------------------------------- idle pause
def _ts(v) -> float | None:
    if v in (None, ""):
        return None
    if isinstance(v, (int, float)):
        return v / 1000 if v > 1e11 else float(v)  # epoch ms or s
    try:
        t = dt.datetime.fromisoformat(str(v).replace("Z", "+00:00"))
    except ValueError:
        return None
    return (t if t.tzinfo else t.replace(tzinfo=dt.timezone.utc)).timestamp()


def busy(apps: list[dict], labs: list[dict]) -> bool:
    return (any(str(a.get("state", "")).lower() in capacity_plan.ACTIVE_STATES for a in apps)
            or any(str(l.get("state") or l.get("status") or "").lower() in LAB_ACTIVE for l in labs))


def last_activity(apps: list[dict]) -> float | None:
    """When the most recent application ended (or started / was submitted, if that is all there is)."""
    times = [_ts(a.get("end_time")) or _ts(a.get("start_time")) or _ts(a.get("submission_time")) for a in apps]
    times = [t for t in times if t]
    return max(times) if times else None


def idle_minutes() -> float:
    try:
        return float(os.environ.get("WXD_IDLE_PAUSE_MINUTES", "30"))
    except ValueError:
        return 30.0


class IdleWatcher:
    def __init__(self, minutes: float, every: float = 60, now=time.time):
        self.minutes, self.every, self.now = minutes, every, now
        self.clients: dict[tuple, object] = {}      # (crn, key fingerprint) -> client
        self.idle_from: dict[tuple, float] = {}     # (conn key, engine id) -> first seen idle by this process
        self.events: list[dict] = []                # pauses done, newest first (shown in the app)
        self._lock = threading.Lock()
        self._thread: threading.Thread | None = None

    @staticmethod
    def conn_key(client) -> tuple:
        import hashlib
        return client.instance_crn, hashlib.sha256(client.api_key.encode()).hexdigest()[:16]

    def watch(self, client) -> None:
        if self.minutes <= 0:
            return
        key = self.conn_key(client)
        with self._lock:
            if key not in self.clients:  # its own client: this thread must not share the session's one
                self.clients[key] = wxd.WxdClient(api_key=client.api_key, instance_crn=client.instance_crn,
                                                  base_url=client.base_url)
            if not (self._thread and self._thread.is_alive()):
                self._thread = threading.Thread(target=self._run, name="engine-idle-watcher", daemon=True)
                self._thread.start()

    def touch(self, client, eid: str) -> None:
        """Count an engine as busy now (e.g. a job is about to be submitted to it)."""
        self.idle_from.pop((self.conn_key(client), eid), None)

    def idle_since(self, client, eid: str) -> float | None:
        return self.idle_from.get((self.conn_key(client), eid))

    def _run(self) -> None:
        while True:
            try:
                self.check_all()
            except Exception:  # noqa: BLE001 - keep watching
                log.exception("idle check failed")
            time.sleep(self.every)

    def check_all(self) -> None:
        with self._lock:
            items = list(self.clients.items())
        for key, client in items:
            try:
                still_running = self.check(key, client)
            except Exception as e:  # noqa: BLE001 - e.g. a revoked key; try again next time
                log.warning("idle check for %s failed: %s", key[0][-40:], e)
                continue
            if not still_running:
                with self._lock:  # nothing left to pause: forget this connection's key
                    self.clients.pop(key, None)

    def check(self, key: tuple, client) -> bool:
        """Pause this connection's idle engines. Returns whether any engine is still running."""
        now = self.now()
        limit = self.minutes * 60
        any_running = False
        for e in client.list_spark_engines():
            eid = wxd.engine_id(e)
            if status(e) not in RUNNING:
                self.idle_from.pop((key, eid), None)
                continue
            apps = client.list_applications(eid)
            try:
                labs = client.list_labs(eid)
            except Exception:  # noqa: BLE001 - no lab access: judge by applications only
                labs = []
            if busy(apps, labs):
                self.idle_from.pop((key, eid), None)
                any_running = True
                continue
            # idle: since this process first saw it idle, or since its last job ended if that's later
            seen = self.idle_from.setdefault((key, eid), now)
            since = max(seen, last_activity(apps) or 0)
            if now - since >= limit:
                client.pause_spark_engine(eid)
                self.idle_from.pop((key, eid), None)
                self.events.insert(0, {"time": now, "engine": wxd.engine_name(e), "id": eid,
                                       "crn": client.instance_crn, "idle_minutes": round((now - since) / 60)})
                del self.events[50:]
                log.info("paused engine %s after %.0f idle minutes", eid, (now - since) / 60)
            else:
                any_running = True
        return any_running


WATCHER = IdleWatcher(idle_minutes())  # one per server process (modules are imported once)
