"""Pick the capacity a Spark application runs on: dedicated first, on-demand when dedicated is full.

watsonx.data routes an application to a capacity given as a top-level ``"capacity": {"id": ...}`` in the
submit request (verified on SaaS). It has no API for capacity usage, so "full" is worked out here:

* dedicated size  = max_nodes x the flavour's vCPU / memory (e.g. bx2.16x64 -> 16 cores, 64 GB per node)
* in use          = what the capacity's still-active applications requested (driver + executors)
* this job        = driver + executors x executor size, from its Spark conf
"""
from __future__ import annotations

import re

ACTIVE_STATES = {"accepted", "submitted", "waiting", "pending", "starting", "running", "queued"}

# assumed when a job does not set them (watsonx.data's own defaults are not exposed)
DEFAULTS = {"driver_cores": 1, "driver_mem": 4.0, "executor_cores": 1, "executor_mem": 4.0, "executors": 1}


def parse_mem_gb(value, default: float) -> float:
    """'4G' / '4g' / '4096m' / '4' -> GB."""
    if value is None or str(value).strip() == "":
        return default
    m = re.match(r"^\s*([\d.]+)\s*([kmgt]?)i?b?\s*$", str(value).lower())
    if not m:
        return default
    n, unit = float(m.group(1)), m.group(2)
    return {"k": n / 1024 ** 2, "m": n / 1024, "g": n, "t": n * 1024, "": n}[unit]


def _num(value, default):
    try:
        return int(float(value))
    except (TypeError, ValueError):
        return default


def job_request(conf: dict) -> tuple[int, float]:
    """(cores, GB) an application asks for, from its Spark conf."""
    d = DEFAULTS
    executors = _num(conf.get("spark.executor.instances", conf.get("ae.spark.executor.count")), d["executors"])
    cores = _num(conf.get("spark.driver.cores"), d["driver_cores"]) + \
        executors * _num(conf.get("spark.executor.cores"), d["executor_cores"])
    mem = parse_mem_gb(conf.get("spark.driver.memory"), d["driver_mem"]) + \
        executors * parse_mem_gb(conf.get("spark.executor.memory"), d["executor_mem"])
    return cores, round(mem, 2)


def flavor_shape(flavor: str) -> tuple[int | None, int | None]:
    m = re.match(r"^(?:ibm\.)?[a-z]+\d*[a-z]*\.(\d+)x(\d+)", flavor or "")
    return (int(m.group(1)), int(m.group(2))) if m else (None, None)


def capacity_size(cap: dict) -> tuple[int | None, float | None]:
    """(cores, GB) a capacity can run at most."""
    if cap.get("type") == "dedicated":
        d = cap.get("dedicated_details") or {}
        vcpu, mem = flavor_shape(d.get("flavor", ""))
        nodes = _num(d.get("max_nodes"), 0) or _num(d.get("min_nodes"), 0)
        return (vcpu * nodes, float(mem * nodes)) if vcpu and nodes else (None, None)
    lim = (cap.get("ondemand_details") or {}).get("resource_limit") or {}
    return _num(lim.get("cores"), None), parse_mem_gb(lim.get("memory"), None) if lim.get("memory") else None


def in_use(apps: list[dict], capacity_id: str) -> tuple[int, float, int]:
    """(cores, GB, count) requested by the capacity's active applications (apps = application details)."""
    cores, mem, n = 0, 0.0, 0
    for a in apps:
        if str(a.get("state", "")).lower() not in ACTIVE_STATES:
            continue
        if (a.get("capacity") or {}).get("id") != capacity_id:
            continue
        c, m = job_request((a.get("application_details") or {}).get("conf") or {})
        cores, mem, n = cores + c, mem + m, n + 1
    return cores, round(mem, 2), n


def choose(capacities: list[dict], apps: list[dict], request: tuple[int, float], mode: str = "auto"):
    """-> (capacity or None, reason). mode: 'auto' (dedicated first, on-demand fallback), 'dedicated', 'ondemand'."""
    need_c, need_m = request
    dedicated = [c for c in capacities if c.get("type") == "dedicated" and c.get("status", "active") == "active"]
    ondemand = next((c for c in capacities if c.get("type") == "ondemand"), None)
    notes = []
    if mode in ("auto", "dedicated"):
        for cap in dedicated:
            size_c, size_m = capacity_size(cap)
            used_c, used_m, n = in_use(apps, cap.get("id"))
            label = cap.get("name") or "dedicated"
            if size_c is None:
                notes.append(f"{label}: size unknown")
                continue
            free_c, free_m = size_c - used_c, size_m - used_m
            if need_c <= free_c and need_m <= free_m:
                return cap, (f"dedicated **{label}**: needs {need_c} cores / {need_m:g} GB, "
                             f"{free_c} cores / {free_m:g} GB free of {size_c} / {size_m:g} "
                             f"({n} active job{'s' if n != 1 else ''})")
            notes.append(f"{label} has {max(free_c, 0)} cores / {max(free_m, 0):g} GB free of {size_c} / {size_m:g} "
                         f"({n} active), job needs {need_c} / {need_m:g}")
        if not dedicated:
            notes.append("engine has no dedicated capacity")
        if mode == "dedicated":
            return None, "no dedicated capacity can fit this job – " + "; ".join(notes)
    if ondemand:
        why = ("; ".join(notes) + " → ") if notes else ""
        lim_c, lim_m = capacity_size(ondemand)
        warn = ""
        if lim_c is not None and need_c > lim_c:
            warn = f" ⚠️ job needs {need_c} cores but the on-demand limit is {lim_c}"
        return ondemand, f"{why}on-demand **{ondemand.get('name') or 'Ondemand Capacity'}**{warn}"
    return None, "; ".join(notes) or "no capacity available"
