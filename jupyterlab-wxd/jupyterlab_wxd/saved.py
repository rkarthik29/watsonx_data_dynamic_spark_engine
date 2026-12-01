"""Saved watsonx.data connections: ~/.wxd/connections.json (folder 0700, file 0600).

  {"last": "<name>", "connections": {"<name>": {"api_key": …, "crn": …, "base_url": …}}}

The API key is stored in plain text, readable only by your user – the same protection as other local
credential files (e.g. ~/.ibmcloud). The browser only ever sees names and CRNs. Override the location
with WXD_CONNECTIONS_FILE.
"""
from __future__ import annotations

import json
import os
from pathlib import Path


def path() -> Path:
    return Path(os.environ.get("WXD_CONNECTIONS_FILE") or Path.home() / ".wxd" / "connections.json")


def load() -> dict:
    try:
        data = json.loads(path().read_text())
        if isinstance(data, dict) and isinstance(data.get("connections"), dict):
            return data
    except (OSError, ValueError):
        pass
    return {"last": None, "connections": {}}


def _write(data: dict):
    p = path()
    p.parent.mkdir(parents=True, exist_ok=True)
    try:
        os.chmod(p.parent, 0o700)
    except OSError:
        pass
    tmp = p.with_name(p.name + ".tmp")
    fd = os.open(tmp, os.O_WRONLY | os.O_CREAT | os.O_TRUNC, 0o600)  # never world-readable, even briefly
    with os.fdopen(fd, "w") as f:
        json.dump(data, f, indent=1)
    os.chmod(tmp, 0o600)
    os.replace(tmp, p)


def save(name: str, api_key: str, crn: str, base_url: str):
    data = load()
    data["connections"][name] = {"api_key": api_key, "crn": crn, "base_url": base_url}
    data["last"] = name
    _write(data)


def touch(name: str):
    data = load()
    if name in data["connections"] and data.get("last") != name:
        data["last"] = name
        _write(data)


def forget(name: str):
    data = load()
    if data["connections"].pop(name, None) is not None:
        if data.get("last") == name:
            data["last"] = next(iter(data["connections"]), None)
        _write(data)


def get(name: str) -> dict | None:
    return load()["connections"].get(name)


def public() -> dict:
    """What the sidebar may see: names, CRNs and the last used – never keys."""
    data = load()
    return {"last": data.get("last"),
            "items": [{"name": n, "crn": c.get("crn")} for n, c in data["connections"].items()]}
