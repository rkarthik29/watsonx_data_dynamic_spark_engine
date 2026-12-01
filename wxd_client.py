"""Thin client for the IBM watsonx.data (SaaS) REST API.

Covers just what the demo needs: IAM auth, catalogs, buckets, Spark engines
and Spark applications. Every call is made with the *end user's* API key, so
each user only sees / creates what their own IAM identity is allowed to.
"""
from __future__ import annotations

import base64
import json
import re
import time
from dataclasses import dataclass, field
from typing import Any

from urllib.parse import urlparse
import requests

from wxd_conf import (  # noqa: F401 - re-exported for app.py
    bucket_access_conf, build_catalog_conf, catalog_buckets, catalog_name, catalog_thrift_uri,
    catalog_type, metastore_http_conf,
)

IAM_URL = "https://iam.cloud.ibm.com/identity/token"

REGIONS = {
    "us-south (Dallas)": "us-south",
    "us-east (Washington DC)": "us-east",
    "eu-de (Frankfurt)": "eu-de",
    "eu-gb (London)": "eu-gb",
    "jp-tok (Tokyo)": "jp-tok",
    "au-syd (Sydney)": "au-syd",
    "ca-tor (Toronto)": "ca-tor",
}


def region_from_crn(crn: str) -> str | None:
    """crn:v1:bluemix:public:lakehouse:<region>:a/<account>:<instance>:: -> <region>"""
    parts = (crn or "").strip().split(":")
    return parts[5] if len(parts) > 5 and parts[5] else None


def base_url_for_region(region: str) -> str:
    return f"https://{region}.lakehouse.cloud.ibm.com/lakehouse/api"


class WxdError(RuntimeError):
    def __init__(self, message: str, status: int | None = None, body: Any = None):
        super().__init__(message)
        self.status = status
        self.body = body


def _first_list(payload: Any, *keys: str) -> list[dict]:
    """watsonx.data responses wrap lists under different keys across versions."""
    if isinstance(payload, list):
        return payload
    if not isinstance(payload, dict):
        return []
    for k in keys:
        v = payload.get(k)
        if isinstance(v, list):
            return v
    # fall back to the first list value we can find
    for v in payload.values():
        if isinstance(v, list):
            return v
    return []


@dataclass
class WxdClient:
    api_key: str
    instance_crn: str
    base_url: str
    timeout: int = 60
    _token: str | None = field(default=None, repr=False)
    _token_exp: float = field(default=0.0, repr=False)

    # ------------------------------------------------------------------ auth
    def token(self) -> str:
        if self._token and time.time() < self._token_exp - 120:
            return self._token
        r = requests.post(
            IAM_URL,
            data={
                "grant_type": "urn:ibm:params:oauth:grant-type:apikey",
                "apikey": self.api_key,
            },
            headers={"Accept": "application/json"},
            timeout=self.timeout,
        )
        if r.status_code != 200:
            raise WxdError("IAM authentication failed – check the API key", r.status_code, _body(r))
        data = r.json()
        self._token = data["access_token"]
        self._token_exp = float(data.get("expiration", time.time() + 3600))
        return self._token

    def identity(self) -> dict:
        """Decode (without verifying) the IAM token claims to show who is logged in."""
        try:
            payload = self.token().split(".")[1]
            payload += "=" * (-len(payload) % 4)
            return json.loads(base64.urlsafe_b64decode(payload))
        except Exception:  # noqa: BLE001 - purely cosmetic
            return {}

    # --------------------------------------------------------------- plumbing
    def _request(self, method: str, path: str, **kw) -> Any:
        headers = {
            "Authorization": f"Bearer {self.token()}",
            "AuthInstanceId": self.instance_crn,
            "Accept": "application/json",
        }
        if "json" in kw:
            headers["Content-Type"] = "application/json"
        r = requests.request(
            method, f"{self.base_url}{path}", headers=headers, timeout=self.timeout, **kw
        )
        if r.status_code >= 400:
            raise WxdError(f"{method} {path} failed ({r.status_code})", r.status_code, _body(r))
        if not r.content:
            return {}
        try:
            return r.json()
        except ValueError:
            return {"raw": r.text}

    def _get_list_v3_then_v2(self, v3: str, v2: str, *keys: str) -> list[dict]:
        """Prefer the v3 API; fall back to v2 for older instances."""
        try:
            return _first_list(self._request("GET", v3), *keys)
        except WxdError as e:
            if e.status not in (400, 404, 405):
                raise
            return _first_list(self._request("GET", v2), *keys)

    # --------------------------------------------------------------- catalogs
    def list_catalogs(self) -> list[dict]:
        return self._get_list_v3_then_v2("/v3/catalogs", "/v2/catalogs", "catalogs")

    def list_storage(self) -> list[dict]:
        return self._get_list_v3_then_v2(
            "/v3/storage_registrations",
            "/v2/bucket_registrations",
            "storage_registrations",
            "bucket_registrations",
        )

    # ------------------------------------------- spark engines (v3 only; v2 is retired)
    def list_spark_engines(self) -> list[dict]:
        return _first_list(self._request("GET", "/v3/spark_engines"), "spark_engines")

    def get_spark_engine(self, engine_id: str) -> dict:
        return self._request("GET", f"/v3/spark_engines/{engine_id}")

    def create_spark_engine(self, payload: dict) -> dict:
        return self._request("POST", "/v3/spark_engines", json=payload)

    def delete_spark_engine(self, engine_id: str) -> dict:
        return self._request("DELETE", f"/v3/spark_engines/{engine_id}")

    def pause_spark_engine(self, engine_id: str) -> dict:
        return self._request("POST", f"/v3/spark_engines/{engine_id}/pause", json={})

    def resume_spark_engine(self, engine_id: str) -> dict:
        return self._request("POST", f"/v3/spark_engines/{engine_id}/resume", json={})

    def associate_catalogs(self, engine_id: str, catalog_names: list[str]) -> dict:
        return self._request(
            "POST",
            f"/v3/spark_engines/{engine_id}/catalogs",
            json={"catalog_names": list(catalog_names)},
        )

    # ------------------------------------------------------ SQL engines
    def list_presto_engines(self) -> list[dict]:
        """Presto (Java) and Prestissimo (C++) engines, tagged with `_kind`."""
        engines: list[dict] = []
        errors: list[WxdError] = []
        for path, key, kind in (
            ("/v3/presto_engines", "presto_engines", "Presto"),
            ("/v3/prestissimo_engines", "prestissimo_engines", "Prestissimo"),
        ):
            try:
                engines += [dict(e, _kind=kind) for e in _first_list(self._request("GET", path), key)]
            except WxdError as e:
                errors.append(e)
        if not engines and len(errors) == 2:
            raise errors[0]
        return engines

    def list_query_servers(self, engine_id: str) -> list[dict]:
        """Spark query servers on an engine. Not in the public SDK yet, so try both
        path styles seen in IBM tooling."""
        last: WxdError | None = None
        for path in (
            f"/v3/spark_engines/{engine_id}/query_servers",
            f"/v3/{self.instance_crn}/spark_engines/{engine_id}/query_servers",
        ):
            try:
                return _first_list(self._request("GET", path), "query_servers", "servers")
            except WxdError as e:
                last = e
                if e.status not in (400, 404, 405):
                    raise
        raise last  # type: ignore[misc]

    # ------------------------------------------------- watsonx.data token
    def lakehouse_token(self, user: str) -> str:
        """watsonx.data token (as IBM's VS Code extension / dbt adapter use); IAM token as fallback."""
        cached = getattr(self, "_lh_token", None)
        if cached and cached[0] == user and time.time() < cached[1]:
            return cached[2]
        for version in ("v3", "v2"):
            try:
                r = requests.post(
                    f"{self.base_url}/{version}/auth/authenticate",
                    json={"username": user, "password": self.api_key,
                          "instance_name": "", "instance_id": self.instance_crn},
                    headers={"Accept": "application/json"}, timeout=self.timeout,
                )
                if r.ok:
                    data = r.json()
                    tok = data.get("access_token") or data.get("accessToken") or data.get("token")
                    if tok:
                        self._lh_token = (user, time.time() + 20 * 60, tok)
                        self.lakehouse_token_source = f"watsonx.data {version}/auth/authenticate as {user}"
                        return tok
                self.lakehouse_token_error = f"{version}/auth/authenticate → HTTP {r.status_code}: {r.text[:200]}"
            except (requests.RequestException, ValueError) as e:
                self.lakehouse_token_error = f"{version}/auth/authenticate → {e}"
        self.lakehouse_token_source = "IAM token (watsonx.data auth/authenticate failed)"
        return self.token()

    # ------------------------------------------- Spark labs (interactive clusters)
    def list_labs(self, engine_id: str) -> list[dict]:
        return _first_list(self._request("GET", f"/v3/spark_engines/{engine_id}/clusters"), "clusters")

    def get_lab(self, engine_id: str, lab_id: str) -> dict:
        return self._request("GET", f"/v3/spark_engines/{engine_id}/clusters/{lab_id}")

    def create_lab(self, engine_id: str, payload: dict) -> dict:
        return self._request("POST", f"/v3/spark_engines/{engine_id}/clusters", json=payload)

    def delete_lab(self, engine_id: str, lab_id: str) -> dict:
        return self._request("DELETE", f"/v3/spark_engines/{engine_id}/clusters/{lab_id}")

    def pause_lab(self, engine_id: str, lab_id: str) -> dict:
        return self._request("POST", f"/v3/spark_engines/{engine_id}/clusters/{lab_id}/pause")

    def resume_lab(self, engine_id: str, lab_id: str) -> dict:
        return self._request("POST", f"/v3/spark_engines/{engine_id}/clusters/{lab_id}/resume")

    @staticmethod
    def find_connect_endpoint(detail) -> str | None:
        """connect_endpoint may sit at the top level or nested in the lab details."""
        if isinstance(detail, dict):
            for k, v in detail.items():
                if "connect" in k.lower() and isinstance(v, str) and v.startswith(("https://", "wss://")):
                    return v
            for v in detail.values():
                found = WxdClient.find_connect_endpoint(v)
                if found:
                    return found
        elif isinstance(detail, list):
            for v in detail:
                found = WxdClient.find_connect_endpoint(v)
                if found:
                    return found
        return None

    def lab_ws_url(self, engine_id: str, lab_id: str, connect_endpoint: str | None = None) -> str:
        if connect_endpoint:
            return re.sub(r"^https:", "wss:", connect_endpoint)
        return re.sub(r"^https:", "wss:", f"{self.base_url}/v3/spark_engines/{engine_id}/clusters/{lab_id}/connect")

    # ----------------------------------------------------- spark engine capacity
    # The create request's configuration.default_capacity is ignored: a new engine always starts with
    # the default on-demand capacity. Capacity is managed afterwards per engine.
    def list_capacities(self, engine_id: str) -> list[dict]:
        return _first_list(self._request("GET", f"/v3/spark_engines/{engine_id}/capacities"), "capacities")

    def list_tshirt_sizes(self) -> list[dict]:
        """Allowed driver/executor sizes: [{"label": "b-2-8", "core": 2, "memory": 8, "type": "balanced"}, ...].
        Applications must use one of these cpu/memory pairs for the driver and for executors."""
        return _first_list(self._request("GET", "/v3/spark_engines/spark_tshirt_sizes"), "tshirt_sizes")

    def list_flavors(self) -> list[str]:
        """Node flavours this instance allows for capacities ("Verify from GET flavor API").
        Empty on instances without dedicated-capacity entitlement."""
        data = self._request("GET", "/v3/spark_engines/flavors")
        items = data if isinstance(data, list) else _first_list(data, "flavors")
        out = []
        for f in items or []:
            name = f if isinstance(f, str) else (f.get("name") or f.get("flavor") or f.get("id")) if isinstance(f, dict) else None
            if name:
                out.append(str(name))
        return out

    def update_capacity(self, engine_id: str, capacity_id: str, body: dict) -> dict:
        """e.g. {"ondemand_details": {"resource_limit": {"cores": "16", "memory": "128G"}}} (memory needs a unit)."""
        return self._request("PATCH", f"/v3/spark_engines/{engine_id}/capacities/{capacity_id}", json=body)

    def add_capacity(self, engine_id: str, body: dict) -> dict:
        """e.g. {"type": "dedicated", "dedicated_details": {"flavor": "mx2.16x128", "min_nodes": 1, "max_nodes": 2}}."""
        return self._request("POST", f"/v3/spark_engines/{engine_id}/capacities", json=body)

    # ----------------------------------------------------- spark applications
    def submit_application(self, engine_id: str, payload: dict) -> dict:
        return self._request("POST", f"/v3/spark_engines/{engine_id}/applications", json=payload)

    def list_applications(self, engine_id: str) -> list[dict]:
        return _first_list(
            self._request("GET", f"/v3/spark_engines/{engine_id}/applications"),
            "applications",
        )

    def get_application(self, engine_id: str, app_id: str) -> dict:
        return self._request("GET", f"/v3/spark_engines/{engine_id}/applications/{app_id}")

    def stop_application(self, engine_id: str, app_id: str) -> dict:
        return self._request("DELETE", f"/v3/spark_engines/{engine_id}/applications/{app_id}")


def _body(r: requests.Response) -> Any:
    try:
        return r.json()
    except ValueError:
        return r.text


# ------------------------------------------------------------------ helpers
def engine_id(e: dict) -> str:
    return e.get("id") or e.get("engine_id") or "?"


def engine_name(e: dict) -> str:
    return e.get("display_name") or e.get("name") or engine_id(e)


def engine_status(e: dict) -> str:
    s = e.get("status")
    if isinstance(s, dict):
        s = s.get("state") or s.get("status")
    return str(s or e.get("state") or "unknown")


def storage_name(s: dict) -> str | None:
    return s.get("display_name") or s.get("bucket_display_name") or s.get("bucket_name") or s.get("name")
