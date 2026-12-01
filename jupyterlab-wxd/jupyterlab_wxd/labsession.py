"""Opening a Spark lab through watsonx.data's WebSocket gateway (shared by the server and the kernel)."""
from __future__ import annotations

from typing import Callable

import wxd_client
import wxd_lab

LAB_KERNEL = "wxd-lab"
LAB_KERNEL_TITLE = "watsonx.data Spark (lab)"

# Handed from the Jupyter server to the lab kernel process through its environment (never written to
# disk). WXD_LAB_* describe the lab chosen in the sidebar.
ENV_KEY, ENV_CRN, ENV_BASE = "WXD_API_KEY", "WXD_INSTANCE_CRN", "WXD_BASE_URL"
ENV_ENGINE, ENV_LAB, ENV_WS = "WXD_LAB_ENGINE", "WXD_LAB_ID", "WXD_LAB_WS"
ENV_MODE, ENV_PYTHON, ENV_HOME, ENV_ROOT = "WXD_LAB_EXEC_MODE", "WXD_LAB_PYTHON", "WXD_LAB_HOME", "WXD_LAB_ROOT"
ENV_CATALOGS = "WXD_LAB_CATALOGS"
REQUIRED = (ENV_KEY, ENV_CRN, ENV_BASE, ENV_ENGINE, ENV_LAB, ENV_WS, ENV_MODE, ENV_PYTHON, ENV_HOME, ENV_ROOT)
ALL_ENV = REQUIRED + (ENV_CATALOGS,)


def sql_user(client: wxd_client.WxdClient) -> str:
    """watsonx.data user for the gateway token and SSH (ibmlhapikey_<email>)."""
    email = client.identity().get("email")
    return f"ibmlhapikey_{email}" if email else "ibmlhapikey"


def lab_id(lab: dict) -> str:
    return lab.get("id") or lab.get("cluster_id") or "?"


def lab_name(lab: dict) -> str:
    return lab.get("name") or (lab.get("cluster_details") or {}).get("name") or lab_id(lab)


def lab_state(lab: dict) -> str:
    return str(lab.get("state") or lab.get("status") or "unknown").lower()


def is_running(lab: dict) -> bool:
    return lab_state(lab) in ("running", "active")


def ws_url(client: wxd_client.WxdClient, engine: str, lab: str) -> tuple[str, dict]:
    """Gateway URL for a lab (its connect_endpoint when the details carry one) and the lab details."""
    detail = client.get_lab(engine, lab) or {}
    return client.lab_ws_url(engine, lab, client.find_connect_endpoint(detail)), detail


def open_lab(client: wxd_client.WxdClient, url: str,
             note: Callable[[str], None] | None = None) -> wxd_lab.LabSession:
    """Gateway + SSH login as `spark` (API key, then the watsonx.data token, as passwords)."""
    user = sql_user(client)
    sess = wxd_lab.LabSession(
        url,
        lambda: {"Authorization": f"Bearer {client.lakehouse_token(user)}", "AuthInstanceId": client.instance_crn},
        password=client.api_key,
    )
    sess.progress = note
    sess.open_gateway()
    try:
        sess.ssh_login(candidates=[("API key", client.api_key), ("watsonx.data token", client.lakehouse_token(user))])
    except Exception as e:  # noqa: BLE001
        hint = sess.gateway.last_error if sess.gateway and sess.gateway.last_error else e
        sess.close(stop_jupyter=False)
        raise RuntimeError(f"Could not log in to the Spark lab through the gateway: {hint}") from None
    return sess
