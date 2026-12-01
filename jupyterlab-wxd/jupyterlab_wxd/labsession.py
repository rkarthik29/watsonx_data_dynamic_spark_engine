"""Opening a Spark lab through watsonx.data's WebSocket gateway (shared by the server and the kernel)."""
from __future__ import annotations

from typing import Callable

import wxd_client
import wxd_lab

LAB_KERNEL_PREFIX = "wxd-lab-"  # + lab id: one kernelspec per running lab
LAB_KERNEL_TITLE = "watsonx.data Spark"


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
