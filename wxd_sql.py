"""Run SQL against watsonx.data from the demo: Presto engines or a Spark query server.

* Presto / Prestissimo: Presto's HTTP protocol, straight to the engine host, with
  basic auth ``ibmlhapikey_<email>`` + API key.
* Spark query server: HiveServer2 Thrift over HTTP at
  ``<host>/lakehouse/api/v3/spark_engines/<engine>/query_servers/<id>/connect/cliservice``,
  authenticated with a watsonx.data token (same flow as IBM's dbt-watsonx-spark adapter).
"""
from __future__ import annotations

from typing import Any
from urllib.parse import urlparse

import requests

from wxd_client import WxdClient, WxdError


def default_sql_user(email: str | None) -> str:
    return f"ibmlhapikey_{email}" if email else "ibmlhapikey"


# ------------------------------------------------------------------ Presto
def presto_host(engine: dict) -> tuple[str | None, int]:
    host = engine.get("host_name") or engine.get("external_host_name")
    port = engine.get("port") or 443
    if host and "://" in host:
        parsed = urlparse(host)
        host, port = parsed.hostname, parsed.port or port
    return host, int(port)


def run_presto(
    engine: dict,
    sql: str,
    *,
    user: str,
    api_key: str,
    catalog: str | None,
    schema: str | None = None,
    max_rows: int = 1000,
) -> tuple[list[str], list[tuple]]:
    import prestodb

    host, port = presto_host(engine)
    if not host:
        raise WxdError("This Presto engine reports no host name; it may still be starting.")
    conn = prestodb.dbapi.connect(
        host=host,
        port=port,
        user=user,
        catalog=catalog or "system",
        schema=schema or "",
        http_scheme="https",
        auth=prestodb.auth.BasicAuthentication(user, api_key),
    )
    try:
        cur = conn.cursor()
        cur.execute(sql.strip().rstrip(";"))
        rows = cur.fetchmany(max_rows)
        cols = [d[0] for d in (cur.description or [])]
        return cols, rows
    finally:
        conn.close()


# ---------------------------------------------------- Spark query server
def query_server_uri(engine_id: str, server_id: str) -> str:
    return f"/lakehouse/api/v3/spark_engines/{engine_id}/query_servers/{server_id}/connect/cliservice"


def lakehouse_token(client: WxdClient, user: str) -> str:
    """watsonx.data token for the query server (falls back to the IAM token)."""
    try:
        r = requests.post(
            f"{client.base_url}/v2/auth/authenticate",
            json={
                "username": user,
                "password": client.api_key,
                "instance_name": "",
                "instance_id": client.instance_crn,
            },
            timeout=client.timeout,
        )
        if r.ok:
            data: dict[str, Any] = r.json()
            tok = data.get("accessToken") or data.get("access_token") or data.get("token")
            if tok:
                return tok
    except (requests.RequestException, ValueError):
        pass
    return client.token()


def run_spark_query_server(
    client: WxdClient,
    uri: str,
    sql: str,
    *,
    user: str,
    catalog: str | None = None,
    max_rows: int = 1000,
) -> tuple[list[str], list[tuple]]:
    from pyhive import hive
    from thrift.transport import THttpClient

    if uri.startswith("http"):
        url = uri
    else:
        p = urlparse(client.base_url)
        url = f"{p.scheme}://{p.netloc}{uri if uri.startswith('/') else '/' + uri}"

    transport = THttpClient.THttpClient(url)
    transport.setCustomHeaders(
        {
            "Authorization": f"Bearer {lakehouse_token(client, user)}",
            "AuthInstanceId": client.instance_crn,
        }
    )
    conn = hive.connect(thrift_transport=transport)
    try:
        cur = conn.cursor()
        if catalog:
            cur.execute(f"USE {catalog}")
        cur.execute(sql.strip().rstrip(";"))
        rows = cur.fetchmany(max_rows) if cur.description else []
        cols = [d[0] for d in (cur.description or [])]
        return cols, rows
    finally:
        conn.close()
