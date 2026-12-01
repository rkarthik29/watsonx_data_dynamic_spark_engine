"""Spark conf that gives a job (or a notebook's SparkSession) access to watsonx.data catalogs
without associating them with the engine. Standard library only, so the same file is used by the
app and uploaded to Spark labs for the "watsonx.data Spark" Jupyter kernel."""
from __future__ import annotations

import base64
import re
from urllib.parse import urlparse


def catalog_name(c: dict) -> str:
    return c.get("name") or c.get("catalog_name") or c.get("id") or "?"


def catalog_type(c: dict) -> str:
    return (c.get("type") or c.get("catalog_type") or "iceberg").lower()


def catalog_thrift_uri(c: dict) -> str | None:
    mds = c.get("mds_connection_information") or {}
    uri = (mds.get("thrift_uri") or mds.get("external_metastore_thrift_uri")
           or c.get("thrift_uri") or c.get("metastore_uri"))
    if uri:
        return uri
    host = mds.get("hostname") or c.get("hostname") or c.get("host")
    port = mds.get("port") or c.get("port")
    if host and port:
        return f"thrift://{host}:{port}"
    return None


def build_catalog_conf(
    catalog: dict,
    api_key: str,
    *,
    metastore_uri: str | None = None,
    metastore_user: str = "ibmlhapikey",
    include_credentials: bool = True,
) -> dict[str, str]:
    """Spark conf that registers a watsonx.data catalog in the Spark session.

    The catalog is exposed under its own name, so the job can run
    ``spark.sql("SELECT * FROM <catalog>.<schema>.<table>")``.
    """
    name = catalog_name(catalog)
    ctype = catalog_type(catalog)
    uri = metastore_uri or catalog_thrift_uri(catalog) or "thrift://<metastore-host>:<port>"

    conf: dict[str, str] = {
        # lets the job discover which catalog it was launched for
        "spark.wxd.catalog": name,
        "spark.wxd.catalog.type": ctype,
        "spark.sql.catalogImplementation": "hive",
        "spark.hive.metastore.uris": uri,
        "spark.hive.metastore.use.SSL": "true",
        "spark.hive.metastore.truststore.type": "JKS",
        "spark.hive.metastore.truststore.path": "file:///opt/ibm/jdk/lib/security/cacerts",
        "spark.hive.metastore.truststore.password": "changeit",
        "spark.hive.metastore.client.auth.mode": "PLAIN",
    }
    if include_credentials:
        conf["spark.hive.metastore.client.plain.username"] = metastore_user
        conf["spark.hive.metastore.client.plain.password"] = api_key
    conf.update(metastore_http_conf(name, uri))

    if ctype == "iceberg":
        conf.update(
            {
                "spark.sql.extensions": "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions",
                "spark.sql.iceberg.vectorization.enabled": "false",
                f"spark.sql.catalog.{name}": "org.apache.iceberg.spark.SparkCatalog",
                f"spark.sql.catalog.{name}.type": "hive",
                f"spark.sql.catalog.{name}.uri": uri,
            }
        )
    elif ctype == "delta":
        conf.update(
            {
                "spark.sql.extensions": "io.delta.sql.DeltaSparkSessionExtension",
                f"spark.sql.catalog.{name}": "org.apache.spark.sql.delta.catalog.DeltaCatalog",
            }
        )
    # hive catalogs are served through spark_catalog + the metastore URI above
    return conf


def metastore_http_conf(catalog: str, uri: str) -> dict[str, str]:
    """watsonx.data SaaS serves the metastore as Thrift over HTTPS
    (``https://<region>.lakehouse.cloud.ibm.com/api/v1/metadata/thrift?instanceId=..&catalog=..``).
    The engine's Hive client must then use its http transport with that path; the
    default binary transport fails with ``TSaslNegotiationException: Invalid status 72``."""
    if not uri.startswith("https://"):
        return {}
    p = urlparse(uri)
    path = p.path.lstrip("/") + (f"?{p.query}" if p.query else "")
    conf = {}
    for k in ("metastore.client.thrift.transport.mode", "hive.metastore.client.thrift.transport.mode"):
        conf[f"spark.hadoop.{k}"] = "http"
        conf[f"spark.sql.catalog.{catalog}.hadoop.{k}"] = "http"
    for k in ("metastore.client.thrift.http.path", "hive.metastore.client.thrift.http.path"):
        conf[f"spark.hadoop.{k}"] = path  # session-wide (first catalog wins; per-catalog keys below)
        conf[f"spark.sql.catalog.{catalog}.hadoop.{k}"] = path
    return conf


def catalog_buckets(catalog: dict) -> dict[str, str]:
    """{bucket: endpoint host} for the storage a catalog's data lives in."""
    ep = re.sub(r"^https?://", "", catalog.get("storage_endpoint") or "").rstrip("/")
    return {b: ep for b in (catalog.get("associated_storage") or []) if b}


def bucket_access_conf(buckets: dict[str, str], *, api_key: str, user: str, base_url: str, crn: str) -> dict[str, str]:
    """Spark conf giving the engine access to watsonx.data-registered buckets through
    watsonx.data's data access service (DAS), using the caller's API key – so no catalog
    has to be associated with the engine. Each S3 request is signed by
    ``<host>/cas/v1/signature`` after watsonx.data checks the user's access."""
    host = urlparse(base_url).netloc
    conf = {
        "spark.hadoop.wxd.cas.endpoint": f"https://{host}/cas/v1/signature",
        "spark.hadoop.wxd.instanceId": crn,
        "spark.hadoop.wxd.apikey": "Basic " + base64.b64encode(f"{user}:{api_key}".encode()).decode(),
    }
    for b, ep in buckets.items():
        pre = f"spark.hadoop.fs.s3a.bucket.{b}"
        if ep:
            conf[f"{pre}.endpoint"] = ep
        conf[f"{pre}.aws.credentials.provider"] = "com.ibm.iae.s3.credentialprovider.WatsonxCredentialsProvider"
        conf[f"{pre}.custom.signers"] = "WatsonxAWSV4Signer:com.ibm.iae.s3.credentialprovider.WatsonxAWSV4Signer"
        conf[f"{pre}.s3.signing-algorithm"] = "WatsonxAWSV4Signer"
    return conf
