"""Stage Spark code typed in the app into object storage, so a job can run it.

watsonx.data has no upload API, so the script goes to a bucket the user chooses:

* ``hmac`` – S3-compatible upload (IBM COS, AWS S3, MinIO) with HMAC keys. The same
  keys are added to the job's Spark conf so the engine can read the script via s3a.
* ``iam``  – IBM COS upload with the user's IAM token (needs Writer on the bucket).
  Spark then reads it with the engine's own access to that bucket (e.g. a bucket
  registered in watsonx.data and associated with the engine's catalogs).
"""
from __future__ import annotations

import base64
import gzip
import os
import re
import time

import requests

from wxd_client import WxdClient, WxdError


def bucket_defaults(storage: dict) -> dict:
    """Pre-fill code-bucket settings from a watsonx.data storage registration."""
    c = storage.get("connection") or storage.get("storage_details") or {}
    return {
        "bucket": c.get("name") or storage.get("bucket_name") or storage.get("display_name") or "",
        "endpoint": c.get("endpoint") or storage.get("endpoint") or "",
        "region": c.get("region") or storage.get("region") or "",
    }


def _host(endpoint: str) -> str:
    return re.sub(r"^https?://", "", (endpoint or "").strip()).rstrip("/")


def object_key(prefix: str, app_name: str) -> str:
    safe = re.sub(r"[^A-Za-z0-9._-]+", "-", app_name or "job").strip("-") or "job"
    prefix = (prefix or "").strip().strip("/")
    name = f"{safe}-{time.strftime('%Y%m%d-%H%M%S')}.py"
    return f"{prefix}/{name}" if prefix else name


def upload_code(client: WxdClient, cfg: dict, key: str, code: str) -> str:
    """Upload `code` and return the s3a:// path Spark should run."""
    bucket, host = cfg["bucket"].strip(), _host(cfg["endpoint"])
    if not bucket or not host:
        raise WxdError("Code bucket needs a bucket name and endpoint.")
    body = code.encode()

    if cfg.get("mode") == "iam":
        r = requests.put(
            f"https://{host}/{bucket}/{key}",
            data=body,
            headers={"Authorization": f"Bearer {client.token()}", "Content-Type": "text/x-python"},
            timeout=client.timeout,
        )
        if r.status_code >= 300:
            raise WxdError(f"Upload to IBM COS failed ({r.status_code})", r.status_code, r.text[:2000])
    else:
        import boto3
        from botocore.config import Config
        from botocore.exceptions import BotoCoreError, ClientError

        s3 = boto3.client(
            "s3",
            endpoint_url=f"https://{host}",
            aws_access_key_id=cfg.get("access_key", "").strip(),
            aws_secret_access_key=cfg.get("secret_key", "").strip(),
            region_name=cfg.get("region") or "us-east-1",
            config=Config(signature_version="s3v4", s3={"addressing_style": "path"}),
        )
        try:
            s3.put_object(Bucket=bucket, Key=key, Body=body, ContentType="text/x-python")
        except (BotoCoreError, ClientError) as e:
            raise WxdError(f"Upload to {host}/{bucket} failed: {e}") from e
    return f"s3a://{bucket}/{key}"


def read_conf(cfg: dict) -> dict[str, str]:
    """Spark conf letting the engine read the code bucket (HMAC mode only)."""
    if cfg.get("mode") != "hmac":
        return {}
    b, host = cfg["bucket"].strip(), _host(cfg["endpoint"])
    return {
        f"spark.hadoop.fs.s3a.bucket.{b}.endpoint": host,
        f"spark.hadoop.fs.s3a.bucket.{b}.access.key": cfg.get("access_key", "").strip(),
        f"spark.hadoop.fs.s3a.bucket.{b}.secret.key": cfg.get("secret_key", "").strip(),
        f"spark.hadoop.fs.s3a.bucket.{b}.path.style.access": "true",
    }


# ------------------------------------------------------------- inline runner
RUNNER_KEY = "dynamic-spark/runner.py"
INLINE_WARN_BYTES = 100_000


def runner_source() -> str:
    with open(os.path.join(os.path.dirname(os.path.abspath(__file__)), "runner.py"), encoding="utf-8") as f:
        return f.read()


def encode_code(code: str) -> str:
    """gzip + base64, matching runner.py."""
    return base64.b64encode(gzip.compress(code.encode("utf-8"))).decode("ascii")


def decode_code(arg: str) -> str | None:
    try:
        return gzip.decompress(base64.b64decode(arg, validate=True)).decode("utf-8")
    except Exception:  # noqa: BLE001 - not an encoded argument
        return None


def bucket_of(path: str) -> str | None:
    m = re.match(r"^[a-z0-9]+://([^/]+)/", path or "")
    return m.group(1) if m else None


SPARK_TEMPLATE = '''from pyspark.sql import SparkSession

spark = SparkSession.builder.getOrCreate()

# Catalogs checked in the app are passed in as spark.wxd.catalog
catalogs = [c for c in spark.conf.get("spark.wxd.catalog", "").split(",") if c]

for cat in catalogs:
    print(f"===== {cat} =====")
    spark.sql(f"SHOW NAMESPACES IN {cat}").show(truncate=False)

spark.stop()
'''


# ------------------------------------------------------------- job output (driver log)
def _cos_get(client: WxdClient, endpoint: str, bucket: str, path: str = "", params: dict | None = None):
    r = requests.get(f"https://{_host(endpoint)}/{bucket}/{path}", params=params or {}, timeout=client.timeout,
                     headers={"Authorization": f"Bearer {client.token()}"})
    if r.status_code >= 300 and r.status_code != 404:
        raise WxdError(f"Reading {bucket}/{path} failed ({r.status_code})", r.status_code, r.text[:500])
    return r


def driver_log(client: WxdClient, endpoint: str, bucket: str, engine_id: str, app_id: str) -> tuple[str, str] | None:
    """(object key, text) of an application's driver log in the engine home bucket, or None if not there yet.

    watsonx.data writes it to ``spark/<engine>/logs/<app id>/spark-driver-*``; reading it uses the
    caller's IAM token, so the user needs read access to that bucket."""
    prefix = f"spark/{engine_id}/logs/{app_id}/"
    r = _cos_get(client, endpoint, bucket, params={"prefix": prefix})
    keys = re.findall(r"<Key>([^<]+)</Key>", r.text) if r.ok else []
    if not keys:
        return None
    key = next((k for k in keys if "driver" in k), keys[0])
    obj = _cos_get(client, endpoint, bucket, key)
    return (key, obj.content.decode("utf-8", "replace")) if obj.ok else None


_LOG4J = re.compile(r"^\d{2}:\d{2}:\d{2}[.,]\d{3} \[")          # 03:02:42.458 [Thread-8] INFO ...
_GLOG = re.compile(r"^[IWEF]\d{8} \d{2}:\d{2}:\d{2}\.\d+ ")       # I20261130 03:02:42.45 ... (Velox)
_NOISE = re.compile(r"^(SLF4J|\[shutdown-watchdog\]|WARNING: Logging before InitGoogleLogging|Component velox|"
                    r"  velox_|velox_|Gluten |GCC Version|Java Version|Scala Version|Spark Version|Hadoop Version|"
                    r"Pushing operators to |Pushed Filters:|Post-Scan Filters:|Pushed Aggregat|Pushed Group by|"
                    r"Output: |\[Stage \d+)")
_MAX_FRAMES = 6


def program_output(log: str) -> str:
    """What the job itself printed: drops engine log lines, their stack traces and startup banners,
    keeps prints, DataFrame.show() tables and Python tracebacks."""
    out, in_log = [], False
    for line in log.splitlines():
        if _LOG4J.match(line) or _GLOG.match(line):
            in_log = True
            continue
        if in_log and (line.startswith(("\t", "Caused by", "... ", " ")) or not line.strip()):
            continue
        in_log = False
        if _NOISE.match(line) or (len(line) >= 30 and set(line) == {"="}):
            continue
        if not line.strip() and (not out or not out[-1].strip()):
            continue  # collapse runs of blank lines
        out.append(line)
    # keep the first frames of each Java stack trace (tracebacks stay readable)
    trimmed, run = [], 0
    for line in out:
        if line.startswith("\tat ") or line.startswith("\t... "):
            run += 1
            if run <= _MAX_FRAMES:
                trimmed.append(line)
            elif run == _MAX_FRAMES + 1:
                trimmed.append("\t... (more frames in the full log)")
            continue
        run = 0
        trimmed.append(line)
    while trimmed and not trimmed[0].strip():
        trimmed.pop(0)
    return "\n".join(trimmed).rstrip()
