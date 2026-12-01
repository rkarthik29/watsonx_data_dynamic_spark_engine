# Dynamic Spark Engines on watsonx.data: how it works

This document walks through every watsonx.data API call the demo makes, in the order it makes them:
**connect → list catalogs → launch an engine → submit a job → monitor it → read its output**.
It also covers `runner.py`, the small script that lets code typed into the app run on the engine without
uploading a file for each job.

The main design point: **each user works with their own IBM Cloud API key, and catalog access travels
only in the Spark job's configuration.** Catalogs are never associated with an engine, and nothing in
watsonx.data is reconfigured to give a job access to data.

---

## 1. Architecture at a glance

```mermaid
flowchart LR
    subgraph Browser["User's browser"]
        LS[("localStorage<br/>API key + instance CRN")]
        UI["Streamlit UI"]
    end

    subgraph App["Demo app (Streamlit server)"]
        CL["watsonx.data REST client"]
        CONF["Spark conf builder<br/>(catalog + bucket access)"]
    end

    IAM["IBM Cloud IAM<br/>iam.cloud.ibm.com"]

    subgraph WXD["watsonx.data SaaS (region)"]
        API["Lakehouse API<br/>/lakehouse/api/v3"]
        HMS["Metastore<br/>Thrift over HTTPS"]
        DAS["Data access service<br/>/cas/v1/signature"]
        subgraph ENG["User's Spark engine"]
            CAPD["Dedicated capacity"]
            CAPO["On-demand capacity"]
        end
    end

    COS[("Object storage<br/>catalog data · runner.py · engine home/logs")]

    LS <--> UI
    UI --> CL
    CL -- "API key → token" --> IAM
    CL -- "Bearer token + AuthInstanceId" --> API
    CONF --> CL
    API --> ENG
    ENG -- "table metadata" --> HMS
    ENG -- "sign each S3 request" --> DAS
    ENG -- "read / write data" --> COS
    CL -- "read driver log (IAM token)" --> COS
```

| Concern | How it is handled |
|---|---|
| Identity | Each user's own IBM Cloud API key, kept only in their browser's `localStorage` |
| Isolation | Each user creates and uses their own Spark engine |
| Data access | Per job, through Spark conf: the metastore over HTTPS plus bucket access signed by watsonx.data |
| Compute | Dedicated capacity first, on-demand when dedicated is full |
| Code delivery | Editor code is compressed into the job request and run by `runner.py` |

---

## 2. Connecting

### 2.1 Work out the API base URL from the instance CRN

The watsonx.data instance CRN contains its region:

```
crn:v1:bluemix:public:lakehouse:eu-gb:a/<account>:<instance-guid>::
                                 ^^^^^ region
```

```
Base URL = https://<region>.lakehouse.cloud.ibm.com/lakehouse/api
e.g.       https://eu-gb.lakehouse.cloud.ibm.com/lakehouse/api
```

### 2.2 Exchange the API key for an IAM token

```http
POST https://iam.cloud.ibm.com/identity/token
Content-Type: application/x-www-form-urlencoded
Accept: application/json

grant_type=urn:ibm:params:oauth:grant-type:apikey&apikey=<USER_API_KEY>
```

The response contains `access_token` (a JWT) and `expiration`. The app reuses the token until two
minutes before it expires, then requests a new one. It also decodes the token's claims to show who is
signed in (name and email).

### 2.3 Headers on every watsonx.data call

```http
Authorization: Bearer <access_token>
AuthInstanceId: <instance CRN>
Accept: application/json
Content-Type: application/json        # when there is a body
```

```mermaid
sequenceDiagram
    autonumber
    participant B as Browser (localStorage)
    participant A as Demo app
    participant I as IBM Cloud IAM
    participant W as watsonx.data API
    B->>A: API key + instance CRN (this user's session only)
    A->>A: region from CRN → base URL
    A->>I: POST /identity/token (apikey grant)
    I-->>A: access_token (≈60 min)
    A->>W: GET /v3/catalogs<br/>Authorization: Bearer …<br/>AuthInstanceId: CRN
    W-->>A: catalogs the user may see
```

> The app deliberately keeps no server-side cache shared between users. Each browser session holds its
> own client and token.

---

## 3. Listing catalogs and storage

| # | Call | Purpose |
|---|---|---|
| 1 | `GET /v3/catalogs` (falls back to `GET /v2/catalogs`) | Catalogs the user can access, shown as checkboxes |
| 2 | `GET /v3/storage_registrations` (falls back to `GET /v2/bucket_registrations`) | Registered buckets and their endpoints: the engine home choice, bucket endpoints and the driver log location |

From each catalog the app uses:

| Field | Used for |
|---|---|
| `catalog_name` / `catalog_type` (`iceberg`, `hive`, `delta`) | The Spark catalog name and implementation |
| `thrift_uri` | The metastore address, e.g. `https://eu-gb.lakehouse.cloud.ibm.com:443/api/v1/metadata/thrift?instanceId=…&catalog=…` |
| `associated_storage`, `storage_endpoint` | Which buckets the job needs access to, and their S3 endpoint |

---

## 4. Launching a Spark engine

Creating an engine takes two steps. watsonx.data ignores any capacity given at create time (every new
engine starts with an 8-core / 32 GB on-demand capacity), so the app applies the chosen capacity right
after the engine is created.

```mermaid
sequenceDiagram
    autonumber
    participant U as User
    participant A as Demo app
    participant W as watsonx.data API
    U->>A: name, Spark version, home bucket,<br/>capacity type + flavour + size
    A->>W: POST /v3/spark_engines
    W-->>A: engine id (e.g. spark597), status provisioning
    A->>W: GET /v3/spark_engines/{id}/capacities
    W-->>A: default on-demand capacity (8 cores / 32 GB)
    alt On-demand chosen
        A->>W: PATCH /v3/spark_engines/{id}/capacities/{capacity_id}<br/>new cores / memory limit
    else Dedicated chosen
        A->>W: POST /v3/spark_engines/{id}/capacities<br/>type dedicated, flavour, min/max nodes
    end
    W-->>A: capacity accepted
    loop until status = running
        A->>W: GET /v3/spark_engines
    end
```

### 4.1 Create the engine

```http
POST /v3/spark_engines
```
```json
{
  "origin": "native",
  "display_name": "alice-spark",
  "description": "Personal Spark engine for alice",
  "tags": ["dynamic-spark-demo", "alice"],
  "configuration": {
    "default_version": "3.5",
    "engine_home": { "storage_name": "<registered bucket name>" }
  }
}
```

There are no `associated_catalogs`. The engine home bucket holds the engine's staging files and its
**driver logs**, which the app reads in step 7.

### 4.2a Set the on-demand limit

```http
PATCH /v3/spark_engines/{engine_id}/capacities/{capacity_id}
```
```json
{ "ondemand_details": { "flavor": "<node flavour>", "resource_limit": { "cores": "48", "memory": "192G" } } }
```

`memory` needs a unit (`"192G"`); a bare number is rejected. `flavor` is sent only when it changes.

### 4.2b Or add dedicated capacity

```http
POST /v3/spark_engines/{engine_id}/capacities
```
```json
{
  "type": "dedicated",
  "name": "alice-spark-dedicated",
  "dedicated_details": { "flavor": "ibm.bx2.16x64", "min_nodes": 1, "max_nodes": 2 }
}
```

| Dedicated flavour | Per node | Cost |
|---|---|---|
| `ibm.bx2.16x64` | 16 vCPU / 64 GB (balanced) | 2 RU/h |
| `ibm.bx2.32x128` | 32 vCPU / 128 GB (balanced) | 3.6 RU/h |
| `ibm.mx2.16x128` | 16 vCPU / 128 GB (memory) | 2.8 RU/h |
| `ibm.mx2.32x256` | 32 vCPU / 256 GB (memory) | 5.5 RU/h |

Dedicated capacity is sized by nodes, not by `resource_limit` (watsonx.data rejects that field here).
Flavours need the `ibm.` prefix when you send them. watsonx.data stores and returns them without it
(`bx2.16x64`).

### 4.3 Other engine calls

| Call | Purpose |
|---|---|
| `GET /v3/spark_engines` | List engines and their status (polled until `running`) |
| `GET /v3/spark_engines/{id}` | Engine details, including `configuration.engine_home` |
| `GET /v3/spark_engines/{id}/capacities` | Capacities: `id`, `type`, `name`, details |
| `POST /v3/spark_engines/{id}/pause` / `…/resume` | Pause or resume the engine |
| `DELETE /v3/spark_engines/{id}` | Delete the engine (the app asks the user to type the name to confirm) |

---

## 5. Submitting a job

### 5.1 The request

```http
POST /v3/spark_engines/{engine_id}/applications
```
```json
{
  "application_details": {
    "name": "tpcds-q3-261130-143205",
    "application": "s3a://<code-bucket>/dynamic-spark/runner.py",
    "arguments": ["<user code: gzip + base64>", "…optional user arguments…"],
    "conf": { "…": "see 5.2 to 5.4" }
  },
  "capacity": { "id": "<capacity id chosen in 5.5>" }
}
```

| Field | Notes |
|---|---|
| `name` | Must be **unique** per instance, **≤ 32 characters**, letters, digits, spaces, `-` and `_` only. The app adds a timestamp: `<first 18 chars>-YYMMDD-HHMMSS`. |
| `application` | `runner.py` (for editor code, see section 8) or any `.py` / `.jar` in a bucket the engine can read |
| `arguments` | For editor code, the first argument is the compressed code |
| `capacity.id` | Sends the job to a specific dedicated or on-demand capacity. If omitted, watsonx.data uses the engine default. |

```mermaid
flowchart TB
    subgraph Conf["application_details.conf"]
        direction TB
        C1["Catalog registration<br/>spark.sql.catalog.CATALOG = SparkCatalog …"]
        C2["Metastore over HTTPS<br/>…thrift.transport.mode = http"]
        C3["Bucket access through watsonx.data<br/>WatsonxCredentialsProvider + signer"]
        C4["Resources<br/>driver / executor cores, memory, count"]
    end
    UI["User picks catalogs,<br/>template / code, sizes"] --> Conf
    Conf --> REQ["POST …/applications<br/>+ capacity.id"]
    REQ --> ENG["Spark engine"]
    ENG --> HMS["Metastore"]
    ENG --> DAS["Data access service"] --> COS[("Buckets")]
```

### 5.2 Catalog registration and metastore (per checked catalog)

The example is for an Iceberg catalog named `iceberg_demo`:

```properties
spark.wxd.catalog                                   = iceberg_demo            # comma-separated; the job can read it
spark.sql.extensions                                = org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions
spark.sql.catalog.iceberg_demo                      = org.apache.iceberg.spark.SparkCatalog
spark.sql.catalog.iceberg_demo.type                 = hive
spark.sql.catalog.iceberg_demo.uri                  = <catalog thrift_uri>
spark.sql.catalogImplementation                     = hive
spark.hive.metastore.uris                           = <catalog thrift_uri>
spark.hive.metastore.use.SSL                        = true
spark.hive.metastore.truststore.type                = JKS
spark.hive.metastore.truststore.path                = file:///opt/ibm/jdk/lib/security/cacerts
spark.hive.metastore.truststore.password            = changeit
spark.hive.metastore.client.auth.mode               = PLAIN
spark.hive.metastore.client.plain.username          = ibmlhapikey
spark.hive.metastore.client.plain.password          = <user API key>
```

On SaaS the metastore is **Thrift over HTTPS**, so the Hive client has to use HTTP transport. Without
these settings the job fails with `TSaslNegotiationException: Invalid status 72`:

```properties
spark.hadoop.metastore.client.thrift.transport.mode                     = http
spark.hadoop.hive.metastore.client.thrift.transport.mode                = http
spark.hadoop.metastore.client.thrift.http.path                          = api/v1/metadata/thrift?instanceId=<crn>&catalog=iceberg_demo
spark.hadoop.hive.metastore.client.thrift.http.path                     = (same)
spark.sql.catalog.iceberg_demo.hadoop.metastore.client.thrift.transport.mode = http      # per catalog,
spark.sql.catalog.iceberg_demo.hadoop.metastore.client.thrift.http.path      = (same)    # so several catalogs work
```

Delta catalogs use `io.delta.sql.DeltaSparkSessionExtension` and `DeltaCatalog`. Hive catalogs go
through `spark_catalog` and the metastore URI.

### 5.3 Bucket access through watsonx.data (no catalog association)

The engine reaches each catalog's bucket, and the bucket holding `runner.py`, through watsonx.data's
data access service. watsonx.data checks the **user's** data access and signs each S3 request. No
storage keys are placed in the job.

```properties
spark.hadoop.wxd.cas.endpoint                                = https://<region>.lakehouse.cloud.ibm.com/cas/v1/signature
spark.hadoop.wxd.instanceId                                  = <instance CRN>
spark.hadoop.wxd.apikey                                      = Basic base64("ibmlhapikey_<user email>:<user API key>")

# for each bucket <b>:
spark.hadoop.fs.s3a.bucket.<b>.endpoint                      = <bucket endpoint>
spark.hadoop.fs.s3a.bucket.<b>.aws.credentials.provider      = com.ibm.iae.s3.credentialprovider.WatsonxCredentialsProvider
spark.hadoop.fs.s3a.bucket.<b>.custom.signers                = WatsonxAWSV4Signer:com.ibm.iae.s3.credentialprovider.WatsonxAWSV4Signer
spark.hadoop.fs.s3a.bucket.<b>.s3.signing-algorithm          = WatsonxAWSV4Signer
```

Without these settings, a job on an engine with no associated catalogs fails with
`No AWS Credentials provided`.

```mermaid
sequenceDiagram
    autonumber
    participant S as Spark executor
    participant D as watsonx.data DAS<br/>/cas/v1/signature
    participant O as Object storage
    S->>D: request to sign "GET s3://bucket/key"<br/>+ user credential (wxd.apikey)
    D->>D: check the user's access to the bucket
    D-->>S: signed request (AWS SigV4)
    S->>O: GET object with the signature
    O-->>S: data
```

### 5.4 Resources

Driver and executor sizes must be **valid core/memory pairs**, as listed by:

```http
GET /v3/spark_engines/spark_tshirt_sizes
```

| Size type | Memory per core | Examples |
|---|---|---|
| balanced | 4 GB | 1c/4g, 2c/8g, 4c/16g, 8c/32g |
| cpu_optimized | 2 GB | 2c/4g, 4c/8g |
| memory_optimized | 8 GB | 2c/16g, 4c/32g |

```properties
spark.driver.cores       = 2
spark.driver.memory      = 8g
spark.executor.instances = 2
spark.executor.cores     = 4
spark.executor.memory    = 16g
```

Any other pair is rejected with *"Required parameter cpu/memory is in invalid factor"*.

### 5.5 Choosing a capacity: dedicated first, on-demand when full

watsonx.data has no API for how busy a capacity is, so the app works it out before each submission:

```mermaid
flowchart TD
    A["Job request<br/>cores = driver + executors × executor cores<br/>memory likewise"] --> B["GET /capacities"]
    B --> C{"Dedicated capacity<br/>exists?"}
    C -- no --> OD
    C -- yes --> D["GET /applications<br/>+ GET /applications/{id} for active jobs<br/>on that capacity"]
    D --> E["free = max_nodes × flavour size<br/>− what active jobs requested"]
    E --> F{"Job fits in<br/>free cores and memory?"}
    F -- yes --> DED["capacity.id = dedicated"]
    F -- no --> OD["capacity.id = on-demand"]
    DED --> S["POST /applications"]
    OD --> S
    S --> W{"Did it start?"}
    W -- "failed: resources not available<br/>within wait period (~5 min)" --> R["Resubmit automatically<br/>on on-demand"]
    W -- yes --> OK["Running"]
```

The user can also force **Dedicated only** or **On-demand only**. The application list shows which
capacity each job ran on (🟦 dedicated / 🟩 on-demand).

---

## 6. Monitoring jobs

| Call | Purpose |
|---|---|
| `GET /v3/spark_engines/{id}/applications` | List jobs: state, times, capacity |
| `GET /v3/spark_engines/{id}/applications/{app_id}` | Details: `state`, `state_details`, `capacity {id, type, flavor}`, `cpu_hours_used`, `return_code`, the submitted `application_details` |
| `DELETE /v3/spark_engines/{id}/applications/{app_id}` | Stop a running job |

The list refreshes every 60 seconds while any job is `accepted`, `waiting`, `queued` or `running`,
and stops refreshing when all jobs are finished.

**Automatic fallback.** If a job sent to dedicated capacity ends `failed` with *"could not be queued …
sufficient resources were not available within the configured wait period"*, the app resubmits the
same request to the on-demand capacity under a new unique name.

---

## 7. Reading job output (driver log)

watsonx.data writes each driver log to the engine home bucket:

```
<engine home bucket>/spark/<engine_id>/logs/<app_id>/spark-driver-*
```

The app reads it straight from object storage with the user's own IAM token. The user needs read access
to that bucket.

```http
GET https://<bucket endpoint>/<bucket>?prefix=spark/<engine_id>/logs/<app_id>/
Authorization: Bearer <IAM token>

GET https://<bucket endpoint>/<bucket>/<key of spark-driver-…>
Authorization: Bearer <IAM token>
```

The app shows either the **program output** (what the job printed, with Spark and Java logging lines
removed) or the **full driver log**, and both can be downloaded.

---

## 8. `runner.py`: running editor code without a per-job upload

`application` must be a file the engine can read. Uploading every snippet to a bucket would be slow and
would leave files behind, so the app uploads a **tiny, fixed runner once** and sends the user's code
**inside the request itself**.

```python
# runner.py (complete)
import base64, gzip, sys

if len(sys.argv) < 2:
    sys.exit("runner.py: expected the encoded code as the first argument")

source = gzip.decompress(base64.b64decode(sys.argv[1])).decode("utf-8")
sys.argv = [sys.argv[0]] + sys.argv[2:]          # the user's code sees only its own arguments
exec(compile(source, "<editor>", "exec"), {"__name__": "__main__"})
```

```mermaid
sequenceDiagram
    autonumber
    participant U as User (editor)
    participant A as Demo app
    participant W as watsonx.data API
    participant E as Spark driver
    participant O as Bucket (runner.py)
    Note over A,O: One-time setup: upload runner.py to a bucket the engines can read
    U->>A: PySpark code
    A->>A: gzip → base64
    A->>W: POST /applications<br/>application = s3a://…/runner.py<br/>arguments[0] = encoded code
    W->>E: start driver
    E->>O: read runner.py (through DAS, section 5.3)
    E->>E: decode arguments[0] → exec user code
    E-->>W: state finished / failed
```

| Point | Detail |
|---|---|
| One-time setup | Upload `runner.py` once per connection, using the app's *Install runner.py* button or any S3 tool. Every engine reuses it. |
| Code stays with the job | The code is stored in the application's `arguments`, so the app can decode and show exactly what each job ran. |
| Size | Inline is fine for normal scripts. For very large ones the app can upload the code to a bucket as its own file instead (HMAC keys or IAM). |
| Arguments | Extra arguments after the encoded code reach the user's code as `sys.argv[1:]`. |
| Catalogs inside the job | `spark.conf.get("spark.wxd.catalog")` returns the checked catalogs, e.g. `spark.sql("SELECT … FROM iceberg_demo.tpcds_sf10.store_sales")`. |

### Template jobs

The app ships a catalog explorer and TPC-DS queries **1, 2, 3, 5, 13 and 21** (plus "all six" with a
timing summary) against `<catalog>.tpcds_sf10`. Picking a template puts its code in the editor, and
it is sent through `runner.py` like any other editor code.

---

## 9. End-to-end summary

```mermaid
sequenceDiagram
    autonumber
    participant U as User
    participant A as Demo app
    participant I as IAM
    participant W as watsonx.data
    participant E as Spark engine
    participant O as Object storage

    U->>A: API key + CRN (browser)
    A->>I: POST /identity/token
    A->>W: GET /v3/catalogs, /v3/storage_registrations
    U->>A: Create engine
    A->>W: POST /v3/spark_engines
    A->>W: PATCH or POST /capacities
    U->>A: Pick catalogs + template, Submit
    A->>W: GET /capacities, /applications (fit check)
    A->>W: POST /applications (conf + capacity.id)
    W->>E: run runner.py with the encoded code
    E->>W: metastore (Thrift over HTTPS)
    E->>W: DAS signature per S3 request
    E->>O: read table data
    E->>O: write driver log to engine home
    A->>W: GET /applications/{id} (every 60 s while active)
    A->>O: GET driver log (IAM token)
    A-->>U: state, capacity used, output
```

| Step | Method | Endpoint |
|---|---|---|
| Authenticate | `POST` | `https://iam.cloud.ibm.com/identity/token` |
| List catalogs | `GET` | `/v3/catalogs` |
| List storage | `GET` | `/v3/storage_registrations` |
| List engines | `GET` | `/v3/spark_engines` |
| Create engine | `POST` | `/v3/spark_engines` |
| Engine details | `GET` | `/v3/spark_engines/{id}` |
| List capacities | `GET` | `/v3/spark_engines/{id}/capacities` |
| Set on-demand limit | `PATCH` | `/v3/spark_engines/{id}/capacities/{capacity_id}` |
| Add dedicated capacity | `POST` | `/v3/spark_engines/{id}/capacities` |
| Valid driver/executor sizes | `GET` | `/v3/spark_engines/spark_tshirt_sizes` |
| Submit job | `POST` | `/v3/spark_engines/{id}/applications` |
| List jobs | `GET` | `/v3/spark_engines/{id}/applications` |
| Job details | `GET` | `/v3/spark_engines/{id}/applications/{app_id}` |
| Stop job | `DELETE` | `/v3/spark_engines/{id}/applications/{app_id}` |
| Pause / resume engine | `POST` | `/v3/spark_engines/{id}/pause`, `/resume` |
| Delete engine | `DELETE` | `/v3/spark_engines/{id}` |
| Driver log | `GET` | `https://<bucket endpoint>/<bucket>/spark/<engine>/logs/<app_id>/…` |

All `/v3/...` paths are relative to `https://<region>.lakehouse.cloud.ibm.com/lakehouse/api` and carry
`Authorization: Bearer <token>` and `AuthInstanceId: <CRN>`.

---

## 10. Security notes

- **API keys stay with the user.** They are saved only in the user's browser `localStorage` and are
  never written to disk or shared between users on the server.
- **The user's own permissions apply.** Every call, metastore lookup and S3 signature runs as the user,
  so jobs see only the catalogs and buckets that user may access.
- **The key travels in the job conf.** The metastore password and `spark.hadoop.wxd.apikey` carry the
  user's key, and watsonx.data stores them with the application record. For production, use a
  per-user **service ID** key with limited scope and rotate it.
- **No platform changes.** Catalogs are not associated with engines, so access is granted per job
  rather than to everyone who uses an engine.
- Serve the app over HTTPS when sharing it.
