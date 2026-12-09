# watsonx.data — Dynamic Spark Engine per User (Streamlit demo)

A self-service app that lets each user, with **their own IBM Cloud API key**:

1. List the watsonx.data **catalogs** they can access and pick which ones a job should use
2. List the native **Spark engines** they can see, or **create a personal one**
3. **Submit a Spark application** to the chosen engine, with the selected catalog(s) **injected into the job's Spark conf**
4. Track and stop applications

## Run it on your machine

You need an IBM Cloud API key and the CRN of a watsonx.data instance you can use (watsonx.data console →
instance details). You enter both in the app once it's running; nothing needs to be configured first.

### With Docker (easiest)

```bash
git clone https://github.com/rkarthik29/watsonx_data_dynamic_spark_engine.git
cd watsonx_data_dynamic_spark_engine
docker build -t wxd-demo .
docker run --rm -p 8080:8080 wxd-demo
```

Open http://localhost:8080 and click **➕ Add new connection** (top right) to enter your API key and CRN.
They are saved in your browser only, so you won't need to retype them next time.

To start the app with a connection already there, and optionally behind a password (useful when you're
running it for other people), pass the same environment variables described under
[Deploy to IBM Cloud Code Engine](#deploy-to-ibm-cloud-code-engine):

```bash
docker run --rm -p 8080:8080 \
  -e WXD_SHARED_API_KEY='<IBM Cloud API key>' \
  -e WXD_SHARED_CRN='crn:v1:bluemix:public:lakehouse:…::' \
  -e APP_PASSWORD='<password>' \
  wxd-demo
```

If port 8080 is taken, use another one on your side, for example `-p 8501:8080` and http://localhost:8501.

### Without Docker

Needs Python 3.12 or newer.

```bash
git clone https://github.com/rkarthik29/watsonx_data_dynamic_spark_engine.git
cd watsonx_data_dynamic_spark_engine
python3 -m venv .venv && source .venv/bin/activate
pip install -r requirements.txt
streamlit run app.py
```

It opens http://localhost:8501. The same `WXD_SHARED_*` and `APP_PASSWORD` variables work here too
(`export` them before `streamlit run`).

## Deploy to IBM Cloud Code Engine

The repo has a `Dockerfile`, so Code Engine can build and run it straight from GitHub. **Credentials are
never in the repo or the image**: they come from environment variables that you keep in a Code Engine secret.

| Variable | What it does |
|---|---|
| `APP_PASSWORD` | Everyone must enter this password before they see the app (leave unset for no password) |
| `WXD_SHARED_API_KEY` + `WXD_SHARED_CRN` | A ready-made connection offered to every visitor. The key stays on the server (it never reaches the browser), and every call made through it runs as the key's owner. Visitors can still add their own connection. |
| `WXD_SHARED_NAME` | Its name in the connection list (default `shared demo`) |
| `WXD_SHARED_BASE_URL` | Optional API URL override (normally worked out from the CRN's region) |
| `WXD_SHARED_RUNNER_PATH` | Optional `s3a://…/runner.py` for the shared connection, so editor code runs without setup |
| `WXD_IDLE_PAUSE_MINUTES` | Pause a Spark engine after this many minutes with no jobs (default `30`; `0` turns it off). See [Engines on demand](#engines-on-demand). |

With the IBM Cloud CLI (`ibmcloud plugin install code-engine` once):

```bash
ibmcloud target -r eu-gb -g Default            # region / resource group for the app
ibmcloud ce project create --name wxd-demo     # or: ibmcloud ce project select --name <existing>

# the secret – type the real values here, never commit them
ibmcloud ce secret create --name wxd-demo-env \
  --from-literal APP_PASSWORD='<password>' \
  --from-literal WXD_SHARED_API_KEY='<IBM Cloud API key>' \
  --from-literal WXD_SHARED_CRN='crn:v1:bluemix:public:lakehouse:…::' \
  --from-literal WXD_SHARED_NAME='training'

ibmcloud ce application create --name wxd-dynamic-spark \
  --build-source https://github.com/rkarthik29/watsonx_data_dynamic_spark_engine \
  --build-strategy dockerfile \
  --env-from-secret wxd-demo-env \
  --port 8080 --cpu 1 --memory 4G \
  --min-scale 1 --max-scale 1 --request-timeout 600

ibmcloud ce application get --name wxd-dynamic-spark --output url   # the https URL to share
```

In the console it's the same: **Code Engine → Projects → your project → Applications → Create**, then choose
*Source code*, paste the repo URL, keep the Dockerfile build strategy, set the listening port to **8080**, and
under *Environment variables* add a reference to the full secret.

Notes:

- Keep `--max-scale 1`. Each visitor's session lives in that one instance's memory, so a second instance
  would break sessions. `--min-scale 1` keeps it warm during a session; set it to 0 afterwards so it stops
  costing money while nobody uses it.
- To pick up new commits: `ibmcloud ce application update --name wxd-dynamic-spark --rebuild`.
- To change the password or key: `ibmcloud ce secret update --name wxd-demo-env --from-literal …`, then
  `ibmcloud ce application update --name wxd-dynamic-spark` to restart with it.
- Everyone using the shared connection **acts as the key's owner**, with that identity's full rights, including
  creating or deleting engines and capacity (which costs money). For a public session, use a **service ID**
  API key that has only the access visitors need, rather than a personal key, and delete the key afterwards.

## Engines on demand

> **For implementers:** [Spark submit wrapper flow](https://rkarthik29.github.io/watsonx_data_dynamic_spark_engine/spark-submit-flow.html) is a clickable flowchart of this logic. Each step shows its API call, an example request and response, and known pitfalls. Source: [docs/spark-submit-flow.html](docs/spark-submit-flow.html).

**⚡ Auto submit** (Spark tab, next to 🚀 Submit job) opens the same job form without choosing an engine.
When you submit, the app picks one:

1. a **running** engine – chosen at random if there are several;
2. otherwise an engine that is already **starting or resuming**, which it waits for;
3. otherwise a **paused** engine, chosen at random, which it **resumes**;
4. otherwise it **creates** a new engine (Spark 3.5, on-demand capacity, the first registered storage as
   its home).

It then waits until the engine is running (a few minutes when one has to start) and submits the job.

**Idle engines are paused.** A background thread in the app's server checks every minute. A running engine
with no active application and no running Spark lab for **30 minutes** (`WXD_IDLE_PAUSE_MINUTES`) is
paused – not deleted – so the next Auto submit resumes it. The engine's status line shows how long it has
been idle, and automatic pauses are listed above it for an hour.

Limits to know:

- It only works while the app's server is running. If the app is stopped (or scaled to zero on Code Engine),
  nothing gets paused.
- After the app restarts, an engine's idle time is counted from when the app first sees it idle, so it can take
  up to 30 more minutes to be paused.
- It applies to **every** running Spark engine the connection can see, including engines created outside the
  app. Set `WXD_IDLE_PAUSE_MINUTES=0` if other people use engines in the same instance.
- To do this, the server keeps the API key of each connection that used the app **in memory** (never on disk)
  until that connection has no running engine left.

## Layout

```
┌──────────────────────────────────────────────── [Connection ▾] ⚙️ ┐
│ ┌ Catalogs ─┐   [ Spark ] [ SQL ]                                  │
│ │ ☑ cat_a   │   Spark: engine ▾ (+ create new) → Submit job / Apps  │
│ │ ☐ cat_b   │   SQL:   Presto | Spark query server → run SQL        │
│ │           │   Notebook: Spark lab ▾ (+ create) → JupyterLab       │
│ └───────────┘                                                       │
└─────────────────────────────────────────────────────────────────────┘
```

- **Connection** (top right): pick a saved connection or choose *➕ Add new connection*
  (name, API key, CRN, optional base URL; tested against IAM before saving). ⚙️ removes one.
- **Catalogs** (left): the connection's catalogs as checkboxes. Checked catalogs are injected into
  Spark jobs and are the SQL tab's catalog context.
- **Spark**: pick an engine or *➕ Create new Spark engine* (capacity **on-demand** or **dedicated**, node
  flavour, cores and memory). watsonx.data ignores `configuration.default_capacity` at create time (every new
  engine starts with an 8-core / 32 GB on-demand capacity), so the app applies the chosen capacity right after
  the engine is created: it updates the on-demand limit (`PATCH /v3/spark_engines/{id}/capacities/{cid}`) or adds
  a dedicated capacity (`POST /v3/spark_engines/{id}/capacities`). Pause/resume, delete. Catalogs are never
  associated with the engine; submit jobs and track applications. Jobs are either **written in the PySpark editor** or point at
  an **existing file**. Editor code is sent one of two ways:
  - **Inline in the request** (default): the code is gzip+base64-encoded into the first job argument and
    run by `runner.py`, a small fixed script uploaded **once** to a bucket the engines can read. Set its
    path per connection, or click *Install runner.py* to upload it via the code bucket. No per-job upload;
    the Applications view decodes and shows the code each job ran.
  - **Upload to code bucket** (for very large scripts): the code is written to the code bucket as its own
    file, using **HMAC keys** (IBM COS / AWS S3 / MinIO; keys also go in the job conf so Spark can read it)
    or the user's **IBM Cloud API key (IAM)** for IBM COS.
- **SQL**: choose **Presto** (runs over Presto's HTTPS protocol directly against the engine host) or
  **Spark query server** (HiveServer2 over HTTP at
  `/lakehouse/api/v3/spark_engines/<engine>/query_servers/<id>/connect/cliservice`, same as IBM's
  dbt-watsonx-spark adapter). Query servers are listed automatically when the API allows it; otherwise
  paste the ID or connection URI from the console. Username defaults to `ibmlhapikey_<your email>`;
  the password is your API key.

| Feature | API |
|---|---|
| Catalogs | `GET /v3/catalogs` (falls back to v2) |
| Spark labs | `GET/POST/DELETE /v3/spark_engines/{id}/clusters[/{lab}]`, `/pause`, `/resume` |
| Lab gateway | `wss://<host>/lakehouse/api/v3/spark_engines/{id}/clusters/{lab}/connect` |
| Spark engines | `GET/POST/DELETE /v3/spark_engines`, `/catalogs`, `/pause`, `/resume` |
| Engine capacity & usage | `GET/POST/PATCH /v3/spark_engines/{id}/capacities`, `GET /v3/spark_engines/{id}/metrics` (limit, in use, running jobs) |
| Spark jobs | `POST/GET/DELETE /v3/spark_engines/{id}/applications[/{app_id}]` |
| Presto engines | `GET /v3/presto_engines`, `GET /v3/prestissimo_engines` |

**Notebook** tab: pick or create a *Spark lab* (a long-running interactive Spark cluster on the engine)
and click *Start JupyterLab*. The app (`wxd_lab.py`) does what IBM's watsonx.data VS Code extension does:
it opens the lab's WebSocket gateway (Bearer token from `/v3/auth/authenticate` + `AuthInstanceId`),
logs in over SSH as `spark` (password = your API key unless you enter another), starts JupyterLab
inside the lab with a config that allows embedding, installs a **watsonx.data Spark** Jupyter kernel,
uploads `wxd_quickstart.ipynb`, forwards it to `localhost` and embeds it.

**Kernels.** The kernel dropdown / launcher lists *watsonx.data Spark · &lt;catalog&gt;* for each catalog (plus
*· all catalogs*): pick one and `spark` is ready for that catalog – it starts on first use, so opening a notebook
doesn't take the lab's executors. *watsonx.data Spark (pick catalogs)* lets you choose in the notebook.

**Sidebar.** A *watsonx.data* icon in JupyterLab's left bar opens a panel for the active notebook: tick
catalogs and click **Connect** (`spark` in that notebook is connected to them), see what's connected and how
many executors it has, enter an API key if the kernel has none, or switch a plain-Python notebook to the
watsonx.data Spark kernel. It runs everything in the notebook's own kernel. The sidebar is its own project,
[rkarthik29/jupyterlab_wxd](https://github.com/rkarthik29/jupyterlab_wxd); the app copies its prebuilt files into
the lab when JupyterLab starts, from the package installed in the app's Python
(`pip install git+https://github.com/rkarthik29/jupyterlab_wxd.git`) or a clone of it next to this repo.
Without either, JupyterLab starts without the sidebar.

**Any JupyterLab (no app needed).** The same package adds the sidebar to your own JupyterLab 4, with an
*instance* section: API key + CRN (saved connections), Spark engines and labs (create them, with capacity and
size), catalogs, and one kernel per running lab – the notebook stays on your machine and runs in the lab. See
[rkarthik29/jupyterlab_wxd](https://github.com/rkarthik29/jupyterlab_wxd).

In a notebook on any *watsonx.data Spark* kernel, `wxd` is preloaded (`wxd_kernel.py` + `wxd_conf.py`, copied to
`~/.wxd` in the lab):

```python
wxd.catalogs()                        # catalogs you can access, live from watsonx.data
spark = wxd.connect("iceberg_demo")   # SparkSession with those catalogs (call again to add more)
wxd.connect()                         # checkboxes to pick catalogs (your checked ones are pre-ticked)
```

`%%sql` cells run Spark SQL and show the result as a table plus, when it fits, a chart (`--limit`, `--chart`,
`--x`, `--y`, `--var`, `--no-table`; the DataFrame is kept as `_sql`). With the
[jupyterlab_wxd](https://github.com/rkarthik29/jupyterlab_wxd) extension (v0.3+) the
table is sortable and filterable; otherwise it is plain HTML.

Catalog access uses the same Spark conf as jobs (no engine association). The API key comes from
JupyterLab's environment (`WXD_API_KEY`, set by the app at start, never written to disk); without it the
kernel asks for it once. A Spark lab is a small standalone cluster: the first running SparkSession takes its
executors, so shut down other notebooks' kernels if queries wait for resources. This needs the browser to reach the app
host on `localhost`, i.e. run the app on your own machine. If JupyterLab isn't in the lab image, the app
tries `pip install --user jupyterlab` in the lab.

The Spark v2 API is retired on current instances; Spark calls use v3 only.

## How the catalog reaches the Spark job

For each selected catalog the app adds the following to `application_details.conf` (Iceberg shown):

```
spark.wxd.catalog                     = <catalog>[,<catalog2>]   # job can read which catalog it's for
spark.sql.catalog.<catalog>           = org.apache.iceberg.spark.SparkCatalog
spark.sql.catalog.<catalog>.type      = hive
spark.sql.catalog.<catalog>.uri       = thrift://<metastore>     # from the catalog's thrift_uri
spark.hive.metastore.uris             = thrift://<metastore>
spark.hive.metastore.client.auth.mode = PLAIN
spark.hive.metastore.client.plain.username / password = ibmlhapikey / <user's API key>
spark.hive.metastore.use.SSL + truststore settings
spark.sql.extensions                  = IcebergSparkSessionExtensions
```

### No catalog association needed

The app never associates catalogs with the engine (no change in watsonx.data). Everything the job
needs travels in its Spark conf, and was verified on watsonx.data SaaS (eu-gb):

- **Metastore over HTTPS.** SaaS catalogs report `thrift_uri = https://<region>.lakehouse.cloud.ibm.com/api/v1/metadata/thrift?instanceId=…&catalog=…`.
  The app switches the engine's Hive client to HTTP transport for it
  (`spark.hadoop.metastore.client.thrift.transport.mode=http` and
  `…thrift.http.path=api/v1/metadata/thrift?…`, also set per catalog as `spark.sql.catalog.<cat>.hadoop.*`).
  Without this the job fails with `TSaslNegotiationException: Invalid status 72`.
- **Bucket access through watsonx.data (DAS).** For each checked catalog's bucket (and the bucket holding
  `runner.py`) the app adds `spark.hadoop.fs.s3a.bucket.<b>.aws.credentials.provider = com.ibm.iae.s3.credentialprovider.WatsonxCredentialsProvider`
  with the `WatsonxAWSV4Signer`, plus `spark.hadoop.wxd.cas.endpoint = https://<host>/cas/v1/signature` and
  `spark.hadoop.wxd.apikey = Basic base64(ibmlhapikey_<email>:<apikey>)`. watsonx.data checks the user's access
  and signs each S3 request. Without it the engine fails with `No AWS Credentials provided`.
  Toggle: *Bucket access through watsonx.data* under **Catalog / metastore settings**.
- **Unique names.** watsonx.data rejects a repeated application name, so a timestamp is appended on submit.

The catalog names are also passed as application arguments. `sample_job.py` shows a job
that reads `spark.wxd.catalog` and lists the schemas and tables in each catalog. Upload it to a bucket the engine
can read and set **Application file** to e.g. `s3a://<bucket>/jobs/sample_job.py`.

Under **Catalog / metastore settings** you can:
- turn off passing the API key in the conf (relying on the catalog being *associated* with the engine instead),
- change the metastore username (some SaaS setups need `ibmlhapikey_<email>`),
- override the thrift URI if the catalog response doesn't include one.

## Security notes

- Connections (including API keys) are saved in each user's own browser `localStorage`, never on the
  server. Two exceptions: the optional shared connection (`WXD_SHARED_*`) stays on the server, and the
  idle-pause watcher keeps a connection's key in server memory while that connection has running engines. Anyone with access to that browser profile can read them; remove a connection via ⚙️.
- The app deliberately uses no `st.cache_*`, because those caches are shared across all users of a server.
- The UI masks secrets, but when **Pass metastore credentials** is on, the key is sent in the application
  conf and stored with the application in watsonx.data. For production, use engine catalog association
  or a per-user service ID key with limited scope.
- Serve the app over HTTPS when sharing it with others.

## Files

- `dynamic_spark.md` — customer-facing walkthrough of every API call, the job conf and `runner.py`, with diagrams
- `app.py` — Streamlit UI
- `wxd_client.py` — small watsonx.data REST client plus a Spark conf builder for catalogs
- `engine_auto.py` — Auto submit engine choice (use / resume / create) and the idle-pause watcher
- `wxd_sql.py` — SQL execution via Presto or a Spark query server
- `wxd_storage.py` — inline code encoding, plus uploads to the code bucket (HMAC or IAM)
- `wxd_lab.py` — Spark lab gateway (WebSocket⇄SSH), JupyterLab launch, kernel install, port forward
- `wxd_conf.py` — Spark conf for catalog + bucket access (shared by the app and the lab kernel)
- `wxd_kernel.py` — the `wxd` helper loaded by the watsonx.data Spark kernel
- `runner.py` — upload once; runs editor code passed inline in the job request
- `sample_job.py` — example PySpark job that uses the injected catalog
