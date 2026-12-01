# jupyterlab-wxd

watsonx.data for **any** JupyterLab 4: a *watsonx.data* sidebar that connects to an instance with an
IBM Cloud API key + instance CRN, lists its catalogs, Spark engines and Spark labs, and runs your
notebook on a Spark lab with `spark` connected to the catalogs you tick.

```bash
pip install ./jupyterlab-wxd      # from this repository (JupyterLab 4.x)
jupyter lab
```

1. Click the database icon in the left bar.
2. Enter the API key and instance CRN → **Connect** (the base URL comes from the CRN's region).
3. Pick a Spark engine and a running Spark lab (or create one), tick catalogs.
   - **➕ Create a new engine…** in the engine list: name, Spark version, home storage and capacity –
     *on-demand* (node flavour + cores/memory limit) or *dedicated* (flavour + min/max nodes, with the RU cost).
     watsonx.data ignores capacity at create time, so it is applied right after the engine is created.
   - **➕ Create a new lab…** in the lab list: driver size, executor size (the cpu/memory pairs the instance
     allows, from `GET /v3/spark_engines/spark_tshirt_sizes`) and number of executors, with the total shown.
   - **Capacity** next to the engine: see its capacities, change the on-demand limit or add dedicated capacity.
   - Both need the matching permissions on the instance; without them watsonx.data's 401/403 is shown in the
     sidebar. Creating anything asks for a confirmation tick first.
4. **Launch Spark for this notebook** – the notebook switches to the *watsonx.data Spark (lab)* kernel.
   `spark` is ready for those catalogs and starts on first use; `wxd.catalogs()`, `wxd.connect(...)` work as
   in the lab. The sidebar's *Notebook* section adds catalogs later.

## How it works

```
JupyterLab (browser) ──/wxd/api──▶ Jupyter server extension ──REST──▶ watsonx.data
        │ ZMQ                              (API key in memory)
        ▼
 "watsonx.data Spark (lab)" kernel process ──WebSocket gateway + SSH──▶ Spark lab
   (local ports, relayed over SSH)                                       └ ipykernel + wxd helper + Spark
```

- The server extension makes the IBM Cloud calls (browsers can't, because of CORS). The connection lives in
  the Jupyter server's memory; launching Spark puts the lab and credentials in the server's environment,
  which the lab kernels inherit. Nothing is written to disk locally. In the lab the key is only in the
  kernel's environment.
- The kernel process starts `ipykernel` in the lab with the notebook's connection key and relays its five
  ports over SSH. A watcher in the lab stops that kernel and its Spark driver if the connection goes away.
- Catalog access uses the Spark conf only (metastore over HTTPS + bucket access signed by watsonx.data) –
  nothing is associated with the engine.
- Code runs in the lab: paths like `open("data.csv")` refer to the lab's files (`/home/spark/shared`).
- A Spark lab is a small standalone cluster: one running SparkSession takes its executors.

Inside a Spark lab's own JupyterLab (as started by the Streamlit app) the same sidebar shows only the
notebook section, working with the lab's *watsonx.data Spark* kernels.

## Build

Needs Node.js. The labextension is prebuilt in `labextension/`; to rebuild it:

```bash
pip install jupyterlab==4.6.4 jupyter_builder==1.3.0
npm install && npx tsc && jupyter labextension build .
```
