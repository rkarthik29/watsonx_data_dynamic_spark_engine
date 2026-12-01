"""watsonx.data for JupyterLab: a sidebar that connects to any watsonx.data instance (API key + CRN),
lists its catalogs and Spark labs, and runs the notebook on a "watsonx.data Spark (lab)" kernel – an
IPython kernel inside a Spark lab on your engine, with `spark` connected to the catalogs you pick.

Pieces:
  server.py         REST endpoints under /wxd/api (IBM Cloud calls can't be made from the browser)
  remote_kernel.py  the kernel process: starts ipykernel in the lab and tunnels its ports over SSH
  labsession.py     opening a lab through watsonx.data's WebSocket gateway
"""
import sys
from pathlib import Path

# The watsonx.data client and lab code are shared with the Streamlit app. A wheel carries copies in
# _vendor/; a source checkout uses the repository root.
_here = Path(__file__).resolve().parent
VENDOR = _here / "_vendor" if (_here / "_vendor" / "wxd_lab.py").exists() else _here.parent.parent
if str(VENDOR) not in sys.path:
    sys.path.insert(0, str(VENDOR))

__version__ = "0.2.0"


def _jupyter_server_extension_points():
    return [{"module": "jupyterlab_wxd"}]


def _load_jupyter_server_extension(server_app):
    from .server import setup

    setup(server_app)


# older notebook-server name
load_jupyter_server_extension = _load_jupyter_server_extension
