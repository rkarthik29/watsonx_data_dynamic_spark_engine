"""The "watsonx.data Spark · <lab>" kernel process.

Jupyter starts it with a connection file. It asks the Jupyter server's lab hub (hub.py) – over the private
unix socket named in WXD_BROKER – to start an IPython kernel in the Spark lab with that connection file;
the hub forwards the five ports. This process then just stays alive: when it exits or is killed, the hub
stops the kernel in the lab. If the kernel in the lab exits, the hub says so and this process exits too
(Jupyter then sees the kernel die and restarts it).
"""
from __future__ import annotations

import argparse
import json
import os
import signal
import socket
import sys


def log(msg: str):
    print(f"[wxd-lab] {msg}", file=sys.stderr, flush=True)


def main(argv=None):
    ap = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    ap.add_argument("-f", dest="connection_file", required=True)
    ap.add_argument("--engine", required=True)
    ap.add_argument("--lab", required=True)
    args = ap.parse_args(argv)

    path = os.environ.get("WXD_BROKER")
    if not path or not os.path.exists(path):
        log("This kernel needs JupyterLab with the jupyterlab_wxd server extension, connected to watsonx.data "
            "in the watsonx.data sidebar.")
        sys.exit(1)
    signal.signal(signal.SIGINT, signal.SIG_IGN)  # interrupts arrive as messages and go to the lab
    signal.signal(signal.SIGTERM, lambda *_: os._exit(0))  # closing the socket stops the kernel in the lab

    s = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
    s.connect(path)
    s.sendall((json.dumps({"op": "start", "engine": args.engine, "lab": args.lab,
                           "connection_file": os.path.abspath(args.connection_file)}) + "\n").encode())
    f = s.makefile("r")
    reply = json.loads(f.readline() or '{"ok": false, "error": "no reply from the Jupyter server"}')
    if not reply.get("ok"):
        log(f"could not start the kernel in Spark lab {args.lab}: {reply.get('error')}")
        sys.exit(1)
    log(f"kernel running in Spark lab {args.lab} (pid {reply.get('pid')})")
    line = f.readline()  # blocks while the kernel runs
    tail = (json.loads(line).get("exited") or "") if line.strip() else ""
    log("the kernel in the lab has exited" + (f":\n{tail}" if tail.strip() else ""))
    sys.exit(0)


if __name__ == "__main__":
    main()
