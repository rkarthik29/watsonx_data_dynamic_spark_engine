"""The "watsonx.data Spark (lab)" kernel: a local stand-in for an IPython kernel running inside a Spark lab.

Jupyter starts this process with a connection file (5 local ports + signing key). It:
  1. listens on those ports at once (Jupyter's ZMQ clients connect and wait),
  2. opens the lab through watsonx.data's WebSocket gateway and logs in over SSH,
  3. starts `ipykernel` in the lab with the same key on free ports there, with IPYTHONDIR pointing at
     the `wxd` helper so `spark` is ready for the catalogs picked in the sidebar,
  4. relays every local connection to the lab's matching port over SSH (direct-tcpip),
  5. touches a heartbeat file in the lab; a watchdog there stops the remote kernel (and its Spark
     driver) if the heartbeat stops, e.g. this process was killed,
  6. exits when the remote kernel exits (Jupyter then sees the kernel die and restarts it).

Credentials and the lab come from the environment set by the sidebar (see labsession.py).
"""
from __future__ import annotations

import argparse
import json
import os
import re
import secrets
import select
import shlex
import signal
import socket
import sys
import threading
import time

import wxd_client as wc

from . import labsession as L

CHANNELS = ("shell_port", "iopub_port", "stdin_port", "control_port", "hb_port")


def log(msg: str):
    print(f"[wxd-lab] {msg}", file=sys.stderr, flush=True)


class Forward:
    """Listens on a local port now; relays each connection to the lab once `start` has been called."""

    def __init__(self, ip: str, port: int):
        self.srv = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        self.srv.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        self.srv.bind((ip, port))
        self.srv.listen(16)
        self.ready = threading.Event()
        self.transport, self.rport = None, None
        threading.Thread(target=self._accept, daemon=True).start()

    def start(self, transport, rport: int):
        self.transport, self.rport = transport, rport
        self.ready.set()

    def _accept(self):
        while True:
            try:
                conn, peer = self.srv.accept()
            except OSError:
                return
            threading.Thread(target=self._pump, args=(conn, peer), daemon=True).start()

    def _open(self, peer):
        deadline = time.time() + 120  # the remote kernel may still be binding its ports
        while True:
            try:
                return self.transport.open_channel("direct-tcpip", ("127.0.0.1", self.rport), peer, timeout=30)
            except Exception:  # noqa: BLE001
                if time.time() > deadline or not self.transport.is_active():
                    raise
                time.sleep(0.5)

    def _pump(self, conn, peer):
        chan = None
        try:
            if not self.ready.wait(600):
                return
            chan = self._open(peer)
            while True:
                r, _, _ = select.select([conn, chan], [], [], 60)
                if conn in r:
                    data = conn.recv(65536)
                    if not data:
                        break
                    chan.sendall(data)
                if chan in r:
                    data = chan.recv(65536)
                    if not data:
                        break
                    conn.sendall(data)
        except Exception:  # noqa: BLE001 - ZMQ reconnects on its own
            pass
        finally:
            for s in (chan, conn):
                try:
                    if s is not None:
                        s.close()
                except Exception:  # noqa: BLE001
                    pass


class RemoteKernel:
    def __init__(self, conn: dict, env=os.environ):
        self.conn, self.env = conn, env
        self.sess = None
        self.pid: int | None = None
        self.kid = secrets.token_hex(6)
        self.home = env[L.ENV_HOME]
        self.rfile = f"{self.home}/.wxd/run/kernel-{self.kid}.json"
        self.rlog = f"{self.home}/.wxd/run/kernel-{self.kid}.log"
        self.alive = f"{self.home}/.wxd/run/kernel-{self.kid}.alive"
        self._stopping = False

    def connect(self):
        e = self.env
        client = wc.WxdClient(api_key=e[L.ENV_KEY], instance_crn=e[L.ENV_CRN], base_url=e[L.ENV_BASE])
        log(f"opening Spark lab {e[L.ENV_LAB]} on engine {e[L.ENV_ENGINE]}…")
        self.sess = L.open_lab(client, e[L.ENV_WS])
        # the sidebar already checked how the lab runs commands and where things are
        self.sess.exec_mode, self.sess._home, self.sess.root_dir = e[L.ENV_MODE], self.home, e[L.ENV_ROOT]

    def free_ports(self) -> list[int]:
        rc, out = self.sess.run(
            "python3 -c \"import socket;s=[socket.socket() for _ in range(5)];"
            "[x.bind(('127.0.0.1',0)) for x in s];print('WXD_PORTS',*[x.getsockname()[1] for x in s])\"",
            timeout=30)
        m = re.search(r"WXD_PORTS ((?:\d+ ?){5})", out)
        if rc != 0 or not m:
            raise RuntimeError(f"Could not find free ports in the lab: {out[-300:]}")
        return [int(p) for p in m.group(1).split()]

    def launch(self, rports: list[int]):
        e = self.env
        rconn = {k: v for k, v in self.conn.items() if k not in ("kernel_name",)}
        rconn.update(ip="127.0.0.1", transport="tcp", **dict(zip(CHANNELS, rports)))
        self.sess.write_file(self.rfile, json.dumps(rconn))
        env = {"IPYTHONDIR": f"{self.home}/.wxd/ipython", "WXD_CONNECT": e.get(L.ENV_CATALOGS, ""),
               "WXD_CATALOGS": e.get(L.ENV_CATALOGS, ""), "WXD_INSTANCE_CRN": e[L.ENV_CRN],
               "WXD_BASE_URL": e[L.ENV_BASE], "WXD_API_KEY": e[L.ENV_KEY]}
        exports = "".join(f"export {k}={shlex.quote(v)}; " for k, v in env.items())
        shown = "".join(f"export {k}={'***' if k == 'WXD_API_KEY' else shlex.quote(v)}; " for k, v in env.items())
        # own process group (so stopping it also stops the Spark driver JVM it starts); nohup + disown
        # so it outlives this command's shell
        py = shlex.quote(e[L.ENV_PYTHON])
        # capture_fd_output off: the Spark JVM's console logging goes to the kernel log in the lab
        # instead of flooding the notebook (Python's own prints still reach the notebook)
        starter = ("import os,sys\ntry: os.setsid()\nexcept OSError: pass\n"
                   f"os.execv(sys.executable,[sys.executable,'-m','ipykernel_launcher','-f',{self.rfile!r},"
                   "'--IPKernelApp.capture_fd_output=False'])")
        # `cd` stays outside the backgrounded command: `a && b &` would background a subshell and
        # $! would be that subshell, not the kernel
        cmd = (f"chmod 600 {shlex.quote(self.rfile)}; touch {shlex.quote(self.alive)}; "
               # tidy up after kernels that stopped more than a day ago
               f"find {shlex.quote(self.home + '/.wxd/run')} -type f -mtime +1 -delete 2>/dev/null; "
               f"cd {shlex.quote(e[L.ENV_ROOT])}; "
               f"nohup {py} -c {shlex.quote(starter)} > {shlex.quote(self.rlog)} 2>&1 < /dev/null & "
               "echo WXD_PID=$!; disown")
        rc, out = self.sess.run(exports + cmd, timeout=30, show=shown + cmd)
        m = re.search(r"WXD_PID=(\d+)", out)
        if not m:
            raise RuntimeError(f"Could not start the kernel in the lab: {out[-500:]}")
        self.pid = int(m.group(1))
        self._start_watchdog()
        log(f"kernel running in the lab (pid {self.pid}, log {self.rlog})")

    HEARTBEAT = 20  # seconds between touches of the heartbeat file in the lab
    STALE = 90      # the lab's watchdog stops the kernel when the heartbeat is older than this

    def _start_watchdog(self):
        """A watchdog in the lab stops the kernel's process group (kernel + Spark driver) when this
        process stops touching the heartbeat file – it crashed, was killed or lost the network. (The
        lab's SSH server doesn't hang up shells when a connection drops, so that can't be relied on.)"""
        p, a, r = self.pid, shlex.quote(self.alive), shlex.quote(self.rfile)
        dog = (f"while kill -0 {p} 2>/dev/null; do "
               f"age=$(( $(date +%s) - $(stat -c %Y {a} 2>/dev/null || echo 0) )); "
               f"if [ $age -gt {self.STALE} ]; then kill -TERM -- -{p} 2>/dev/null; sleep 10; "
               f"kill -KILL -- -{p} 2>/dev/null; break; fi; sleep 15; done; rm -f {a} {r}")
        self.sess.run(f"nohup bash -c {shlex.quote(dog)} > /dev/null 2>&1 < /dev/null & disown",
                      timeout=20, show=f"watchdog for kernel {p}")

        def beat():
            while not self._stopping:
                time.sleep(self.HEARTBEAT)
                try:
                    self.sess.run(f"touch {a}", timeout=20, show="heartbeat")
                except Exception as e:  # noqa: BLE001 - the watchdog takes over if this keeps failing
                    log(f"heartbeat failed: {e}")

        self.sess.progress = None  # keep heartbeats out of the log
        threading.Thread(target=beat, daemon=True).start()

    def _kill_cmd(self) -> str:
        p = self.pid
        return (f"kill -TERM -- -{p} 2>/dev/null || kill -TERM {p} 2>/dev/null; "
                f"rm -f {shlex.quote(self.rfile)} {shlex.quote(self.alive)}")

    def watch(self) -> str:
        """Block while the remote kernel runs; returns the end of its log when it exits."""
        p = self.pid
        try:
            self.sess.run(f"while kill -0 {p} 2>/dev/null; do sleep 2; done", timeout=10 ** 8,
                          show=f"watch kernel {p}")
        except Exception as e:  # noqa: BLE001
            if not self._stopping:
                log(f"lost the connection to the lab: {e}")
            return ""
        if self._stopping:
            return ""
        try:
            _, tail = self.sess.run(f"tail -n 20 {shlex.quote(self.rlog)}", timeout=20, show="tail kernel log")
            return tail
        except Exception:  # noqa: BLE001
            return ""

    def stop(self):
        self._stopping = True
        if self.sess and self.pid and self.sess.alive():
            try:
                self.sess.run(self._kill_cmd(), timeout=15, show=f"stop kernel {self.pid}")
            except Exception:  # noqa: BLE001
                pass
        if self.sess:
            self.sess.close(stop_jupyter=False)


def main(argv=None):
    ap = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    ap.add_argument("-f", dest="connection_file", required=True)
    args = ap.parse_args(argv)

    missing = [k for k in L.REQUIRED if not os.environ.get(k)]
    if missing:
        log("No Spark lab is selected. Open the watsonx.data sidebar in JupyterLab, connect to your "
            "instance, pick a lab and click 'Launch Spark' – then start this kernel.")
        sys.exit(1)

    with open(args.connection_file, encoding="utf-8") as f:
        conn = json.load(f)
    signal.signal(signal.SIGINT, signal.SIG_IGN)  # interrupts arrive as messages and go to the lab

    forwards = {ch: Forward(conn.get("ip") or "127.0.0.1", int(conn[ch])) for ch in CHANNELS}
    rk = RemoteKernel(conn)

    def on_term(*_):
        log("stopping the kernel in the lab…")
        rk.stop()
        os._exit(0)

    signal.signal(signal.SIGTERM, on_term)
    try:
        rk.connect()
        rports = rk.free_ports()
        rk.launch(rports)
        transport = rk.sess.ssh.get_transport()
        for ch, rp in zip(CHANNELS, rports):
            forwards[ch].start(transport, rp)
        tail = rk.watch()
    except Exception as e:  # noqa: BLE001
        log(f"error: {e}")
        rk.stop()
        sys.exit(1)
    log("the kernel in the lab has exited" + (f":\n{tail}" if tail.strip(" .\n") else ""))
    rk.stop()
    sys.exit(0)


if __name__ == "__main__":
    main()
