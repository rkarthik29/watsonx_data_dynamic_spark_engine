"""One SSH connection per Spark lab, shared by every kernel on it.

watsonx.data's lab gateway keeps only the newest connection to a lab alive: about 30 s after another
connection opens, the older one stops carrying data (SSH still looks connected). So kernels can't each
open their own connection. The Jupyter server keeps one `LabHub` per lab; it

  - starts IPython kernels in the lab (with the notebook's connection key, the `wxd` helper and `spark`),
  - forwards each kernel's five local ZMQ ports to the lab over its connection,
  - touches a heartbeat file per kernel; a watchdog in the lab stops a kernel (and its Spark driver) when
    its heartbeat goes stale, e.g. the Jupyter server is gone,
  - reconnects when the connection stops working; kernels keep running in the lab meanwhile.

Kernel processes (remote_kernel.py) ask for a kernel over a private unix socket (`Broker`). The socket
connection lives as long as the kernel process: when it closes (the process exited or was killed), the hub
stops that kernel in the lab.
"""
from __future__ import annotations

import json
import logging
import os
import re
import secrets
import select
import shlex
import socket
import threading
import time
from typing import Callable

import wxd_client as wc

from . import labsession as L

class _QuietRefusedChannels(logging.Filter):
    """ZMQ reconnects on its own, so while a kernel in the lab is starting or has just exited, port forwards are
    refused for a moment; paramiko logs each as 'Secsh channel N open FAILED: … connection refused'. Expected –
    don't print it. Other paramiko messages still show."""

    def filter(self, record):
        msg = record.getMessage()
        return not ("open FAILED" in msg and "refused" in msg)


logging.getLogger("paramiko.transport").addFilter(_QuietRefusedChannels())

CHANNELS = ("shell_port", "iopub_port", "stdin_port", "control_port", "hb_port")
HEARTBEAT = 20  # seconds between heartbeats (and kernel liveness checks)
STALE = 90      # the lab's watchdog stops a kernel whose heartbeat is older than this


class Forward:
    """127.0.0.1:<local port> → the lab's <remote port> over the hub's current connection."""

    def __init__(self, hub: "LabHub", ip: str, port: int, rport: int):
        self.hub, self.rport = hub, rport
        self.srv = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        self.srv.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        self.srv.bind((ip, port))
        self.srv.listen(16)
        self.closed = False
        threading.Thread(target=self._accept, daemon=True).start()

    def _accept(self):
        while not self.closed:
            try:
                conn, peer = self.srv.accept()
            except OSError:
                return
            threading.Thread(target=self._pump, args=(conn, peer), daemon=True).start()

    def _open(self, peer):
        deadline = time.time() + 120  # the kernel may still be starting, or the hub reconnecting
        while not self.closed:
            try:
                return self.hub.transport().open_channel("direct-tcpip", ("127.0.0.1", self.rport), peer, timeout=20)
            except Exception:  # noqa: BLE001
                if time.time() > deadline:
                    raise
                time.sleep(0.5)

    def _pump(self, conn, peer):
        chan = None
        try:
            chan = self._open(peer)
            while chan is not None and not self.closed:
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

    def close(self):
        self.closed = True
        try:
            self.srv.close()
        except OSError:
            pass


class Kernel:
    def __init__(self, hub: "LabHub", conn: dict, catalogs: str):
        self.hub, self.conn, self.catalogs = hub, conn, catalogs
        kid = secrets.token_hex(6)
        run = f"{hub.home}/.wxd/run"
        self.rfile, self.rlog, self.alive = (f"{run}/kernel-{kid}.json", f"{run}/kernel-{kid}.log",
                                             f"{run}/kernel-{kid}.alive")
        self.pid: int | None = None
        self.forwards: list[Forward] = []
        self.on_exit: Callable[[str], None] | None = None
        self.stopped = False


class LabHub:
    def __init__(self, client_fn: Callable[[], wc.WxdClient], engine: str, lab: str, log):
        self.client_fn, self.engine, self.lab, self.log = client_fn, engine, lab, log
        self.sess = None
        self.lock = threading.RLock()
        self.kernels: list[Kernel] = []
        self.mode = self.python = self.home = self.root = None
        self.helpers_installed = False
        self._beat = None

    # ------------------------------------------------------------ connection
    def _connect(self):
        client = self.client_fn()
        url, detail = L.ws_url(client, self.engine, self.lab)
        if not L.is_running(detail):
            raise RuntimeError(f"The lab is {L.lab_state(detail)} – wait until it is running.")
        sess = L.open_lab(client, url, note=lambda line: self.log.debug("wxd lab: %s", line))
        if self.mode:
            sess.exec_mode, sess._home, sess.root_dir = self.mode, self.home, self.root
        else:
            self.mode = sess.detect_exec_mode()
            self.home, self.root = sess.home(), sess.root()
        old, self.sess = self.sess, sess
        if old:
            try:
                old.close(stop_jupyter=False)
            except Exception:  # noqa: BLE001
                pass
        self.log.info("wxd: connected to Spark lab %s (engine %s)", self.lab, self.engine)

    def session(self):
        with self.lock:
            if self.sess is None or not self.sess.alive():
                self._connect()
            return self.sess

    def transport(self):
        return self.session().ssh.get_transport()

    def reconnect(self):
        with self.lock:
            self.log.warning("wxd: the connection to lab %s stopped working – reconnecting", self.lab)
            self._connect()

    def run(self, cmd: str, timeout: int = 30, show: str | None = None) -> tuple[int, str]:
        """Run a command in the lab; reconnects once if the connection has gone dead."""
        try:
            return self.session().run(cmd, timeout=timeout, show=show)
        except Exception:  # noqa: BLE001
            self.reconnect()
            return self.session().run(cmd, timeout=timeout, show=show)

    def prepare(self) -> dict:
        """Make sure the lab has ipykernel and the `wxd` helper (once per hub)."""
        with self.lock:
            sess = self.session()
            if not self.helpers_installed:
                self.python = sess.install_helpers()
                self.helpers_installed = True
        return {"python": self.python, "home": self.home, "root": self.root, "mode": self.mode}

    # ------------------------------------------------------------ kernels
    def start_kernel(self, conn: dict, catalogs: str) -> Kernel:
        self.prepare()
        k = Kernel(self, conn, catalogs)
        _, out = self.run("python3 -c \"import socket;s=[socket.socket() for _ in range(5)];"
                          "[x.bind(('127.0.0.1',0)) for x in s];print('WXD_PORTS',*[x.getsockname()[1] for x in s])\"")
        m = re.search(r"WXD_PORTS ((?:\d+ ?){5})", out)
        if not m:
            raise RuntimeError(f"Could not find free ports in the lab: {out[-300:]}")
        rports = [int(p) for p in m.group(1).split()]
        rconn = {x: v for x, v in conn.items() if x != "kernel_name"}
        rconn.update(ip="127.0.0.1", transport="tcp", **dict(zip(CHANNELS, rports)))
        self.session().write_file(k.rfile, json.dumps(rconn))

        client = self.client_fn()
        env = {"IPYTHONDIR": f"{self.home}/.wxd/ipython", "WXD_CONNECT": catalogs, "WXD_CATALOGS": catalogs,
               "WXD_INSTANCE_CRN": client.instance_crn, "WXD_BASE_URL": client.base_url,
               "WXD_API_KEY": client.api_key}
        exports = "".join(f"export {x}={shlex.quote(v)}; " for x, v in env.items())
        shown = "".join(f"export {x}={'***' if x == 'WXD_API_KEY' else shlex.quote(v)}; " for x, v in env.items())
        # own process group, so stopping it also stops the Spark driver JVM; capture_fd_output off so the
        # JVM's console logging goes to the kernel log instead of the notebook
        starter = ("import os,sys\ntry: os.setsid()\nexcept OSError: pass\n"
                   f"os.execv(sys.executable,[sys.executable,'-m','ipykernel_launcher','-f',{k.rfile!r},"
                   "'--IPKernelApp.capture_fd_output=False'])")
        q = shlex.quote
        # `cd` stays outside the backgrounded command, or $! would be a subshell rather than the kernel
        cmd = (f"chmod 600 {q(k.rfile)}; touch {q(k.alive)}; "
               f"find {q(self.home + '/.wxd/run')} -type f -mtime +1 -delete 2>/dev/null; cd {q(self.root)}; "
               f"nohup {q(self.python)} -c {q(starter)} > {q(k.rlog)} 2>&1 < /dev/null & echo WXD_PID=$!; disown")
        _, out = self.run(exports + cmd, show=shown + cmd)
        m = re.search(r"WXD_PID=(\d+)", out)
        if not m:
            raise RuntimeError(f"Could not start the kernel in the lab: {out[-500:]}")
        k.pid = int(m.group(1))
        a, r, p = q(k.alive), q(k.rfile), k.pid
        dog = (f"while kill -0 {p} 2>/dev/null; do "
               f"age=$(( $(date +%s) - $(stat -c %Y {a} 2>/dev/null || echo 0) )); "
               f"if [ $age -gt {STALE} ]; then kill -TERM -- -{p} 2>/dev/null; sleep 10; "
               f"kill -KILL -- -{p} 2>/dev/null; break; fi; sleep 15; done; rm -f {a} {r}")
        self.run(f"nohup bash -c {q(dog)} > /dev/null 2>&1 < /dev/null & disown", show=f"watchdog for kernel {p}")
        ip = conn.get("ip") or "127.0.0.1"
        k.forwards = [Forward(self, ip, int(conn[ch]), rp) for ch, rp in zip(CHANNELS, rports)]
        with self.lock:
            self.kernels.append(k)
            if self._beat is None:
                self._beat = threading.Thread(target=self._heartbeat, daemon=True)
                self._beat.start()
        self.log.info("wxd: kernel running in lab %s (pid %s, log %s)", self.lab, k.pid, k.rlog)
        return k

    def stop_kernel(self, k: Kernel, reason: str = ""):
        if k.stopped:
            return
        k.stopped = True
        for f in k.forwards:
            f.close()
        with self.lock:
            if k in self.kernels:
                self.kernels.remove(k)
        if k.pid:
            try:
                # the Spark driver JVM may ignore SIGTERM and keep the lab's fixed driver port, which would
                # block the next notebook's Spark session – so SIGKILL whatever is left 10 s later
                p = k.pid
                self.run(f"kill -TERM -- -{p} 2>/dev/null || kill -TERM {p} 2>/dev/null; "
                         f"nohup bash -c 'sleep 10; kill -KILL -- -{p}' > /dev/null 2>&1 < /dev/null & disown; "
                         f"rm -f {shlex.quote(k.rfile)} {shlex.quote(k.alive)}", show=f"stop kernel {p}")
            except Exception as e:  # noqa: BLE001 - the watchdog stops it once the heartbeat is stale
                self.log.warning("wxd: could not stop kernel %s now (%s); the lab's watchdog will", k.pid, e)
        self.log.info("wxd: kernel %s in lab %s stopped%s", k.pid, self.lab, f" ({reason})" if reason else "")

    def _heartbeat(self):
        """Touch every kernel's heartbeat file and notice kernels that have exited."""
        while True:
            time.sleep(HEARTBEAT)
            with self.lock:
                kernels = list(self.kernels)
            if not kernels:
                continue
            files = " ".join(shlex.quote(k.alive) for k in kernels)
            checks = "; ".join(f"kill -0 {k.pid} 2>/dev/null && echo UP{k.pid}" for k in kernels)
            try:
                _, out = self.run(f"touch {files}; {checks}; true", timeout=25, show="heartbeat")
            except Exception as e:  # noqa: BLE001 - try again next time; the watchdog allows for gaps
                self.log.warning("wxd: heartbeat to lab %s failed: %s", self.lab, e)
                continue
            for k in kernels:
                if f"UP{k.pid}" not in out:
                    tail = ""
                    try:
                        _, tail = self.run(f"tail -n 20 {shlex.quote(k.rlog)}", show="kernel log")
                    except Exception:  # noqa: BLE001
                        pass
                    self.stop_kernel(k, "it exited")
                    if k.on_exit:
                        k.on_exit(tail)


HUBS: dict[tuple[str, str], LabHub] = {}
_HUBS_LOCK = threading.Lock()


def hub_for(client_fn, engine: str, lab: str, log) -> LabHub:
    with _HUBS_LOCK:
        h = HUBS.get((engine, lab))
        if h is None:
            h = HUBS[(engine, lab)] = LabHub(client_fn, engine, lab, log)
        return h


def stop_all(reason: str = "disconnected"):
    with _HUBS_LOCK:
        hubs = list(HUBS.values())
        HUBS.clear()
    for h in hubs:
        for k in list(h.kernels):
            h.stop_kernel(k, reason)
        if h.sess:
            h.sess.close(stop_jupyter=False)


# ================================================================== broker
class Broker:
    """Private unix socket where kernel processes ask for a kernel in a lab.

    request:  {"op": "start", "engine": …, "lab": …, "connection_file": …}\\n
    replies:  {"ok": true, "pid": …} | {"ok": false, "error": …}, later {"exited": "<log tail>"}
    The kernel stops when the requesting process closes the connection."""

    def __init__(self, path: str, client_fn, catalogs_fn, log):
        self.path, self.client_fn, self.catalogs_fn, self.log = path, client_fn, catalogs_fn, log
        try:
            os.unlink(path)
        except FileNotFoundError:
            pass
        old = os.umask(0o177)  # owner-only socket
        try:
            self.srv = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
            self.srv.bind(path)
        finally:
            os.umask(old)
        os.chmod(path, 0o600)
        self.srv.listen(16)
        threading.Thread(target=self._accept, daemon=True).start()

    def _accept(self):
        while True:
            try:
                conn, _ = self.srv.accept()
            except OSError:
                return
            threading.Thread(target=self._serve, args=(conn,), daemon=True).start()

    @staticmethod
    def _send(conn, obj):
        try:
            conn.sendall((json.dumps(obj) + "\n").encode())
        except OSError:
            pass

    def _serve(self, conn):
        k = None
        try:
            f = conn.makefile("r")
            req = json.loads(f.readline() or "{}")
            if req.get("op") != "start":
                return self._send(conn, {"ok": False, "error": "unknown request"})
            with open(req["connection_file"], encoding="utf-8") as fh:
                kconn = json.load(fh)
            hub = hub_for(self.client_fn, req["engine"], req["lab"], self.log)
            k = hub.start_kernel(kconn, self.catalogs_fn())
            k.on_exit = lambda tail: (self._send(conn, {"exited": tail}), conn.close())
            self._send(conn, {"ok": True, "pid": k.pid})
            while conn.recv(1024):  # blocks until the kernel process goes away
                pass
        except Exception as e:  # noqa: BLE001
            self.log.warning("wxd: lab kernel failed: %s", e)
            self._send(conn, {"ok": False, "error": str(e)})
        finally:
            if k is not None:
                k.hub.stop_kernel(k, "kernel process exited")
            try:
                conn.close()
            except OSError:
                pass

    def close(self):
        try:
            self.srv.close()
            os.unlink(self.path)
        except OSError:
            pass
