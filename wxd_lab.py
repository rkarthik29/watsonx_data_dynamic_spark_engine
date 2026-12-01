"""Embedded JupyterLab on a watsonx.data Spark lab, via the lab's WebSocket gateway.

How it fits together (same transport IBM's watsonx.data VS Code extension uses):

  browser ──http──▶ 127.0.0.1:<fwd>  ──SSH direct-tcpip──▶ lab:8888 (JupyterLab)
                                       │
                    127.0.0.1:<gw> ◀───┘ SSH (user "spark")
                         │
                         └─WebSocket─▶ wss://<host>/lakehouse/api/v3/spark_engines/<eng>/clusters/<lab>/connect
                                       (Authorization: Bearer <watsonx.data token>, AuthInstanceId: <CRN>)

The embedded page works when the browser can reach this app's host on localhost
(i.e. the app runs on the user's machine).
"""
from __future__ import annotations

import base64
import json
import logging
import os
import secrets
import select
import shlex
import socket
import ssl
import threading
import time
from typing import Callable

log = logging.getLogger("wxd_lab")

REMOTE_JUPYTER_PORT = 8888
SESSIONS: dict = {}  # session key -> LabSession, survives Streamlit reruns/refreshes
CONFIG_PATH = "~/.jupyter/wxd_embed_config.py"
LOG_PATH = "~/.wxd_jupyter.log"
KERNEL_NAME = "wxd-spark"
KERNEL_DISPLAY_NAME = "watsonx.data Spark"
LABEXTENSION_NAME = "jupyterlab-wxd"


# ===================================================== WebSocket ⇄ TCP gateway
class WsTcpGateway:
    """Local TCP listener; every connection is relayed over a fresh WebSocket."""

    def __init__(self, ws_url: str, headers_fn: Callable[[], dict], verify_ssl: bool = True):
        self.ws_url, self.headers_fn, self.verify_ssl = ws_url, headers_fn, verify_ssl
        self.last_error: str | None = None
        self._srv = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        self._srv.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        self._srv.bind(("127.0.0.1", 0))
        self._srv.listen(8)
        self.port = self._srv.getsockname()[1]
        self._closed = False
        threading.Thread(target=self._accept_loop, daemon=True, name=f"wxd-gw-{self.port}").start()

    def _accept_loop(self):
        while not self._closed:
            try:
                conn, _ = self._srv.accept()
            except OSError:
                break
            threading.Thread(target=self._relay, args=(conn,), daemon=True).start()

    def _relay(self, conn: socket.socket):
        import websocket  # websocket-client

        try:
            headers = [f"{k}: {v}" for k, v in self.headers_fn().items()]
            sslopt = {} if self.verify_ssl else {"cert_reqs": ssl.CERT_NONE}
            ws = websocket.create_connection(self.ws_url, header=headers, sslopt=sslopt,
                                             enable_multithread=True, timeout=30)
            ws.settimeout(None)
        except Exception as e:  # noqa: BLE001
            self.last_error = f"WebSocket connect failed: {e}"
            log.warning(self.last_error)
            conn.close()
            return

        def ws_to_tcp():
            try:
                while True:
                    op, data = ws.recv_data(control_frame=True)
                    if op == websocket.ABNF.OPCODE_CLOSE:
                        break
                    if op in (websocket.ABNF.OPCODE_BINARY, websocket.ABNF.OPCODE_TEXT, websocket.ABNF.OPCODE_CONT) and data:
                        conn.sendall(data)
            except Exception:  # noqa: BLE001
                pass
            finally:
                _close(conn)

        threading.Thread(target=ws_to_tcp, daemon=True).start()
        try:
            while True:
                data = conn.recv(65536)
                if not data:
                    break
                ws.send_binary(data)
        except Exception:  # noqa: BLE001
            pass
        finally:
            try:
                ws.close()
            except Exception:  # noqa: BLE001
                pass
            _close(conn)

    def close(self):
        self._closed = True
        _close(self._srv)


# ============================================= SSH local port forward (-L)
class SshForward:
    """127.0.0.1:<port> → (via SSH transport) → remote_host:remote_port."""

    def __init__(self, transport, remote_port: int, remote_host: str = "127.0.0.1"):
        self.transport, self.remote = transport, (remote_host, remote_port)
        self._srv = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        self._srv.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        self._srv.bind(("127.0.0.1", 0))
        self._srv.listen(32)
        self.port = self._srv.getsockname()[1]
        self._closed = False
        threading.Thread(target=self._accept_loop, daemon=True, name=f"wxd-fwd-{self.port}").start()

    def _accept_loop(self):
        while not self._closed:
            try:
                conn, peer = self._srv.accept()
            except OSError:
                break
            threading.Thread(target=self._pump, args=(conn, peer), daemon=True).start()

    def _pump(self, conn, peer):
        try:
            chan = self.transport.open_channel("direct-tcpip", self.remote, peer)
        except Exception as e:  # noqa: BLE001
            log.warning("port forward failed: %s", e)
            _close(conn)
            return
        try:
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
        except Exception:  # noqa: BLE001
            pass
        finally:
            chan.close()
            _close(conn)

    def close(self):
        self._closed = True
        _close(self._srv)


# ================================================================ lab session
class LabSession:
    """Gateway + SSH + JupyterLab for one Spark lab."""

    def __init__(self, ws_url: str, headers_fn: Callable[[], dict], password: str):
        self.ws_url, self.headers_fn, self.password = ws_url, headers_fn, password
        self.gateway: WsTcpGateway | None = None
        self.ssh = None
        self.forward: SshForward | None = None
        self.token = secrets.token_urlsafe(24)
        self.root_dir: str | None = None
        self.url: str | None = None

    # ---------------------------------------------------------- connect
    def open_gateway(self) -> int:
        self.gateway = WsTcpGateway(self.ws_url, self.headers_fn)
        return self.gateway.port

    def ssh_login(self, user: str = "spark", timeout: int = 90,
                  candidates: list[tuple[str, str]] | None = None):
        """Log in to the lab's sshd through the gateway.

        Mirrors VS Code Remote-SSH as configured by IBM's extension
        (PreferredAuthentications keyboard-interactive,password): asks the server which
        methods it allows, tries keyboard-interactive then password, for each credential
        candidate. Every step is recorded in self.auth_log for diagnostics.
        """
        import paramiko

        candidates = candidates or [("password", self.password)]
        self.auth_log = []
        for label, secret in candidates:
            transport = paramiko.Transport(("127.0.0.1", self.gateway.port))
            transport.banner_timeout = transport.auth_timeout = timeout
            try:
                transport.start_client(timeout=timeout)
                self.auth_log.append(f"SSH server: {transport.remote_version}")
                allowed = None
                try:
                    transport.auth_none(user)
                except paramiko.BadAuthenticationType as e:
                    allowed = list(e.allowed_types)
                except paramiko.SSHException as e:
                    self.auth_log.append(f"probe (none) → {e}")
                if transport.is_authenticated():
                    self.auth_log.append("server accepted login without a password")
                else:
                    self.auth_log.append(f"server allows: {allowed or 'unknown'}")
                    for method in ("keyboard-interactive", "password"):
                        if allowed and method not in allowed:
                            continue
                        try:
                            if method == "keyboard-interactive":
                                def handler(title, instructions, prompts, _s=secret):
                                    self.auth_log.append(
                                        f"prompt: title={title!r} instructions={instructions!r} "
                                        f"fields={[p for p, _ in prompts]}")
                                    return [_s] * len(prompts)
                                transport.auth_interactive(user, handler)
                            else:
                                transport.auth_password(user, secret)
                        except Exception as e:  # noqa: BLE001
                            self.auth_log.append(f"{method} with {label} → {type(e).__name__}: {e}")
                            if not transport.is_active():
                                break
                            continue
                        if transport.is_authenticated():
                            self.auth_log.append(f"{method} with {label} → OK")
                            break
                if transport.is_authenticated():
                    transport.set_keepalive(30)
                    client = paramiko.SSHClient()
                    client._transport = transport  # reuse the authenticated transport for exec/sftp
                    self.ssh = client
                    return
            except Exception as e:  # noqa: BLE001
                self.auth_log.append(f"{label}: {type(e).__name__}: {e}")
            transport.close()
        raise RuntimeError("SSH authentication to the lab failed – see the login steps in Diagnostics.")

    # ------------------------------------------------- remote commands
    # The lab's sshd (a Go server) may not accept every channel request type, so try,
    # in order: exec "bash -lc <cmd>", an interactive shell (what watsonx.data's labs accept),
    # exec "bash" with the script on stdin (what VS Code Remote-SSH does), a shell with a
    # pseudo-terminal, and finally exec sent without asking for a reply (for servers that never
    # answer requests). The first style that works is remembered.
    EXEC_MODES = ("exec", "shell", "exec_stdin", "pty_shell", "exec_noreply")
    REQUEST_TIMEOUT = 20  # seconds to wait for the lab to answer an exec/shell/pty request

    progress: Callable[[str], None] | None = None  # UI hook: receives one line per remote command

    def _note(self, line: str):
        log.info(line)
        if self.progress:
            try:
                self.progress(line)
            except Exception:  # noqa: BLE001
                pass

    def detect_exec_mode(self, timeout: int = 15) -> str:
        """Pick the command style the lab accepts, using a quick echo per style."""
        import paramiko

        self.exec_log, self.exec_mode = getattr(self, "exec_log", []), None
        for mode in self.EXEC_MODES:
            t0 = time.time()
            self._note(f"trying remote commands via '{mode}'…")
            try:
                rc, out = getattr(self, f"_run_{mode}")("echo __wxd_ok__", timeout)
                ok = "__wxd_ok__" in out
                self.exec_log.append(f"{mode}: rc={rc} {'OK' if ok else 'no output'} ({time.time() - t0:.1f}s)")
                if ok:
                    self.exec_mode = mode
                    self._note(f"remote commands via '{mode}'")
                    return mode
            except (paramiko.SSHException, EOFError, OSError) as e:
                self.exec_log.append(f"{mode}: {type(e).__name__}: {e} ({time.time() - t0:.1f}s)")
        raise RuntimeError("The lab refused to run commands over SSH: " + "; ".join(self.exec_log[-3:]))

    def run(self, cmd: str, timeout: int = 120, show: str | None = None) -> tuple[int, str]:
        """Run a command in the lab. `show` replaces the command in progress notes (hide secrets)."""
        if not getattr(self, "exec_mode", None):
            self.detect_exec_mode()
        t0 = time.time()
        rc, out = getattr(self, f"_run_{self.exec_mode}")(cmd, timeout)
        shown = show or cmd
        short = shown if len(shown) < 90 else shown[:87] + "…"
        self._note(f"$ {short}  → rc={rc} in {time.time() - t0:.1f}s")
        return rc, out

    def _open(self, timeout):
        chan = self.ssh.get_transport().open_session(timeout=30)
        chan.settimeout(timeout)
        return chan

    def _request(self, chan, what: str, fn: Callable[[], None]):
        """Send a channel request (exec/shell/pty) with a time limit.

        paramiko waits for the server's answer with no timeout, so a lab sshd that never
        answers would hang the app forever. Run the request in a thread and give up after
        REQUEST_TIMEOUT, waking paramiko's wait so the thread ends too."""
        err: list[BaseException] = []

        def go():
            try:
                fn()
            except BaseException as e:  # noqa: BLE001
                err.append(e)

        t = threading.Thread(target=go, daemon=True, name=f"wxd-req-{what}")
        t.start()
        t.join(self.REQUEST_TIMEOUT)
        if t.is_alive():
            chan.event.set()  # unblocks paramiko's untimed wait (it then raises "Channel closed")
            try:
                chan.close()
            except Exception:  # noqa: BLE001
                pass
            raise EOFError(f"the lab did not answer the '{what}' request within {self.REQUEST_TIMEOUT}s")
        if err:
            raise err[0]

    @staticmethod
    def _script(cmd: str, marker: str) -> str:
        # the marker line carries the exit code, so we never depend on the server closing the channel.
        # History is switched off first: in 'shell' modes bash is interactive and would otherwise save
        # these commands (which can carry the API key) to ~/.bash_history on exit.
        return f"unset HISTFILE; set +o history 2>/dev/null\necho {marker}S\n{cmd}\necho {marker}$?\n"

    @staticmethod
    def _read_until(chan, marker: str, timeout: int) -> tuple[int, str]:
        """Read until '<marker><exit code>' appears (ignores an echoed 'echo <marker>$?' line)."""
        import re

        pat = re.compile(re.escape(marker).encode() + rb"(\d+)\r?\n")
        # start marker printed by the shell (at line start) – an echoed "echo <marker>S" never matches
        start = re.compile(rb"(?:^|\n)" + re.escape(marker).encode() + rb"S\r?\n")

        def body(upto: int) -> str:
            sm = start.search(buf, 0, upto + 1)
            return buf[sm.end() if sm else 0:upto].decode("utf-8", "replace")

        buf, deadline = b"", time.time() + timeout
        while time.time() < deadline:
            if chan.recv_ready():
                buf += chan.recv(65536)
            elif chan.recv_stderr_ready():
                buf += chan.recv_stderr(65536)
            elif chan.closed or chan.eof_received:
                break
            else:
                time.sleep(0.05)
            m = pat.search(buf)
            if m:
                return int(m.group(1)), body(m.start())
        m = pat.search(buf)
        if m:
            return int(m.group(1)), body(m.start())
        raise EOFError(f"no completion marker within {timeout}s (got {len(buf)} bytes)")

    def _run_exec(self, cmd, timeout):
        marker = f"__WXD_RC_{secrets.token_hex(4)}__"
        chan = self._open(timeout)
        try:
            self._request(chan, "exec", lambda: chan.exec_command(f"bash -lc {shlex.quote(self._script(cmd, marker))}"))
            return self._read_until(chan, marker, timeout)
        finally:
            chan.close()

    def _run_exec_stdin(self, cmd, timeout):
        marker = f"__WXD_RC_{secrets.token_hex(4)}__"
        chan = self._open(timeout)
        try:
            self._request(chan, "exec", lambda: chan.exec_command("bash"))
            chan.sendall((self._script(cmd, marker) + "exit\n").encode())
            return self._read_until(chan, marker, timeout)
        finally:
            chan.close()

    def _run_shell(self, cmd, timeout):
        marker = f"__WXD_RC_{secrets.token_hex(4)}__"
        chan = self._open(timeout)
        try:
            self._request(chan, "shell", chan.invoke_shell)
            chan.sendall((self._script(cmd, marker) + "exit\n").encode())
            return self._read_until(chan, marker, timeout)
        finally:
            chan.close()

    def _run_pty_shell(self, cmd, timeout):
        marker = f"__WXD_RC_{secrets.token_hex(4)}__"
        chan = self._open(timeout)
        try:
            self._request(chan, "pty-req", lambda: chan.get_pty(term="dumb", width=500))
            self._request(chan, "shell", chan.invoke_shell)
            chan.sendall((self._script(cmd, marker) + "exit\n").encode())
            return self._read_until(chan, marker, timeout)
        finally:
            chan.close()

    def _run_exec_noreply(self, cmd, timeout):
        """exec without want_reply: for servers that run the command but never answer the request."""
        from paramiko.common import cMSG_CHANNEL_REQUEST
        from paramiko.message import Message

        marker = f"__WXD_RC_{secrets.token_hex(4)}__"
        chan = self._open(timeout)
        try:
            m = Message()
            m.add_byte(cMSG_CHANNEL_REQUEST)
            m.add_int(chan.remote_chanid)
            m.add_string("exec")
            m.add_boolean(False)  # want_reply
            m.add_string(f"bash -lc {shlex.quote(self._script(cmd, marker))}")
            chan.transport._send_user_message(m)
            return self._read_until(chan, marker, timeout)
        finally:
            chan.close()

    WRITE_CHUNK = 12000  # base64 chars per command (a multiple of 4, so each chunk decodes on its own)

    def write_file(self, path: str, content: str | bytes):
        """Write a remote file via the shell (no SFTP needed), in chunks. `path` may use $HOME."""
        data = content.encode() if isinstance(content, str) else content
        b64 = base64.b64encode(data).decode()
        chunks = [b64[i:i + self.WRITE_CHUNK] for i in range(0, len(b64), self.WRITE_CHUNK)] or [""]
        for n, chunk in enumerate(chunks):
            prep = f'mkdir -p "$(dirname "{path}")" && ' if n == 0 else ""
            redirect = ">" if n == 0 else ">>"
            rc, out = self.run(f'{prep}printf %s {chunk} | base64 -d {redirect} "{path}"', timeout=60,
                               show=f"write {path}" + (f" ({n + 1}/{len(chunks)})" if len(chunks) > 1 else ""))
            if rc != 0:
                raise RuntimeError(f"Could not write {path} in the lab: {out[-500:]}")

    # ---------------------------------------------------------- jupyter
    def ensure_jupyter(self, install_timeout: int = 900) -> str:
        """Return a command prefix that launches JupyterLab, installing it if needed."""
        for probe in ("jupyter lab --version", "python3 -m jupyterlab --version",
                      "~/.local/bin/jupyter lab --version"):
            rc, _ = self.run(probe, timeout=25)
            if rc == 0:
                return probe.rsplit(" --version", 1)[0]
        self._note("JupyterLab not found in the lab – installing with pip (can take a few minutes)…")
        rc, out = self.run("python3 -m pip install --user --quiet jupyterlab < /dev/null", timeout=install_timeout)
        if rc != 0:
            raise RuntimeError(f"JupyterLab is not installed in the lab and pip install failed:\n{out[-2000:]}")
        return "python3 -m jupyterlab"

    def install_kernel(self, catalogs: list[str] = ()) -> str:
        """Install the "watsonx.data Spark" kernels: wxd_kernel.py + wxd_conf.py in ~/.wxd, an IPython
        startup file that imports it as `wxd`, and kernelspecs – one where you pick catalogs, one per
        catalog and one for all catalogs, where `spark` is ready (it starts on first use).
        Returns the kernel's python."""
        python = self.install_helpers()
        home = self.home()
        kdir = f"{home}/.local/share/jupyter/kernels"
        self.run(f"rm -rf {kdir}/{KERNEL_NAME}-*", timeout=30)  # catalogs may have changed
        for name, title, connect in kernel_specs(catalogs):
            env = {"IPYTHONDIR": f"{home}/.wxd/ipython"}
            if connect:
                env["WXD_CONNECT"] = connect
            spec = {"argv": [python, "-m", "ipykernel_launcher", "-f", "{connection_file}"],
                    "display_name": title, "language": "python", "env": env, "metadata": {"debugger": True}}
            self.write_file(f"{kdir}/{name}/kernel.json", json.dumps(spec, indent=1))
        return python

    def install_helpers(self) -> str:
        """Make sure the lab has ipykernel (+ ipywidgets) and the `wxd` helper in ~/.wxd, loaded by
        IPython kernels started with IPYTHONDIR=~/.wxd/ipython. Returns the python that has ipykernel."""
        rc, out = self.run('python3 -c "import ipykernel, sys; print(sys.executable)"', timeout=30)
        if rc != 0:
            self._note("ipykernel not found – installing with pip…")
            rc, out = self.run("python3 -m pip install --user --quiet ipykernel < /dev/null && "
                               'python3 -c "import ipykernel, sys; print(sys.executable)"', timeout=600)
            if rc != 0:
                raise RuntimeError(f"Could not install ipykernel in the lab:\n{out[-1500:]}")
        python = next(x.strip() for x in reversed(out.splitlines()) if x.strip().startswith("/"))
        rc, _ = self.run(f'{python} -c "import ipywidgets"', timeout=30)
        if rc != 0:  # catalog checkboxes; without it wxd.connect() lists catalogs instead
            self._note("installing ipywidgets for the catalog picker…")
            self.run(f"{python} -m pip install --user --quiet ipywidgets < /dev/null || true", timeout=600)

        home = self.home()
        for name in ("wxd_conf.py", "wxd_kernel.py"):
            with open(os.path.join(os.path.dirname(os.path.abspath(__file__)), name), encoding="utf-8") as f:
                self.write_file(f"{home}/.wxd/{name}", f.read())
        self.write_file(f"{home}/.wxd/ipython/profile_default/startup/00-wxd.py",
                        "import os, sys\nsys.path.insert(0, os.path.expanduser('~/.wxd'))\n"
                        "import wxd_kernel as wxd  # noqa: E402\n"
                        "wxd.autostart()\n")
        return python

    def root(self) -> str:
        """Where notebooks and kernels work in the lab (the shared folder when there is one)."""
        if not self.root_dir:
            rc, _ = self.run("test -d /home/spark/shared && test -w /home/spark/shared", timeout=30)
            self.root_dir = "/home/spark/shared" if rc == 0 else self.home()
        return self.root_dir

    def install_labextension(self) -> int:
        """Copy the prebuilt "watsonx.data" sidebar (https://github.com/rkarthik29/jupyterlab_wxd) to the lab's
        user labextensions directory; JupyterLab loads it when it (re)starts. Returns the number of files."""
        src = labextension_source()
        if not src:
            self._note("watsonx.data sidebar not found (pip install git+https://github.com/rkarthik29/jupyterlab_wxd.git) "
                       "– skipped")
            return 0
        dest = f"{self.home()}/.local/share/jupyter/labextensions/{LABEXTENSION_NAME}"
        self.run(f"rm -rf {dest}", timeout=30)
        n = 0
        for root, _, files in os.walk(src):
            for f in files:
                rel = os.path.relpath(os.path.join(root, f), src)
                with open(os.path.join(root, f), "rb") as fh:
                    self.write_file(f"{dest}/{rel}", fh.read())
                n += 1
        return n

    def home(self) -> str:
        if not getattr(self, "_home", None):
            _, out = self.run("echo $HOME", timeout=30)
            self._home = next((x.strip() for x in reversed(out.splitlines()) if x.strip().startswith("/")),
                              "/home/spark")
        return self._home

    def start_jupyter(self, launcher: str, frame_origins: str = "http://localhost:* http://127.0.0.1:*",
                      env: dict[str, str] | None = None, secret_env: tuple[str, ...] = ()):
        """Start JupyterLab. `env` is exported to it (and so to its kernels) – never written to disk;
        values of the `secret_env` names are masked in progress notes."""
        self.root()
        config = (
            f"c.ServerApp.ip = '127.0.0.1'\n"
            f"c.ServerApp.port = {REMOTE_JUPYTER_PORT}\n"
            f"c.ServerApp.port_retries = 0\n"
            f"c.ServerApp.open_browser = False\n"
            f"c.IdentityProvider.token = {self.token!r}\n"
            f"c.ServerApp.token = {self.token!r}\n"
            f"c.ServerApp.allow_origin = '*'\n"
            f"c.ServerApp.root_dir = {self.root_dir!r}\n"
            "c.ServerApp.tornado_settings = {'headers': {'Content-Security-Policy': "
            f"\"frame-ancestors 'self' {frame_origins}\"}}}}\n"
        )
        self.write_file(CONFIG_PATH.replace("~", "$HOME"), config)

        self.run("pkill -f wxd_embed_config || true", timeout=30)
        exports = "".join(f"export {k}={shlex.quote(v)}; " for k, v in (env or {}).items())
        shown = "".join(f"export {k}={'***' if k in secret_env else shlex.quote(v)}; " for k, v in (env or {}).items())
        launch = f"nohup {launcher} --config={CONFIG_PATH} > {LOG_PATH} 2>&1 < /dev/null & disown; echo started"
        self.run(exports + launch, timeout=20, show=shown + launch)
        deadline = time.time() + 90
        while time.time() < deadline:
            rc, _ = self.run(
                f"python3 -c \"import socket;socket.create_connection(('127.0.0.1',{REMOTE_JUPYTER_PORT}),2)\"",
                timeout=15)
            if rc == 0:
                return
            time.sleep(3)
        _, tail = self.run(f"tail -n 40 {LOG_PATH}", timeout=30)
        raise RuntimeError(f"JupyterLab did not start in time. Log:\n{tail}")

    def write_notebook(self, name: str, notebook: dict):
        self.write_file(f"{self.root_dir}/{name}", json.dumps(notebook, indent=1))

    def start_forward(self) -> str:
        self.forward = SshForward(self.ssh.get_transport(), REMOTE_JUPYTER_PORT)
        self.url = f"http://localhost:{self.forward.port}/lab?token={self.token}"
        return self.url

    # ---------------------------------------------------------- teardown
    def alive(self) -> bool:
        t = self.ssh.get_transport() if self.ssh else None
        return bool(t and t.is_active())

    def close(self, stop_jupyter: bool = True):
        if stop_jupyter and self.alive():
            try:
                self.run("pkill -f wxd_embed_config || true", timeout=15)
            except Exception:  # noqa: BLE001
                pass
        for obj in (self.forward, self.gateway):
            if obj:
                obj.close()
        if self.ssh:
            try:
                self.ssh.close()
            except Exception:  # noqa: BLE001
                pass


def labextension_source() -> str | None:
    """The prebuilt sidebar: from the jupyterlab-wxd package installed in this Python (pip install
    git+https://github.com/rkarthik29/jupyterlab_wxd.git), or a clone of that repo next to this one."""
    import sys

    here = os.path.dirname(os.path.abspath(__file__))
    for path in (os.path.join(sys.prefix, "share", "jupyter", "labextensions", LABEXTENSION_NAME),
                 os.path.join(os.path.dirname(here), "jupyterlab_wxd", "labextension"),
                 os.path.join(here, "jupyterlab_wxd", "labextension")):
        if os.path.isfile(os.path.join(path, "package.json")):
            return path
    return None


def kernel_specs(catalogs) -> list[tuple[str, str, str]]:
    """(kernel name, display name, WXD_CONNECT) for the picker kernel, each catalog and all catalogs."""
    import re

    specs = [(KERNEL_NAME, f"{KERNEL_DISPLAY_NAME} (pick catalogs)", "")]
    for c in catalogs:
        slug = re.sub(r"[^a-z0-9._-]+", "-", c.lower()).strip("-") or "catalog"
        specs.append((f"{KERNEL_NAME}-{slug}", f"{KERNEL_DISPLAY_NAME} · {c}", c))
    if len(catalogs) > 1:
        specs.append((f"{KERNEL_NAME}-all", f"{KERNEL_DISPLAY_NAME} · all catalogs", "*"))
    return specs


# =========================================================== starter notebook
def quickstart_notebook(catalogs: list[str]) -> dict:
    """Starter notebook on the "watsonx.data Spark" kernel."""
    first = catalogs[0] if catalogs else "<catalog>"
    pick = f"spark = wxd.connect({', '.join(repr(c) for c in catalogs)})" if catalogs else "wxd.connect()"
    name, title, _ = kernel_specs(catalogs)[1] if len(catalogs) == 1 else kernel_specs([])[0]
    cells = [
        ("markdown",
         "# watsonx.data Spark lab\n"
         f"This notebook uses the **{KERNEL_DISPLAY_NAME}** kernel. It loads `wxd`, which connects a SparkSession "
         "to watsonx.data catalogs through the session's Spark conf (nothing is associated with the engine).\n\n"
         "- `wxd.catalogs()` – catalogs you can access\n"
         "- `spark = wxd.connect(\"cat_a\", \"cat_b\")` – connect (call again to add catalogs)\n"
         "- `wxd.connect()` – pick catalogs with checkboxes\n"
         "- `wxd.status()` – who you are and what is connected\n\n"
         "**New notebooks:** pick a *watsonx.data Spark · &lt;catalog&gt;* kernel in the launcher and `spark` is "
         "ready (it starts on first use), or *(pick catalogs)* to choose them in the notebook."),
        ("code", "wxd.catalogs()"),
        ("code", "spark" if len(catalogs) == 1 else pick),
        ("code", f"spark.sql('SHOW NAMESPACES IN {first}').show(truncate=False)"),
    ]
    return {
        "nbformat": 4, "nbformat_minor": 5,
        "metadata": {"kernelspec": {"name": name, "display_name": title, "language": "python"}},
        "cells": [
            {"cell_type": t, "metadata": {}, "source": src,
             **({"outputs": [], "execution_count": None} if t == "code" else {})}
            for t, src in cells
        ],
    }


def _close(sock):
    try:
        sock.close()
    except Exception:  # noqa: BLE001
        pass
