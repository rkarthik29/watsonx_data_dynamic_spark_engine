"""The lab's SSH server may never answer some channel requests. Starting JupyterLab used to hang
forever on "Checking how the lab accepts commands…" because paramiko waits for that answer with no
timeout. These tests run a local SSH server that never answers 'exec' requests and check the app gives up
on them in time and falls back to a style that works."""
import socket
import sys
import threading
import time
from pathlib import Path

import paramiko

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
import wxd_lab  # noqa: E402

_orig_handle_request = paramiko.Channel._handle_request


def _server_ignores_exec(self, m):
    """Server side: drop 'exec' requests without answering (what the stuck lab does)."""
    if self.transport.server_mode:
        pos = m.packet.tell()
        kind = m.get_text()
        if kind == "exec":
            return
        m.packet.seek(pos)
    return _orig_handle_request(self, m)


# paramiko dispatches channel requests through this table, not through the class attribute
paramiko.Transport._channel_handler_table[paramiko.common.MSG_CHANNEL_REQUEST] = _server_ignores_exec


class StallingServer(paramiko.ServerInterface):
    def __init__(self, shell_ok=True):
        self.shell_ok = shell_ok
        self.shell_event = threading.Event()

    def check_auth_password(self, username, password):
        return paramiko.AUTH_SUCCESSFUL

    def get_allowed_auths(self, username):
        return "password"

    def check_channel_request(self, kind, chanid):
        return paramiko.OPEN_SUCCEEDED

    def check_channel_pty_request(self, *a):
        return True

    def check_channel_shell_request(self, channel):
        if self.shell_ok:
            threading.Thread(target=fake_shell, args=(channel,), daemon=True).start()
        return self.shell_ok


def fake_shell(chan):
    """Answers 'echo …' lines like bash would (with $? = 0)."""
    buf = b""
    while True:
        data = chan.recv(4096)
        if not data:
            break
        buf += data
        while b"\n" in buf:
            line, buf = buf.split(b"\n", 1)
            line = line.decode()
            if line == "exit":
                chan.send_exit_status(0)
                chan.close()
                return
            if line.startswith("echo "):
                chan.sendall((line[5:].replace("$?", "0") + "\n").encode())


def make_lab():
    """A LabSession logged in to a local SSH server that never answers exec requests."""
    wxd_lab.LabSession.REQUEST_TIMEOUT = 1
    srv = socket.socket()
    srv.bind(("127.0.0.1", 0))
    srv.listen(1)
    host_key = paramiko.RSAKey.generate(2048)
    server = StallingServer()

    def serve():
        conn, _ = srv.accept()
        t = paramiko.Transport(conn)
        t.add_server_key(host_key)
        t.start_server(server=server)
        time.sleep(120)

    threading.Thread(target=serve, daemon=True).start()
    transport = paramiko.Transport(("127.0.0.1", srv.getsockname()[1]))
    transport.connect(username="spark", password="x")
    sess = wxd_lab.LabSession("wss://unused", lambda: {}, password="x")
    client = paramiko.SSHClient()
    client._transport = transport
    sess.ssh = client
    return sess, transport, srv


def test_unanswered_exec_falls_back_to_shell():
    lab, transport, srv = make_lab()
    try:
        _check(lab)
    finally:
        transport.close()
        srv.close()


def _check(lab):
    t0 = time.time()
    mode = lab.detect_exec_mode(timeout=5)
    elapsed = time.time() - t0
    assert mode == "shell"
    assert any("did not answer the 'exec' request" in line for line in lab.exec_log), lab.exec_log
    assert elapsed < 30, f"took {elapsed:.0f}s"
    rc, out = lab.run("echo hello")
    assert rc == 0 and "hello" in out


if __name__ == "__main__":
    test_unanswered_exec_falls_back_to_shell()
    print("all passed")
