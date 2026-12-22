"""Start the dedicated win-b Tailnet route and AI link executor at logon."""
import json
import msvcrt
import os
from pathlib import Path
import socket
import sqlite3
import subprocess
import sys
import time
from datetime import datetime

PAIR = Path(__file__).resolve().parent
V2RAY = Path("D:/v2rayng/v2rayN-windows-64")
DAEMON = Path("C:/Program Files/Tailscale/tailscaled.exe")
DETACHED = subprocess.CREATE_NO_WINDOW
PROXY = "http://127.0.0.1:18833"
LOG = PAIR / "startup.log"


def listening(port):
    try:
        with socket.create_connection(("127.0.0.1", port), timeout=0.3):
            return True
    except OSError:
        return False


def executor_running():
    try:
        with (PAIR / "state/executor.lock").open("r+b") as lock:
            try:
                msvcrt.locking(lock.fileno(), msvcrt.LK_NBLCK, 1)
            except OSError:
                return True
            msvcrt.locking(lock.fileno(), msvcrt.LK_UNLCK, 1)
    except FileNotFoundError:
        pass
    return False


def start_executor():
    if not executor_running():
        subprocess.Popen([sys.executable, "-X", "utf8", str(PAIR / "executor.pyw")],
                         cwd=PAIR / "home", creationflags=DETACHED)


def proxy_configuration():
    dbpath = (V2RAY / "guiConfigs/guiNDB.db").as_uri() + "?mode=ro"
    with sqlite3.connect(dbpath, uri=True) as db:
        db.row_factory = sqlite3.Row
        node = db.execute("""
            SELECT p.* FROM ProfileItem p
            JOIN SubItem s ON s.Id=p.Subid JOIN ProfileExItem e ON e.IndexId=p.IndexId
            WHERE p.Remarks LIKE '%SJC-443-WS-TLS' AND s.Remarks='1.0'
              AND p.Network='ws' AND p.StreamSecurity='tls' AND p.ConfigType=5
            ORDER BY e.Delay <= 0, e.Delay LIMIT 1
        """).fetchone()
    if node is None:
        raise RuntimeError("The verified v2rayN node is unavailable")
    protocol = json.loads(node["ProtoExtra"])
    transport = json.loads(node["TransportExtra"])
    return {
        "log": {"loglevel": "warning"},
        "inbounds": [{"listen": "127.0.0.1", "port": 18833, "protocol": "http"}],
        "outbounds": [{
            "protocol": "vless",
            "settings": {"address": node["Address"], "port": node["Port"], "id": node["Password"],
                         "encryption": protocol.get("VlessEncryption") or "none", "flow": protocol.get("Flow") or ""},
            "streamSettings": {"network": "ws", "security": "tls",
                               "wsSettings": {"path": transport.get("Path") or "/", "host": transport.get("Host") or ""},
                               "tlsSettings": {"serverName": node["Sni"], "fingerprint": node["Fingerprint"] or "chrome"}}
        }]
    }


def run_network(log):
    if listening(18833) or listening(18834):
        raise RuntimeError("The required loopback ports are still occupied")
    config = json.dumps(proxy_configuration()).encode()
    with subprocess.Popen([str(V2RAY / "bin/xray/xray.exe"), "run", "-config", "stdin:"],
                          stdin=subprocess.PIPE, stdout=log, stderr=log, creationflags=DETACHED) as core:
        try:
            core.stdin.write(config)
            core.stdin.close()
            deadline = time.monotonic() + 12
            while not listening(18833):
                if core.poll() is not None or time.monotonic() >= deadline:
                    raise RuntimeError("The dedicated v2rayN core did not start")
                time.sleep(0.5)
            env = dict(os.environ, HTTPS_PROXY=PROXY, HTTP_PROXY=PROXY, NO_PROXY="localhost,127.0.0.1")
            state = PAIR.parent / "tailscale-state"
            args = [str(DAEMON), "--windows-mode=dev", "--tun=userspace-networking", "--port=0",
                    "--encrypt-state=false", "--statedir=" + str(state),
                    "--outbound-http-proxy-listen=127.0.0.1:18834"]
            with subprocess.Popen(args, env=env, stdout=log, stderr=log, creationflags=DETACHED) as tailscale:
                print(f"{datetime.now().isoformat(timespec='seconds')} Tailnet worker started", file=log, flush=True)
                try:
                    while tailscale.poll() is None and core.poll() is None:
                        if listening(18834):
                            start_executor()
                        time.sleep(5)
                finally:
                    if tailscale.poll() is None:
                        tailscale.terminate()
            raise RuntimeError("A dedicated network process exited")
        finally:
            if core.poll() is None:
                core.terminate()


def main():
    with (PAIR / "startup.lock").open("a+b") as guard, LOG.open("a", encoding="utf-8", buffering=1) as log:
        guard.seek(0)
        try:
            msvcrt.locking(guard.fileno(), msvcrt.LK_NBLCK, 1)
        except OSError:
            return
        if listening(18834):
            start_executor()
            return
        while True:
            try:
                run_network(log)
            except (OSError, RuntimeError, sqlite3.Error, ValueError) as exc:
                print(f"{datetime.now().isoformat(timespec='seconds')} {type(exc).__name__}: {exc}", file=log, flush=True)
                time.sleep(8)


if __name__ == "__main__":
    main()