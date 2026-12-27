#!/usr/bin/env python3
"""Rebuild the VM 7890 proxy runtime config and restart Mihomo.

Success path (verified 2026-12-04): the live proxy is Mihomo on
127.0.0.1:7890 (mixed) with controller 127.0.0.1:9090. Its runtime
config in /tmp/mihomo-claude/config.yaml is built from the subscription
source config (test-config.yaml, which now also carries the UR-JP home
node) by prepending a VM-EGRESS http proxy parsed from the https_proxy
environment variable and setting dialer-proxy=VM-EGRESS on every node,
because raw TCP egress from this VM is intercepted. DNS is pinned to
the system resolver 198.19.0.1. The egress credential only ever lands
in the /tmp config (0600), never in the workspace.

Usage: rebuild_proxy.py [--select NODE]
"""
import json
import os
import shutil
import signal
import subprocess
import sys
import time
import urllib.parse
import urllib.request

import yaml

BASE = os.path.expanduser("~/workspace/custom-connectors/custom.clash-subscribe")
RUN_DIR = "/tmp/mihomo-claude"
PID_FILE = os.path.join(RUN_DIR, "pid")
CTL = "http://127.0.0.1:9090"
GROUP = "宝可梦"
PRIMARY = "UR-US-尔湾家宽"


def build_config():
    cfg = yaml.safe_load(open(os.path.join(BASE, "test-config.yaml"), encoding="utf-8"))
    u = urllib.parse.urlparse(os.environ["https_proxy"])
    egress = {
        "name": "VM-EGRESS",
        "type": "http",
        "server": u.hostname,
        "port": u.port,
        "username": urllib.parse.unquote(u.username or ""),
        "password": urllib.parse.unquote(u.password or ""),
    }
    proxies = cfg.get("proxies", [])
    for p in proxies:
        p["dialer-proxy"] = "VM-EGRESS"
    cfg["proxies"] = [egress] + proxies
    dns = cfg.setdefault("dns", {})
    for k in ["default-nameserver", "proxy-server-nameserver", "nameserver", "fallback"]:
        dns[k] = ["198.19.0.1"]
    os.makedirs(RUN_DIR, exist_ok=True)
    fd = os.open(os.path.join(RUN_DIR, "config.yaml"), os.O_WRONLY | os.O_CREAT | os.O_TRUNC, 0o600)
    with os.fdopen(fd, "w", encoding="utf-8") as fh:
        yaml.safe_dump(cfg, fh, allow_unicode=True)
    for f in ["geoip.metadb", "geosite.dat"]:
        dst = os.path.join(RUN_DIR, f)
        if not os.path.exists(dst):
            shutil.copy(os.path.join(BASE, "run", f), dst)


def stop_old():
    if not os.path.exists(PID_FILE):
        return
    pid = int(open(PID_FILE).read().strip())
    try:
        os.kill(pid, signal.SIGTERM)
    except ProcessLookupError:
        return
    for _ in range(50):
        try:
            os.kill(pid, 0)
            time.sleep(0.2)
        except ProcessLookupError:
            print(f"old mihomo pid={pid} exited")
            return
    raise RuntimeError(f"old mihomo pid={pid} did not exit")


def start():
    log = open(os.path.join(RUN_DIR, "log.txt"), "ab")
    proc = subprocess.Popen(
        [os.path.join(BASE, "bin", "mihomo"), "-d", RUN_DIR],
        stdout=log, stderr=log, start_new_session=True,
    )
    with open(PID_FILE, "w") as fh:
        fh.write(str(proc.pid))
    for _ in range(50):
        try:
            with urllib.request.urlopen(CTL + "/version", timeout=3) as r:
                print("controller up:", json.load(r))
                break
        except Exception:
            time.sleep(0.4)
    else:
        raise RuntimeError("mihomo controller did not come up")
    print(f"started pid={proc.pid} proxy=http://127.0.0.1:7890")
    return proc.pid


def select(node):
    req = urllib.request.Request(
        f"{CTL}/proxies/{urllib.parse.quote(GROUP)}",
        data=json.dumps({"name": node}).encode(),
        headers={"Content-Type": "application/json"}, method="PUT")
    urllib.request.urlopen(req, timeout=10).read()
    with urllib.request.urlopen(f"{CTL}/proxies/{urllib.parse.quote(GROUP)}", timeout=10) as r:
        print(f"group {GROUP} now =", json.load(r).get("now"))


if __name__ == "__main__":
    node = PRIMARY
    if "--select" in sys.argv:
        node = sys.argv[sys.argv.index("--select") + 1]
    build_config()
    stop_old()
    start()
    select(node)
