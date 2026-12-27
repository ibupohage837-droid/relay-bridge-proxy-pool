#!/bin/bash
# Restart cc-bridge if it is not answering (VM restarts kill it).
# VM restarts kill the user proxy too: when the bridge had to be restarted
# (recovery path), bring the proxy back with it so the pair stays together.
# A proxy stopped by hand while the bridge stays up is left alone.
bridge_restarted=0
if ! curl -s -m 3 http://127.0.0.1:8787/health >/dev/null 2>&1; then
  cd ~/workspace/cc-bridge && bash start.sh >> watchdog.log 2>&1
  bridge_restarted=1
fi
if [ "$bridge_restarted" = "1" ]; then
  if ! (echo > /dev/tcp/127.0.0.1/7890) >/dev/null 2>&1; then
    echo "$(date -Is) bridge recovered, proxy down: starting proxy" >> ~/workspace/cc-bridge/watchdog.log
    python3 ~/workspace/custom-connectors/custom.clash-subscribe/bin/claude_proxy.py start >> ~/workspace/cc-bridge/watchdog.log 2>&1
  fi
fi
# Proxy pool rotation guard (2026-12-04 late, user rule: many proxies,
# rotate when one fails; tightened 2026-12-05: while any UR node is
# usable, never use the clash subscription lines, not even for tests).
# UR nodes are tried in pool order; subscription lines are fallback only
# and are probed only when every UR node fails both health tests
# (gstatic 204 and the AGY endpoint). Stay on the current UR node while
# it passes (retested once to ride out UR burst 504s); on failure rotate
# to the next passing UR node. If the current node is a subscription
# line, move back to the first passing UR node. No switch-back to a
# fixed primary among UR nodes: rotation spreads wear across the pool.
python3 - <<'PYEOF' >> ~/workspace/cc-bridge/watchdog.log 2>&1
import json, time, urllib.parse, urllib.request
CTL = "http://127.0.0.1:9090"
GROUP = "宝可梦"
UR = ["UR-US-尔湾家宽", "UR-US-Corona家宽", "UR-US-SanDiego家宽", "UR-US-Omaha家宽", "UR-US-Boise家宽"]
CLASH = ["美国家宽线路02", "美国家宽线路01", "美国家宽线路03-v6"]
TESTS = ["https://www.gstatic.com/generate_204", "https://cloudcode-pa.googleapis.com"]
def get(path):
    with urllib.request.urlopen(CTL + path, timeout=10) as r:
        return json.load(r)
def delay(node, url):
    q = urllib.parse.urlencode({"timeout": 8000, "url": url})
    try:
        return get(f"/proxies/{urllib.parse.quote(node)}/delay?{q}").get("delay")
    except Exception:
        return None
def passes(node):
    ds = [delay(node, u) for u in TESTS]
    return all(isinstance(d, int) for d in ds), (ds[0] if isinstance(ds[0], int) else 99999)
def switch(now, to, why):
    req = urllib.request.Request(
        f"{CTL}/proxies/{urllib.parse.quote(GROUP)}",
        data=json.dumps({"name": to}).encode(),
        headers={"Content-Type": "application/json"}, method="PUT")
    urllib.request.urlopen(req, timeout=10).read()
    print(f"proxy pool guard: {why}, rotated {now} -> {to}")
def first_passing(nodes):
    for c in nodes:
        ok, d = passes(c)
        if ok:
            return c, d
    return None, None
try:
    now = get(f"/proxies/{urllib.parse.quote(GROUP)}").get("now", "")
except Exception:
    now = ""
if now in UR:
    ok_now, d_now = passes(now)
    if not ok_now:
        time.sleep(3)
        ok_now, d_now = passes(now)
    if ok_now:
        pass  # current UR node healthy: stay, clash untouched
    else:
        start = UR.index(now) + 1
        order = [UR[(start + i) % len(UR)] for i in range(len(UR) - 1)]
        nxt, d = first_passing(order)
        if nxt:
            switch(now, nxt, f"{now} failed health tests, next passing UR node (gstatic {d}ms)")
        else:
            nxt, d = first_passing(CLASH)
            if nxt:
                switch(now, nxt, f"all UR nodes failed, clash fallback (gstatic {d}ms)")
            else:
                print(f"proxy pool guard: {now} failed and no pool node passes, left alone")
elif now:
    # Current node is a clash line (or unknown): UR usable means no clash.
    nxt, d = first_passing(UR)
    if nxt:
        switch(now, nxt, f"UR node usable, leaving clash line (gstatic {d}ms)")
    elif now in CLASH:
        ok_now, d_now = passes(now)
        if not ok_now:
            order = [c for c in CLASH if c != now]
            nxt, d = first_passing(order)
            if nxt:
                switch(now, nxt, f"all UR nodes failed, clash fallback rotation (gstatic {d}ms)")
            else:
                print(f"proxy pool guard: {now} failed and no pool node passes, left alone")
PYEOF
