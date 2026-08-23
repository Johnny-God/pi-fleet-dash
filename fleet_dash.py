#!/usr/bin/env python3
"""
Fleet Dashboard — centralized monitoring & control for all bots.
SSE live feed — no flicker, no polling, just in-place value updates.

Serves:
  GET  /                        -> dashboard HTML
  GET  /api/fleet               -> aggregated bot statuses (one-shot)
  GET  /api/fleet/events        -> SSE live feed (default: push every 6s)
  GET  /api/bot/<id>            -> single bot status + registry info
  GET  /api/bot/<id>/history    -> proxied history endpoint
  POST /api/bot/<id>/config     -> proxied config update
  POST /api/bot/<id>/action     -> proxied bot-specific action
  GET  /api/health              -> server health

Registry: fleet-dash/registry.json — add bot entries to extend.
"""

import json, os, sys, time, threading, urllib.request
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from functools import lru_cache
from concurrent.futures import ThreadPoolExecutor, as_completed

HERE = Path(__file__).parent
REGISTRY = HERE / "registry.json"
DASH_HTML = HERE / "fleet_dash.html"
PORT = 8800
SSE_INTERVAL = 1  # seconds between SSE pushes

UA = {"User-Agent": "fleet-dash/1.0"}
POOL = ThreadPoolExecutor(max_workers=12)

# ---- registry ----
def load_registry():
    return json.loads(REGISTRY.read_text())

@lru_cache(maxsize=1)
def _registry_cached():
    return load_registry()

def invalidate_registry():
    _registry_cached.cache_clear()

# ---- fetch helpers ----
def bot_url(bot, path="/status"):
    port = bot.get("port")
    if not port:
        return None
    return f"http://127.0.0.1:{port}{path}"

def check_process(bot):
    pname = bot.get("process_name", "")
    if not pname:
        return False
    try:
        r = os.popen(f"pgrep -f '{pname}'").read().strip()
        return bool(r)
    except Exception:
        return False

def fetch_bot_status(bot):
    port = bot.get("port")
    ep = bot.get("endpoints", {}).get("status", "/status")
    url = bot_url(bot, ep)
    if not url:
        alive = check_process(bot)
        if alive:
            return {"status": "ok", "data": {"alive": True, "health_indicator": "process_running"}, "latency": 0}
        return {"status": "error", "error": "process not found", "latency": 0}
    t0 = time.time()
    try:
        req = urllib.request.Request(url, headers=UA)
        with urllib.request.urlopen(req, timeout=5) as r:
            data = json.loads(r.read().decode())
            return {"status": "ok", "data": data, "latency": round(time.time() - t0, 3)}
    except urllib.error.HTTPError as e:
        try:
            body = json.loads(e.read().decode())
        except Exception:
            body = {}
        return {"status": "error", "error": f"HTTP {e.code}", "detail": body, "latency": round(time.time() - t0, 3)}
    except Exception as e:
        return {"status": "error", "error": str(e)[:200], "latency": round(time.time() - t0, 3)}

def aggregate_fleet():
    reg = _registry_cached()
    bots = reg.get("bots", [])
    futures = {}
    for i, bot in enumerate(bots):
        futures[POOL.submit(fetch_bot_status, bot)] = i
    results = {}
    for fut in as_completed(futures):
        i = futures[fut]
        bot = bots[i]
        try:
            result = fut.result()
        except Exception as e:
            result = {"status": "error", "error": str(e)[:200], "latency": 0}
        results[bot["id"]] = result
    return results

def compute_summary(bots, statuses):
    real_count = paper_count = 0
    live_pnl_today = live_pnl_all = 0.0
    paper_pnl_today = paper_pnl_all = 0.0
    live_balance = 0.0
    online = 0
    for bot in bots:
        bid = bot["id"]
        s = statuses.get(bid, {})
        data = s.get("data", {})
        if s.get("status") == "ok" or data.get("alive"):
            online += 1
        # Use live config mode from the bot's status, fallback to registry
        live_mode = data.get("config", {}).get("mode", bot.get("mode"))
        is_real = live_mode == "real"
        is_paper = live_mode == "paper"
        if is_real:
            real_count += 1
        elif is_paper:
            paper_count += 1
        st = data.get("state", {})
        pnl_t = st.get("pnl_today") or data.get("pnl_today") or 0
        pnl_a = st.get("pnl_total") or data.get("pnl_total") or 0
        if is_real:
            live_pnl_today += pnl_t
            live_pnl_all += pnl_a
        elif is_paper:
            paper_pnl_today += pnl_t
            paper_pnl_all += pnl_a
        acct = data.get("account", {})
        total = acct.get("total") or data.get("bankroll") or 0
        # Multiple real bots share the same Kalshi account — only count once
        if is_real and live_balance == 0.0:
            live_balance += total
    return {
        "online": online,
        "total": len(bots),
        "real_count": real_count,
        "paper_count": paper_count,
        "live_pnl_today": round(live_pnl_today, 2),
        "live_pnl_all": round(live_pnl_all, 2),
        "paper_pnl_today": round(paper_pnl_today, 2),
        "paper_pnl_all": round(paper_pnl_all, 2),
        "live_balance": round(live_balance, 2),
    }

def get_fleet_response():
    reg = _registry_cached()
    bots = reg.get("bots", [])
    statuses = aggregate_fleet()
    summary = compute_summary(bots, statuses)
    return {
        "bots": bots,
        "statuses": statuses,
        "summary": summary,
        "server_time": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()),
    }

# ---- HTTP handler ----
class H(BaseHTTPRequestHandler):
    def _send(self, code, obj, content_type="application/json"):
        body = json.dumps(obj).encode()
        self.send_response(code)
        self.send_header("Content-Type", content_type)
        self.send_header("Access-Control-Allow-Origin", "*")
        self.send_header("Access-Control-Allow-Methods", "GET, POST, OPTIONS")
        self.send_header("Access-Control-Allow-Headers", "Content-Type")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def _serve_html(self, html):
        body = html.encode("utf-8") if isinstance(html, str) else html
        self.send_response(200)
        self.send_header("Content-Type", "text/html; charset=utf-8")
        self.send_header("Content-Length", str(len(body)))
        self.send_header("Access-Control-Allow-Origin", "*")
        self.end_headers()
        self.wfile.write(body)

    def do_OPTIONS(self):
        self._send(200, {})

    def do_GET(self):
        path = self.path.split("?")[0].rstrip("/")

        # SSE live feed
        if path == "/api/fleet/events":
            self.send_response(200)
            self.send_header("Content-Type", "text/event-stream")
            self.send_header("Cache-Control", "no-cache")
            self.send_header("Connection", "keep-alive")
            self.send_header("Access-Control-Allow-Origin", "*")
            self.end_headers()
            try:
                while True:
                    fleet = get_fleet_response()
                    self.wfile.write(f"data: {json.dumps(fleet)}\n\n".encode())
                    self.wfile.flush()
                    time.sleep(SSE_INTERVAL)
            except (BrokenPipeError, ConnectionResetError, OSError):
                pass  # client disconnected, thread dies cleanly
            return

        # API fleet
        if path == "/api/fleet":
            invalidate_registry()
            fleet = get_fleet_response()
            self._send(200, fleet)
            return

        if path == "/api/health":
            self._send(200, {"ok": True, "bots_registered": len(_registry_cached().get("bots", []))})
            return

        # Bot-specific
        if path.startswith("/api/bot/"):
            parts = path.split("/")
            if len(parts) < 4:
                self._send(400, {"error": "invalid path"})
                return
            bid = parts[3]
            rest = "/" + "/".join(parts[4:]) if len(parts) > 4 else ""
            reg = _registry_cached()
            bot = None
            for b in reg.get("bots", []):
                if b["id"] == bid:
                    bot = b
                    break
            if not bot:
                self._send(404, {"error": f"bot '{bid}' not found"})
                return
            if rest == "/history" and "history" in bot.get("endpoints", {}):
                hurl = bot_url(bot, bot["endpoints"]["history"])
                if not hurl:
                    self._send(404, {"error": "no port"})
                    return
                try:
                    req = urllib.request.Request(hurl, headers=UA)
                    with urllib.request.urlopen(req, timeout=5) as r:
                        data = json.loads(r.read().decode())
                    self._send(200, data)
                except Exception as e:
                    self._send(502, {"error": str(e)[:200]})
                return
            status = fetch_bot_status(bot)
            self._send(200, {"bot": bot, "status": status})
            return

        # Dashboard HTML
        if path in ("", "/", "/fleet"):
            self._serve_html(DASH_HTML.read_bytes())
            return

        self._send(404, {"error": "not found"})

    def do_POST(self):
        path = self.path.split("?")[0].rstrip("/")
        if path.startswith("/api/bot/"):
            parts = path.split("/")
            if len(parts) < 4:
                self._send(400, {"error": "invalid path"})
                return
            bid = parts[3]
            rest = "/" + "/".join(parts[4:]) if len(parts) > 4 else ""
            reg = _registry_cached()
            bot = None
            for b in reg.get("bots", []):
                if b["id"] == bid:
                    bot = b
                    break
            if not bot:
                self._send(404, {"error": f"bot '{bid}' not found"})
                return
            body = b"{}"
            try:
                n = int(self.headers.get("Content-Length", 0))
                if n:
                    body = self.rfile.read(n)
            except Exception:
                pass
            try:
                payload = json.loads(body.decode())
            except Exception:
                payload = {}
            if rest == "/config" or rest == "":
                ep = bot.get("endpoints", {}).get("config", "/config")
                url = bot_url(bot, ep)
                if not url:
                    self._send(404, {"error": "bot has no config endpoint"})
                    return
                try:
                    req = urllib.request.Request(url, data=json.dumps(payload).encode(),
                                                  headers={**UA, "Content-Type": "application/json"},
                                                  method="POST")
                    with urllib.request.urlopen(req, timeout=5) as r:
                        resp = json.loads(r.read().decode())
                    self._send(200, resp)
                except urllib.error.HTTPError as e:
                    try:
                        err = json.loads(e.read().decode())
                    except Exception:
                        err = {"error": f"HTTP {e.code}"}
                    self._send(e.code, err)
                except Exception as e:
                    self._send(502, {"error": str(e)[:200]})
                return
            if rest.startswith("/action/"):
                action_id = rest.split("/")[2]
                action_cfg = None
                for a in bot.get("actions", []):
                    if a["id"] == action_id:
                        action_cfg = a
                        break
                if not action_cfg:
                    self._send(404, {"error": f"action '{action_id}' not found"})
                    return
                ep = action_cfg.get("endpoint", "/" + action_id)
                url = bot_url(bot, ep)
                if not url:
                    self._send(404, {"error": "bot has no port for action"})
                    return
                try:
                    req = urllib.request.Request(url, data=json.dumps(payload).encode(),
                                                  headers={**UA, "Content-Type": "application/json"},
                                                  method="POST")
                    with urllib.request.urlopen(req, timeout=5) as r:
                        resp = json.loads(r.read().decode())
                    self._send(200, resp)
                except Exception as e:
                    self._send(502, {"error": str(e)[:200]})
                return
            self._send(404, {"error": "unsupported endpoint"})
            return
        self._send(404, {"error": "not found"})

    def log_message(self, fmt, *args):
        pass


# ---- entry ----
def main():
    httpd = ThreadingHTTPServer(("0.0.0.0", PORT), H)
    print(f"[fleet-dash] SSE live feed on :{PORT}")
    print(f"[fleet-dash] dashboard: http://localhost:{PORT}/")
    try:
        httpd.serve_forever()
    except KeyboardInterrupt:
        print("\n[fleet-dash] shutdown")
        httpd.shutdown()

if __name__ == "__main__":
    main()