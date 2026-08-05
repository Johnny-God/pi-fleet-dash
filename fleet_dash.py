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

def ping_bot(bot):
    url = bot_url(bot, bot.get("endpoints", {}).get("status", "/status"))
    if not url:
        return check_process(bot)
    try:
        req = urllib.request.Request(url, headers=UA)
        with urllib.request.urlopen(req, timeout=3) as r:
            return r.status == 200
    except Exception:
        return False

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
            html = DASH_HTML.read_text() if DASH_HTML.exists() else HTML_TEMPLATE
            if not DASH_HTML.exists():
                DASH_HTML.write_text(HTML_TEMPLATE)
            self._serve_html(html)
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


# ---- HTML template ----
HTML_TEMPLATE = r"""<!DOCTYPE html>
<html lang="en">
<head>
<meta charset="utf-8">
<meta name="viewport" content="width=device-width, initial-scale=1, maximum-scale=1">
<meta name="apple-mobile-web-app-capable" content="yes">
<title>Bot Fleet Dashboard</title>
<style>
:root { color-scheme: dark; --bg: #0d1117; --fg: #e6edf3; --card: #161b22; --border: #30363d; --green: #3fb950; --red: #f85149; --amber: #d29922; --blue: #58a6ff; --gray: #8b949e; --subtle: #21262d; --accent: #1f6feb; }
* { box-sizing: border-box; margin: 0; padding: 0; }
body { font-family: -apple-system, BlinkMacSystemFont, 'Segoe UI', Helvetica, Arial, sans-serif; background: var(--bg); color: var(--fg); padding: 12px; font-size: 14px; }
h1 { font-size: 20px; margin-bottom: 4px; }
.subtitle { color: var(--gray); font-size: 13px; margin-bottom: 12px; }
.header { display: flex; justify-content: space-between; align-items: center; flex-wrap: wrap; gap: 8px; margin-bottom: 10px; }
.header-right { display: flex; align-items: center; gap: 10px; font-size: 13px; color: var(--gray); }
.live-dot { display: inline-block; width: 8px; height: 8px; border-radius: 50%; background: var(--green); margin-right: 4px; animation: pulse 1.5s infinite; }
@keyframes pulse { 50% { opacity: 0.4; } }
/* Summary bar */
.summary { display: flex; gap: 8px; margin-bottom: 12px; flex-wrap: wrap; }
.s-card { background: var(--card); border: 1px solid var(--border); border-radius: 8px; padding: 10px 14px; flex: 1; min-width: 100px; text-align: center; }
.s-card .val { font-size: 18px; font-weight: 700; }
.s-card .lbl { font-size: 11px; color: var(--gray); margin-top: 2px; }
/* Bot grid */
.grid { display: grid; grid-template-columns: repeat(auto-fill, minmax(360px, 1fr)); gap: 10px; transition: opacity 0.15s; }
/* Bot card */
.card { background: var(--card); border: 1px solid var(--border); border-radius: 10px; overflow: hidden; transition: border-color .3s, opacity .2s, transform .15s; cursor: grab; user-select: none; }
.card:active { cursor: grabbing; }
.card.dragging { opacity: 0.4; transform: scale(0.97); }
.card.drag-over { border-color: var(--accent); box-shadow: 0 0 0 2px var(--accent); }
.card-header { display: flex; align-items: center; gap: 8px; padding: 10px 12px; border-bottom: 1px solid var(--border); }
.drag-handle { color: var(--gray); font-size: 14px; cursor: grab; padding: 2px 4px; border-radius: 4px; flex-shrink: 0; opacity: 0.5; transition: opacity .2s; }
.drag-handle:hover { opacity: 1; background: var(--subtle); }
.card-header .icon { font-size: 20px; }
.card-header .info { flex: 1; }
.card-header .name { font-weight: 700; font-size: 15px; }
.card-header .desc { font-size: 11px; color: var(--gray); }
.card-header .mode-badge { font-size: 11px; font-weight: 700; padding: 2px 8px; border-radius: 20px; letter-spacing: 0.5px; text-transform: uppercase; }
.mode-live { background: #4c1414; color: var(--red); animation: pulse 1.5s infinite; }
.mode-paper { background: #1f2937; color: #93c5fd; }
.mode-service { background: #1a2332; color: var(--blue); }
.mode-multi { background: #1a2332; color: var(--amber); }
.card-body { padding: 10px 12px; }
.status-row { display: flex; align-items: center; gap: 8px; margin-bottom: 8px; flex-wrap: wrap; }
.status-dot { width: 10px; height: 10px; border-radius: 50%; display: inline-block; flex-shrink: 0; transition: background .3s, box-shadow .3s; }
.dot-online { background: var(--green); box-shadow: 0 0 6px var(--green); }
.dot-offline { background: #484f58; }
.ws-dot { width: 8px; height: 8px; border-radius: 50%; display: inline-block; transition: background .3s; }
.ws-connected { background: var(--green); }
.ws-disconnected { background: var(--red); }
.status-text { font-size: 13px; }
.series-tag { font-family: monospace; font-size: 12px; background: var(--subtle); padding: 2px 8px; border-radius: 4px; color: var(--amber); }
.latency-tag { font-size: 11px; color: var(--gray); margin-left: auto; }
.stat-grid { display: grid; grid-template-columns: 1fr 1fr; gap: 6px 12px; margin-bottom: 8px; }
.stat-item .sl { font-size: 11px; color: var(--gray); }
.stat-item .sv { font-weight: 600; font-variant-numeric: tabular-nums; transition: color .2s; }
.green { color: var(--green); }
.red { color: var(--red); }
.amber { color: var(--amber); }
.blue { color: var(--blue); }
.err-banner { background: #3d1414; border: 1px solid #6b1d1d; border-radius: 6px; padding: 6px 10px; margin-bottom: 8px; font-size: 12px; color: var(--red); }
.log-section { margin-top: 4px; }
.log-toggle { font-size: 12px; color: var(--blue); cursor: pointer; user-select: none; padding: 4px; border-radius: 4px; }
.log-toggle:hover { background: var(--subtle); }
.log-box { display: none; max-height: 140px; overflow-y: auto; font-family: monospace; font-size: 11px; background: #0d1117; border: 1px solid var(--border); border-radius: 6px; padding: 6px; margin-top: 4px; }
.log-box.open { display: block; }
.log-line { padding: 1px 0; border-bottom: 1px solid #0d1117; color: var(--gray); }
.log-line .lts { color: #636e7b; }
.log-line .laction { font-weight: 600; }
.controls-section { border-top: 1px solid var(--border); padding: 8px 12px; }
.ctrl-toggle { display: none; }
.ctrl-toggle-label { font-size: 12px; color: var(--blue); cursor: pointer; user-select: none; }
.ctrl-toggle-label:hover { color: #79c0ff; }
.ctrl-panel { display: none; margin-top: 6px; }
.ctrl-toggle:checked ~ .ctrl-panel { display: block; }
.ctrl-row { display: flex; align-items: center; gap: 8px; padding: 4px 0; }
.ctrl-row label { font-size: 12px; color: var(--gray); min-width: 100px; }
.ctrl-row input[type="number"] { background: #0d1117; border: 1px solid var(--border); color: var(--fg); border-radius: 4px; padding: 4px 8px; font-size: 12px; width: 100px; }
.ctrl-row input[type="range"] { flex: 1; max-width: 140px; }
.ctrl-row .range-val { font-size: 12px; font-variant-numeric: tabular-nums; min-width: 40px; }
.ctrl-row button { background: var(--subtle); border: 1px solid var(--border); color: var(--fg); padding: 4px 10px; border-radius: 4px; cursor: pointer; font-size: 12px; }
.ctrl-row button:hover { background: #30363d; }
.switch { position: relative; display: inline-block; width: 36px; height: 20px; }
.switch input { opacity: 0; width: 0; height: 0; }
.slider { position: absolute; cursor: pointer; top: 0; left: 0; right: 0; bottom: 0; background: #484f58; border-radius: 20px; transition: .2s; }
.slider:before { position: absolute; content: ""; height: 14px; width: 14px; left: 3px; bottom: 3px; background: white; border-radius: 50%; transition: .2s; }
.switch input:checked + .slider { background: var(--green); }
.switch input:checked + .slider:before { transform: translateX(16px); }
.action-btn { display: inline-block; background: var(--subtle); border: 1px solid var(--border); color: var(--fg); padding: 4px 12px; border-radius: 6px; cursor: pointer; font-size: 12px; margin: 2px; }
.action-btn:hover { background: #30363d; }
.reset-layout { font-size: 12px; color: var(--gray); cursor: pointer; padding: 2px 8px; border-radius: 4px; background: var(--subtle); border: 1px solid var(--border); }
.reset-layout:hover { color: var(--fg); background: #30363d; }
@media (max-width: 480px) {
  .grid { grid-template-columns: 1fr; }
  .stat-grid { grid-template-columns: 1fr 1fr; }
  body { padding: 8px; }
  .s-card { min-width: 80px; }
}
</style>
</head>
<body>

<div class="header">
  <div>
    <h1>🤖 Bot Fleet</h1>
    <div class="subtitle" id="serverTime"></div>
  </div>
  <div class="header-right">
    <span class="reset-layout" id="resetLayoutBtn" onclick="resetLayout()">↻ Reset layout</span>
    <span id="liveBadge"><span class="live-dot"></span>live</span>
  </div>
</div>

<div class="summary" id="summary">
  <div class="s-card"><div class="val" id="sOnline">—</div><div class="lbl">Online / Total</div></div>
  <div class="s-card"><div class="val" id="sLiveCount">—</div><div class="lbl">Live / Paper</div></div>
  <div class="s-card"><div class="val" id="sLivePnlToday">—</div><div class="lbl">Live P&L Today</div></div>
  <div class="s-card"><div class="val" id="sLivePnlAll">—</div><div class="lbl">Live P&L All-Time</div></div>
  <div class="s-card"><div class="val" id="sPaperPnlToday">—</div><div class="lbl">Paper P&L Today</div></div>
  <div class="s-card"><div class="val" id="sPaperPnlAll">—</div><div class="lbl">Paper P&L All-Time</div></div>
  <div class="s-card"><div class="val" id="sBalance">—</div><div class="lbl">Live Balance</div></div>
</div>

<div class="grid" id="grid"></div>

<script>
// ── helpers ──
function $(id) { return document.getElementById(id); }
function qs(s, p) { return (p || document).querySelector(s); }
function qsa(s, p) { return (p || document).querySelectorAll(s); }

function fmtNum(n) { return typeof n === 'number' ? n.toFixed(2) : '\u2014'; }
function fmtClass(n) { return n > 0 ? 'green' : n < 0 ? 'red' : ''; }
function fmtPnl(n) {
  if (n == null) return '\u2014';
  const s = n >= 0 ? '+' + n.toFixed(2) : n.toFixed(2);
  return s;
}
function ts() { return new Date().toLocaleTimeString(); }
function cname(m) {
  return m === 'real' ? 'mode-live' : m === 'service' ? 'mode-service' : m === 'multi' ? 'mode-multi' : 'mode-paper';
}
function clabel(m) {
  return m === 'real' ? 'LIVE' : m === 'paper' ? 'PAPER' : m.toUpperCase();
}

// ── sort priority ──
function modeSortPriority(mode) {
  if (mode === 'real') return 0;
  if (mode === 'paper') return 1;
  return 2; // service, multi, anything else
}

// ── layout persistence ──
const LAYOUT_KEY = 'fleetDashLayout';

function loadLayout() {
  try {
    const raw = localStorage.getItem(LAYOUT_KEY);
    return raw ? JSON.parse(raw) : null;
  } catch(e) { return null; }
}

function saveLayoutOrder() {
  const grid = $('grid');
  const cards = grid.querySelectorAll('.card');
  const order = Array.from(cards).map(c => c.id.replace('card-', ''));
  localStorage.setItem(LAYOUT_KEY, JSON.stringify(order));
}

function resetLayout() {
  localStorage.removeItem(LAYOUT_KEY);
  location.reload();
}

// ── drag-and-drop ──
let dragSrcId = null;

function setupDragDrop() {
  const grid = $('grid');
  grid.addEventListener('dragstart', function(e) {
    const card = e.target.closest('.card');
    if (!card) return;
    dragSrcId = card.id;
    card.classList.add('dragging');
    e.dataTransfer.effectAllowed = 'move';
    e.dataTransfer.setData('text/plain', card.id);
  });

  grid.addEventListener('dragend', function(e) {
    const card = e.target.closest('.card');
    if (card) card.classList.remove('dragging');
    // clear all drag-over highlights
    grid.querySelectorAll('.card.drag-over').forEach(c => c.classList.remove('drag-over'));
  });

  grid.addEventListener('dragover', function(e) {
    e.preventDefault();
    e.dataTransfer.dropEffect = 'move';
    const target = e.target.closest('.card');
    if (!target) return;
    target.classList.add('drag-over');
  });

  grid.addEventListener('dragleave', function(e) {
    const target = e.target.closest('.card');
    if (target) target.classList.remove('drag-over');
  });

  grid.addEventListener('drop', function(e) {
    e.preventDefault();
    const target = e.target.closest('.card');
    if (!target || !dragSrcId) return;

    // remove highlights
    grid.querySelectorAll('.card.drag-over').forEach(c => c.classList.remove('drag-over'));

    const src = document.getElementById(dragSrcId);
    if (!src || src === target) return;

    // determine insertion point: before or after target based on cursor Y
    const rect = target.getBoundingClientRect();
    const midY = rect.top + rect.height / 2;
    const insertAfter = e.clientY > midY;

    if (insertAfter) {
      target.parentNode.insertBefore(src, target.nextSibling);
    } else {
      target.parentNode.insertBefore(src, target);
    }

    // persist the new order
    saveLayoutOrder();
    dragSrcId = null;
  });
}

// ── build card DOM once ──
function buildOneCard(bot) {
  const id = bot.id;
  const card = document.createElement('div');
  card.className = 'card';
  card.id = 'card-' + id;
  card.draggable = true;

  // header
  card.innerHTML = `
    <div class="card-header">
      <span class="drag-handle" draggable="false">⠿</span>
      <span class="icon">${bot.icon || '\u{1F916}'}</span>
      <div class="info">
        <div class="name">${bot.port ? `<a href="http://raspi:${bot.port}/" target="_blank" style="color:var(--fg);text-decoration:none">${bot.name}</a>` : bot.name}</div>
        <div class="desc">${bot.description || ''} <span data-bind="ticker" style="font-family:monospace;font-size:11px;color:var(--amber)"></span></div>
      </div>
      <span class="mode-badge ${cname(bot.mode)}">${clabel(bot.mode)}</span>
    </div>
    <div class="card-body">
      <div class="status-row">
        <span class="status-dot" data-bind="dot"></span>
        <span class="status-text" data-bind="statusText"></span>
        <span class="ws-dot" data-bind="wsDot"></span>
        <span style="font-size:12px;color:var(--gray)" data-bind="wsLabel"></span>
        <span style="font-size:12px" data-bind="cycleState"></span>
        <span style="font-size:12px;color:var(--gray)" data-bind="cycleCountdown"></span>
        <span class="latency-tag" data-bind="latency"></span>
      </div>
      <div class="stat-grid" data-bind="stats"></div>
      <div class="log-section" data-bind="log"></div>
    </div>`;

  // controls
  const ctrls = bot.controls || {};
  const actions = bot.actions || [];
  if (Object.keys(ctrls).length > 0) {
    const sec = document.createElement('div');
    sec.className = 'controls-section';
    let h = '<input type="checkbox" id="ctrl-' + id + '" class="ctrl-toggle">';
    h += '<label for="ctrl-' + id + '" class="ctrl-toggle-label">\u2699 Controls</label>';
    h += '<div class="ctrl-panel">';
    for (const [key, cdef] of Object.entries(ctrls)) {
      h += '<div class="ctrl-row">';
      h += '<label>' + (cdef.label || key) + '</label>';
      if (cdef.type === 'toggle') {
        h += '<label class="switch"><input type="checkbox" onchange="updateConfig(\'' + id + '\', {\'' + key + '\': this.checked})"><span class="slider"></span></label>';
      } else if (cdef.type === 'readonly') {
        h += '<span style="font-size:12px;color:var(--gray)" data-bind="ro:' + key + '"></span>';
      } else if (cdef.type === 'slider') {
        const mn = cdef.min != null ? cdef.min : 0;
        const mx = cdef.max != null ? cdef.max : 1;
        const st = cdef.step != null ? cdef.step : 0.01;
        h += '<input type="range" min="' + mn + '" max="' + mx + '" step="' + st + '" data-bind="rng:' + key + '" oninput="this.nextElementSibling.textContent=parseFloat(this.value).toFixed(2)" onchange="updateConfig(\'' + id + '\', {\'' + key + '\': parseFloat(this.value)})">';
        h += '<span class="range-val" data-bind="rv:' + key + '"></span>';
      } else if (cdef.type === 'number') {
        h += '<input type="number" data-bind="num:' + key + '" step="' + (cdef.step || 1) + '" onchange="updateConfig(\'' + id + '\', {\'' + key + '\': parseFloat(this.value) || 0})">';
      }
      h += '</div>';
    }
    if (actions.length > 0) {
      h += '<div class="ctrl-row" style="margin-top:6px;border-top:1px solid var(--border);padding-top:6px">';
      for (const act of actions) {
        h += '<button class="action-btn" onclick="sendAction(\'' + id + '\', \'' + act.id + '\')">' + act.label + '</button>';
      }
      h += '</div>';
    }
    h += '</div></div>';
    card.appendChild(sec);
  }
  return card;
}

// ── update values in-place ──
function bind(el, sel) {
  const found = el.querySelector('[data-bind="' + sel + '"]');
  return found;
}
function txt(el, sel, val) {
  const n = el.querySelector('[data-bind="' + sel + '"]');
  if (n) n.textContent = val;
}

function updateOneCard(card, data, bot) {
  const ok = data.status === 'ok' || (data.data || {}).alive;
  const s = data.data || {};
  const cfg = s.config || {};
  const st = s.state || {};
  const acct = s.account || {};
  const ws = s.ws || {};
  const wsOk = ws.connected != null ? ws.connected : s.ws_connected;

  // Status dot + text
  const dot = bind(card, 'dot');
  if (dot) dot.className = 'status-dot ' + (ok ? 'dot-online' : 'dot-offline');
  txt(card, 'statusText', ok ? 'Online' : 'Offline');

  // WS
  const wsDot = bind(card, 'wsDot');
  if (wsDot) {
    if (wsOk !== undefined) {
      wsDot.className = 'ws-dot ' + (wsOk ? 'ws-connected' : 'ws-disconnected');
      wsDot.style.display = '';
    } else { wsDot.style.display = 'none'; }
  }
  txt(card, 'wsLabel', wsOk !== undefined ? (wsOk ? 'WS' : 'WS!') : '');

  // Cycle
  const cycleKeys = st.cycles ? Object.keys(st.cycles) : [];
  let cycleState = '\u2014';
  if (cycleKeys.length > 0) {
    const c = st.cycles[cycleKeys[cycleKeys.length - 1]];
    if (c && c.state) cycleState = c.state.charAt(0).toUpperCase() + c.state.slice(1);
  }
  txt(card, 'cycleState', cycleState !== '\u2014' ? cycleState : '');

  // Ticker timestamp — extract short form from cycle key or ticker field
  let tickerStr = s.ticker || '';
  if (!tickerStr && cycleKeys.length > 0) tickerStr = cycleKeys[cycleKeys.length - 1];
  // Strip series prefix, show just the date-time part
  const tickerSpan = bind(card, 'ticker');
  if (tickerSpan) {
    const parts = tickerStr.split('-');
    if (parts.length >= 2) {
      // Show the last segment as a compact timestamp
      tickerSpan.textContent = parts.slice(-2).join('-');
    } else {
      tickerSpan.textContent = tickerStr;
    }
  }

  const cc = s.cycle_seconds_left;
  txt(card, 'cycleCountdown', cc != null ? Math.floor(cc/60) + 'm' + (cc%60) + 's' : '');

  // Latency
  txt(card, 'latency', data.latency + 'ms');

  // Stats grid — rebuild only the stats section (small, no flicker)
  const statGrid = bind(card, 'stats');
  if (statGrid) {
    const rawPnlToday = st.pnl_today != null ? st.pnl_today : s.pnl_today;
    const rawPnlTotal = st.pnl_total != null ? st.pnl_total : s.pnl_total;
    const rawTotal = acct.total != null ? acct.total : s.bankroll;
    const rawCash = acct.cash;
    const rawPos = acct.positions;
    const rawReturn = acct.return_pct;

    const pnlT = fmtPnl(rawPnlToday);
    const pnlA = fmtPnl(rawPnlTotal);
    const totalB = rawTotal != null ? '$' + rawTotal.toFixed(2) : '\u2014';
    const cashB = rawCash != null ? '$' + rawCash.toFixed(2) : '\u2014';
    const posB = rawPos != null ? '$' + rawPos.toFixed(2) : '\u2014';
    const retP = rawReturn != null ? rawReturn + '%' : '\u2014';

    let html = '';
    // Shares: count from the latest cycle
    let latestShares = '\u2014';
    if (cycleKeys.length > 0) {
      const c = st.cycles[cycleKeys[cycleKeys.length - 1]];
      if (c && (c.shares_filled != null || c.count != null)) latestShares = c.shares_filled || c.count;
    }
    if (bot.category === 'boxlock' || bot.category === 'model') {
      html += '<div class="stat-item"><div class="sl">Shares</div><div class="sv">' + latestShares + '</div></div>';
      html += '<div class="stat-item"><div class="sl">P&L Today</div><div class="sv ' + fmtClass(rawPnlToday) + '">' + pnlT + '</div></div>';
      html += '<div class="stat-item"><div class="sl">P&L All</div><div class="sv ' + fmtClass(rawPnlTotal) + '">' + pnlA + '</div></div>';
      html += '<div class="stat-item"><div class="sl">Account</div><div class="sv">' + totalB + '</div></div>';
      html += '<div class="stat-item"><div class="sl">Cash / Pos</div><div class="sv" style="font-size:12px;color:var(--gray)">' + cashB + ' / ' + posB + '</div></div>';
      if (retP !== '\u2014') html += '<div class="stat-item"><div class="sl">Return</div><div class="sv ' + (rawReturn > 0 ? 'green' : 'red') + '">' + retP + '</div></div>';
      html += '<div class="stat-item"><div class="sl">Halted</div><div class="sv">' + (st.halted ? '\u26A0 Yes' : 'No') + '</div></div>';
    }
    if (bot.id === 'model-bot') {
      html += '<div class="stat-item"><div class="sl">Model</div><div class="sv">' + (s.model_type || '\u2014') + '</div></div>';
      html += '<div class="stat-item"><div class="sl">Accuracy</div><div class="sv">' + (s.accuracy != null ? (s.accuracy*100).toFixed(1)+'%' : '\u2014') + '</div></div>';
      html += '<div class="stat-item"><div class="sl">Predictions</div><div class="sv">' + (s.total_preds || 0) + '</div></div>';
      html += '<div class="stat-item"><div class="sl">BTC Spot</div><div class="sv">' + (s.btc_spot != null ? '$'+s.btc_spot.toLocaleString() : '\u2014') + '</div></div>';
    }
    if (bot.health_indicator === 'process') {
      html += '<div class="stat-item"><div class="sl">Status</div><div class="sv ' + (ok ? 'green' : 'red') + '">' + (ok ? 'Running' : 'Stopped') + '</div></div>';
    }
    statGrid.innerHTML = html;
  }

  // Controls: update control values
  if (bot.controls) {
    for (const [key, cdef] of Object.entries(bot.controls)) {
      const val = cfg[key];
      if (cdef.type === 'toggle') {
        const inp = card.querySelector('.ctrl-panel input[type="checkbox"]');
        if (inp) inp.checked = val === true;
      } else if (cdef.type === 'slider') {
        const rng = card.querySelector('[data-bind="rng:' + key + '"]');
        if (rng && val != null) rng.value = val;
        const rv = card.querySelector('[data-bind="rv:' + key + '"]');
        if (rv && val != null) rv.textContent = val.toFixed(2);
      } else if (cdef.type === 'number') {
        const inp = card.querySelector('[data-bind="num:' + key + '"]');
        if (inp && val != null) inp.value = val;
      }
    }
  }

  // Log (only update if the log toggle is not open — avoids scrolling disruption)
  const logSec = bind(card, 'log');
  if (logSec) {
    const logBox = logSec.querySelector('.log-box');
    const log = s.log || [];
    const lastFew = log.slice(-8);
    const toggle = logSec.querySelector('.log-toggle');
    const isOpen = logBox && logBox.classList.contains('open');
    if (!isOpen) {
      let lh = '';
      if (lastFew.length > 0) {
        lh += '<div class="log-toggle" onclick="var b=this.nextElementSibling;b.classList.toggle(\'open\');this.textContent=b.classList.contains(\'open\')?\'\u25B2 Hide log\':\'\u25BC Show log (' + lastFew.length + ')\'">\u25BC Show log (' + lastFew.length + ')</div>';
        lh += '<div class="log-box">';
        for (const entry of lastFew) {
          const ets = entry.ts ? entry.ts.slice(11, 19) : '';
          const action = entry.action || '';
          const pnl = entry.pnl;
          lh += '<div class="log-line"><span class="lts">' + ets + '</span> <span class="laction">' + action + '</span>' + (pnl != null ? ' <span class="lpnl ' + (pnl>0?'green':'red') + '">$' + pnl.toFixed(2) + '</span>' : '') + '</div>';
        }
        lh += '</div>';
      }
      logSec.innerHTML = lh;
    }
  }
}

// ── SSE live feed ──
function init() {
  const grid = $('grid');

  // Initial fetch: build all card DOMs once
  fetch('/api/fleet').then(r => r.json()).then(fleet => {
    grid.innerHTML = '';

    // Decide sort order: saved layout > auto-sort
    const savedOrder = loadLayout();
    let bots = fleet.bots;

    if (savedOrder && savedOrder.length > 0) {
      // Saved layout exists — use it but still append any NEW bots
      // (bots in saved order keep their position; new bots get auto-sorted to their group)
      const savedSet = new Set(savedOrder);
      const knownBots = [];
      const newBots = [];
      for (const b of bots) {
        if (savedSet.has(b.id)) knownBots.push(b);
        else newBots.push(b);
      }
      // Order known bots by saved layout
      const idToBot = {};
      for (const b of knownBots) idToBot[b.id] = b;
      const sortedKnown = savedOrder.filter(id => idToBot[id]).map(id => idToBot[id]);
      // Sort new bots by mode priority
      newBots.sort((a, b) => modeSortPriority(a.mode) - modeSortPriority(b.mode));
      bots = sortedKnown.concat(newBots);
    } else {
      // No saved layout — auto-sort by mode priority
      bots = bots.slice().sort((a, b) => modeSortPriority(a.mode) - modeSortPriority(b.mode));
    }

    for (const bot of bots) {
      const card = buildOneCard(bot);
      grid.appendChild(card);
      // first update
      const status = fleet.statuses[bot.id] || { status: 'error', error: 'no data', latency: 0, data: {} };
      updateOneCard(card, status, bot);
    }
    // summary
    updateSummary(fleet.summary);

    // Setup drag-and-drop
    setupDragDrop();

    // Then open SSE for live updates
    const es = new EventSource('/api/fleet/events');
    es.onmessage = (e) => {
      try {
        const data = JSON.parse(e.data);
        for (const bot of data.bots) {
          const card = document.getElementById('card-' + bot.id);
          if (card) {
            const status = data.statuses[bot.id] || { status: 'error', error: 'no data', latency: 0, data: {} };
            updateOneCard(card, status, bot);
          }
        }
        updateSummary(data.summary);
        $('serverTime').textContent = 'Updated: ' + ts();
      } catch(_) {}
    };
    es.onerror = () => { /* SSE will auto-reconnect */ };
  }).catch(e => {
    grid.innerHTML = '<div style="text-align:center;padding:40px;color:var(--red)">Failed to load: ' + e.message + '</div>';
  });
}

function updateSummary(summary) {
  if (!summary) return;
  $('sOnline').textContent = summary.online + ' / ' + summary.total;
  $('sLiveCount').textContent = summary.real_count + ' / ' + summary.paper_count;
  $('sLivePnlToday').textContent = fmtPnl(summary.live_pnl_today);
  $('sLivePnlToday').className = 'val ' + fmtClass(summary.live_pnl_today);
  $('sLivePnlAll').textContent = fmtPnl(summary.live_pnl_all);
  $('sLivePnlAll').className = 'val ' + fmtClass(summary.live_pnl_all);
  $('sPaperPnlToday').textContent = fmtPnl(summary.paper_pnl_today);
  $('sPaperPnlToday').className = 'val ' + fmtClass(summary.paper_pnl_today);
  $('sPaperPnlAll').textContent = fmtPnl(summary.paper_pnl_all);
  $('sPaperPnlAll').className = 'val ' + fmtClass(summary.paper_pnl_all);
  $('sBalance').textContent = '$' + fmtNum(summary.live_balance);
}

// ── API calls ──
async function updateConfig(botId, patch) {
  try {
    await fetch('/api/bot/' + botId + '/config', {
      method: 'POST',
      headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify(patch)
    });
  } catch(e) { console.error(e); }
}

async function sendAction(botId, actionId) {
  try {
    await fetch('/api/bot/' + botId + '/action/' + actionId, {
      method: 'POST',
      headers: { 'Content-Type': 'application/json' },
      body: '{}'
    });
  } catch(e) { console.error(e); }
}

init();
</script>
</body>
</html>
"""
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
    if not DASH_HTML.exists():
        DASH_HTML.write_text(HTML_TEMPLATE)
        print(f"[fleet-dash] wrote default dashboard HTML to {DASH_HTML}")
    main()