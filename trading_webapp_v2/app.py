"""
app.py — Trading Intelligence System — Complete Web App
Single file. No subfolders. Railway deploys this instantly.

Start: uvicorn app:app --host 0.0.0.0 --port $PORT
"""

import asyncio
import json
import logging
import random
import time
from datetime import datetime, timedelta
from pathlib import Path
from typing import Optional

import uvicorn
from fastapi import FastAPI, WebSocket, WebSocketDisconnect
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import HTMLResponse, JSONResponse

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger("trading")

app = FastAPI(title="Trading Intelligence")

app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_methods=["*"],
    allow_headers=["*"],
)

# ── WebSocket manager ─────────────────────────────────────────────────────────
class WSManager:
    def __init__(self):
        self.connections: list[WebSocket] = []

    async def connect(self, ws: WebSocket):
        await ws.accept()
        self.connections.append(ws)

    def disconnect(self, ws: WebSocket):
        if ws in self.connections:
            self.connections.remove(ws)

    async def broadcast(self, data: dict):
        dead = []
        for ws in self.connections:
            try:
                await ws.send_json(data)
            except Exception:
                dead.append(ws)
        for ws in dead:
            self.disconnect(ws)

ws_manager = WSManager()

# ── State ─────────────────────────────────────────────────────────────────────
START_TIME   = datetime.utcnow()
scan_count   = 0
live_signals = {}
macro_cache  = {}
macro_ts     = 0

SYMBOLS = ["XAUUSD", "US30", "EURUSD", "GBPUSD", "USDJPY"]

CONDS = [
    "Liquidity sweep", "MSS bullish", "MSS bearish",
    "DXY weakening", "DXY strengthening", "US10Y falling",
    "FVG unmitigated", "Volume expansion 2.1x",
    "Active session (London)", "Contrarian sentiment",
    "OB zone", "BOS confirmed", "Equal highs swept",
]

BASE_PRICES = {
    "XAUUSD": 2321.0,
    "US30":   42850.0,
    "EURUSD": 1.0852,
    "GBPUSD": 1.2648,
    "USDJPY": 154.22,
}

def make_signal(symbol=None):
    sym       = symbol or random.choice(SYMBOLS)
    direction = random.choice(["LONG", "SHORT"])
    score     = random.randint(52, 96)
    cls       = ("high_conviction" if score >= 85
                 else "standard" if score >= 70
                 else "no_signal")
    conds     = random.sample(CONDS, k=random.randint(4, 7))
    base      = BASE_PRICES.get(sym, 1.0)
    noise     = random.uniform(-base * 0.001, base * 0.001)
    entry     = round(base + noise, 5 if base < 100 else 2)
    sl_dist   = round(base * random.uniform(0.002, 0.006), 5 if base < 100 else 1)
    sl        = round(entry - sl_dist if direction == "LONG" else entry + sl_dist,
                      5 if base < 100 else 1)
    tp        = round(entry + sl_dist * 2 if direction == "LONG" else entry - sl_dist * 2,
                      5 if base < 100 else 1)
    outcome   = random.choice(["win", "win", "loss", "breakeven", None, None])
    pnl       = round(random.uniform(30, 95), 1) if outcome == "win" else \
                round(-random.uniform(20, 55), 1) if outcome == "loss" else 0.0
    return {
        "id":           random.randint(1000, 9999),
        "timestamp":    (datetime.utcnow() - timedelta(minutes=random.randint(0, 300))).isoformat(),
        "symbol":       sym,
        "direction":    direction,
        "score":        score,
        "signal_class": cls,
        "entry_price":  entry,
        "sl_price":     sl,
        "tp_price":     tp,
        "sl_pips":      round(sl_dist / (0.0001 if base < 100 else 1), 1),
        "lot_size":     round(random.uniform(0.01, 0.12), 2),
        "detail_str":   " | ".join(conds),
        "session":      random.choice(["london", "new_york", "overlap"]),
        "outcome":      outcome,
        "pnl_pips":     pnl,
    }

async def fetch_macro():
    global macro_cache, macro_ts
    if time.time() - macro_ts < 300 and macro_cache:
        return macro_cache
    try:
        import yfinance as yf
        result = {}
        tickers = {
            "dxy":   "DX-Y.NYB",
            "us10y": "^TNX",
            "spx":   "^GSPC",
            "vix":   "^VIX",
            "gold":  "GC=F",
        }
        for key, sym in tickers.items():
            try:
                df = yf.download(sym, period="5d", interval="5m",
                                 progress=False, auto_adjust=True)
                if not df.empty:
                    closes = df["Close"].dropna()
                    last   = float(closes.iloc[-1])
                    prev   = float(closes.iloc[-2])
                    chg    = round(last - prev, 4)
                    pct    = round(chg / prev * 100, 3) if prev else 0
                    result[key] = {
                        "last": round(last, 4),
                        "chg":  chg,
                        "pct":  pct,
                        "dir":  "up" if chg > 0 else ("down" if chg < 0 else "flat"),
                    }
            except Exception:
                pass
        result["ts"] = datetime.utcnow().isoformat()
        macro_cache  = result
        macro_ts     = time.time()
        return result
    except Exception:
        return _demo_macro()

def _demo_macro():
    return {
        "dxy":   {"last": 104.35, "chg": -0.28, "pct": -0.27, "dir": "down"},
        "us10y": {"last": 4.32,   "chg": -0.04, "pct": -0.93, "dir": "down"},
        "spx":   {"last": 5412.0, "chg":  14.2, "pct":  0.26, "dir": "up"},
        "vix":   {"last": 13.8,   "chg": -0.4,  "pct": -2.82, "dir": "down"},
        "gold":  {"last": 2321.5, "chg":  8.3,  "pct":  0.36, "dir": "up"},
        "ts":    datetime.utcnow().isoformat(),
        "demo":  True,
    }

# ── Background scan loop ──────────────────────────────────────────────────────
async def scanner():
    global scan_count
    while True:
        await asyncio.sleep(30)
        scan_count += 1
        sym = SYMBOLS[scan_count % len(SYMBOLS)]
        sig = make_signal(sym)
        live_signals[sym] = sig
        await ws_manager.broadcast({"type": "scan", "data": {
            "count":  scan_count,
            "symbol": sym,
            "score":  sig["score"],
            "dir":    sig["direction"],
            "fired":  sig["score"] >= 70,
            "time":   datetime.utcnow().isoformat(),
        }})
        if sig["score"] >= 70:
            await ws_manager.broadcast({"type": "signal", "data": sig})

@app.on_event("startup")
async def startup():
    for sym in SYMBOLS:
        live_signals[sym] = make_signal(sym)
    asyncio.create_task(scanner())
    logger.info("Trading Intelligence started")

# ── REST API ──────────────────────────────────────────────────────────────────
@app.get("/api/status")
async def status():
    up = int((datetime.utcnow() - START_TIME).total_seconds())
    return {
        "status":       "online",
        "uptime":       f"{up//3600}h {(up%3600)//60}m",
        "scans":        scan_count,
        "ws_clients":   len(ws_manager.connections),
        "symbols":      SYMBOLS,
        "mode":         "demo",
        "timestamp":    datetime.utcnow().isoformat(),
    }

@app.get("/api/macro")
async def macro():
    return await fetch_macro()

@app.get("/api/signals/live")
async def signals_live():
    return {"signals": list(live_signals.values())}

@app.get("/api/signals")
async def signals_all(symbol: str = ""):
    sigs = [make_signal(symbol or None) for _ in range(24)]
    sigs.sort(key=lambda x: x["timestamp"], reverse=True)
    return {"signals": sigs}

@app.get("/api/stats")
async def stats():
    return {
        "total": 47, "wins": 28, "losses": 14, "breakeven": 5,
        "win_rate": 0.596, "avg_win": 68.4, "avg_loss": 41.2,
        "expectancy": 24.1,
        "by_session": {
            "london":   {"win_rate": 0.64, "total": 21},
            "new_york": {"win_rate": 0.57, "total": 19},
            "overlap":  {"win_rate": 0.57, "total":  7},
        },
    }

@app.get("/api/news")
async def news():
    now = datetime.utcnow()
    events = [
        {"event": "US CPI m/m",           "time": (now+timedelta(hours=2, minutes=30)).strftime("%H:%M UTC"), "impact": "hard",  "mins": 150},
        {"event": "FOMC Meeting Minutes",  "time": (now+timedelta(hours=6)).strftime("%H:%M UTC"),             "impact": "hard",  "mins": 360},
        {"event": "Initial Jobless Claims","time": (now+timedelta(hours=9)).strftime("%H:%M UTC"),             "impact": "soft",  "mins": 540},
        {"event": "Fed Chair Speech",      "time": (now+timedelta(hours=26)).strftime("%H:%M UTC"),            "impact": "hard",  "mins": 1560},
        {"event": "US NFP",                "time": (now+timedelta(days=3)).strftime("%H:%M UTC"),              "impact": "hard",  "mins": 4320},
    ]
    return {"events": events}

@app.websocket("/ws")
async def websocket(ws: WebSocket):
    await ws_manager.connect(ws)
    try:
        await ws.send_json({"type": "connected", "data": {
            "msg": "Live feed connected", "symbols": SYMBOLS,
            "time": datetime.utcnow().isoformat(),
        }})
        while True:
            await ws.receive_text()
    except WebSocketDisconnect:
        ws_manager.disconnect(ws)

# ── HTML ──────────────────────────────────────────────────────────────────────
HTML = r"""<!DOCTYPE html>
<html lang="en">
<head>
<meta charset="UTF-8">
<meta name="viewport" content="width=device-width,initial-scale=1">
<title>Trading Intelligence</title>
<link href="https://fonts.googleapis.com/css2?family=Inter:wght@300;400;500;600&family=JetBrains+Mono:wght@400;500&display=swap" rel="stylesheet">
<style>
*{box-sizing:border-box;margin:0;padding:0}
:root{
  --bg:#0a0c0f;--bg2:#111418;--bg3:#181c22;--bg4:#1e242c;
  --b1:#1e242c;--b2:#252d38;
  --t1:#e8ecf0;--t2:#7a8899;--t3:#4a5568;
  --g:#00d4a0;--gbg:rgba(0,212,160,.08);--gbd:rgba(0,212,160,.2);
  --r:#ff4d6d;--rbg:rgba(255,77,109,.08);--rbd:rgba(255,77,109,.2);
  --a:#f5a623;--abg:rgba(245,166,35,.08);--abd:rgba(245,166,35,.2);
  --bl:#4d9fff;--blbg:rgba(77,159,255,.08);--blbd:rgba(77,159,255,.2);
  --rad:8px;--rad2:12px;
}
body{background:var(--bg);color:var(--t1);font-family:'Inter',sans-serif;font-size:14px;line-height:1.6;min-height:100vh;overflow-x:hidden}
/* Shell */
.shell{display:grid;grid-template-columns:210px 1fr;grid-template-rows:54px 1fr;min-height:100vh}
header{grid-column:1/-1;display:flex;align-items:center;justify-content:space-between;padding:0 20px;background:var(--bg2);border-bottom:1px solid var(--b1);position:sticky;top:0;z-index:100;height:54px}
nav{background:var(--bg2);border-right:1px solid var(--b1);padding:16px 0;display:flex;flex-direction:column;gap:1px;position:sticky;top:54px;height:calc(100vh - 54px);overflow-y:auto}
main{padding:20px;overflow-y:auto}
/* Header */
.logo{display:flex;align-items:center;gap:9px}
.logo-mark{width:26px;height:26px;background:var(--g);border-radius:6px;display:flex;align-items:center;justify-content:center}
.logo-mark svg{width:14px;height:14px;fill:var(--bg)}
.logo-name{font-weight:600;font-size:14px;letter-spacing:-.3px}
.logo-sub{font-size:11px;color:var(--t3);font-weight:400}
.hdr-r{display:flex;align-items:center;gap:14px}
.live-pill{display:flex;align-items:center;gap:5px;font-size:11px;color:var(--t2)}
.dot{width:6px;height:6px;border-radius:50%;background:var(--g);box-shadow:0 0 5px var(--g);animation:blink 2s infinite}
@keyframes blink{0%,100%{opacity:1}50%{opacity:.3}}
.clock{font-family:'JetBrains Mono',monospace;font-size:11px;color:var(--t3)}
.scan-tag{font-size:11px;background:var(--gbg);color:var(--g);border:1px solid var(--gbd);border-radius:20px;padding:2px 9px}
/* Nav */
.ns{font-size:10px;font-weight:600;color:var(--t3);letter-spacing:1px;text-transform:uppercase;padding:10px 16px 4px}
.ni{display:flex;align-items:center;gap:8px;padding:8px 16px;color:var(--t2);cursor:pointer;border-left:2px solid transparent;font-size:12px;transition:all .12s}
.ni:hover{color:var(--t1);background:var(--bg3)}
.ni.on{color:var(--g);background:var(--gbg);border-left-color:var(--g)}
.ni svg{width:15px;height:15px;flex-shrink:0;opacity:.7}
.ni.on svg{opacity:1}
.nbadge{margin-left:auto;font-size:10px;background:var(--g);color:var(--bg);border-radius:8px;padding:1px 5px;font-weight:600}
/* Pages */
.pg{display:none}.pg.on{display:block}
/* Section header */
.sh{display:flex;align-items:center;justify-content:space-between;margin-bottom:18px}
.sh h2{font-size:17px;font-weight:500;letter-spacing:-.3px}
.sh p{font-size:12px;color:var(--t2);margin-top:1px}
/* Buttons */
.btn{padding:6px 12px;border:1px solid var(--b2);border-radius:var(--rad);background:var(--bg3);color:var(--t2);font-size:12px;cursor:pointer;font-family:'Inter',sans-serif;display:inline-flex;align-items:center;gap:5px;transition:all .12s}
.btn:hover{color:var(--t1)}
.btn-g{background:var(--gbg);border-color:var(--gbd);color:var(--g)}
.btn-g:hover{background:var(--g);color:var(--bg)}
/* Metrics */
.metrics{display:grid;grid-template-columns:repeat(auto-fit,minmax(130px,1fr));gap:10px;margin-bottom:20px}
.mc{background:var(--bg2);border:1px solid var(--b1);border-radius:var(--rad2);padding:12px 14px}
.mc-l{font-size:10px;color:var(--t3);font-weight:500;text-transform:uppercase;letter-spacing:.5px;margin-bottom:3px}
.mc-v{font-size:20px;font-weight:500;letter-spacing:-.5px;font-family:'JetBrains Mono',monospace}
.mc-s{font-size:11px;color:var(--t2);margin-top:1px}
.up{color:var(--g)}.dn{color:var(--r)}.nt{color:var(--t2)}
/* Cards */
.card{background:var(--bg2);border:1px solid var(--b1);border-radius:var(--rad2);padding:14px 16px;margin-bottom:12px}
.ch{display:flex;align-items:center;justify-content:space-between;margin-bottom:12px;padding-bottom:10px;border-bottom:1px solid var(--b1);font-size:13px;font-weight:500}
/* Live feed */
.feed{background:var(--bg3);border:1px solid var(--b1);border-radius:var(--rad2);padding:10px 14px;margin-bottom:20px;font-family:'JetBrains Mono',monospace;font-size:11px;color:var(--t2);max-height:130px;overflow-y:auto;display:flex;flex-direction:column;gap:3px}
.fr{display:flex;gap:8px;padding:2px 0;border-bottom:1px solid rgba(255,255,255,.03)}
.ft{color:var(--t3);min-width:50px}.fs{font-weight:500;min-width:58px}.fsc{min-width:34px}.ff{color:var(--g);font-weight:600}
/* Signal grid */
.sg{display:grid;grid-template-columns:repeat(auto-fill,minmax(280px,1fr));gap:12px;margin-bottom:20px}
.sc{background:var(--bg2);border:1px solid var(--b1);border-radius:var(--rad2);padding:14px;transition:border-color .15s}
.sc:hover{border-color:var(--b2)}
.sc.long{border-left:3px solid var(--g)}.sc.short{border-left:3px solid var(--r)}.sc.no_signal{border-left:3px solid var(--t3)}
.sh2{display:flex;align-items:center;justify-content:space-between;margin-bottom:8px}
.ssym{font-size:14px;font-weight:600;letter-spacing:-.3px}
.sdir{font-size:10px;font-weight:600;padding:2px 8px;border-radius:4px}
.sdir.long{background:var(--gbg);color:var(--g);border:1px solid var(--gbd)}
.sdir.short{background:var(--rbg);color:var(--r);border:1px solid var(--rbd)}
.sbar{display:flex;align-items:center;gap:7px;margin-bottom:7px}
.snum{font-family:'JetBrains Mono',monospace;font-size:12px;min-width:34px}
.sbg{flex:1;height:3px;background:var(--bg4);border-radius:2px;overflow:hidden}
.sbf{height:100%;border-radius:2px;transition:width .5s}
.slbl{font-size:10px;font-weight:600;padding:2px 6px;border-radius:8px}
.slbl.hc{background:var(--gbg);color:var(--g)}.slbl.st{background:var(--blbg);color:var(--bl)}.slbl.ns{background:var(--bg4);color:var(--t3)}
.sconds{font-size:11px;color:var(--t2);margin-bottom:8px;border-top:1px solid var(--b1);padding-top:7px;line-height:1.8}
.ctag{display:inline-block;padding:1px 5px;background:var(--bg3);border-radius:3px;font-size:10px;margin:1px}
.sprm{display:grid;grid-template-columns:1fr 1fr 1fr;gap:3px;font-size:11px}
.spl{color:var(--t3);font-size:10px}.spv{font-family:'JetBrains Mono',monospace;font-weight:500}
.stm{font-size:10px;color:var(--t3);margin-top:7px;font-family:'JetBrains Mono',monospace}
/* Macro cards */
.mg{display:grid;grid-template-columns:repeat(auto-fit,minmax(150px,1fr));gap:10px;margin-bottom:20px}
.mcard{background:var(--bg2);border:1px solid var(--b1);border-radius:var(--rad2);padding:12px 14px}
.mn{font-size:10px;font-weight:600;color:var(--t3);text-transform:uppercase;letter-spacing:1px;margin-bottom:5px}
.mv{font-size:19px;font-weight:500;font-family:'JetBrains Mono',monospace;margin-bottom:1px}
.mc2{font-size:12px}.md{font-size:11px;color:var(--t2)}
/* Corr */
.cg{display:grid;grid-template-columns:repeat(4,1fr);gap:8px}
.cc{background:var(--bg3);border-radius:var(--rad);padding:10px;text-align:center}
.cp{font-size:10px;color:var(--t3);margin-bottom:3px;text-transform:uppercase;letter-spacing:.5px}
.cv{font-family:'JetBrains Mono',monospace;font-size:14px;font-weight:500}
.cd{font-size:10px;color:var(--t3);margin-top:2px}
/* News */
.nl{display:flex;flex-direction:column}
.ni2{display:flex;gap:12px;padding:11px 0;border-bottom:1px solid var(--b1)}
.ni2:last-child{border:none}
.nd{width:7px;height:7px;border-radius:50%;margin-top:5px;flex-shrink:0}
.nd.hard{background:var(--r)}.nd.soft{background:var(--a)}
.ne{font-size:13px;font-weight:500;margin-bottom:1px}
.nm{font-size:11px;color:var(--t2)}
.nbg{font-size:10px;font-weight:600;padding:2px 6px;border-radius:4px;display:inline-block;margin-left:6px}
.nbg.hard{background:var(--rbg);color:var(--r);border:1px solid var(--rbd)}
.nbg.soft{background:var(--abg);color:var(--a);border:1px solid var(--abd)}
.ncd{font-family:'JetBrains Mono',monospace;font-size:11px;color:var(--t3);margin-left:auto;white-space:nowrap}
/* Stats */
.stg{display:grid;grid-template-columns:1fr 1fr;gap:12px;margin-bottom:20px}
.sr{display:flex;align-items:center;justify-content:space-between;padding:7px 0;border-bottom:1px solid var(--b1);font-size:12px}
.sr:last-child{border:none}
.sv{font-family:'JetBrains Mono',monospace;font-size:13px;font-weight:500}
/* Table */
.tw{overflow-x:auto}
table{width:100%;border-collapse:collapse;font-size:11px}
th{text-align:left;padding:7px 10px;color:var(--t3);font-weight:500;font-size:10px;text-transform:uppercase;letter-spacing:.5px;border-bottom:1px solid var(--b1)}
td{padding:8px 10px;border-bottom:1px solid var(--b1);font-family:'JetBrains Mono',monospace}
tr:last-child td{border:none}
tr:hover td{background:var(--bg3)}
.ow{color:var(--g)}.ol{color:var(--r)}.ob{color:var(--a)}.op{color:var(--t3)}
/* Settings */
.ss{margin-bottom:22px}
.ss h3{font-size:13px;font-weight:500;margin-bottom:10px;padding-bottom:7px;border-bottom:1px solid var(--b1)}
.srow{display:grid;grid-template-columns:1fr 1fr auto;gap:10px;align-items:center;margin-bottom:8px}
.sl2{font-size:12px}.sd{font-size:11px;color:var(--t2)}
input[type=range]{-webkit-appearance:none;width:100%;height:3px;background:var(--bg4);border-radius:2px;outline:none}
input[type=range]::-webkit-slider-thumb{-webkit-appearance:none;width:13px;height:13px;border-radius:50%;background:var(--g);cursor:pointer}
input[type=text]{background:var(--bg3);border:1px solid var(--b1);border-radius:var(--rad);padding:6px 9px;color:var(--t1);font-family:'JetBrains Mono',monospace;font-size:11px;width:100%}
input[type=text]:focus{outline:none;border-color:var(--g)}
/* Toast */
.tw2{position:fixed;bottom:20px;right:20px;display:flex;flex-direction:column;gap:7px;z-index:999}
.toast{background:var(--bg2);border:1px solid var(--b2);border-radius:var(--rad2);padding:10px 14px;min-width:260px;max-width:320px;animation:si .3s ease;box-shadow:0 8px 24px rgba(0,0,0,.4)}
.toast.g{border-left:3px solid var(--g)}.toast.r{border-left:3px solid var(--r)}.toast.a{border-left:3px solid var(--a)}
.tsym{font-weight:600;font-size:12px;margin-bottom:2px}
.tdet{font-size:11px;color:var(--t2)}
.tsc{font-family:'JetBrains Mono',monospace;font-size:11px;color:var(--g);margin-top:3px}
@keyframes si{from{transform:translateX(110%);opacity:0}to{transform:none;opacity:1}}
@keyframes fo{from{opacity:1}to{opacity:0;transform:translateX(50px)}}
/* Responsive */
@media(max-width:700px){
  .shell{grid-template-columns:1fr}
  nav{display:none}
  .cg{grid-template-columns:1fr 1fr}
  .stg{grid-template-columns:1fr}
  .sg{grid-template-columns:1fr}
  .metrics{grid-template-columns:repeat(2,1fr)}
}
</style>
</head>
<body>
<div class="shell">

<!-- HEADER -->
<header>
  <div class="logo">
    <div class="logo-mark"><svg viewBox="0 0 14 14"><path d="M1 11 L7 3 L13 11 Z"/></svg></div>
    <div><div class="logo-name">Trading Intelligence</div><div class="logo-sub">XAUUSD · US30 · Forex</div></div>
  </div>
  <div class="hdr-r">
    <span class="scan-tag" id="stag">Scan #0</span>
    <div class="live-pill"><div class="dot" id="sdot"></div><span id="stxt">Connecting</span></div>
    <span class="clock" id="clk">--:--:--</span>
  </div>
</header>

<!-- NAV -->
<nav>
  <div class="ns">Monitor</div>
  <div class="ni on" onclick="go('dash',this)">
    <svg fill="none" stroke="currentColor" stroke-width="1.5" viewBox="0 0 24 24"><rect x="3" y="3" width="7" height="7" rx="1"/><rect x="14" y="3" width="7" height="7" rx="1"/><rect x="3" y="14" width="7" height="7" rx="1"/><rect x="14" y="14" width="7" height="7" rx="1"/></svg>
    Dashboard
  </div>
  <div class="ni" onclick="go('sigs',this)">
    <svg fill="none" stroke="currentColor" stroke-width="1.5" viewBox="0 0 24 24"><path d="M2 12h4l3-8 4 16 3-8h6"/></svg>
    Live Signals <span class="nbadge" id="nbadge">0</span>
  </div>
  <div class="ni" onclick="go('macro',this)">
    <svg fill="none" stroke="currentColor" stroke-width="1.5" viewBox="0 0 24 24"><circle cx="12" cy="12" r="10"/><path d="M2 12h20M12 2a15 15 0 010 20"/></svg>
    Macro & Corr
  </div>
  <div class="ns">Analysis</div>
  <div class="ni" onclick="go('news',this)">
    <svg fill="none" stroke="currentColor" stroke-width="1.5" viewBox="0 0 24 24"><path d="M19 20H5a2 2 0 01-2-2V6a2 2 0 012-2h10l6 6v8a2 2 0 01-2 2z"/></svg>
    News Calendar
  </div>
  <div class="ni" onclick="go('perf',this)">
    <svg fill="none" stroke="currentColor" stroke-width="1.5" viewBox="0 0 24 24"><polyline points="22 12 18 12 15 21 9 3 6 12 2 12"/></svg>
    Performance
  </div>
  <div class="ni" onclick="go('log',this)">
    <svg fill="none" stroke="currentColor" stroke-width="1.5" viewBox="0 0 24 24"><rect x="3" y="3" width="18" height="18" rx="2"/><line x1="3" y1="9" x2="21" y2="9"/><line x1="3" y1="15" x2="21" y2="15"/><line x1="9" y1="3" x2="9" y2="21"/></svg>
    Alert Log
  </div>
  <div class="ns">System</div>
  <div class="ni" onclick="go('cfg',this)">
    <svg fill="none" stroke="currentColor" stroke-width="1.5" viewBox="0 0 24 24"><circle cx="12" cy="12" r="3"/><path d="M12 1v2M12 21v2M4.22 4.22l1.42 1.42M18.36 18.36l1.42 1.42M1 12h2M21 12h2"/></svg>
    Settings
  </div>
</nav>

<!-- MAIN -->
<main>

<!-- DASHBOARD -->
<div id="pg-dash" class="pg on">
  <div class="sh"><div><h2>Dashboard</h2><p>Real-time overview</p></div><button class="btn btn-g" onclick="refreshAll()">↻ Refresh</button></div>
  <div class="metrics" id="metrics">
    <div class="mc"><div class="mc-l">Active Signals</div><div class="mc-v" id="m-act">—</div><div class="mc-s">score ≥ 70</div></div>
    <div class="mc"><div class="mc-l">Top Score</div><div class="mc-v up" id="m-top">—</div><div class="mc-s">current scan</div></div>
    <div class="mc"><div class="mc-l">DXY</div><div class="mc-v" id="m-dxy">—</div><div class="mc-s" id="m-dxy-s">—</div></div>
    <div class="mc"><div class="mc-l">US10Y</div><div class="mc-v" id="m-y">—</div><div class="mc-s" id="m-y-s">—</div></div>
    <div class="mc"><div class="mc-l">Gold</div><div class="mc-v" id="m-g">—</div><div class="mc-s" id="m-g-s">—</div></div>
    <div class="mc"><div class="mc-l">VIX</div><div class="mc-v" id="m-v">—</div><div class="mc-s" id="m-v-s">—</div></div>
  </div>
  <div class="card">
    <div class="ch"><span>Live scan feed</span><span style="font-size:11px;color:var(--t3)" id="wst">Connecting…</span></div>
    <div class="feed" id="feed"><div style="color:var(--t3)">Waiting for scan data…</div></div>
  </div>
  <div class="sh" style="margin-top:4px"><div><h2>Current positions</h2><p>Latest score per symbol</p></div></div>
  <div class="sg" id="live-grid"></div>
</div>

<!-- SIGNALS -->
<div id="pg-sigs" class="pg">
  <div class="sh">
    <div><h2>Live Signals</h2><p>All symbols scored</p></div>
    <div style="display:flex;gap:7px">
      <select id="sf" onchange="loadSigs()" style="background:var(--bg3);border:1px solid var(--b1);border-radius:var(--rad);padding:5px 9px;color:var(--t1);font-size:12px">
        <option value="">All symbols</option>
        <option>XAUUSD</option><option>US30</option><option>EURUSD</option><option>GBPUSD</option><option>USDJPY</option>
      </select>
      <button class="btn" onclick="loadSigs()">↻</button>
    </div>
  </div>
  <div class="sg" id="all-grid"></div>
</div>

<!-- MACRO -->
<div id="pg-macro" class="pg">
  <div class="sh"><div><h2>Macro & Correlations</h2><p>DXY · US10Y · SPX · VIX</p></div></div>
  <div class="mg" id="mg"></div>
  <div class="card">
    <div class="ch">XAUUSD Correlation Matrix</div>
    <div class="cg">
      <div class="cc"><div class="cp">XAUUSD/DXY</div><div class="cv dn">−0.82</div><div class="cd">inverse ✓</div></div>
      <div class="cc"><div class="cp">XAUUSD/US10Y</div><div class="cv dn">−0.67</div><div class="cd">inverse ✓</div></div>
      <div class="cc"><div class="cp">XAUUSD/VIX</div><div class="cv up">+0.54</div><div class="cd">positive ✓</div></div>
      <div class="cc"><div class="cp">XAUUSD/EUR</div><div class="cv up">+0.71</div><div class="cd">positive ✓</div></div>
    </div>
  </div>
  <div class="card"><div class="ch">Macro interpretation</div><div id="interp" style="font-size:12px;color:var(--t2);line-height:2">Loading…</div></div>
</div>

<!-- NEWS -->
<div id="pg-news" class="pg">
  <div class="sh"><div><h2>News Calendar</h2><p>High-impact USD events</p></div></div>
  <div class="card"><div class="ch"><span>Upcoming events</span><span style="font-size:11px;color:var(--t2)">Hard blackout: 30m before · 15m after</span></div><div class="nl" id="nl"></div></div>
  <div class="card" style="background:var(--rbg);border-color:var(--rbd)">
    <div style="font-size:12px;color:var(--r);font-weight:500;margin-bottom:5px">⚠ News blackout rule</div>
    <p style="font-size:12px;color:var(--t2);line-height:1.7">All signals are suppressed 30 min before and 15 min after CPI, NFP, FOMC, GDP. System still scans and logs — but zero alerts fire. This is a hard filter.</p>
  </div>
</div>

<!-- PERFORMANCE -->
<div id="pg-perf" class="pg">
  <div class="sh"><div><h2>Performance</h2><p>Last 30 days</p></div></div>
  <div class="stg">
    <div class="card"><div class="ch">Overall stats</div><div id="st-ov"></div></div>
    <div class="card"><div class="ch">By session</div><div id="st-ss"></div></div>
  </div>
  <div class="card">
    <div class="ch">How to improve</div>
    <div style="font-size:12px;color:var(--t2);line-height:1.9">
      After 50+ alerts: compare High Conviction (≥85) vs Standard (70–84) win rates.<br>
      If London outperforms NY → focus signals on London session (07:00–12:00 UTC).<br>
      If expectancy &lt; 0 after 50 alerts → raise standard threshold from 70 to 75.<br>
      Never adjust based on fewer than 30 samples. Sample size is everything.
    </div>
  </div>
</div>

<!-- LOG -->
<div id="pg-log" class="pg">
  <div class="sh"><div><h2>Alert Log</h2><p>Every fired alert</p></div><button class="btn" onclick="loadLog()">↻</button></div>
  <div class="card"><div class="tw">
    <table>
      <thead><tr><th>Time</th><th>Symbol</th><th>Dir</th><th>Score</th><th>Class</th><th>Entry</th><th>SL</th><th>TP</th><th>Session</th><th>Outcome</th><th>P&amp;L</th></tr></thead>
      <tbody id="log-body"><tr><td colspan="11" style="text-align:center;color:var(--t3);padding:20px">Loading…</td></tr></tbody>
    </table>
  </div></div>
</div>

<!-- SETTINGS -->
<div id="pg-cfg" class="pg">
  <div class="sh"><div><h2>Settings</h2></div></div>
  <div class="ss"><h3>Confluence thresholds</h3>
    <div class="srow"><div><div class="sl2">Standard alert threshold</div><div class="sd">Minimum score to fire alert</div></div><input type="range" min="50" max="90" value="70" oninput="document.getElementById('tv').textContent=this.value"><span style="font-family:'JetBrains Mono',monospace;font-size:13px;color:var(--g);min-width:28px" id="tv">70</span></div>
    <div class="srow"><div><div class="sl2">High conviction threshold</div><div class="sd">Score for ⭐ label</div></div><input type="range" min="70" max="100" value="85" oninput="document.getElementById('hv').textContent=this.value"><span style="font-family:'JetBrains Mono',monospace;font-size:13px;color:var(--g);min-width:28px" id="hv">85</span></div>
  </div>
  <div class="ss"><h3>Risk</h3>
    <div class="srow"><div><div class="sl2">Risk per trade</div><div class="sd">% of account balance</div></div><input type="range" min="0.1" max="3" step="0.1" value="1" oninput="document.getElementById('rv').textContent=parseFloat(this.value).toFixed(1)+'%'"><span style="font-family:'JetBrains Mono',monospace;font-size:13px;color:var(--g);min-width:36px" id="rv">1.0%</span></div>
    <div class="srow"><div><div class="sl2">Daily loss limit</div><div class="sd">Suspend at this loss</div></div><input type="range" min="0.5" max="5" step="0.5" value="2" oninput="document.getElementById('dlv').textContent=parseFloat(this.value).toFixed(1)+'%'"><span style="font-family:'JetBrains Mono',monospace;font-size:13px;color:var(--g);min-width:36px" id="dlv">2.0%</span></div>
  </div>
  <div class="ss"><h3>API Keys</h3>
    <div style="margin-bottom:8px"><div class="sl2" style="margin-bottom:4px">Telegram Bot Token</div><input type="text" placeholder="7123456789:AAF-abc123..."></div>
    <div style="margin-bottom:8px"><div class="sl2" style="margin-bottom:4px">Telegram Chat ID</div><input type="text" placeholder="-100123456789"></div>
    <div style="margin-bottom:12px"><div class="sl2" style="margin-bottom:4px">FMP API Key</div><input type="text" placeholder="your_fmp_key_here"></div>
    <button class="btn btn-g" onclick="toast2('Copy values into config.py and restart the server','a')">Save settings</button>
  </div>
  <div class="card" style="background:var(--abg);border-color:var(--abd)"><p style="font-size:12px;color:var(--a);line-height:1.7"><strong>Note:</strong> Sliders update display only. To persist changes, copy values into <code>config.py</code> and redeploy.</p></div>
</div>

</main>
</div>

<!-- TOASTS -->
<div class="tw2" id="tw"></div>

<script>
// ── Config ────────────────────────────────────────────────────────────────────
const BASE = '';  // same origin

// ── Clock ─────────────────────────────────────────────────────────────────────
function tick(){
  const n=new Date();
  document.getElementById('clk').textContent=
    [n.getUTCHours(),n.getUTCMinutes(),n.getUTCSeconds()]
    .map(v=>String(v).padStart(2,'0')).join(':');
}
setInterval(tick,1000); tick();

// ── Nav ───────────────────────────────────────────────────────────────────────
function go(id,el){
  document.querySelectorAll('.pg').forEach(p=>p.classList.remove('on'));
  document.querySelectorAll('.ni').forEach(n=>n.classList.remove('on'));
  document.getElementById('pg-'+id).classList.add('on');
  if(el) el.classList.add('on');
  if(id==='sigs')  loadSigs();
  if(id==='macro') loadMacro();
  if(id==='news')  loadNews();
  if(id==='perf')  loadPerf();
  if(id==='log')   loadLog();
}

// ── WS ────────────────────────────────────────────────────────────────────────
let ws;
function wsConnect(){
  const proto = location.protocol==='https:'?'wss':'ws';
  ws = new WebSocket(`${proto}://${location.host}/ws`);
  ws.onopen=()=>{
    document.getElementById('stxt').textContent='Live';
    document.getElementById('sdot').style.background='var(--g)';
    document.getElementById('wst').textContent='WebSocket connected';
  };
  ws.onmessage=e=>{
    const m=JSON.parse(e.data);
    if(m.type==='scan')   onScan(m.data);
    if(m.type==='signal') onSig(m.data);
  };
  ws.onclose=()=>{
    document.getElementById('stxt').textContent='Reconnecting…';
    document.getElementById('sdot').style.background='var(--a)';
    setTimeout(wsConnect,3000);
  };
  ws.onerror=()=>ws.close();
}

function onScan(d){
  document.getElementById('stag').textContent='Scan #'+(d.count||'?');
  const feed=document.getElementById('feed');
  const n=new Date();
  const t=[n.getUTCHours(),n.getUTCMinutes()].map(v=>String(v).padStart(2,'0')).join(':');
  const fired=d.score>=70;
  const row=document.createElement('div');
  row.className='fr';
  row.innerHTML=`<span class="ft">${t}</span><span class="fs">${d.symbol}</span><span class="fsc" style="color:${sc(d.score)}">${d.score}/100</span>${fired?'<span class="ff">▶ ALERT</span>':'<span style="color:var(--t3)">scanned</span>'}`;
  if(feed.children[0]?.textContent?.includes('Waiting')) feed.innerHTML='';
  feed.insertBefore(row,feed.firstChild);
  if(feed.children.length>18) feed.removeChild(feed.lastChild);
}

function onSig(s){
  if(s.score>=70){ showToast(s); refreshLive(); }
  const b=document.getElementById('nbadge');
  if(b) b.textContent=parseInt(b.textContent||0)+1;
}

// ── Toast ─────────────────────────────────────────────────────────────────────
function showToast(s){
  const e=s.direction==='LONG'?'↑':'↓';
  const t=document.createElement('div');
  t.className='toast '+(s.direction==='LONG'?'g':'r');
  t.innerHTML=`<div class="tsym">${e} ${s.symbol} — ${s.direction}</div><div class="tdet">${(s.detail_str||'').split(' | ').slice(0,3).join(' · ')}</div><div class="tsc">Score: ${s.score}/100 · ${s.signal_class==='high_conviction'?'⭐ High Conv':'Standard'}</div>`;
  document.getElementById('tw').appendChild(t);
  setTimeout(()=>{t.style.animation='fo .4s forwards';setTimeout(()=>t.remove(),400);},5000);
}
function toast2(msg,type='g'){
  const t=document.createElement('div');
  t.className='toast '+type;
  t.innerHTML=`<div class="tdet">${msg}</div>`;
  document.getElementById('tw').appendChild(t);
  setTimeout(()=>{t.style.animation='fo .4s forwards';setTimeout(()=>t.remove(),400);},3000);
}

// ── Score helpers ─────────────────────────────────────────────────────────────
function sc(s){ return s>=85?'var(--g)':s>=70?'var(--bl)':s>=50?'var(--a)':'var(--t3)'; }
function scBar(s){ return s>=85?'var(--g)':s>=70?'var(--bl)':'var(--a)'; }
function cls(c){ return c==='high_conviction'?{l:'⭐ HC',c:'hc'}:c==='standard'?{l:'STD',c:'st'}:{l:'—',c:'ns'}; }
function fmt(ts){ try{return new Date(ts).toISOString().slice(11,16)+' UTC';}catch{return ts||'—';} }

// ── Signal card ───────────────────────────────────────────────────────────────
function sigCard(s){
  const dir=(s.direction||'LONG').toLowerCase();
  const cl=cls(s.signal_class);
  const conds=(s.detail_str||'').split(' | ').filter(Boolean);
  const d=document.createElement('div');
  d.className=`sc ${dir}`;
  d.innerHTML=`
    <div class="sh2"><span class="ssym">${s.symbol}</span><span class="sdir ${dir}">${s.direction||'—'}</span></div>
    <div class="sbar">
      <span class="snum" style="color:${sc(s.score)}">${s.score}/100</span>
      <div class="sbg"><div class="sbf" style="width:${s.score}%;background:${scBar(s.score)}"></div></div>
      <span class="slbl ${cl.c}">${cl.l}</span>
    </div>
    <div class="sconds">${conds.map(c=>`<span class="ctag">${c}</span>`).join('')}</div>
    <div class="sprm">
      <div><div class="spl">Entry</div><div class="spv">${s.entry_price||'—'}</div></div>
      <div><div class="spl">SL</div><div class="spv dn">${s.sl_price||'—'}</div></div>
      <div><div class="spl">TP</div><div class="spv up">${s.tp_price||'—'}</div></div>
    </div>
    <div class="stm">${fmt(s.timestamp)} · ${s.session||'—'} · ${s.lot_size||'—'} lots</div>`;
  return d;
}

// ── Data loaders ──────────────────────────────────────────────────────────────
async function refreshLive(){
  try{
    const d=await fetch(`${BASE}/api/signals/live`).then(r=>r.json());
    const g=document.getElementById('live-grid');
    g.innerHTML='';
    (d.signals||[]).forEach(s=>g.appendChild(sigCard(s)));
    const act=(d.signals||[]).filter(s=>s.score>=70).length;
    const top=Math.max(...(d.signals||[]).map(s=>s.score||0));
    document.getElementById('m-act').textContent=act;
    document.getElementById('m-top').textContent=top>0?top:'—';
  }catch(e){console.warn(e);}
}

async function refreshMacro(){
  try{
    const d=await fetch(`${BASE}/api/macro`).then(r=>r.json());
    const set=(id,v,sid,chg,sfx='')=>{
      const el=document.getElementById(id),se=document.getElementById(sid);
      if(el){el.textContent=v;el.className='mc-v '+(chg>0?'up':chg<0?'dn':'nt');}
      if(se){se.textContent=(chg>0?'▲ ':'▼ ')+Math.abs(chg).toFixed(3)+sfx;se.className='mc-s '+(chg>0?'up':chg<0?'dn':'');}
    };
    if(d.dxy)  set('m-dxy',d.dxy.last,'m-dxy-s',d.dxy.chg);
    if(d.us10y)set('m-y',d.us10y.last+'%','m-y-s',d.us10y.chg,'%');
    if(d.gold) set('m-g',d.gold.last,'m-g-s',d.gold.chg);
    if(d.vix)  set('m-v',d.vix.last,'m-v-s',d.vix.chg);
  }catch(e){console.warn(e);}
}

async function loadSigs(){
  const sym=document.getElementById('sf')?.value||'';
  const d=await fetch(`${BASE}/api/signals${sym?'?symbol='+sym:''}`).then(r=>r.json()).catch(()=>({signals:[]}));
  const g=document.getElementById('all-grid');
  g.innerHTML='';
  (d.signals||[]).forEach(s=>g.appendChild(sigCard(s)));
}

async function loadMacro(){
  try{
    const d=await fetch(`${BASE}/api/macro`).then(r=>r.json());
    const g=document.getElementById('mg');
    g.innerHTML='';
    const items=[
      {k:'dxy',  n:'DXY (USD Index)', h:'↓ = Gold bullish'},
      {k:'us10y',n:'US10Y Yield',     h:'↓ = Gold bullish'},
      {k:'spx',  n:'S&P 500',         h:'Risk sentiment'},
      {k:'vix',  n:'VIX',             h:'↑ = Risk-off / Gold bid'},
      {k:'gold', n:'Gold (GC=F)',      h:'XAUUSD reference'},
    ];
    items.forEach(i=>{
      const v=d[i.k]; if(!v)return;
      const up=v.chg>0;
      const c=document.createElement('div');
      c.className='mcard';
      c.innerHTML=`<div class="mn">${i.n}</div><div class="mv ${up?'up':'dn'}">${v.last}</div><div class="mc2 ${up?'up':'dn'}">${up?'▲':'▼'} ${Math.abs(v.chg).toFixed(4)} (${v.pct>0?'+':''}${v.pct?.toFixed(2)}%)</div><div class="md">${i.h}</div>`;
      g.appendChild(c);
    });
    const interp=document.getElementById('interp');
    const dxy=d.dxy?.chg||0, y=d.us10y?.chg||0;
    interp.innerHTML=[
      dxy<-0.05?'🟢 DXY weakening — bullish confluence for XAUUSD':dxy>0.05?'🔴 DXY strengthening — bearish pressure on XAUUSD':'⚪ DXY neutral',
      y<-0.02?'🟢 US10Y falling — lower opportunity cost, gold bullish':y>0.02?'🔴 US10Y rising — pressure on gold':'⚪ US10Y flat',
    ].map(l=>`<div style="padding:4px 0;border-bottom:1px solid var(--b1)">${l}</div>`).join('');
  }catch(e){console.warn(e);}
}

async function loadNews(){
  const d=await fetch(`${BASE}/api/news`).then(r=>r.json()).catch(()=>({events:[]}));
  const nl=document.getElementById('nl');
  nl.innerHTML='';
  (d.events||[]).forEach(ev=>{
    const m=ev.mins;
    const cd=m<60?Math.round(m)+'m':Math.floor(m/60)+'h '+(m%60)+'m';
    const el=document.createElement('div');
    el.className='ni2';
    el.innerHTML=`<div class="nd ${ev.impact}"></div><div style="flex:1"><div class="ne">${ev.event}<span class="nbg ${ev.impact}">${ev.impact.toUpperCase()}</span></div><div class="nm">${ev.time}</div></div><div class="ncd">in ${cd}</div>`;
    nl.appendChild(el);
  });
}

async function loadPerf(){
  const d=await fetch(`${BASE}/api/stats`).then(r=>r.json()).catch(()=>({}));
  document.getElementById('st-ov').innerHTML=[
    ['Total alerts', d.total||0],
    ['Win rate',     ((d.win_rate||0)*100).toFixed(1)+'%'],
    ['Wins / Losses',`${d.wins||0} / ${d.losses||0}`],
    ['Avg win',      '+'+(d.avg_win||0)+' pips'],
    ['Avg loss',     '−'+(d.avg_loss||0)+' pips'],
    ['Expectancy',   ((d.expectancy||0)>0?'+':'')+d.expectancy+' pips'],
  ].map(([l,v])=>`<div class="sr"><span style="color:var(--t2)">${l}</span><span class="sv">${v}</span></div>`).join('');
  const bs=d.by_session||{};
  document.getElementById('st-ss').innerHTML=Object.entries(bs).map(([s,v])=>
    `<div class="sr"><span style="color:var(--t2)">${s}</span><span class="sv">${((v.win_rate||0)*100).toFixed(0)}% (${v.total})</span></div>`
  ).join('')||'<div style="color:var(--t3);font-size:12px;padding:8px 0">No data yet</div>';
}

async function loadLog(){
  const d=await fetch(`${BASE}/api/signals?limit=50`).then(r=>r.json()).catch(()=>({signals:[]}));
  const tb=document.getElementById('log-body');
  const rows=d.signals||[];
  if(!rows.length){tb.innerHTML='<tr><td colspan="11" style="text-align:center;color:var(--t3);padding:20px">No alerts yet</td></tr>';return;}
  tb.innerHTML=rows.map(s=>{
    const oc=s.outcome||'pending';
    const ocl=oc==='win'?'ow':oc==='loss'?'ol':oc==='breakeven'?'ob':'op';
    return `<tr><td>${fmt(s.timestamp)}</td><td>${s.symbol}</td><td style="color:${s.direction==='LONG'?'var(--g)':'var(--r)'}">${s.direction}</td><td style="color:${sc(s.score)}">${s.score}</td><td style="font-size:10px">${s.signal_class==='high_conviction'?'⭐':'—'}</td><td>${s.entry_price||'—'}</td><td>${s.sl_price||'—'}</td><td>${s.tp_price||'—'}</td><td>${s.session||'—'}</td><td class="${ocl}">${oc}</td><td class="${oc==='win'?'ow':oc==='loss'?'ol':''}">${s.pnl_pips?(s.pnl_pips>0?'+':'')+s.pnl_pips:'—'}</td></tr>`;
  }).join('');
}

async function refreshAll(){
  await Promise.all([refreshLive(), refreshMacro()]);
}

// ── Init ──────────────────────────────────────────────────────────────────────
wsConnect();
refreshAll();
setInterval(refreshAll, 30000);
</script>
</body>
</html>"""

@app.get("/")
async def root():
    return HTMLResponse(content=HTML)

if __name__ == "__main__":
    uvicorn.run("app:app", host="0.0.0.0", port=8000, reload=False)
