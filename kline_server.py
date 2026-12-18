#!/usr/bin/env python3
"""KLine server.

Reads the files written by KLineFileExporter.mq4, builds candles for every
timeframe from history + live ticks, and serves them to a KLineChart page:

  GET  /api/symbols                              symbols, digits, last quote
  GET  /api/candles?symbol=EURUSD&tf=M15         candles (KLineChart format)
       &limit=2000&before=<timestamp_ms>         optional: page back in time
       &since=<timestamp_ms>                    optional: include changes from this time
  GET  /api/ticks?symbol=EURUSD&from_time=<timestamp_ms>  recorded quotes for replay
  WS   /ws?symbol=EURUSD&tf=M15                  live updates; send
       {"symbol": "GBPUSD", "tf": "H1"} to switch without reconnecting
  GET  /                                         serves ./static/index.html if present

The export folder is ./data next to this file (or --data-dir).

Timestamps are BROKER SERVER TIME treated as UTC milliseconds, so set the chart
timezone to UTC and it shows exactly what MT4 shows (no DST shifting of history).
"""
import argparse
import asyncio
import glob
import json
import os
from bisect import bisect_left
from collections import deque
from contextlib import asynccontextmanager
from math import isfinite
from pathlib import Path
from uuid import uuid4

import uvicorn
from fastapi import FastAPI, HTTPException, Query, WebSocket, WebSocketDisconnect
from fastapi.middleware.cors import CORSMiddleware
from fastapi.staticfiles import StaticFiles

PERIODS = {"M1": 60, "M5": 300, "M15": 900, "H1": 3600, "H4": 14400, "D1": 86400}
MAX_BARS = 300_000
PROJECT_DIR = Path(__file__).resolve().parent
STATIC_DIR = PROJECT_DIR / "static"
DEFAULT_DATA_DIR = PROJECT_DIR / "data"   # the exporter's folder in MT4 is linked to this
DATA_DIR = DEFAULT_DATA_DIR


class Symbol:
    def __init__(self, name):
        self.name = name
        self.digits = 5
        self.offset = 0                     # server UTC offset in seconds (info only)
        self.bars = {tf: [] for tf in PERIODS}   # [ts_ms, o, h, l, c, v]
        self.ready_mtime = None
        self.available = False
        self.tick_session = None
        self.snapshot_offset = 0
        self.tick_pos = 0
        self.ticks = []                     # [broker timestamp ms, bid, ask]
        self.bid = self.ask = self.tick_time = None
        self.dirty = False
        self.refresh = None
        self.waiting = False
        self.revisions = deque(maxlen=32)


class Client:
    def __init__(self, ws, symbol, tf):
        self.ws, self.symbol, self.tf = ws, symbol, tf


symbols = {}
clients = []


def bar_json(b):
    return {"timestamp": b[0], "open": b[1], "high": b[2], "low": b[3], "close": b[4], "volume": b[5]}


def quote_json(sym, timeframe):
    bars = sym.bars[timeframe]
    if not bars or sym.tick_time is None:
        return None
    return {"type": "tick", "bid": sym.bid, "ask": sym.ask,
            "time": sym.tick_time, "bar": bar_json(bars[-1])}


def history_update(sym, previous=None):
    revision = sym.revisions[-1][0]
    if previous is None:
        return {"type": "reset", "revision": revision, "from": sym.refresh}
    if previous == revision:
        return {"type": "snapshot", "revision": revision, "from": {}}
    changes = None
    for version, cutoffs in sym.revisions:
        if changes is not None:
            for tf, timestamp in cutoffs.items():
                changes[tf] = min(changes.get(tf, timestamp), timestamp)
        elif version == previous:
            changes = {}
    return {"type": "snapshot", "revision": revision, "from": changes}


# ---------------------------------------------------------------- file reading
def read_candles(path):
    rows = []
    try:
        with open(path, encoding="ascii", errors="ignore") as f:
            for line in f:
                p = line.strip().split(",")
                if len(p) != 6:
                    continue
                try:
                    rows.append([int(p[0]) * 1000, float(p[1]), float(p[2]),
                                 float(p[3]), float(p[4]), int(p[5])])
                except ValueError:
                    continue
    except FileNotFoundError:
        pass
    return rows


def replace_snapshot(old, snapshot):
    """Keep older bars and replace the portion covered by the broker snapshot."""
    cut = bisect_left(old, snapshot[0][0], key=lambda bar: bar[0])
    tail = old[cut:]
    changed = None
    for prior, current in zip(tail, snapshot):
        if prior != current:
            changed = min(prior[0], current[0])
            break
    else:
        common = min(len(tail), len(snapshot))
        if len(tail) != len(snapshot):
            changed = (tail if len(tail) > len(snapshot) else snapshot)[common][0]
    return (old[:cut] + snapshot)[-MAX_BARS:], changed


def check_ready():
    """Publish complete exporter snapshots and keep previously loaded history."""
    seen = set()
    for rp in glob.glob(os.path.join(DATA_DIR, "ready_*.txt")):
        name = os.path.basename(rp)[6:-4]
        try:
            mtime = os.stat(rp).st_mtime_ns
        except FileNotFoundError:
            continue
        seen.add(name)
        sym = symbols.get(name)
        if sym is not None and sym.available and sym.ready_mtime == mtime:
            continue
        try:
            with open(rp, encoding="ascii", errors="ignore") as f:
                fields = f.read().strip().split(",")
            offset, digits = map(int, fields[:2])
            session = fields[3] if len(fields) >= 8 else str(mtime)
            boundary = int(fields[4]) if len(fields) >= 8 else 0
            bid, ask, quote_time = (
                (float(fields[5]), float(fields[6]), int(fields[7]))
                if len(fields) >= 8 else (None, None, None)
            )
            snapshots = {tf: read_candles(os.path.join(DATA_DIR, f"hist_{name}_{tf}.csv")) for tf in PERIODS}
            if os.stat(rp).st_mtime_ns != mtime or not any(snapshots.values()):
                continue
            if len(fields) >= 8 and not all(snapshots.values()):
                continue
        except (ValueError, OSError):
            continue
        if sym is None:
            sym = symbols[name] = Symbol(name)
        sym.offset, sym.digits = offset, digits
        changes = {}
        for tf, snapshot in snapshots.items():
            if snapshot:
                sym.bars[tf], changed = replace_snapshot(sym.bars[tf], snapshot)
                if changed is not None:
                    changes[tf] = changed
        if sym.tick_session != session:
            sym.tick_pos = 0
            sym.ticks = []
        sym.tick_session = session
        sym.snapshot_offset = boundary
        sym.bid, sym.ask, sym.tick_time = bid, ask, quote_time
        sym.ready_mtime = mtime
        sym.available = True
        sym.waiting = False
        sym.refresh = changes
        sym.revisions.append((uuid4().hex, changes))
        print(f"loaded {name}: " + ", ".join(f"{tf}={len(b)}" for tf, b in sym.bars.items()))
    for name, sym in symbols.items():
        if name not in seen and sym.available:
            sym.available = False
            sym.waiting = True


def apply_tick(sym, t, bid, ask):
    for tf, period in PERIODS.items():
        ts = (t - t % period) * 1000
        bars = sym.bars[tf]
        if bars and bars[-1][0] == ts:
            b = bars[-1]
            if bid > b[2]:
                b[2] = bid
            if bid < b[3]:
                b[3] = bid
            b[4] = bid
            b[5] += 1
        elif not bars or ts > bars[-1][0]:
            bars.append([ts, bid, bid, bid, bid, 1])
            if len(bars) > MAX_BARS:
                del bars[:10_000]
        # a tick older than the last bar is ignored
    sym.bid, sym.ask, sym.tick_time = bid, ask, t
    sym.dirty = True


def read_ticks(sym):
    path = os.path.join(DATA_DIR, f"ticks_{sym.name}.csv")
    try:
        size = os.path.getsize(path)
    except FileNotFoundError:
        return
    if size < sym.tick_pos:                 # truncated: EA restarted, reload next pass
        return
    if size == sym.tick_pos:
        return
    with open(path, "rb") as f:
        f.seek(sym.tick_pos)
        data = f.read(size - sym.tick_pos)
    end = data.rfind(b"\n")
    if end < 0:
        return                              # only a partial line so far
    position = sym.tick_pos
    sym.tick_pos += end + 1
    for row in data[:end + 1].splitlines(keepends=True):
        row_start = position
        position += len(row)
        line = row.decode("ascii", "ignore").strip()
        p = line.split(",")
        if len(p) != 3:
            continue
        try:
            t, bid, ask = int(p[0]), float(p[1]), float(p[2])
        except ValueError:
            continue
        if not (isfinite(bid) and isfinite(ask)):
            continue
        timestamp = t * 1000
        # Preserve the order of quotes sharing a second. Ignore older timestamps
        # for replay, consistent with how candles ignore out-of-order periods.
        if not sym.ticks or timestamp >= sym.ticks[-1][0]:
            sym.ticks.append((timestamp, bid, ask))
        if row_start >= sym.snapshot_offset:
            apply_tick(sym, t, bid, ask)


# ------------------------------------------------------------------ push loop
async def broadcast():
    for sym in symbols.values():
        if not sym.dirty and sym.refresh is None and not sym.waiting:
            continue
        for c in list(clients):
            if c.symbol != sym.name:
                continue
            try:
                if sym.waiting:
                    await c.ws.send_json({"type": "waiting"})
                elif sym.refresh is not None:
                    await c.ws.send_json(history_update(sym))
                else:
                    if quote := quote_json(sym, c.tf):
                        await c.ws.send_json(quote)
            except Exception:
                if c in clients:
                    clients.remove(c)
        sym.dirty = sym.waiting = False
        sym.refresh = None


async def tailer():
    n = 0
    while True:
        try:
            if n % 50 == 0:
                check_ready()
            n += 1
            for sym in list(symbols.values()):
                if sym.available:
                    read_ticks(sym)
            await broadcast()
        except Exception as e:
            print("tailer error:", repr(e))
        await asyncio.sleep(0.01)


@asynccontextmanager
async def lifespan(app):
    task = asyncio.create_task(tailer())
    yield
    task.cancel()


app = FastAPI(lifespan=lifespan)
app.add_middleware(CORSMiddleware, allow_origins=["*"], allow_methods=["*"], allow_headers=["*"])


# ------------------------------------------------------------------------ API
@app.get("/api/symbols")
def api_symbols():
    return {
        "timeframes": list(PERIODS),
        "symbols": [{"name": s.name, "digits": s.digits, "bid": s.bid, "ask": s.ask,
                     "server_utc_offset_hours": s.offset / 3600}
                    for s in sorted(symbols.values(), key=lambda s: s.name)],
    }


@app.get("/api/candles")
async def api_candles(symbol: str, tf: str, limit: int = Query(2000, ge=1, le=20000),
                      before: int | None = None, since: int | None = None):
    sym = symbols.get(symbol)
    if sym is None or tf not in PERIODS:
        raise HTTPException(404, "unknown symbol or timeframe")
    bars = sym.bars[tf]
    end = len(bars) if before is None else bisect_left(bars, before, key=lambda b: b[0])
    start = 0 if since is None else bisect_left(bars, since, key=lambda b: b[0])
    return [bar_json(b) for b in bars[max(start, end - limit):end]]


@app.get("/api/ticks")
async def api_ticks(symbol: str, from_time: int = 0, offset: int | None = Query(None, ge=0),
                    generation: str | None = None, limit: int = Query(1000, ge=1, le=10000)):
    sym = symbols.get(symbol)
    if sym is None:
        raise HTTPException(404, "unknown symbol")
    current_generation = sym.tick_session
    if offset is not None and generation != current_generation:
        raise HTTPException(409, "tick log changed")
    ticks = sym.ticks
    start = offset if offset is not None else bisect_left(ticks, from_time, key=lambda tick: tick[0])
    page = ticks[start:start + limit]
    end = start + len(page)
    return {"ticks": page, "generation": current_generation,
            "next_offset": end if end < len(ticks) else None}


@app.websocket("/ws")
async def ws_endpoint(ws: WebSocket, symbol: str, tf: str, revision: str | None = None):
    await ws.accept()
    sym = symbols.get(symbol)
    if sym is None or tf not in PERIODS:
        await ws.close(code=1008)
        return
    c = Client(ws, symbol, tf)
    try:
        if revision is not None:
            await ws.send_json(history_update(sym, revision))
        if not sym.available:
            await ws.send_json({"type": "waiting"})
        elif quote := quote_json(sym, tf):
            await ws.send_json(quote)
        clients.append(c)
        while True:
            msg = json.loads(await ws.receive_text())   # optional: switch symbol/timeframe
            if msg.get("symbol") in symbols:
                c.symbol = msg["symbol"]
            if msg.get("tf") in PERIODS:
                c.tf = msg["tf"]
    except (WebSocketDisconnect, ValueError):
        pass
    finally:
        if c in clients:
            clients.remove(c)


if os.path.isdir(STATIC_DIR):
    app.mount("/", StaticFiles(directory=STATIC_DIR, html=True), name="static")


if __name__ == "__main__":
    ap = argparse.ArgumentParser()
    ap.add_argument("--data-dir", type=Path, default=DEFAULT_DATA_DIR,
                    help="export folder (default: ./data next to this script)")
    ap.add_argument("--host", default="127.0.0.1")
    ap.add_argument("--port", type=int, default=8000)
    args = ap.parse_args()
    DATA_DIR = args.data_dir.expanduser()
    if not os.path.lexists(DATA_DIR):      # create it so the MT4 folder can be linked to it
        DATA_DIR.mkdir(parents=True)
        print(f"created {DATA_DIR} - link MT4's MQL4/Files/kline folder to it")
    print(f"reading {DATA_DIR}, serving http://{args.host}:{args.port}")
    uvicorn.run(app, host=args.host, port=args.port, log_level="warning")
