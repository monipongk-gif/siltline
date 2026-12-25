"""Siltline: live order flow charts in your browser.

Every number comes from a public exchange feed: Binance spot (this file), Deribit futures
(futures.py), Deribit options (gamma.py) and Bitfinex single orders (orders.py).
Nothing is simulated: if a feed stops, the page says so and stops updating.

Run:  pip install -r requirements.txt
      python siltline.py
"""
import asyncio
import json
import math
import os
import ssl
import time
import webbrowser
from collections import deque
from pathlib import Path

import aiohttp
import certifi
from aiohttp import web

from detect import Detector

# Add any Binance spot pair that ends in USDT or USDC here, in capital letters.
SYMBOLS = ["BTCUSDT", "ETHUSDT", "SOLUSDT", "BNBUSDT", "XRPUSDT", "DOGEUSDT"]

# The .vision addresses are Binance's own market-data-only servers.
REST = ["https://data-api.binance.vision", "https://api.binance.com"]
STREAM = ["wss://data-stream.binance.vision", "wss://stream.binance.com:9443"]

# Price steps read from Binance's exchangeInfo on 25 December 2026. Used only when Binance's request limit
# blocks that question at start, and checked against Binance's answer as soon as it is allowed again.
TICKS = {"BTCUSDT": "0.01", "ETHUSDT": "0.01", "SOLUSDT": "0.01", "BNBUSDT": "0.1", "XRPUSDT": "0.0001", "DOGEUSDT": "0.00001"}

HISTORY = 60            # minutes of real past trades loaded at start
KEEP = 240              # minutes of candles kept in memory
HEAT_SECONDS = 1800     # seconds of order book history kept in memory
HEAT_ROWS = 60          # heatmap rows kept above and below price
BIG_USD = 10_000        # smallest trade sent to the big-trade list
MAX_GAP = 50_000        # more missed trades than this means a fresh start
MINUTE = 60_000
HOSTED = "PORT" in os.environ     # web hosts set PORT; on your own computer it is absent
PACE = 5 if HOSTED else 1    # free hosts limit data, so candles go out twice a second there, not ten times
IDLE = 600              # on a web host, stop a feed that nobody has watched for this many seconds


def nice(x):
    """Nearest 1, 2 or 5 times a power of ten."""
    p = 10 ** math.floor(math.log10(x))
    return min((1 * p, 2 * p, 5 * p, 10 * p), key=lambda v: abs(math.log(v / x)))


class Api:
    """Binance REST calls, with server fallback and respect for rate limits."""

    def __init__(self, session):
        self.session = session
        self.slots = asyncio.Semaphore(4)
        self.wait_until = 0.0
        self.best = 0
        self.why = "Binance asked this server's internet address to wait"

    async def get(self, path, **params):
        error = None
        async with self.slots:
            for i in [self.best] + [i for i in range(len(REST)) if i != self.best]:
                host = REST[i]
                pause = self.wait_until - time.monotonic()
                if pause > 20:
                    raise RuntimeError(self.why + f" for {math.ceil(pause / 60)} more minutes")
                if pause > 0:
                    await asyncio.sleep(pause)
                try:
                    async with self.session.get(
                        host + path, params=params, timeout=aiohttp.ClientTimeout(total=15)
                    ) as r:
                        if r.status in (418, 429):
                            self.wait_until = time.monotonic() + float(r.headers.get("Retry-After", 30))
                            print(f"{host} answered {r.status}, Retry-After {r.headers.get('Retry-After')}: {(await r.text())[:300]}", flush=True)
                            raise RuntimeError(self.why)
                        if r.status != 200:
                            print(f"{host}{path} answered {r.status}: {(await r.text())[:300]}", flush=True)
                            error = RuntimeError(f"Binance answered {r.status}")
                            continue
                        if int(r.headers.get("X-MBX-USED-WEIGHT-1M", 0)) > (3000 if HOSTED else 4500):
                            self.wait_until = time.monotonic() + 15
                        answer = await r.json()
                        self.best = i
                        return answer
                except (aiohttp.ClientError, asyncio.TimeoutError, ValueError) as e:
                    print(f"{host}{path}: {e!r}", flush=True)
                    error = e
        raise error or RuntimeError("No answer from Binance")

    async def trades(self, symbol, start, end):
        """Every trade from start to end, in milliseconds, in order."""
        page = await self.get("/api/v3/aggTrades", symbol=symbol, startTime=start, endTime=end, limit=1000)
        while page:
            for t in page:
                if t["T"] > end:
                    return
                yield t
            if len(page) < 1000:
                return
            page = await self.get("/api/v3/aggTrades", symbol=symbol, fromId=page[-1]["a"] + 1, limit=1000)


class Bar:
    """One minute of trades. Prices are whole ticks, so there is no rounding drift."""

    __slots__ = ("m", "first", "last", "o", "h", "l", "c", "v", "bv", "cells", "big", "state", "tries", "full", "pv")

    def __init__(self, m):
        self.m = m
        self.first = self.last = None
        self.o = self.h = self.l = self.c = 0
        self.v = self.bv = 0.0
        self.pv = 0.0       # price times quantity, for the exact volume-weighted average price
        self.cells = {}
        self.big = []
        self.state = 0      # 0 not checked yet, 1 matches Binance's candle, 2 does not
        self.tries = 0
        self.full = False   # rebuilt whole from trade history: adding a trade again would double it

    def add(self, trade_id, ticks, qty, buy, when, row, usd):
        if self.first is None:
            self.first = self.last = trade_id
            self.o = self.h = self.l = self.c = ticks
        else:
            self.h = max(self.h, ticks)
            self.l = min(self.l, ticks)
            if trade_id < self.first:
                self.first, self.o = trade_id, ticks
            if trade_id > self.last:
                self.last, self.c = trade_id, ticks
        cell = self.cells.setdefault(row, [0.0, 0.0])
        cell[buy] += qty
        self.v += qty
        self.pv += usd
        if buy:
            self.bv += qty
        if usd >= BIG_USD:
            self.big.append((ticks, qty, int(buy), when, round(usd)))

    def out(self):
        return {
            "m": self.m, "o": self.o, "h": self.h, "l": self.l, "c": self.c, "st": self.state, "v": round(self.v, 8), "pv": round(self.pv, 4),
            "cells": [[r, round(s, 8), round(b, 8)] for r, (s, b) in self.cells.items()],
            "big": self.big,
        }


class Board:
    """Live price and 24-hour change for every market in SYMBOLS."""

    def __init__(self, session):
        self.session, self.rows, self.heard = session, {}, 0.0

    async def run(self):
        names, n = "/".join(s.lower() + "@miniTicker" for s in SYMBOLS), 0
        while True:
            try:
                ws = await asyncio.wait_for(self.session.ws_connect(
                    f"{STREAM[n % len(STREAM)]}/stream?streams={names}"), 10)
                async with ws:
                    while True:
                        msg = await asyncio.wait_for(ws.receive(), 30)
                        if msg.type != aiohttp.WSMsgType.TEXT:
                            break
                        d = json.loads(msg.data).get("data", {})
                        if d.get("e") == "24hrMiniTicker":
                            now, then = float(d["c"]), float(d["o"])
                            self.rows[d["s"]] = [d["c"], round((now / then - 1) * 100, 2) if then else None]
                            self.heard = time.monotonic()
            except asyncio.CancelledError:
                raise
            except Exception as e:
                print(f"Price stream {STREAM[n % len(STREAM)]}: {e!r}", flush=True)
            n += 1
            await asyncio.sleep(min(2 + n, 30))

    def out(self):
        return self.rows if self.rows and time.monotonic() - self.heard < 15 else None


class Market:
    detects = True      # look for refilled orders and stop-run-like bursts
    limited = True      # uses Binance requests, which can be limited

    def __init__(self, api, symbol, board):
        self.detector = Detector()
        self.loops = []
        self.watched = time.monotonic()
        self.api, self.symbol, self.board = api, symbol, board
        self.flow = []              # every trade since the last message to the page
        self.clients = set()
        self.tick = self.row = self.heat_row = None
        self.error = ""
        self.unconfirmed = False
        self.joined = None          # the minute we joined in, incomplete until history arrives
        self.connected = False
        self.heard = 0.0            # local clock, only used to notice silence
        self.trade_heard = self.book_heard = 0.0
        self.stalled = False
        self.now = 0                # Binance's clock, from its messages
        self.reset_trades()
        self.tape = deque(maxlen=200)
        self.new_tape = []
        self.heat = deque(maxlen=HEAT_SECONDS)
        self.bids, self.asks = {}, {}
        self.book_id = None
        self.synced = False
        self.buffer = []
        self.sync_task = None
        self.cover = (0, math.inf)
        self.last_sync = 0.0

    def reset_trades(self):
        self.epoch = getattr(self, "epoch", 0) + 1
        self.bars, self.dirty = {}, set()
        self.last_id = None
        self.gaps = 0
        self.ready = False          # the minute we joined in has been completed
        self.loaded = 0

    # ---- start and stay connected ------------------------------------------------

    async def run(self):
        while self.tick is None:
            try:
                tick = await self.official_tick()
                self.set_tick(tick, float((await self.api.get("/api/v3/ticker/price", symbol=self.symbol))["price"]))
                self.error = ""
            except Exception as e:
                self.error = f"Cannot reach Binance: {str(e) or type(e).__name__}"
                now = self.board.rows.get(self.symbol) if self.board.out() else None
                if now and self.symbol in TICKS:    # the live stream works, so start with that
                    self.set_tick(TICKS[self.symbol], float(now[0]))
                    self.unconfirmed = True
                else:
                    await asyncio.sleep(3)
        for c in list(self.clients):
            c.put_nowait(self.snapshot())
        self.loops = [asyncio.create_task(self.check_loop()), asyncio.create_task(self.publish_loop())]
        name, n, fails = self.symbol.lower(), 0, 0
        while True:
            host = STREAM[n % len(STREAM)]
            n += 1
            try:
                url = f"{host}/stream?streams={name}@aggTrade/{name}@depth@100ms"
                ws = await asyncio.wait_for(self.api.session.ws_connect(
                    url, max_msg_size=0, timeout=aiohttp.ClientWSTimeout(ws_close=5)), 10)
                async with ws:
                    self.drop_book()
                    self.error, self.stalled = "", False
                    self.trade_heard = self.book_heard = time.monotonic()
                    while True:
                        msg = await asyncio.wait_for(ws.receive(), 20)
                        if msg.type != aiohttp.WSMsgType.TEXT:
                            raise ConnectionError("Binance closed the connection")
                        self.connected, self.heard = True, time.monotonic()
                        d = json.loads(msg.data).get("data", {})
                        if d.get("e") == "aggTrade":
                            self.trade_heard = self.heard
                            self.on_trade(d)
                        elif d.get("e") == "depthUpdate":
                            self.book_heard = self.heard
                            self.on_depth(d)
                        else:
                            continue
                        fails = 0
                        if self.stalled or self.heard - self.book_heard > 20:
                            raise ConnectionError("One of the two Binance streams stopped")
            except asyncio.CancelledError:
                raise
            except Exception as e:
                self.error = str(e) or type(e).__name__
            self.connected = False
            self.drop_book()
            fails += 1
            await asyncio.sleep(min(fails, 8))

    async def official_tick(self):
        info = (await self.api.get("/api/v3/exchangeInfo", symbol=self.symbol))["symbols"][0]
        return next(f["tickSize"] for f in info["filters"] if f["filterType"] == "PRICE_FILTER")

    def set_tick(self, tick, price):
        self.digits = len(tick.rstrip("0").partition(".")[2])
        self.per_unit = 1 / float(tick)
        self.row = max(1, round(nice(price * 2e-5) * self.per_unit))
        self.heat_row = max(1, round(nice(price * 1e-4) * self.per_unit))
        self.tick = float(tick)

    async def confirm_tick(self):
        """We started from a stored price step: make sure Binance still uses it."""
        tick = await self.official_tick()
        self.unconfirmed = False
        if float(tick) != self.tick:
            self.set_tick(tick, float(self.board.rows[self.symbol][0]))
            self.reset_trades()
            self.drop_book()
            self.heat.clear()
            self.tape.clear()
            for c in list(self.clients):
                self.offer(c, self.snapshot())

    def stop(self):
        for t in self.loops:
            t.cancel()
        if self.loops:
            self.drop_book()

    # ---- trades --------------------------------------------------------------------

    def ticks(self, price):
        return round(float(price) * self.per_unit)

    def put(self, bar, t):
        if bar.full:
            return
        ticks, qty = self.ticks(t["p"]), float(t["q"])
        # m is true when the buyer was the resting side, so the trade was a sale.
        bar.add(t["a"], ticks, qty, not t["m"], t["T"], ticks // self.row, float(t["p"]) * qty)

    def bar_for(self, t):
        m = t["T"] // MINUTE
        if m not in self.bars:
            self.bars[m] = Bar(m)
            for old in [k for k in self.bars if k <= m - KEEP]:
                del self.bars[old]
        self.dirty.add(m)
        return self.bars[m]

    def on_trade(self, t):
        self.now = max(self.now, t["E"])
        a = t["a"]
        if self.last_id is not None:
            if a <= self.last_id:
                return
            missed = a - self.last_id - 1
            if missed:
                self.detector.reset()       # never judge from incomplete data
            if missed > MAX_GAP:
                self.reset_trades()
                for c in list(self.clients):
                    self.offer(c, self.snapshot())
            elif missed:
                self.gaps += 1
                asyncio.create_task(self.fill_gap(self.last_id + 1, a - 1, self.epoch))
        if self.last_id is None:
            self.joined = t["T"] // MINUTE
            asyncio.create_task(self.load_history(a, t["T"], self.epoch))
        self.last_id = a
        self.put(self.bar_for(t), t)
        usd = float(t["p"]) * float(t["q"])
        self.flow.append([round(usd, 2), int(not t["m"]), self.ticks(t["p"]), t["T"]])
        self.detector.trade(t["T"], self.ticks(t["p"]), float(t["q"]), not t["m"], usd)
        if usd >= BIG_USD:
            row = [a, t["T"], self.ticks(t["p"]), float(t["q"]), int(not t["m"]), round(usd)]
            self.tape.append(row)
            self.new_tape.append(row)

    async def fill_gap(self, first, last, epoch):
        """Fetch trades missed during a dropped connection, by their exact ids."""
        waits = 0
        while first <= last:
            try:
                page = await self.api.get("/api/v3/aggTrades", symbol=self.symbol, fromId=first, limit=1000)
            except Exception:
                await asyncio.sleep(2)
                continue
            if epoch != self.epoch:
                return
            for t in page:
                if first <= t["a"] <= last:
                    self.put(self.bar_for(t), t)
                    first = t["a"] + 1
            if page and page[-1]["a"] >= last:
                break
            if not page:                    # not in the trade history yet
                waits += 1
                if waits > 30:
                    break
                await asyncio.sleep(1)
        self.gaps -= 1

    async def fetch_minute(self, m, before=None):
        """Rebuild one minute from Binance's trade history."""
        while True:
            try:
                bar = Bar(m)
                async for t in self.api.trades(self.symbol, m * MINUTE, (m + 1) * MINUTE - 1):
                    if before is not None and t["a"] >= before:
                        break
                    self.put(bar, t)
                bar.full = before is None
                return bar
            except Exception:
                await asyncio.sleep(2)

    async def load_history(self, first_live, when, epoch):
        m = when // MINUTE
        earlier = await self.fetch_minute(m, before=first_live)
        for _ in range(30):
            if earlier.last == first_live - 1:
                break
            try:
                t = await self.api.get("/api/v3/aggTrades", symbol=self.symbol, fromId=first_live - 1, limit=1)
                if t and t[0]["a"] == first_live - 1 and t[0]["T"] // MINUTE < m:
                    break               # we joined at the first trade of the minute
            except Exception:
                pass
            await asyncio.sleep(1)
            earlier = await self.fetch_minute(m, before=first_live)
        if epoch != self.epoch:
            return
        self.merge(earlier)
        self.ready = True
        self.dirty.add(m)

        async def one(minute):
            bar = await self.fetch_minute(minute)
            if epoch == self.epoch:
                self.loaded += 1
                if bar.first is not None:
                    self.bars[minute] = bar
                    self.dirty.add(minute)

        for start in range(1, HISTORY, 4):
            await asyncio.gather(*(one(m - k) for k in range(start, min(start + 4, HISTORY))))

    def merge(self, b):
        """Put the trades from before we connected into the minute we joined in."""
        if b.first is None:
            return
        a = self.bars.get(b.m)
        if a is None or a.first is None:
            self.bars[b.m] = b
        else:
            a.first, a.o = b.first, b.o
            a.h, a.l = max(a.h, b.h), min(a.l, b.l)
            a.v, a.bv, a.pv = a.v + b.v, a.bv + b.bv, a.pv + b.pv
            for r, (s, y) in b.cells.items():
                cell = a.cells.setdefault(r, [0.0, 0.0])
                cell[0] += s
                cell[1] += y
            a.big = b.big + a.big
        self.dirty.add(b.m)

    async def check_loop(self):
        """Compare every finished minute with the official Binance candle."""
        while True:
            await asyncio.sleep(2)
            if self.unconfirmed:
                try:
                    await self.confirm_tick()
                except Exception:
                    pass
            if not self.ready or self.gaps or not self.connected:
                continue
            if self.last_id is not None and time.monotonic() - self.trade_heard > 10:
                await self.catch_up()
                if self.gaps:
                    continue
            due = sorted(m for m, b in self.bars.items() if not b.state and (m + 1) * MINUTE + 2500 < self.now)
            if not due:
                continue
            epoch = self.epoch
            try:
                official = await self.api.get(
                    "/api/v3/klines", symbol=self.symbol, interval="1m",
                    startTime=due[0] * MINUTE, endTime=(due[-1] + 1) * MINUTE - 1, limit=1000)
            except Exception:
                continue
            official = {k[0] // MINUTE: k for k in official}
            for m in due:
                k = official.get(m)
                if epoch != self.epoch or self.gaps:
                    break
                if k is None or m not in self.bars:
                    continue
                if not self.same(self.bars[m], k):
                    # Do not guess: rebuild the minute from the trade history and test again.
                    fresh = await self.fetch_minute(m)
                    if epoch != self.epoch or m not in self.bars:
                        break
                    fresh.tries = self.bars[m].tries + 1
                    self.bars[m] = fresh
                    if not self.same(fresh, k):
                        fresh.state = 2 if fresh.tries >= 3 else 0
                        if fresh.state == 2:
                            print(f"{self.symbol} minute {m} differs: ours {[fresh.o, fresh.h, fresh.l, fresh.c, fresh.v, fresh.bv]}, official {k}", flush=True)
                        self.dirty.add(m)
                        continue
                self.bars[m].state = 1
                self.dirty.add(m)

    async def catch_up(self):
        """No trade for a while: ask Binance whether that is true."""
        try:
            newest = await self.api.get("/api/v3/aggTrades", symbol=self.symbol, limit=1)
        except Exception:
            return
        await asyncio.sleep(3)
        if newest and self.last_id is not None and newest[-1]["a"] > self.last_id:
            first, self.last_id = self.last_id + 1, newest[-1]["a"]
            self.gaps += 1
            self.stalled = True
            asyncio.create_task(self.fill_gap(first, self.last_id, self.epoch))

    def same(self, b, k):
        near = lambda x, y: abs(x - float(y)) <= 1e-8 + 1e-11 * float(y)
        return ([b.o, b.h, b.l, b.c] == [self.ticks(x) for x in k[1:5]]
                and near(b.v, k[5]) and near(b.bv, k[9]))

    # ---- order book, following Binance's documented procedure ----------------------

    def drop_book(self):
        self.detector.reset()
        self.synced, self.book_id, self.buffer = False, None, []
        if self.sync_task:
            self.sync_task.cancel()
            self.sync_task = None

    def on_depth(self, e):
        self.now = max(self.now, e["E"])
        if self.sync_task:
            self.buffer.append(e)
        if self.synced:
            if e["u"] <= self.book_id:
                return
            if e["U"] > self.book_id + 1:       # an update was missed
                self.drop_book()
            else:
                self.apply(self.bids, self.asks, e)
                self.book_id = e["u"]
                self.detector.book(e["E"], self.bids, self.asks)
        if not self.synced and not self.sync_task:
            self.start_sync(e)

    def apply(self, bids, asks, e):
        for side, changes in ((bids, e["b"]), (asks, e["a"])):
            for p, q in changes:
                q = float(q)
                if q:
                    side[self.ticks(p)] = q
                else:
                    side.pop(self.ticks(p), None)

    def start_sync(self, first=None):
        self.buffer = [first] if first else []
        self.last_sync = time.monotonic()
        self.sync_task = asyncio.create_task(self.sync_book())

    async def sync_book(self):
        while True:
            if not self.buffer:
                await asyncio.sleep(0.05)
                continue
            try:
                s = await self.api.get("/api/v3/depth", symbol=self.symbol, limit=5000)
            except Exception:
                self.buffer = []            # a later snapshot will not need these
                await asyncio.sleep(2)
                continue
            if s["lastUpdateId"] < self.buffer[0]["U"]:
                await asyncio.sleep(0.5)
                continue
            bids = {self.ticks(p): float(q) for p, q in s["bids"]}
            asks = {self.ticks(p): float(q) for p, q in s["asks"]}
            cover = (min(bids) if len(bids) >= 5000 else 0, max(asks) if len(asks) >= 5000 else math.inf)
            book_id, broken = s["lastUpdateId"], False
            for e in self.buffer:
                if e["u"] <= book_id:
                    continue
                if e["U"] > book_id + 1:
                    broken = True
                    break
                self.apply(bids, asks, e)
                book_id = e["u"]
            if broken:
                self.buffer = []
                continue
            self.bids, self.asks, self.book_id, self.cover = bids, asks, book_id, cover
            self.synced, self.buffer, self.sync_task = True, [], None
            return

    def read_book(self):
        """Ladder now, plus one heatmap column. None if the book is not usable."""
        if not (self.synced and self.bids and self.asks) or time.monotonic() - self.book_heard > 5:
            return None
        bid, ask = max(self.bids), min(self.asks)
        if bid >= ask:
            self.drop_book()
            return None
        low, high = self.cover
        mid = (bid + ask) // 2
        edge = self.heat_row * 8
        far = mid - low < edge or high - mid < edge or len(self.bids) + len(self.asks) > 60_000
        if far and not self.sync_task and time.monotonic() - self.last_sync > 30:
            self.start_sync()
        k, near = self.row, 14
        lad_b, lad_a = [0.0] * near, [0.0] * near
        b0, a0 = bid // k, ask // k
        h = self.heat_row
        base = mid // h - HEAT_ROWS
        col = [0.0] * (2 * HEAT_ROWS + 1)
        for p, q in self.bids.items():
            i = b0 - p // k
            if i < near:
                lad_b[i] += q
            j = p // h - base
            if 0 <= j < len(col):
                col[j] += q
        for p, q in self.asks.items():
            i = p // k - a0
            if i < near:
                lad_a[i] += q
            j = p // h - base
            if 0 <= j < len(col):
                col[j] += q
        # Rows outside what Binance sent us are unknown, not empty.
        col = [float(f"{v:.4g}") if (base + j) * h >= low and (base + j + 1) * h - 1 <= high else None
               for j, v in enumerate(col)]
        r = lambda v: float(f"{v:.6g}")
        ladder = {"bid": bid, "ask": ask, "bq": self.bids[bid], "aq": self.asks[ask], "b0": b0, "a0": a0,
                  "b": [r(v) for v in lad_b], "a": [r(v) for v in lad_a]}
        return ladder, [self.now, base, col, bid, ask]

    # ---- to the browser --------------------------------------------------------------

    def status(self):
        done = [b.state for b in self.bars.values() if (b.m + 1) * MINUTE <= self.now]
        return {"live": self.connected, "quiet": round(time.monotonic() - self.heard, 1) if self.heard else None,
                "book": self.synced and time.monotonic() - self.book_heard <= 5, "gaps": self.gaps, "now": self.now, "err": self.error,
                "ok": done.count(1), "bad": done.count(2), "done": len(done),
                "loading": self.loaded < HISTORY - 1,
                "limit": max(0, round(self.api.wait_until - time.monotonic())) if self.limited and self.api else 0}

    def shown(self, b):
        d = b.out()
        if b.m == self.joined and not self.ready:
            d["st"] = 3         # started in the middle of this minute, so it is not the whole candle
        return d

    def snapshot(self):
        if self.tick is None:
            return {"k": "wait", "symbol": self.symbol, "s": self.status()}
        return {"k": "all", "symbol": self.symbol, "tick": self.tick, "digits": self.digits, "row": self.row,
                "heatRow": self.heat_row, "bars": [self.shown(b) for b in self.bars.values() if b.first is not None],
                "tape": list(self.tape), "heat": list(self.heat), "s": self.status(),
                "det": self.detector.out() if self.detects else None}

    def offer(self, client, message):
        try:
            client.put_nowait(message)
        except asyncio.QueueFull:           # a stuck browser reconnects and starts clean
            self.clients.discard(client)
            while not client.empty():
                client.get_nowait()
            client.put_nowait(None)

    async def publish_loop(self):
        beat = 0
        while True:
            await asyncio.sleep(0.1)
            beat += 1
            try:
                msg = {"k": "new"}
                if beat % (3 if PACE == 1 else 8) == 0 and self.connected:
                    book = self.read_book()
                    if book:
                        msg["lad"] = book[0]
                        if not self.heat or book[1][0] // 1000 > self.heat[-1][0] // 1000:
                            self.heat.append(book[1])
                            msg["heat"] = book[1]
                if self.dirty and beat % PACE == 0:
                    msg["bars"] = [self.shown(self.bars[m]) for m in self.dirty
                                   if m in self.bars and self.bars[m].first is not None]
                    self.dirty = set()
                if self.new_tape:
                    msg["tape"], self.new_tape = self.new_tape, []
                if self.flow and beat % PACE == 0:
                    msg["flow"], self.flow = self.flow, []
                if beat % 10 == 0:
                    msg["mk"] = self.board.out()
                    if self.detects:
                        d = self.detector.out()
                        msg["det"] = {"ready": d["ready"], "needs": d["needs"], "findings": self.detector.new()}
                if len(msg) > 1:
                    msg["s"] = self.status()
                    for c in list(self.clients):
                        self.offer(c, msg)
            except Exception as e:
                self.error = f"Internal error: {e!r}"


# These build on Market, so they are loaded only once it exists.
from futures import FUTURES, FuturesMarket  # noqa: E402
from gamma import Gamma  # noqa: E402
from orders import PAIRS, Orders  # noqa: E402

COINS = ("BTC", "ETH")      # the coins Deribit lists options on, counted in coin


# ---- the web server ------------------------------------------------------------------

async def page(request):
    return web.FileResponse(Path(__file__).with_name("page.html"), headers={"Cache-Control": "no-cache"})


async def symbols(request):
    return web.json_response({"first": FUTURES[0] if HOSTED else SYMBOLS[0], "spot": SYMBOLS, "futures": FUTURES, "orders": list(PAIRS), "gamma": COINS})


def source(request, kind, key, make):
    """Start a feed the first time the page asks for it, then keep it running."""
    feeds = request.app["feeds"]
    if (kind, key) not in feeds:
        feeds[kind, key] = make()
        request.app["running"][kind, key] = asyncio.create_task(feeds[kind, key].run())
    feeds[kind, key].watched = time.monotonic()
    return web.json_response(feeds[kind, key].out())


async def rest_when_idle(app):
    """A free web host has little power, so feeds that nobody watches are closed there."""
    while True:
        await asyncio.sleep(30)
        old = time.monotonic() - IDLE
        for symbol, m in list(app["markets"].items()):
            if m.clients:
                m.watched = time.monotonic()
            elif m.watched < old:
                app["running"].pop(symbol).cancel()
                m.stop()
                del app["markets"][symbol]
        for key, feed in list(app["feeds"].items()):
            if feed.watched < old:
                app["running"].pop(key).cancel()
                del app["feeds"][key]


async def orders(request):
    symbol = request.query.get("symbol")
    if symbol not in PAIRS:
        raise web.HTTPNotFound()
    return source(request, "orders", symbol, lambda: Orders(request.app["api"].session, PAIRS[symbol]))


async def gamma(request):
    coin = request.query.get("coin")
    if coin not in COINS:
        raise web.HTTPNotFound()
    return source(request, "gamma", coin, lambda: Gamma(request.app["api"].session, coin))


def join(app, symbol):
    """Add one viewer to a market, starting its feed if needed. The first message is everything so far."""
    markets = app["markets"]
    if symbol not in markets:
        kind = FuturesMarket if symbol in FUTURES else Market
        markets[symbol] = kind(app["api"], symbol, app["board"])
        app["running"][symbol] = asyncio.create_task(markets[symbol].run())
    m, inbox = markets[symbol], asyncio.Queue(maxsize=300)
    inbox.put_nowait(m.snapshot())
    m.clients.add(inbox)
    return m, inbox


async def poll(request):
    """The same messages as /live, for networks and browsers that block WebSockets."""
    symbol, who = request.query.get("symbol"), request.query.get("id", "")
    if symbol not in SYMBOLS + FUTURES or not 8 <= len(who) <= 40:
        raise web.HTTPNotFound()
    pollers = request.app["pollers"]
    if who not in pollers:
        if len(pollers) >= 100:
            raise web.HTTPServiceUnavailable()
        pollers[who] = [*join(request.app, symbol), 0.0]
    m, inbox, _ = pollers[who]
    pollers[who][2] = time.monotonic()
    out = []
    try:
        out.append(await asyncio.wait_for(inbox.get(), 1))
        while not inbox.empty():
            out.append(inbox.get_nowait())
    except asyncio.TimeoutError:
        out.append({"k": "wait", "symbol": symbol, "s": m.status()} if m.tick is None else {"k": "new", "s": m.status()})
    if None in out:                     # too far behind: the next request starts clean
        pollers.pop(who, None)
        m.clients.discard(inbox)
        out = [x for x in out if x is not None]
    answer = web.json_response(out, headers={"Cache-Control": "no-store"})
    answer.enable_compression()
    return answer


async def forget_pollers(app):
    while True:
        await asyncio.sleep(5)
        for who, (m, inbox, last) in list(app["pollers"].items()):
            if time.monotonic() - last > 15:
                m.clients.discard(inbox)
                app["pollers"].pop(who, None)


async def live(request):
    symbol = request.query.get("symbol", SYMBOLS[0])
    if symbol not in SYMBOLS + FUTURES:
        raise web.HTTPNotFound()
    ws = web.WebSocketResponse(heartbeat=20, compress=True)
    await ws.prepare(request)
    m, inbox = join(request.app, symbol)

    async def send():
        while True:
            try:
                msg = await asyncio.wait_for(inbox.get(), 1)
            except asyncio.TimeoutError:
                msg = {"k": "wait", "symbol": symbol, "s": m.status()} if m.tick is None else {"k": "new", "s": m.status()}
            if msg is None:
                await ws.close()
                return
            await ws.send_str(json.dumps(msg, separators=(",", ":")))

    sender = asyncio.create_task(send())
    try:
        async for _ in ws:
            pass
    finally:
        m.clients.discard(inbox)
        sender.cancel()
    return ws


async def lifespan(app):
    context = ssl.create_default_context(cafile=certifi.where())
    connector = aiohttp.TCPConnector(ssl=context)
    async with aiohttp.ClientSession(connector=connector, trust_env=True) as session:
        app["api"], app["markets"], app["board"] = Api(session), {}, Board(session)
        app["feeds"], app["running"], app["pollers"] = {}, {}, {}
        tasks = [asyncio.create_task(app["board"].run()), asyncio.create_task(forget_pollers(app))]
        if HOSTED:
            tasks.append(asyncio.create_task(rest_when_idle(app)))
        yield
        for t in tasks + list(app["running"].values()):
            t.cancel()
        for m in app["markets"].values():
            m.stop()


def make_app():
    app = web.Application()
    app.cleanup_ctx.append(lifespan)
    app.router.add_get("/", page)
    app.router.add_get("/symbols", symbols)
    app.router.add_get("/live", live)
    app.router.add_get("/poll", poll)
    app.router.add_get("/orders", orders)
    app.router.add_get("/gamma", gamma)
    return app


if __name__ == "__main__":
    port = int(os.environ.get("PORT", 8000))
    app = make_app()
    if not HOSTED:
        async def show(_):
            asyncio.get_running_loop().call_later(1, webbrowser.open, f"http://localhost:{port}")
        app.on_startup.append(show)
        print(f"Siltline is running. Open http://localhost:{port}  (press Ctrl+C to stop)")
    try:
        web.run_app(app, host="0.0.0.0" if HOSTED else "127.0.0.1", port=port, print=None, shutdown_timeout=1)
    except OSError:
        print(f"Port {port} is already in use. Siltline may already be running: try http://localhost:{port}")
