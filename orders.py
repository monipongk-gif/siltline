"""Siltline: single resting orders, from Bitfinex's public raw order book.

Binance does not publish single orders, so these come from another exchange:
prices and sizes here are Bitfinex's own. Nothing is simulated.
"""
import asyncio
import json
import math
import time
import zlib
from collections import deque
from decimal import Decimal
from itertools import groupby, zip_longest

import aiohttp

# Binance symbol to the same coin on Bitfinex, which quotes it in US dollars.
PAIRS = {"BTCUSDT": "tBTCUSD", "ETHUSDT": "tETHUSD", "SOLUSDT": "tSOLUSD", "XRPUSDT": "tXRPUSD"}

URL = "wss://api-pub.bitfinex.com/ws/2"
CHECKSUMS = 131072      # Bitfinex's flag: send a checksum of the best 25 orders a side
WINDOW = "250"          # the most orders Bitfinex sends
STALE = 15              # seconds without a book message before the numbers are withdrawn
NEAR = 1.5              # seconds between a trade and a book change that may belong together
LEVELS = 12             # price levels sent per side
BIGGEST = 12            # large orders sent
EVENTS = 60             # changes kept

BID, ASK = 1, -1
SIDE = {BID: "bid", ASK: "ask"}


def tiny(x, zeros=""):
    """A number as JavaScript writes it: 0.5, 3, 7e-8. Bitfinex signs its checksum over this text."""
    if x and abs(x) < 1e-6:
        digits, power = repr(x).split("e-")
        return f"{digits}e-{zeros}{int(power)}"
    return plain(x)


def plain(x):
    text = format(Decimal(repr(x)), "f")
    return text.rstrip("0").rstrip(".") if "." in text else text


def same(a, b):
    return math.isclose(a, b, rel_tol=1e-9, abs_tol=1e-9)


class Orders:
    """Every visible order of one Bitfinex pair, by its own id.

    A change is notable if its size is at least the 95th percentile of the orders visible then.
    "Near" means within NEAR seconds; a trade counts only at the same price, against the same side.
    added      A new id, at a better price than the end of the window has been lately.
    filled     A nearby trade has exactly the size that left (or, if nothing else left that price
               nearby, trades in a row add up to it), with a trade for every equal rival.
               A partly filled order gives one such event for the part that left.
    cancelled  The order left, and there was no nearby trade at all that could explain it.
    unknown    There was a nearby trade but the sizes do not settle it, or we had not been
               watching long enough to know.
    skipped    Orders at the end of the window, which come and go as the window moves, and
               orders whose owner changed the price or size.
    """

    def __init__(self, session, pair):
        self.session, self.pair = session, pair
        self.why = "Connecting to Bitfinex"
        self.seen = {}              # order id -> when we first saw it
        self.events = []
        self.heard = 0.0            # last book message, on a clock that never jumps
        self.now = 0                # the same moment in milliseconds
        self.fails = 0
        self.reset_trades()
        self.reset_book(self.why)

    def reset_trades(self):
        self.trade_chan, self.trades_from = None, math.inf
        self.trades = deque()       # (when, side that was resting, price, size)

    def reset_book(self, why):
        self.ready, self.why = False, why
        self.book_chan, self.book_from = None, math.inf
        self.orders = {}            # order id -> (side, price, size)
        self.ends = {BID: deque(), ASK: deque()}    # (when, worst visible price) after each change
        self.left = deque()         # every recent decrease
        self.waiting = deque()      # notable decreases not yet explained

    # ---- start and stay connected ------------------------------------------------

    async def run(self):
        while True:
            try:
                async with self.session.ws_connect(
                    URL, max_msg_size=0, timeout=aiohttp.ClientWSTimeout(ws_close=5)
                ) as ws:
                    self.reset_trades()
                    self.reset_book("Loading the Bitfinex order book")
                    self.book_heard = self.trades_heard = time.monotonic()
                    await ws.send_json({"event": "conf", "flags": CHECKSUMS})
                    await ws.send_json({"event": "subscribe", "channel": "trades", "symbol": self.pair})
                    await self.subscribe(ws)
                    while True:
                        msg = await asyncio.wait_for(ws.receive(), 20)
                        if msg.type != aiohttp.WSMsgType.TEXT:
                            raise ConnectionError("Bitfinex closed the connection")
                        await self.on_message(ws, json.loads(msg.data))
                        if time.monotonic() - min(self.book_heard, self.trades_heard) > 30:
                            raise ConnectionError("Bitfinex stopped sending part of the feed")
            except asyncio.CancelledError:
                raise
            except asyncio.TimeoutError:
                why = "No message from Bitfinex"
            except Exception as e:
                why = str(e) or type(e).__name__
            self.reset_trades()
            self.reset_book(why)
            self.fails += 1
            await asyncio.sleep(min(3 * self.fails, 30))    # Bitfinex limits new connections

    async def subscribe(self, ws):
        await ws.send_json({"event": "subscribe", "channel": "book", "prec": "R0",
                            "symbol": self.pair, "len": WINDOW})

    async def on_message(self, ws, d):
        now, ms = time.monotonic(), int(time.time() * 1000)
        if isinstance(d, dict):
            await self.on_event(ws, d)
            return
        chan, body = d[0], d[1]
        if chan == self.trade_chan:
            self.trades_heard = now
            if body == "te":
                _, _, amount, price = d[2][:4]
                # A positive amount means the taker bought, so a resting ask was hit.
                self.trades.append((now, ASK if amount > 0 else BID, price, abs(amount)))
            elif isinstance(body, list):        # trades from before we joined; not needed
                self.trades_from = now
        elif chan == self.book_chan:
            self.book_heard = self.heard = now
            self.now = ms
            if body == "cs":
                if self.ready and not self.matches(d[2]):
                    await self.reload(ws, chan)
            elif isinstance(body, list):
                if not self.ready:
                    self.on_snapshot(now, body)
                else:
                    for row in body if body and isinstance(body[0], list) else [body]:
                        self.on_order(now, ms, *row[:3])
        self.settle(now)

    async def on_event(self, ws, d):
        kind = d.get("event")
        if kind == "subscribed":
            if d.get("channel") == "trades":
                self.trade_chan = d["chanId"]
            elif d.get("channel") == "book":
                self.book_chan = d["chanId"]
        elif kind == "unsubscribed":
            await self.subscribe(ws)
        elif kind == "error":
            raise ConnectionError(f"Bitfinex refused: {d.get('msg')}")
        elif kind == "conf" and d.get("status") != "OK":
            raise ConnectionError("Bitfinex refused to send checksums")
        elif kind == "info":
            if d.get("code") == 20060 or (d.get("platform") or {}).get("status") == 0:
                raise ConnectionError("Bitfinex is in maintenance")
            if d.get("code") in (20051, 20061):
                raise ConnectionError("Bitfinex asked us to reconnect")

    # ---- the book ------------------------------------------------------------------

    def on_snapshot(self, now, rows):
        self.orders = {i: (BID if a > 0 else ASK, p, abs(a)) for i, p, a in (r[:3] for r in rows)}
        self.seen = {i: self.seen.get(i, now) for i in self.orders}
        self.ready, self.book_from = True, now
        self.mark_end(now, BID)
        self.mark_end(now, ASK)

    def on_order(self, now, ms, i, price, amount):
        old = self.orders.get(i)
        if price:
            side, size = BID if amount > 0 else ASK, abs(amount)
            self.orders[i] = (side, price, size)
            if old is None:
                self.seen[i] = now
                if (size >= self.notable() and not self.at_end(side, price, now - NEAR, now)
                        and all(gone[5] != i for gone in self.left)):
                    self.note(ms, "added", side, price, size)
            elif old[:2] == (side, price) and size < old[2]:
                self.on_decrease((now, ms, side, price, round(old[2] - size, 8), i))
            if old and old[0] != side:
                self.mark_end(now, old[0])
            self.mark_end(now, side)
        elif old:
            self.on_decrease((now, ms, *old, i))
            del self.orders[i], self.seen[i]
            self.mark_end(now, old[0])

    def on_decrease(self, gone):
        self.left.append(gone)
        if gone[4] >= self.notable():
            self.waiting.append(gone)

    def notable(self):
        sizes = sorted(o[2] for o in self.orders.values())
        return sizes[math.ceil(len(sizes) * 0.95) - 1]

    def mark_end(self, now, side):
        worst = min((side * p for s, p, _ in self.orders.values() if s == side), default=math.inf)
        ends = self.ends[side]
        if not ends or ends[-1][1] != worst:
            ends.append((now, worst))

    def at_end(self, side, price, start, stop):
        """Was this price at or past the end of the visible window at any time from start to stop?"""
        ends = self.ends[side]
        return any(side * price <= worst for k, (when, worst) in enumerate(ends)
                   if when <= stop and (k + 1 == len(ends) or ends[k + 1][0] >= start))

    def ranked(self, side):
        """One side, best price first. Within a price the lowest id, so the oldest order, is first."""
        return sorted(((i, p, q) for i, (s, p, q) in self.orders.items() if s == side),
                      key=lambda o: (-side * o[1], o[0]))

    def matches(self, checksum):
        best = []
        for bid, ask in zip_longest(self.ranked(BID)[:25], self.ranked(ASK)[:25]):
            best += [(bid[0], bid[2])] if bid else []
            best += [(ask[0], -ask[2])] if ask else []
        # Amounts under 0.000001 are written differently by different programs, and Bitfinex does
        # not say which way it uses. Any one that gives its checksum proves the book is right.
        for text in (tiny, plain, lambda x: tiny(x, "0")):
            line = ":".join(f"{i}:{text(q)}" for i, q in best)
            if zlib.crc32(line.encode()) == checksum & 0xFFFFFFFF:
                self.fails = 0
                return True
        return False

    async def reload(self, ws, chan):
        self.reset_book("The book did not match Bitfinex's checksum, loading it again")
        self.fails += 1
        if self.fails > 2:
            raise ConnectionError("The book keeps failing Bitfinex's checksum")
        await ws.send_json({"event": "unsubscribe", "chanId": chan})

    # ---- filled or cancelled ---------------------------------------------------------

    def note(self, ms, what, side, price, size):
        self.events.append([ms, what, SIDE[side], price, size])
        self.events.sort(key=lambda e: e[0])
        del self.events[:-EVENTS]

    def settle(self, now):
        """Explain decreases once every trade and rival that could matter has had time to arrive."""
        while self.waiting and now - self.waiting[0][0] > 2 * NEAR:
            gone = self.waiting.popleft()
            what = self.explain(gone)
            if what:
                self.note(gone[1], what, *gone[2:5])
        old = now - 4 * NEAR        # nothing still waiting can need anything older
        for recent in (self.trades, self.left):
            while recent and recent[0][0] < old:
                recent.popleft()
        for ends in self.ends.values():
            while len(ends) > 1 and ends[1][0] < old:
                ends.popleft()

    def explain(self, gone):
        when, _, side, price, size, i = gone
        watched = when - NEAR >= max(self.trades_from, self.book_from)
        sizes = [q for t, s, p, q in self.trades if s == side and same(p, price) and abs(t - when) <= NEAR]
        if sizes:
            rivals = [g[4] for g in self.left if g is not gone and g[2] == side and same(g[3], price)
                      and abs(g[0] - when) <= 2 * NEAR]
            equal = 1 + sum(same(q, size) for q in rivals)
            if watched and sum(same(q, size) for q in sizes) >= equal:
                return "filled"
            if watched and not rivals and any(same(sum(sizes[a:b]), size) for a in range(len(sizes))
                                              for b in range(a + 2, len(sizes) + 1)):
                return "filled"
            return "unknown"
        if i in self.orders or self.at_end(side, price, when - NEAR, when + NEAR):
            return None
        return "cancelled" if watched else "unknown"

    # ---- to the browser --------------------------------------------------------------

    def out(self):
        now = time.monotonic()
        if not self.ready:
            return {"live": False, "why": self.why}
        if now - self.heard > STALE:
            return {"live": False, "why": f"No message from Bitfinex for {STALE} seconds"}
        bids, asks = self.ranked(BID), self.ranked(ASK)
        if not bids or not asks:
            return {"live": False, "why": "Bitfinex sent an empty book"}
        if bids[0][1] >= asks[0][1]:
            return {"live": False, "why": "The Bitfinex book is changing"}
        big = sorted(self.orders.items(), key=lambda o: -o[1][2])[:BIGGEST]
        return {
            "live": True, "pair": self.pair, "now": self.now,
            "bids": self.levels(bids), "asks": self.levels(asks),
            "biggest": [[i, SIDE[s], p, q, round(now - self.seen[i], 1)] for i, (s, p, q) in big],
            "events": [list(e) for e in self.events],
        }

    def levels(self, ranked):
        rows = []
        for price, group in groupby(ranked, key=lambda o: o[1]):
            if len(rows) == LEVELS:
                break
            sizes = [q for _, _, q in group]
            rows.append([price, round(sum(sizes), 8), sizes])
        return rows
