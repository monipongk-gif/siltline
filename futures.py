"""Deribit perpetual futures for Siltline: BTC-PERPETUAL and ETH-PERPETUAL.

Every number comes from Deribit's free public feed, with no key. Nothing is simulated.
What Deribit has not sent is None, and lost trades are fetched again by sequence number.

Deribit counts these contracts in US dollars, so coin volume here is amount / price.
"""
import asyncio
import json
import sys
import time
from decimal import Decimal
from weakref import WeakKeyDictionary

import aiohttp

# A class needs its base when it is defined, so the import cannot wait until later. When you run
# "python siltline.py" that file is loaded as "__main__", and importing "siltline" would load a second
# copy, so use the running one. siltline.py must import this file below its own Market class.
_app = sys.modules.get("__main__")
if not (hasattr(_app, "Market") and hasattr(_app, "Bar")):
    import siltline as _app
Bar, Market = _app.Bar, _app.Market
BIG_USD, HISTORY, KEEP, MAX_GAP, MINUTE = _app.BIG_USD, _app.HISTORY, _app.KEEP, _app.MAX_GAP, _app.MINUTE

FUTURES = ["BTC-PERPETUAL", "ETH-PERPETUAL"]
REST = "https://www.deribit.com/api/v2/public/"
STREAM = "wss://www.deribit.com/ws/api/v2"

PAGE = 1000             # most trades Deribit returns in one answer
PACE = 0.1              # seconds between REST calls; Deribit gives no number for calls without a key
SILENCE = 20            # seconds without market data before we reconnect
TICKER_OLD = 15         # seconds after which mark, index and funding count as unknown
KEEP_LIQ = 1000         # newest liquidation trades kept in memory
RETRIES = (1, 2, 4, 8)  # seconds between requests for a trade that Deribit does not return


class DeribitError(RuntimeError):
    pass


# What can go wrong with one answer, including one that is not shaped as documented.
TROUBLE = (DeribitError, aiohttp.ClientError, asyncio.TimeoutError, KeyError, TypeError, ValueError)


def explain(e):
    return str(e) or type(e).__name__


class Rest:
    """Deribit REST calls. One is shared by all futures markets, so they share one speed limit."""

    shared = WeakKeyDictionary()

    def __init__(self, session):
        self.session = session
        self.slots = asyncio.Semaphore(4)
        self.next = 0.0

    @classmethod
    def of(cls, api):
        if api not in cls.shared:
            cls.shared[api] = cls(api.session)
        return cls.shared[api]

    async def get(self, method, **params):
        async with self.slots:
            while True:
                pause = self.next - time.monotonic()
                if pause <= 0:
                    break
                await asyncio.sleep(pause)
            self.next = time.monotonic() + PACE
            async with self.session.get(REST + method, params=params, timeout=aiohttp.ClientTimeout(total=20)) as r:
                try:
                    body = await r.json(content_type=None)
                except ValueError:
                    body = None
                error = body.get("error") if isinstance(body, dict) else None
                if r.status == 429 or (error and error.get("code") == 10028):
                    wait = r.headers.get("Retry-After", "")
                    self.next = time.monotonic() + (float(wait) if wait.isdigit() else 10)
                    raise DeribitError("Deribit asked us to slow down")
                if error:
                    raise DeribitError(f"Deribit answered {error.get('message')} ({error.get('code')})")
                if r.status != 200 or not isinstance(body, dict) or "result" not in body:
                    raise DeribitError(f"Deribit answered {r.status}")
                return body["result"]


class FuturesBar(Bar):
    """A minute that also keeps its exact dollar volume, to compare with Deribit's candle."""

    __slots__ = ("usd", "n", "again", "blocks")

    def __init__(self, m):
        super().__init__(m)
        self.usd = 0.0
        self.n = 0
        self.again = 0.0
        self.blocks = []        # deals agreed privately: listed, but never part of the candle

    def out(self):
        return {**super().out(), "blk": self.blocks}


class FuturesMarket(Market):
    limited = False

    def __init__(self, api, symbol, board):
        self.rest = None
        self.ws = None
        self.tasks = set()
        self.new_liq = []
        self.ticker, self.ticker_at = {}, 0.0
        self.catch_task = self.book_task = None
        self.book_ready = asyncio.Event()
        self.calls = 0
        super().__init__(api, symbol, board)

    def reset_trades(self):
        super().reset_trades()
        self.missing = set()        # sequence numbers we know exist and have not received
        self.held = set()           # those Deribit's own history does not show either
        self.full_from = None       # oldest minute that is completely loaded
        self.liq = {}

    def spawn(self, work):
        task = asyncio.create_task(work)
        self.tasks.add(task)
        task.add_done_callback(self.tasks.discard)
        return task

    # ---- start and stay connected ------------------------------------------------

    async def run(self):
        self.rest = Rest.of(self.api)
        try:
            await self.learn()
            for c in list(self.clients):
                self.offer(c, self.snapshot())
            self.spawn(self.check_loop())
            self.spawn(self.publish_loop())
            self.spawn(self.perp_loop())
            self.fails = 0
            while True:
                try:
                    await self.listen()
                except asyncio.CancelledError:
                    raise
                except asyncio.TimeoutError:
                    self.error = "Deribit did not answer in time"
                except Exception as e:
                    self.error = explain(e)
                self.fails += 1
                await asyncio.sleep(min(2 ** (self.fails - 1), 30))
        finally:
            for t in list(self.tasks):
                t.cancel()

    async def learn(self):
        """Read the price step and check that amounts are in dollars, as all the sums here assume."""
        fails = 0
        while self.tick is None:
            try:
                info = await self.rest.get("get_instrument", instrument_name=self.symbol)
                if (info.get("instrument_type"), info.get("quote_currency"), info.get("settlement_period")) != (
                        "reversed", "USD", "perpetual"):
                    raise DeribitError(f"{self.symbol} is not a perpetual future counted in US dollars")
                price = (await self.rest.get("ticker", instrument_name=self.symbol))["mark_price"]
                tick = Decimal(str(info["tick_size"])).normalize()
                self.digits = max(0, -tick.as_tuple().exponent)
                self.per_unit = float(1 / tick)
                self.row = max(1, round(_app.nice(price * 2e-5) * self.per_unit))
                self.heat_row = max(1, round(_app.nice(price * 1e-4) * self.per_unit))
                self.tick = float(tick)
                self.error = ""
            except Exception as e:
                fails += 1
                self.error = f"Cannot reach Deribit: {explain(e)}"
                await asyncio.sleep(min(3 * fails, 30))

    async def ask(self, method, **params):
        self.calls += 1
        await self.ws.send_json({"jsonrpc": "2.0", "id": self.calls, "method": "public/" + method, "params": params})
        return self.calls

    async def listen(self):
        """One connection, from start to end. Always leaves by raising an error."""
        names = [f"{kind}.{self.symbol}.100ms" for kind in ("trades", "book", "ticker")]
        try:
            async with self.api.session.ws_connect(
                    STREAM, max_msg_size=0, timeout=aiohttp.ClientWSTimeout(ws_close=5)) as ws:
                self.ws, last = ws, time.monotonic()
                await self.ask("set_heartbeat", interval=15)
                joined = await self.ask("subscribe", channels=names)
                while True:
                    left = SILENCE - (time.monotonic() - last)
                    if left <= 0:
                        raise ConnectionError(f"Deribit sent no market data for {SILENCE} seconds")
                    try:
                        msg = await asyncio.wait_for(ws.receive(), left)
                    except asyncio.TimeoutError:
                        continue
                    if msg.type != aiohttp.WSMsgType.TEXT:
                        raise ConnectionError("Deribit closed the connection")
                    d = json.loads(msg.data)
                    if d.get("error"):
                        e = d["error"]
                        raise DeribitError(f"Deribit answered {e.get('message')} ({e.get('code')})")
                    params = d.get("params") or {}
                    if d.get("id") == joined:
                        refused = set(names) - set(d.get("result") or [])
                        if refused:
                            raise DeribitError("Deribit refused " + ", ".join(sorted(refused)))
                        if self.last_id is not None:
                            self.catch_task = self.spawn(self.catch_up(self.epoch))
                    elif d.get("method") == "heartbeat":
                        if params.get("type") == "test_request":
                            await self.ask("test")
                    elif d.get("method") == "subscription" and params.get("channel") in names:
                        kind, data = params["channel"].partition(".")[0], params["data"]
                        if kind == "trades":
                            # A list, in order. Delayed block trades can come with an older number.
                            for t in sorted(data if isinstance(data, list) else [data], key=lambda t: t["trade_seq"]):
                                self.on_trade(t)
                        elif kind == "book":
                            self.on_depth(data)
                        else:
                            self.on_ticker(data)
                        last = self.heard = time.monotonic()
                        if not self.connected:
                            self.connected, self.error, self.fails = True, "", 0
        finally:
            self.connected, self.ws = False, None
            self.ticker = {}
            for t in (self.catch_task, self.book_task):
                if t:
                    t.cancel()
            self.catch_task = self.book_task = None
            self.drop_book()

    # ---- trades --------------------------------------------------------------------

    def bar_for(self, t):
        m = t["timestamp"] // MINUTE
        if m not in self.bars:
            self.bars[m] = FuturesBar(m)
            newest = max(self.bars)
            for old in [k for k in self.bars if k <= newest - KEEP]:
                del self.bars[old]
        self.dirty.add(m)
        return self.bars.get(m)     # None when the minute is older than we keep

    def put(self, bar, t):
        usd, ticks = float(t["amount"]), self.ticks(t["price"])
        if t.get("block_trade_id"):
            # Block trades never touched the order book, and Deribit leaves them out of its candles.
            bar.blocks.append((ticks, round(usd / t["price"], 8), int(t["direction"] == "buy"), t["timestamp"], round(usd)))
            bar.n += 1
            return
        bar.add(t["trade_seq"], ticks, usd / t["price"], t["direction"] == "buy", t["timestamp"],
                ticks // self.row, usd)
        bar.usd += usd
        bar.n += 1

    def row_of(self, t):
        usd = float(t["amount"])
        return [t["trade_seq"], t["timestamp"], self.ticks(t["price"]), round(usd / t["price"], 8),
                int(t["direction"] == "buy"), int(usd) if usd.is_integer() else usd]

    def note_liq(self, t):
        seq, code = t["trade_seq"], t.get("liquidation")
        if not code or code == "none" or seq in self.liq:
            return
        self.liq[seq] = self.row_of(t) + [code]
        if len(self.liq) > KEEP_LIQ:
            del self.liq[min(self.liq)]
        if seq in self.liq:
            self.new_liq.append(self.liq[seq])

    def on_trade(self, t):
        seq = t["trade_seq"]
        self.now = max(self.now, t["timestamp"])
        if self.last_id is None:
            self.spawn(self.load_history(seq, t["timestamp"], self.epoch))
        elif seq <= self.last_id:
            if seq not in self.missing:         # already counted
                return
            self.take(t)
            if t["timestamp"] > self.now - 2000:
                self.show(t)
            return
        elif seq > self.last_id + 1:
            self.expect(seq - 1)
            if self.last_id is None:            # too much was missed, so everything starts again
                self.spawn(self.load_history(seq, t["timestamp"], self.epoch))
        self.last_id = seq
        if not t.get("block_trade_id"):
            self.detector.trade(t["timestamp"], self.ticks(t["price"]), t["amount"] / t["price"], t["direction"] == "buy", float(t["amount"]))
        bar = self.bar_for(t)
        if bar:
            self.put(bar, t)
        self.note_liq(t)
        self.show(t)

    def show(self, t):
        """The live streaks and the big-trade list show trades as they happen, never old ones."""
        row = self.row_of(t)
        block = int(bool(t.get("block_trade_id")))
        self.flow.append([round(row[5], 2), row[4], row[2], row[1], block])
        if row[5] >= BIG_USD and not block:
            self.tape.append(row)
            self.new_tape.append(row)

    def take(self, t):
        """Count a trade that was missing. Each one leaves the missing list once, so never twice."""
        if t["trade_seq"] not in self.missing:
            return
        self.missing.discard(t["trade_seq"])
        self.held.discard(t["trade_seq"])
        self.now = max(self.now, t["timestamp"])
        bar = self.bar_for(t)
        if bar:
            self.put(bar, t)
            bar.big.sort(key=lambda b: b[3])
            bar.state = bar.tries = 0           # changed, so it must be checked again
        self.note_liq(t)

    def expect(self, upto):
        """Deribit has trades up to this number: fetch the ones we have not received."""
        first = self.last_id + 1
        if upto < first:
            return
        self.detector.reset()                   # never judge from incomplete data
        if upto - first + 1 > MAX_GAP:
            self.reset_trades()
            for c in list(self.clients):
                self.offer(c, self.snapshot())
            return
        self.missing.update(range(first, upto + 1))
        self.last_id = upto
        self.spawn(self.fill_gap(first, upto, self.epoch))

    async def catch_up(self, epoch):
        """After a reconnect, find out what was missed without waiting for the next trade."""
        self.gaps += 1                          # until then, finished minutes may be incomplete
        try:
            while epoch == self.epoch:
                try:
                    newest = (await self.rest.get("get_last_trades_by_instrument", instrument_name=self.symbol,
                                                  count=1, sorting="desc"))["trades"]
                    if epoch == self.epoch and newest:
                        self.expect(newest[0]["trade_seq"])
                    return
                except TROUBLE:
                    await asyncio.sleep(2)
        finally:
            if epoch == self.epoch:
                self.gaps -= 1

    async def fetch(self, first, last, epoch):
        """Trades by exact sequence number, both ends included, at most PAGE of them."""
        wait = 1
        while epoch == self.epoch:
            try:
                page = await self.rest.get("get_last_trades_by_instrument", instrument_name=self.symbol,
                                           start_seq=first, end_seq=last, count=PAGE, sorting="asc")
                return sorted((t for t in page["trades"] if first <= t["trade_seq"] <= last),
                              key=lambda t: t["trade_seq"])
            except TROUBLE:
                await asyncio.sleep(wait)
                wait = min(wait * 2, 30)
        return []

    async def fill_gap(self, first, last, epoch):
        """Fetch missed trades. Numbers that Deribit does not return stay on the missing list."""
        self.gaps += 1
        counted, tries, wanted = True, 0, set(range(first, last + 1))
        try:
            while tries < len(RETRIES) + KEEP:
                wanted &= self.missing
                while wanted and epoch == self.epoch:
                    start = min(wanted)
                    for t in await self.fetch(start, min(start + PAGE - 1, last), epoch):
                        if epoch == self.epoch:
                            self.take(t)
                    wanted = {s for s in wanted if s >= start + PAGE}
                wanted = self.missing.intersection(range(first, last + 1))
                if not wanted or epoch != self.epoch:
                    return
                if tries == len(RETRIES):
                    # Deribit publishes some block trades late. Say so in the status and look each minute.
                    self.held |= wanted
                    self.gaps, counted = self.gaps - 1, False
                await asyncio.sleep(RETRIES[tries] if tries < len(RETRIES) else 60)
                tries += 1
        finally:
            if counted and epoch == self.epoch:
                self.gaps -= 1

    async def load_history(self, first_live, when, epoch):
        """The last HISTORY minutes, newest first. A minute is shown only once it is complete."""
        m = when // MINUTE
        start, low = (m - HISTORY + 1) * MINUTE, None
        for wait in RETRIES + (0,):
            while epoch == self.epoch:
                try:
                    page = await self.rest.get("get_last_trades_by_instrument_and_time", instrument_name=self.symbol,
                                               start_timestamp=start, end_timestamp=when, count=1, sorting="asc")
                    break
                except TROUBLE:
                    await asyncio.sleep(2)
            if epoch != self.epoch:
                return
            if page["trades"]:
                low = page["trades"][0]["trade_seq"]
                break
            await asyncio.sleep(wait)
        parts, waiting = [], {}
        if low is not None and low < first_live:
            self.missing.update(range(low, first_live))
            parts = [(max(low, b - PAGE + 1), b) for b in range(first_live - 1, low - 1, -PAGE)]

        def finish(minutes):
            for k in sorted(minutes, reverse=True):
                for t in sorted(waiting.pop(k), key=lambda t: t["trade_seq"]):
                    self.take(t)
                self.full_from = min(self.full_from or k, k)
                self.loaded = min(max(self.loaded, m - k), HISTORY - 2)

        for i in range(0, len(parts), 4):
            pages = await asyncio.gather(*(self.fetch(a, b, epoch) for a, b in parts[i:i + 4]))
            if epoch != self.epoch:
                return
            for trades in pages:
                for t in trades:
                    waiting.setdefault(t["timestamp"] // MINUTE, []).append(t)
                if trades:
                    finish([k for k in waiting if k > trades[0]["timestamp"] // MINUTE])
        finish(list(waiting))
        self.full_from = min(self.full_from or m, m)
        for a, b in parts:
            if not self.missing.isdisjoint(range(a, b + 1)):
                self.spawn(self.fill_gap(a, b, epoch))
        self.ready, self.loaded = True, HISTORY - 1

    # ---- comparing with Deribit's own candles ----------------------------------------

    async def fetch_minute(self, m, before=None):
        """Rebuild one minute from Deribit's trade history. Returns the bar and its trades."""
        bar, trades, end = FuturesBar(m), [], (m + 1) * MINUTE - 1
        page = await self.rest.get("get_last_trades_by_instrument_and_time", instrument_name=self.symbol,
                                   start_timestamp=m * MINUTE, end_timestamp=end, count=PAGE, sorting="asc")
        while True:
            new = sorted((t for t in page["trades"] if m * MINUTE <= t["timestamp"] <= end),
                         key=lambda t: t["trade_seq"])
            for t in new:
                self.put(bar, t)
            trades += new
            if not page["has_more"] or not new or len(new) < len(page["trades"]):
                return bar, trades
            page = await self.rest.get("get_last_trades_by_instrument", instrument_name=self.symbol,
                                       start_seq=new[-1]["trade_seq"] + 1, count=PAGE, sorting="asc")

    async def check_loop(self):
        """Compare every finished minute with the official Deribit candle."""
        while True:
            await asyncio.sleep(2)
            try:
                await self.check()
            except TROUBLE:
                await asyncio.sleep(3)
            except Exception as e:
                self.error = f"Internal error: {e!r}"

    def can_check(self, epoch):
        return epoch == self.epoch and self.ready and not self.gaps and self.connected

    async def check(self):
        epoch, clock = self.epoch, time.monotonic()
        if not self.can_check(epoch):
            return
        due = sorted(m for m, b in self.bars.items() if not b.state and m >= self.full_from
                     and (m + 1) * MINUTE + 2500 < self.now and b.again <= clock)
        if not due:
            return
        seen = {m: self.bars[m].n for m in due}
        c = await self.rest.get("get_tradingview_chart_data", instrument_name=self.symbol, resolution="1",
                                start_timestamp=due[0] * MINUTE, end_timestamp=due[-1] * MINUTE)
        if c.get("status") != "ok":
            return
        official = dict(zip((ms // MINUTE for ms in c["ticks"]),
                            zip(c["open"], c["high"], c["low"], c["close"], c["volume"], c["cost"])))
        for m in due:
            if not self.can_check(epoch):
                return
            bar, k = self.bars.get(m), official.get(m)
            if bar is None or k is None or bar.n != seen[m]:
                continue
            if bar.first is None and not k[5]:
                bar.state = 1                   # only block trades in this minute
                continue
            if not self.same(bar, k):
                # Do not guess: rebuild the minute from the trade history and test again.
                fresh, trades = await self.fetch_minute(m)
                if not self.can_check(epoch) or self.bars.get(m) is not bar or bar.n != seen[m]:
                    continue
                if not trades or trades[-1]["trade_seq"] > self.last_id:
                    continue
                tries, good = bar.tries + 1, self.same(fresh, k)
                if good or fresh.n > bar.n:
                    for t in trades:
                        self.missing.discard(t["trade_seq"])
                        self.held.discard(t["trade_seq"])
                        self.note_liq(t)
                    self.bars[m] = bar = fresh
                if not good:
                    # The candle can be a little late, so wait longer each time before calling it wrong.
                    bar.tries, bar.again = tries, time.monotonic() + 5 * tries
                    bar.state = 2 if tries >= 3 else 0
                    if bar.state == 2:
                        print(f"{self.symbol} minute {m} differs: ours {[bar.o, bar.h, bar.l, bar.c, bar.v, bar.usd, bar.n]}, "
                              f"official {k}, trades {[[t['trade_seq'], t['timestamp'] % MINUTE, t['price'], t['amount'], t.get('block_trade_id'), t.get('combo_id')] for t in trades][-60:]}", flush=True)
                    self.dirty.add(m)
                    continue
            bar.state = 1
            self.dirty.add(m)

    def same(self, b, k):
        # Open, high, low, close and dollars ("cost") must be equal. Coins ("volume") come rounded to six
        # decimals. Deribit's candle has no bought/sold split, so that part cannot be compared.
        return ([b.o, b.h, b.l, b.c] == [self.ticks(x) for x in k[:4]]
                and abs(b.usd - k[5]) < 0.01 and abs(b.v - k[4]) <= 1e-6 * max(1.0, k[4]))

    # ---- order book: a full snapshot, then changes linked by change_id -----------------

    def drop_book(self):
        super().drop_book()
        self.bids, self.asks = {}, {}
        self.book_ready.clear()
        if self.ws is not None and not (self.book_task and not self.book_task.done()):
            self.book_task = self.spawn(self.rebook(self.ws))

    def start_sync(self, first=None):
        """Deribit sends every price level, so the book never needs to be widened."""
        self.last_sync = time.monotonic()

    async def rebook(self, ws):
        """Leave and join the book channel again, which makes Deribit send a new snapshot."""
        channel, wait = [f"book.{self.symbol}.100ms"], 1
        while self.ws is ws and not ws.closed and not self.synced:
            try:
                await self.ask("unsubscribe", channels=channel)
                await self.ask("subscribe", channels=channel)
            except (ConnectionError, RuntimeError, aiohttp.ClientError):
                return                          # the connection is gone; listen() starts a new one
            # Never faster than once a second, because Deribit limits subscriptions.
            await asyncio.sleep(wait)
            if not self.synced:
                try:
                    await asyncio.wait_for(self.book_ready.wait(), 5)
                except asyncio.TimeoutError:
                    pass
            wait = min(wait * 2, 30)

    def on_depth(self, e):
        self.now = max(self.now, e["timestamp"])
        self.book_heard = time.monotonic()
        if e.get("type") == "snapshot":
            self.detector.reset()
            self.bids, self.asks = {}, {}
        elif not self.synced:
            return                              # changes are useless until the snapshot arrives
        elif e.get("prev_change_id") != self.book_id:       # an update was missed
            self.drop_book()
            return
        for side, changes in ((self.bids, e["bids"]), (self.asks, e["asks"])):
            for action, price, amount in changes:
                if action == "delete":
                    side.pop(self.ticks(price), None)
                else:
                    side[self.ticks(price)] = amount / price
        self.book_id, self.synced = e["change_id"], True
        self.book_ready.set()
        self.detector.book(e["timestamp"], self.bids, self.asks)

    # ---- mark, index, funding and open interest ----------------------------------------

    def on_ticker(self, d):
        self.now = max(self.now, d["timestamp"])
        self.ticker, self.ticker_at = d, time.monotonic()

    def perp(self):
        """None means Deribit has not sent it, or not recently enough to call it current."""
        d = self.ticker if time.monotonic() - self.ticker_at < TICKER_OLD else {}
        return {"mark": d.get("mark_price"), "index": d.get("index_price"),
                "funding_8h": d.get("funding_8h"), "open_interest": d.get("open_interest")}

    # ---- to the browser --------------------------------------------------------------

    def status(self):
        s = super().status()
        state = self.ticker.get("state")
        if not s["err"] and state and state != "open":
            s["err"] = f"Deribit reports {self.symbol} as {state}"
        s["held"] = len(self.held)
        return s

    def snapshot(self):
        s = super().snapshot()
        if s["k"] == "all":
            s["perp"], s["liq"] = self.perp(), [self.liq[k] for k in sorted(self.liq)]
        return s

    async def perp_loop(self):
        beat = 0
        while True:
            await asyncio.sleep(0.2)
            beat += 1
            msg = {"k": "new"}
            if self.new_liq:
                msg["liq"], self.new_liq = self.new_liq, []
            if beat % 5 == 0:
                msg["perp"] = self.perp()
            if len(msg) > 1:
                msg["s"] = self.status()
                for c in list(self.clients):
                    self.offer(c, msg)
