"""Two order flow patterns, worked out only from the live trades and book updates passed in.

Binance does not publish who placed an order or why. Both patterns are inferences,
so every finding carries the numbers it was based on:

  refill   One price kept showing size again after everything visible there had been traded.
           It may be one hidden (iceberg) order, or several traders who keep re-quoting.
  burst    Price broke a recent high or low on sudden, one-sided market orders.
           It may be stop orders being triggered, or simply eager buyers or sellers.

No input or output happens here, and nothing is random. Times are Binance's own milliseconds:
the trade time "T" for trades and the event time "E" for book updates.
"""
import math
from collections import deque

# ---- shared ----
LOOKBACK_MS = 600_000       # 10 min: the "recent" high, low and normal pace; also the wait before any finding
BUCKET_MS = 5_000           # normal pace is measured in 5 s steps, the same length as the burst window
SILENCE_MS = 30_000         # no event at all for this long means the feed had a hole, so start again
MERGE_MS = 60_000           # the same thing again within a minute is one event, not two
KEEP_FINDINGS = 100         # memory limit; older findings are dropped

# ---- refill ----
CYCLE_MS = 1_000            # all visible size must trade within 1 s; an ordinary queue turns over more slowly
REFILL_BACK = 0.5           # then at least half of that size must be showing again, not just a leftover
MIN_REFILLS = 4             # once or twice is chance or timing between the two streams; four at one price is a pattern
MIN_RATIO = 5.0             # total traded against the most ever shown there; "clearly exceeds"
REFILL_MIN_PACE = 1.0       # must be worth 1 s of the whole market's normal volume, so dust-sized orders are ignored
IDLE_MS = 10_000            # a price not traded for 10 s starts from zero
MAX_LEVELS = 2_000          # memory limit on prices being followed

# ---- burst ----
WINDOW_MS = 5_000           # volume is summed over the last 5 s; triggered stops arrive within seconds
LEVEL_AGE_MS = 30_000       # the high or low must be 30 s old, or a steady trend would "break" one every second
TIMES_NORMAL = 6.0          # one-sided volume against the normal 5 s; a judgement, to be tuned on live data
BUSIER_THAN = 0.98          # and more than 98% of the earlier 5 s steps; not 100%, or one freak trade hides the next run
ONE_SIDED = 0.75            # share of the window's volume on the breaking side; balanced trade is not a run
SPEED_TIMES = 3.0           # price must travel 3 times a normal 5 s range, so absorbed volume does not count
MIN_MOVE_TICKS = 2          # one tick is only the bounce between bid and ask
FEW_ORDERS = 3              # trades in the same millisecond count as one order; look at the three largest
FEW_ORDERS_SHARE = 0.5      # if those three made over half the volume, it was a few big orders, not a run
CHECK_MS = 100              # look for a burst at most ten times a second, to save work
FADE = 0.5                  # the burst is over once volume falls under half of the trigger level
MAX_BURST_MS = 30_000       # longer than this is a trend, so stop adding to the finding
RETURN_MS = 60_000          # how long to watch whether price comes back past the level


class Level:
    """One price that is being traded into, on one side of the book."""

    __slots__ = ("ticks", "buy", "price", "shown", "now", "next", "last", "unsure",
                 "cycle", "cycle_max", "cycle_start", "traded", "max_shown", "refills", "refilled", "since", "found", "base")

    def __init__(self, ticks, buy, price, ms):
        self.ticks, self.buy, self.price = ticks, buy, price    # buy: the resting side is a bid
        self.shown = (0.0, 0.0, 0.0)        # size shown in the last three book updates
        self.now = self.next = 0.0          # volume traded before the latest update, and after it
        self.last = self.since = self.refilled = ms     # last trade, first refill cycle, latest refill
        self.unsure = False                 # the size before the first trade is not known
        self.cycle = self.cycle_max = 0.0   # volume traded, and most size shown, since the last refill
        self.cycle_start = None
        self.traded = self.max_shown = 0.0  # totals over the completed refills only
        self.refills = 0
        self.found, self.base = None, (0.0, 0)


class Detector:
    def __init__(self):
        self.findings = deque()
        self.changed = set()
        self.count = 0
        self.reset()

    def reset(self):
        """Forget all measurements, because events were missed. Past findings stay in the list.

        A burst still being watched keeps "returned": None, because we can no longer know.
        """
        self.start = self.clock = None
        # refill
        self.bids = self.asks = None
        self.book_ms = 0
        self.levels, self.hot = {}, {}
        # burst
        self.window = deque()               # one entry per millisecond: ms, sell usd, buy usd, sells, buys, first, high, low
        self.sums = [0.0, 0.0]              # sell and buy usd inside the window
        self.buckets = deque(maxlen=LOOKBACK_MS // BUCKET_MS)
        self.slot = None
        self.bucket = [0.0, 0.0, None, None]    # sell usd, buy usd, high, low
        self.price = None
        self.high = self.low = None         # the established high and low
        self.normal = 0.0                   # usual usd per side per 5 s
        self.busy = [0.0, 0.0]              # a very busy 5 s, per side (see BUSIER_THAN)
        self.range = 0.0                    # usual high-low distance per 5 s
        self.checked = 0
        self.growing = None                 # the burst still going on: [finding, buy, usd, trades, start]
        self.last_burst = [None, None]      # latest sell and buy burst: (finding, end)
        self.watch = []

    # ---- input ---------------------------------------------------------------------------

    def trade(self, ms, ticks, qty, buy, usd):
        """One aggregate trade. buy is True when the buyer was the aggressor."""
        buy = 1 if buy else 0
        if self.clock is None or ms > self.clock:
            self.advance(ms)
        now = self.clock

        # The size resting at this price, for refills. A buyer trades into the asks.
        side = self.asks if buy else self.bids
        if side is not None:
            key = ticks * 2 + buy
            level = self.levels.get(key)
            if level is None or now - level.last > IDLE_MS:
                level = self.levels[key] = Level(ticks, not buy, usd / qty if qty else 0.0, ms)
                if len(self.levels) > MAX_LEVELS:
                    old = next(iter(self.levels))
                    del self.levels[old]
                    self.hot.pop(old, None)
                self.hot.pop(key, None)
            if key not in self.hot:
                size = side.get(ticks, 0.0)
                level.shown = (size, size, size)
                # Trades older than the latest book update may already be taken off the size we see.
                level.unsure = ms <= self.book_ms
                self.hot[key] = level
            if ms <= self.book_ms:
                level.now += qty
            else:
                level.next += qty
            level.last = now

        # Volume and price, for bursts.
        w = self.window
        if w and ms <= w[-1][0]:
            e = w[-1]
            if ticks > e[6]:
                e[6] = ticks
            elif ticks < e[7]:
                e[7] = ticks
        else:
            e = [ms, 0.0, 0.0, 0, 0, ticks, ticks, ticks]
            w.append(e)
        e[1 + buy] += usd
        e[3 + buy] += 1
        self.sums[buy] += usd
        b = self.bucket
        b[buy] += usd
        if b[2] is None:
            b[2] = b[3] = ticks
        elif ticks > b[2]:
            b[2] = ticks
        elif ticks < b[3]:
            b[3] = ticks
        self.price = ticks
        g = self.growing
        if g and g[1] == buy:
            g[2] += usd
            g[3] += 1
        if self.watch:
            self.watch_return(ms, ticks)

    def book(self, ms, bids, asks, best_bid=None, best_ask=None):
        """The book after one applied update. The dicts are kept by reference and never scanned.

        best_bid and best_ask are accepted but not needed.
        """
        if self.clock is None or ms > self.clock:
            self.advance(ms)
        self.bids, self.asks = bids, asks
        self.book_ms = max(self.book_ms, ms)
        cold = []
        for key, level in self.hot.items():
            size = (bids if level.buy else asks).get(level.ticks, 0.0)
            if level.now or level.cycle_start is not None:
                self.settle(level, size, ms)
            level.shown = (level.shown[1], level.shown[2], size)
            level.now, level.next = level.next, 0.0
            if not level.now and level.cycle_start is None and ms - level.last > CYCLE_MS:
                cold.append(key)
        for key in cold:
            del self.hot[key]
        if self.watch:
            self.watch_return(self.clock, None)

    # ---- output --------------------------------------------------------------------------

    def ready(self):
        return self.start is not None and self.clock - self.start >= LOOKBACK_MS

    def out(self):
        """State and recent findings, oldest first. "needs" is seconds of live data still missing."""
        done = self.ready()
        passed = 0 if self.start is None else self.clock - self.start
        return {"ready": done, "needs": 0 if done else math.ceil((LOOKBACK_MS - passed) / 1000),
                "findings": [dict(f) for f in self.findings]}

    def new(self):
        """Findings created or changed since the last call. A known "id" replaces the earlier version."""
        if not self.changed:
            return []
        found = [dict(f) for f in self.findings if f["id"] in self.changed]
        self.changed.clear()
        return found

    def add(self, finding):
        self.count += 1
        finding["id"] = self.count
        self.findings.append(finding)
        self.changed.add(self.count)
        if len(self.findings) > KEEP_FINDINGS:
            self.changed.discard(self.findings.popleft()["id"])
        return finding

    def touch(self, finding):
        if self.findings and finding["id"] >= self.findings[0]["id"]:
            self.changed.add(finding["id"])

    # ---- time ----------------------------------------------------------------------------

    def advance(self, ms):
        if self.clock is not None and ms - self.clock > SILENCE_MS:
            self.reset()
        if self.start is None:
            self.start = self.checked = ms
            self.slot = ms // BUCKET_MS
        elif ms - self.checked >= CHECK_MS:
            # Everything up to the previous event is complete, so judge that before moving on.
            self.checked = ms
            self.check_burst(self.clock)
        self.clock = ms
        w, sums = self.window, self.sums
        while w and w[0][0] <= ms - WINDOW_MS:
            e = w.popleft()
            sums[0] -= e[1]
            sums[1] -= e[2]
        if not w:
            sums[0] = sums[1] = 0.0         # also clears rounding drift
        slot = ms // BUCKET_MS
        if slot != self.slot:
            while self.slot < slot:         # at most a few steps, a longer silence resets
                self.buckets.append(self.bucket)
                self.slot += 1
                self.bucket = [0.0, 0.0, self.price, self.price]
            self.measure()
            for key in [k for k, v in self.levels.items() if ms - v.last > IDLE_MS and k not in self.hot]:
                del self.levels[key]
            sums[0] = sum(e[1] for e in w)
            sums[1] = sum(e[2] for e in w)

    def measure(self):
        """What is normal, from buckets older than LEVEL_AGE_MS. Runs once per bucket."""
        old = list(self.buckets)[:-(LEVEL_AGE_MS // BUCKET_MS)]
        traded = [b for b in old if b[2] is not None]
        if not traded:
            return
        self.high = max(b[2] for b in traded)
        self.low = min(b[3] for b in traded)
        self.normal = sum(b[0] + b[1] for b in old) / len(old) / 2
        rank = min(len(old) - 1, int(len(old) * BUSIER_THAN))
        self.busy = [sorted(b[side] for b in old)[rank] for side in (0, 1)]
        self.range = sum(b[2] - b[3] for b in traded) / len(old)

    # ---- refill --------------------------------------------------------------------------

    def settle(self, level, size, ms):
        """Judge the previous book update, now that the next one confirms it.

        The most size seen in the updates around it counts as visible, so a trade that
        arrives a little before or after its own book update cannot look like a refill.
        """
        before, prior, then = level.shown
        if level.now:
            if level.cycle_start is None:
                level.cycle_start, level.cycle, level.cycle_max = ms, 0.0, 0.0
                if level.refills and ms - level.refilled > IDLE_MS:
                    self.forget(level)      # too long since the last refill to be the same story
                if not level.refills:
                    level.since = ms
            level.cycle += level.now
        level.cycle_max = max(level.cycle_max, before, prior, then, size)
        if not then and not size:           # the price really is empty: this order is finished
            self.forget(level)
            level.cycle_start = None
        elif level.cycle >= level.cycle_max and then and size >= REFILL_BACK * level.cycle_max:
            if level.unsure:
                level.unsure = False        # not counted: the size before it is not known
            else:
                level.refills += 1
                level.traded += level.cycle
                level.max_shown = max(level.max_shown, level.cycle_max)
                level.refilled = ms
                self.report(level, ms)
            level.cycle_start = None
        elif ms - level.cycle_start > CYCLE_MS:
            level.cycle_start = None        # too slow: an ordinary queue
            level.unsure = False

    def forget(self, level):
        level.traded = level.max_shown = 0.0
        level.refills, level.found, level.base = 0, None, (0.0, 0)

    def report(self, level, ms):
        f = level.found
        if f is None:
            if (not self.ready() or level.refills < MIN_REFILLS or level.traded < MIN_RATIO * level.max_shown
                    or level.traded * level.price < REFILL_MIN_PACE * self.normal * 2 * 1000 / BUCKET_MS):
                return
            side = "buy" if level.buy else "sell"
            for old in reversed(self.findings):
                if (old["kind"] == "refill" and old["ticks"] == level.ticks and old["side"] == side
                        and 0 <= ms - old["last_ms"] <= MERGE_MS):
                    f, level.base = old, (old["traded"], old["refills"])
                    break
            else:
                f, level.base = self.add({"kind": "refill", "ms": ms, "since_ms": level.since, "ticks": level.ticks,
                                          "side": side, "max_shown": 0.0}), (0.0, 0)
            level.found = f
        f["last_ms"] = ms
        f["traded"] = round(level.base[0] + level.traded, 8)
        f["max_shown"] = max(f["max_shown"], level.max_shown)
        f["refills"] = level.base[1] + level.refills
        f["usd"] = round(f["traded"] * level.price)
        self.touch(f)

    # ---- burst ---------------------------------------------------------------------------

    def check_burst(self, now):
        g = self.growing
        if g:
            f, buy, usd, trades, start = g
            if self.sums[buy] < FADE * TIMES_NORMAL * self.normal or now - start > MAX_BURST_MS:
                self.growing = None
            elif trades != f["trades"]:
                self.update(f, buy, usd, trades, now)
            return
        if self.high is None or self.price is None or not self.normal or not self.ready():
            return
        if self.price > self.high:
            buy, level = 1, self.high
        elif self.price < self.low:
            buy, level = 0, self.low
        else:
            return
        usd = self.sums[buy]
        if (usd < TIMES_NORMAL * self.normal or usd <= self.busy[buy]
                or usd < ONE_SIDED * (self.sums[0] + self.sums[1])):
            return
        # The break itself must be new: no trade past the level before the last one or two buckets.
        recent = list(self.buckets)[-(LEVEL_AGE_MS // BUCKET_MS):-1]
        if any(b[2] is not None and (b[2] > level if buy else b[3] < level) for b in recent):
            return
        w = self.window
        amounts = [e[1 + buy] for e in w]
        if sum(sorted(amounts)[-FEW_ORDERS:]) > FEW_ORDERS_SHARE * usd:
            return
        # The burst starts where the volume does, or at the break if that came first.
        i, skipped = 0, 0.0
        while skipped + amounts[i] <= 0.05 * usd and not (w[i][6] > level if buy else w[i][7] < level):
            skipped += amounts[i]
            i += 1
        part = [w[k] for k in range(i, len(w))]
        start, first = part[0][0], part[0][5]
        far = max(e[6] for e in part) if buy else min(e[7] for e in part)
        if abs(far - first) < max(MIN_MOVE_TICKS, SPEED_TIMES * self.range):
            return
        broke = next((e[0] for e in part if (e[6] > level if buy else e[7] < level)), start)
        total, trades = sum(e[1 + buy] for e in part), sum(e[3 + buy] for e in part)
        f, end = self.last_burst[buy] or (None, 0)
        if f and now - end <= MERGE_MS:
            # The run went on after a pause. Add only what was not counted the first time.
            fresh = [e for e in part if e[0] > end]
            total = f["usd"] + sum(e[1 + buy] for e in fresh)
            trades = f["trades"] + sum(e[3 + buy] for e in fresh)
            start = f["start_ms"]
        else:
            f = self.add({"kind": "burst", "ms": broke, "start_ms": start, "from_ticks": first, "to_ticks": far,
                          "side": "buy" if buy else "sell", "usd": 0, "trades": 0, "seconds": 0.0,
                          "times_normal": 0.0, "level_ticks": level, "returned": None})
            self.watch.append(f)
        self.growing = [f, buy, total, trades, now]
        self.update(f, buy, total, trades, now)

    def update(self, f, buy, usd, trades, now):
        part = [self.bucket, self.buckets[-1]] if self.buckets else [self.bucket]
        if buy:
            f["to_ticks"] = max([f["to_ticks"]] + [b[2] for b in part if b[2] is not None])
        else:
            f["to_ticks"] = min([f["to_ticks"]] + [b[3] for b in part if b[3] is not None])
        f["usd"], f["trades"] = round(usd), trades
        f["seconds"] = round(max(now - f["start_ms"], 100) / 1000, 1)
        f["times_normal"] = max(f["times_normal"], round(self.sums[buy] / self.normal, 1))
        self.last_burst[buy] = (f, now)
        self.touch(f)

    def watch_return(self, now, ticks):
        """Did price trade back past the level within RETURN_MS of breaking it?"""
        for f in list(self.watch):
            if now - f["ms"] > RETURN_MS:
                f["returned"] = False
            elif ticks is not None and (ticks < f["level_ticks"] if f["side"] == "buy" else ticks > f["level_ticks"]):
                f["returned"] = True
            else:
                continue
            self.watch.remove(f)
            self.touch(f)
