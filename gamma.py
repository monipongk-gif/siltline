"""Gamma exposure by strike for BTC and ETH options, from Deribit's free public API.

Every input is Deribit's own number. An option with a missing or zero volatility,
underlying price or open interest is left out and counted, never filled in.
Deribit publishes open interest 8 hours late, for everyone, so out() says so.
"""
import asyncio
import math
import re
import time
from datetime import datetime, timezone

import aiohttp

DERIBIT = "https://www.deribit.com/api/v2/public/"
EVERY = 10              # seconds between refreshes
STALE = 45              # seconds after which numbers are no longer shown
OI_DELAY_HOURS = 8      # Deribit's documented delay on all public open interest
NEAR = 0.25             # strikes listed in "rows": this far either side of spot
GRID = 0.15             # zero-gamma search: this far either side of spot
STEPS = 60              # grid points on each side of spot
YEAR = 365 * 86_400_000
MONTHS = {m: i for i, m in enumerate("JAN FEB MAR APR MAY JUN JUL AUG SEP OCT NOV DEC".split(), 1)}
NAME = re.compile(r"([A-Z]+)-((\d{1,2})([A-Z]{3})(\d{2}))-(\d+)-([CP])")
ASSUMES = (
    "Dealers are long every call and short every put, so calls count positive and puts negative. "
    "Nobody publishes real dealer positions. The zero-gamma price also assumes that each option keeps "
    "its volatility and that every expiry's price moves by the same percentage as spot."
)


class SlowDown(Exception):
    def __init__(self, seconds):
        super().__init__("Deribit asked us to slow down")
        self.seconds = seconds


def parse(name):
    """BTC-3JAN27-50000-C -> (currency, "3JAN27", expiry in ms at 08:00 UTC, strike, is_call)."""
    m = NAME.fullmatch(name) if isinstance(name, str) else None
    if not m or m[4] not in MONTHS:
        return None
    try:
        end = datetime(2000 + int(m[5]), MONTHS[m[4]], int(m[3]), 8, tzinfo=timezone.utc)
    except ValueError:          # a day that does not exist, such as 31FEB27
        return None
    strike = int(m[6])
    return (m[1], m[2], int(end.timestamp()) * 1000, strike, m[7] == "C") if strike else None


def positive(x):
    """True only for a real, finite number above zero."""
    return isinstance(x, (int, float)) and not isinstance(x, bool) and math.isfinite(x) and x > 0


def gamma76(f, k, sigma, t):
    """Black-76 gamma per unit of the underlying price, with no discounting."""
    sd = sigma * math.sqrt(t)
    d1 = math.log(f / k) / sd + sd / 2
    return math.exp(-d1 * d1 / 2) / (math.sqrt(2 * math.pi) * f * sd)


def usd_per_percent(gamma, oi, f):
    """Dollar change in delta when the underlying moves 1%."""
    return gamma * oi * f * f * 0.01


def crossing(points, spot):
    """The price nearest spot where the total changes sign, or None. points: [(price, total)...]"""
    best = last = None
    for x, y in points:
        if y == 0:
            continue
        if last and (last[1] < 0) != (y < 0):
            x0, y0 = last
            at = x0 + (x - x0) * (y0 / (y0 - y))
            if best is None or abs(at - spot) < abs(best - spot):
                best = at
        last = (x, y)
    return best


def zero_gamma(options, spot):
    """Total gamma worked out again at prices around spot. options: [(sign, oi, f, k, sigma, t)...]"""
    points = []
    for i in range(-STEPS, STEPS + 1):
        move = 1 + GRID * i / STEPS
        points.append((spot * move, sum(
            sign * usd_per_percent(gamma76(f * move, k, sigma, t), oi, f * move)
            for sign, oi, f, k, sigma, t in options)))
    return crossing(points, spot)


def build(currency, summaries, now, index):
    """One Deribit answer -> what the page shows. now: exchange time in ms. index: price or None."""
    options, by_expiry, by_strike, skipped = [], {}, {}, 0
    nearest = None
    for s in summaries:
        p = parse(s.get("instrument_name"))
        iv, f, oi = s.get("mark_iv"), s.get("underlying_price"), s.get("open_interest")
        if not p or p[0] != currency or p[2] <= now or not (positive(iv) and positive(f) and positive(oi)):
            skipped += 1
            continue
        _, expiry, end, k, call = p
        sigma, t, sign = iv / 100, (end - now) / YEAR, 1 if call else -1
        usd = sign * usd_per_percent(gamma76(f, k, sigma, t), oi, f)
        options.append((sign, oi, f, k, sigma, t))
        by_expiry[end, expiry] = by_expiry.get((end, expiry), 0.0) + usd
        row = by_strike.setdefault((end, k), [expiry, k, 0.0, 0.0, 0.0, 0.0])
        row[2 if call else 3] += usd
        row[4 if call else 5] += oi
        if nearest is None or end < nearest[0]:
            nearest = (end, expiry, f)
    if not options:
        raise RuntimeError("Deribit sent no usable options")
    spot, source = (index, f"Deribit {currency.lower()}_usd index") if index else (
        nearest[2], f"underlying price of the nearest expiry, {nearest[1]}")
    zero = zero_gamma(options, spot)
    return {
        "live": True, "currency": currency, "asof": now, "spot": spot, "spot_from": source,
        "expiries": [[name, end, round(usd, 2)] for (end, name), usd in sorted(by_expiry.items())],
        "rows": [[r[0], r[1], round(r[2], 2), round(r[3], 2), round(r[4], 8), round(r[5], 8)]
                 for (_, k), r in sorted(by_strike.items()) if abs(k / spot - 1) <= NEAR],
        "total": round(sum(by_expiry.values()), 2),     # every strike, not only the listed rows
        "zero": None if zero is None else round(zero, 2),
        "used": len(options), "skipped": skipped,
        "oi_delay_hours": OI_DELAY_HOURS, "assumes": ASSUMES,
    }


class Gamma:
    """Gamma exposure for one currency, refreshed every 10 seconds."""

    def __init__(self, session, currency):
        self.session, self.currency = session, currency
        self.data, self.heard, self.asof = None, 0.0, 0
        self.why = "Waiting for Deribit's first answer"

    async def get(self, method, **params):
        """One public call -> (result, exchange time in ms)."""
        async with self.session.get(
            DERIBIT + method, params=params, timeout=aiohttp.ClientTimeout(total=15)
        ) as r:
            try:
                d = await r.json(content_type=None)
            except ValueError:
                d = None
            d = d if isinstance(d, dict) else {}
            error = d.get("error")
            code = error.get("code") if isinstance(error, dict) else None
            if r.status == 429 or code == 10028:
                wait = r.headers.get("Retry-After", "")
                raise SlowDown(max(EVERY, int(wait)) if wait.isdecimal() else 30)
            if r.status != 200 or error:
                raise RuntimeError(f"Deribit answered {r.status}" + (f", error {code}" if code else ""))
            if not d:
                raise RuntimeError("Deribit's answer cannot be read")
            if d.get("testnet") is not False:
                raise RuntimeError("The answer is not marked as Deribit's real market")
            if "result" not in d or not positive(d.get("usOut")):
                raise RuntimeError("Deribit's answer has no result or no time")
            return d["result"], int(d["usOut"]) // 1000

    async def index(self):
        """Deribit's index price, or None if it cannot be had."""
        try:
            result, _ = await self.get("get_index_price", index_name=self.currency.lower() + "_usd")
            price = result.get("index_price") if isinstance(result, dict) else None
            return price if positive(price) else None
        except (aiohttp.ClientError, asyncio.TimeoutError, RuntimeError):
            return None

    async def refresh(self):
        index = await self.index()
        summaries, now = await self.get("get_book_summary_by_currency", currency=self.currency, kind="option")
        heard = time.monotonic()
        if not isinstance(summaries, list) or not all(isinstance(s, dict) for s in summaries):
            raise RuntimeError("Deribit's answer is not a list of options")
        if now <= self.asof:
            raise RuntimeError("Deribit's answer is not newer than the last one")
        # The price grid takes a moment, so it runs beside the live charts, not in their way.
        data = await asyncio.get_running_loop().run_in_executor(
            None, build, self.currency, summaries, now, index)
        self.data, self.heard, self.asof, self.why = data, heard, now, None

    async def run(self):
        while True:
            started, wait = time.monotonic(), EVERY
            try:
                await self.refresh()
            except asyncio.CancelledError:
                raise
            except asyncio.TimeoutError:
                self.data, self.why = None, "Deribit did not answer in time"
            except aiohttp.ClientError as e:
                self.data, self.why = None, f"Cannot reach Deribit ({type(e).__name__})"
            except SlowDown as e:
                self.data, self.why, wait = None, str(e), e.seconds
            except Exception as e:
                self.data, self.why = None, str(e) or type(e).__name__
            # A slow answer shortens the wait. Being told to slow down never does.
            spent = time.monotonic() - started if wait == EVERY else 0
            await asyncio.sleep(max(1, wait - spent))

    def out(self):
        if self.data is None:
            return {"live": False, "why": self.why}
        age = time.monotonic() - self.heard
        if age > STALE:
            return {"live": False, "why": f"No new answer from Deribit for {round(age)} seconds"}
        return self.data
