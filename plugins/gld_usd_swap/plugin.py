"""
plugins/gld_usd_swap/plugin.py — Gold/USD Swap Strategy v3 (multi-factor)

Two decisions per trading day:

  AT OPEN  (09:30): overnight position matures.
                    Check the composite regime saved at the prior close:
                      GOLD → hold GLD through the intraday session
                      CASH → sell GLD at open (sit out intraday, re-buy at close)

  AT CLOSE (15:45): session nears end.
                    Place a MOC (Market on Close) order to buy GLD for the overnight
                    hold — fills at the official 16:00 closing auction price.
                    Save current composite regime for tomorrow's open decision.
                    (15:45 bar completes at 15:50, inside NYSE ARCA's MOC cutoff.)

This separates two independent return streams:

  Overnight drift   — unconditional (~+0.10 %/night, Sharpe ~2.0)
                      The bulk of GLD's long-run gain occurs during Asian /
                      European hours. Not driven by any regime.

  Intraday edge     — regime-conditional (composite Sharpe ~3.0+ when signal on).
                      Captured only on gold-composite-regime days.

─────────────────────────────────────────────────────────────────────────────
COMPOSITE INTRADAY REGIME (three-factor signal)

Primary factors (both must agree for baseline gold signal):
  UUP signal : UUP fast SMA < slow SMA → USD weakening → gold bullish
  TLT signal : TLT fast SMA > slow SMA → nominal rates falling → gold bullish

Inflation extension (meta-gated):
  RINF signal: RINF fast SMA > slow SMA → inflation expectations rising → gold bullish
  Meta-gate  : GLD 20-bar SMA > GLD 60-bar SMA → GLD structural uptrend active

Regime logic:
  If GLD is in a structural uptrend (meta=True):
      gold_regime = UUP_gold AND (TLT_gold OR RINF_gold)
      ↑ In trending gold markets, RINF extending into TLT-bear/RINF-bull (stagflation)
        adds confirmed alpha; Sharpe improves from 2.98 → 3.52 in 2023-2025.
  Else:
      gold_regime = UUP_gold AND TLT_gold
      ↑ In choppy/bear gold markets (e.g. 2016-2018), RINF is noise;
        UUP+TLT alone achieves Sharpe 1.01 vs 0.36 for UUP alone.

Backtested Sharpe by period (combined overnight+intraday strategy):
  2016-2018  UUP+TLT       Sh=1.01  MaxDD= 9%   (meta suppresses RINF correctly)
  2019-2022  UUP+TLT       Sh=0.98  MaxDD=16%
  2023-2025  UUP+(TLT|RINF) gated Sh=3.52  MaxDD= 7%

─────────────────────────────────────────────────────────────────────────────
SMOOTHING

Each ETF (UUP, TLT, RINF) is pre-smoothed with an adaptive StreamingTriangleTooth
(inlined from volomom/volmon.py) before entering its SMA window.
  mean(push(close)) = close on normal bars; pulled toward prev close on spike bars.
  Derivative = rolling p50 of |Δclose| for that ETF, updated live.

─────────────────────────────────────────────────────────────────────────────
Default parameters (tunable at runtime):
  fast_bars              =  5    (25 min at 5-min bars)
  slow_bars              = 20    (100 min)
  meta_fast_bars         = 20    GLD trend fast SMA
  meta_slow_bars         = 60    GLD trend slow SMA
  vol_window             = 20    rolling window for derivative estimation
  derivative_percentile  = 50    p50 of recent |Δclose| sets slope limit
  allocation_dollars     = 0 (uncapped; a positive value caps deployment)

─────────────────────────────────────────────────────────────────────────────
RESET-CADENCE OVERLAY (opt-in, disabled by default)

Backtested in volomom/backtest_reset_cadence_short.py: a walk-forward
kill-switch on the strategy's OWN trailing performance. Each trading day at
the close, if the strategy's realized daily-NAV return over the trailing
`reset_lookback_days` compounds below `reset_threshold`, the strategy is
judged in a real drawdown and pauses for `reset_cooldown_days` trading days.
During the pause, the overnight leg is INVERTED — short GLD overnight
instead of long — while the intraday leg stays flat regardless of regime
(the "short overnight only" variant: best drawdown control of the four
short/cash variants tested, and the most literal reading of "invert the
hold", since the overnight leg is the only unconditional position the base
strategy ever takes).

This requires a fresh short-open at every paused close and a fresh cover at
every paused open (not a single continuous short across the cooldown),
since staying flat intraday is exactly the point. Real IBKR GLD borrow
fees are immaterial at that cadence (backtest_reset_cadence_borrow_fee.py:
~0.01 Sharpe impact), but per-order COMMISSION is not: cash-during-pause
needs only ~2 orders total per triggered window, while this variant needs
two orders every paused day (cover + re-short), and IBKR's GLD commission
($0.0035/share, $1.00/order minimum) hits the $1 floor on every single one
of them at this position size — 830 orders / $830 total over the 2012-2026
backtest (backtest_reset_cadence_commission.py). Net of that cost,
full-history Sharpe drops from 1.47 to 1.32 — barely ahead of just sitting
in cash (1.30), where before commissions were modeled it looked like a
clear win. Worse, the cost concentrates specifically in bear markets, not
uniformly across time: 25.2% of days are paused within 2012-2016 alone
vs. 11.6% over the full history, since the trigger is by construction
responding to the drawdown that defines that window — and against that
window's thin gross edge (+0.9%), the fixed per-order cost alone drags it
to -4.8%. Worth reconfirming actual paper/live fill commissions before
trusting this variant's edge over plain cash-during-pause.

Locked-in default combo from an 80-combo sweep (sweep_reset_cadence_short.py):
  reset_lookback_days = 42, reset_cooldown_days = 126, reset_threshold = -8%
  -> full-history Sharpe 0.80->1.44 gross, 1.32 net of commission
  -> 2012-2016 loss -33.5%->-0.3% gross, -5.9% net of commission

SHADOW BACKFILL ON ENABLE

On a fresh enable, waiting reset_lookback_days (42) real trading days for
the trigger to have an opinion means it's blind through the exact kind of
early-onset drawdown it exists to catch. _maybe_backfill_reset_cadence()
reconstructs that history from market data instead, via
_compute_reset_cadence_backfill() — synthetic NAV from historical bars is
predictive of a real bear regime; this plugin's own actual operational
history isn't reliably available for that (crashes, feed staleness, TWS
relogin cycles, or simply not having run continuously for 42 days).

Runs synchronously inside start(), immediately after _warm_up_from_history()
and before _start_subscriptions() — so it always finishes before any live
bar can reach a session decision, eliminating any window where a real
open/close could fire against a still-cold trigger.

Computed with throwaway shadow state (fresh _InstrumentState objects, local
variables) that never touches self._uup/_tlt/_rinf/_gld_meta_closes/_regime
— the live signal state used by real trading decisions is untouched by the
computation, so there's no live state to save and restore around it. Only
two lines of the live instance change, both after the shadow computation
has fully finished: _daily_returns (the reconstructed history) and
_prior_nav (seeded from the REAL current NAV via _current_nav(), not from
anything in the shadow computation, since today's first live daily return
must be measured from where the real portfolio actually stands).

Position sign convention: HoldingPosition.quantity is a plain signed float
with no non-negative guard in add_position() (remove_position() is the only
method that rejects going negative, and it's simply not used for the short
leg) — so going short is just add_position("GLD", -shares, ...), and NAV
(cash + quantity*price) nets out correctly for a short with zero special
casing. A single sell order sized as (current long shares + target short
shares) correctly crosses through zero in one fill when the pause triggers
while still holding long.

GLL FALLBACK — CASH ACCOUNTS AND IRAS CANNOT SELL SHORT

Confirmed via a real IB whatIf order (never a real trade — a pre-trade
margin/rejection check only): _maybe_check_short_selling_capability() calls
Portfolio.check_short_selling_permitted() once, cached in
self._short_selling_permitted (persisted; not re-checked every restart,
since account permissions don't change session to session). Runs
synchronously in start() alongside the backfill, and defensively again the
instant a pause first triggers (_update_reset_cadence) in case
reset_cadence_enabled was turned on mid-session after start() already ran
— the capability is always known before a real order is ever attempted,
never discovered via a rejected order at the worst possible moment.
AccountSummaryTags.AccountType (Individual, IRA, ...) describes legal
structure, not margin/shorting permissions, so it isn't a substitute for
actually asking IB.

When not permitted, GLD's overnight leg during the pause is inverted via
GLL (ProShares UltraShort Gold, -2x GLD daily) instead of a short: bought
long at half notional (_GLL_WEIGHT = 0.5) at the close, sold at the open,
flat intraday — same cadence as the direct short, an ordinary long
purchase requiring no shorting privileges at all. Validated in
volomom/backtest_reset_cadence_gll.py (apply_reset_cadence_gll_overnight_only,
NOT the continuous-hold variant in that same file, which was found to
replicate full-day exposure instead — a mismatch caught before this was
wired in): Sharpe 1.42 vs the direct short's 1.44, essentially the same
trade. GLL is a different symbol from GLD, so unlike the short leg's
single crossing-through-zero order, entering the hedge for the first time
while still holding a GLD long takes two separate orders (sell the GLD
long, buy the GLL hedge) rather than one combined order.
"""

import bisect
import logging
import threading
import uuid
import time
from collections import deque
from datetime import datetime, timedelta, timezone, time as dt_time
from zoneinfo import ZoneInfo
from itertools import groupby
from typing import Dict, List, Optional, Tuple

from ibapi.order import Order as IbOrder

from ib.bar_store import parse_ib_bar_dt
from ib.contract_builder import ContractBuilder
from ib.market_calendar import fetch_market_calendar
from ib.models import TERMINAL_ORDER_REJECT_CODES
from plugins.base import PluginBase, PluginState, TradeSignal

logger = logging.getLogger(__name__)

REGIME_GOLD    = "gold"
REGIME_CASH    = "cash"
REGIME_UNKNOWN = "unknown"

# Fallback derivatives before adaptive estimate warms up
_INIT_DERIV_UUP  = 0.074   # p50 UUP daily moves 2023-2025
_INIT_DERIV_TLT  = 0.500   # conservative TLT initial (~$100 ETF, 0.5% daily)
_INIT_DERIV_RINF = 0.200   # conservative RINF initial

# GLL (ProShares UltraShort Gold, -2x GLD daily) fallback weight when this
# account can't sell short. Half notional of GLL long replicates roughly
# -1x GLD exposure — validated in volomom/backtest_reset_cadence_gll.py
# (apply_reset_cadence_gll_overnight_only): Sharpe 1.42 vs the direct
# short's 1.44, essentially the same trade with an ordinary long purchase.
_GLL_WEIGHT = 0.5

_OPEN_HOUR,  _OPEN_MIN  = 9,  30
_CLOSE_HOUR, _CLOSE_MIN = 15, 45   # bar completes 15:50 — inside NYSE ARCA MOC cutoff

# The close decision rides this far ahead of the actual closing bell: the
# 15:45 bar completes at 15:50 on a 16:00 close, inside NYSE ARCA's MOC
# cutoff. Expressed as an offset so an early close moves it rather than
# skipping it — on a 13:00 half day the same arithmetic gives 12:45.
_CLOSE_LEAD = timedelta(minutes=15)


# ---------------------------------------------------------------------------
# Order tagging — orderRef as the identity of an order
# ---------------------------------------------------------------------------
#
# IB carries a free-form client string on every order and hands it back on
# both openOrder and execDetails. Documented limit is 64 characters, and it
# must be unique within a 24-hour window.
#
# That makes it the one piece of order identity that survives US dying. Order
# ids do not: they are allocated per connection and mean nothing to a
# restarted process. Local state does not either, if we died before writing
# it. The broker's copy of the ref does, so we make it self-describing and
# let IB hold the answer to "was this mine, and what was it for?".
#
#   gld_usd_swap:20260921:close:BUY:7f3a9c
#   <---- slot ---->|<-date->|<slot>|<act>|<nonce>
#
# Each field earns its place:
#   slot     which plugin instance placed it — so another plugin's orders,
#            and manual ibctl orders, are positively excluded
#   date     the ET session date, so yesterday's orders cannot be mistaken
#            for today's inside the 24h uniqueness window
#   session  open / close / intraday — which decision this was, which is what
#            lets a restart set _open_fired_date and _close_fired_date from
#            the BROKER rather than from a file we may not have written
#   action   BUY / SELL / SHORT_OPEN / SHORT_COVER, matching the values in
#            _pending_order_actions so an adopted order slots straight in
#   nonce    6 hex chars for the 24h uniqueness requirement; two identical
#            decisions on one day are still distinct orders
#
# The parse side is deliberately strict and total: anything that is not one
# of ours returns None rather than raising, because this runs over every open
# order in the account, including ones placed by hand or by other software.

_ORDER_REF_MAX = 64
_ORDER_REF_SEP = ":"
_ORDER_REF_FIELDS = 5


def build_order_ref(slot: str, session_date, session: str, action: str,
                    nonce: Optional[str] = None) -> str:
    """Compose an orderRef, truncating the slot if needed to fit 64 chars.

    The slot is the only unbounded field, so it is the only one truncated —
    losing part of a plugin name degrades identification, while losing part
    of the date or action would silently change meaning.
    """
    nonce = nonce or uuid.uuid4().hex[:6]
    day = session_date.strftime("%Y%m%d")
    fixed = _ORDER_REF_SEP.join(("", day, session, action, nonce))
    room = _ORDER_REF_MAX - len(fixed)
    return _ORDER_REF_SEP.join((slot[:room], day, session, action, nonce))


def parse_order_ref(ref: Optional[str]) -> Optional[dict]:
    """Decompose one of our refs, or None if it is not one.

    Total by construction: this is run against every open order in the
    account, most of which may be nothing to do with us.
    """
    if not ref or not isinstance(ref, str):
        return None
    parts = ref.split(_ORDER_REF_SEP)
    if len(parts) != _ORDER_REF_FIELDS:
        return None
    slot, day, session, action, nonce = parts
    try:
        when = datetime.strptime(day, "%Y%m%d").date()
    except (ValueError, TypeError):
        return None
    if not slot or not session or not action:
        return None
    return {"slot": slot, "date": when, "session": session,
            "action": action, "nonce": nonce}


def _as_date(raw):
    """An ISO date string back to a date, or None.

    Restoring a guard must never be able to *enable* a decision, so anything
    unparseable degrades to None — the pre-persistence behaviour.
    """
    if not raw:
        return None
    try:
        return datetime.fromisoformat(str(raw)).date()
    except (ValueError, TypeError):
        return None


def _as_aware_dt(raw):
    """An ISO datetime back to a New-York-aware datetime, or None.

    The high-water-mark is compared with `>` against freshly parsed bar
    timestamps, which are aware; a naive value here would raise on the first
    comparison rather than fail safe, so anything without a timezone is
    localised to New York, the zone the bar path works in.
    """
    if not raw:
        return None
    try:
        dt = datetime.fromisoformat(str(raw))
    except (ValueError, TypeError):
        return None
    return dt if dt.tzinfo else dt.replace(tzinfo=_NY_TZ)


def _bar_when(bar) -> str:
    """A bar's timestamp as readable ET, for logs.

    Bars now arrive as epoch seconds, so printing bar.date raw turns every
    log line into an unreadable integer. Falls back to the raw value rather
    than raising inside a log statement.
    """
    try:
        return parse_ib_bar_dt(str(bar.date)).astimezone(_NY_TZ).strftime(
            "%Y-%m-%d %H:%M ET")
    except (ValueError, TypeError, AttributeError):
        return str(getattr(bar, "date", "?"))

# Regular full-day close, used when the calendar is unavailable. Keeping the
# historical constants as the fallback means a calendar outage degrades to
# exactly the behaviour that ran before this was calendar-aware, rather than
# to no trading at all.
_REGULAR_CLOSE = dt_time(16, 0)

# The startup fetch blocks start(), so it stays short; a failure there only
# falls back to the 16:00 close until the daily refresh. That refresh runs on
# its own thread (see _refresh_calendar) and blocks nothing, so it can wait.
_CALENDAR_FETCH_TIMEOUT = 5.0
_CALENDAR_BACKGROUND_TIMEOUT = 20.0

_NY_TZ = ZoneInfo("America/New_York")

# Symbols whose completed bars feed the regime (GLD through the meta SMAs).
_REGIME_SYMBOLS = frozenset({"GLD", "UUP", "TLT", "RINF"})

# Regular trading hours, ET, by bar START time. The SMAs are specified in RTH
# 5-min bars, but the use_rth=1 keep-up-to-date stream does not keep to them.
# Off-hours it delivers placeholder bars (volume -1, flat price): seen live at
# 23:50-00:00 ET on 2026-11-25 and on Thanksgiving night. They went into the
# signal state and the bar store, and the warm-up then counted Thanksgiving as
# a session, so on 2026-11-30 it replayed Friday's half day and dropped
# Wednesday. An early close just ends the bars sooner; it needs no change here.
_RTH_START = dt_time(9, 30)
_RTH_END   = dt_time(16, 0)


def _in_rth(ts_et: datetime) -> bool:
    """True when a bar starting at `ts_et` (New York time) is an RTH bar."""
    return ts_et.weekday() < 5 and _RTH_START <= ts_et.time() < _RTH_END

# Warm-up: replay this many trading sessions, found within this many
# calendar days (a weekend plus a holiday run — e.g. Thanksgiving Thursday
# and Friday — still leaves 2 sessions inside 10 days).
WARMUP_SESSIONS = 2
WARMUP_LOOKBACK_DAYS = 10


def last_sessions(bars_by_symbol: Dict[str, list], n: int, anchor: str = "GLD") -> Dict[str, list]:
    """
    Keep each symbol's bars from the last `n` New York session dates. The
    dates come from the anchor symbol when it has bars (every symbol is then
    cut to the same sessions), otherwise from all symbols together.
    Unparseable bar dates and bars outside regular trading hours are dropped,
    so off-hours placeholder bars cannot invent a session (see _in_rth).
    """
    def day(b):
        try:
            when = parse_ib_bar_dt(str(b.date)).astimezone(_NY_TZ)
        except (ValueError, TypeError, AttributeError):
            return None
        return when.date() if _in_rth(when) else None

    dated = {s: [(day(b), b) for b in bars] for s, bars in bars_by_symbol.items()}
    source = dated.get(anchor) or [x for v in dated.values() for x in v]
    keep = set(sorted({d for d, _ in source if d is not None})[-n:])
    return {s: [b for d, b in v if d in keep] for s, v in dated.items()}

# Declared to PluginExecutive.aggregate_trading_windows() via trading_hours()
# below: the wall-clock span this plugin actually needs its four feeds and
# connection alive for. A little before the open (so the 09:30 decision bar
# and its inputs are already warm) through a little after the MOC submission
# cutoff (so the fill confirmation isn't missed).
_TRADING_WINDOW_START = dt_time(9, 15)
_TRADING_WINDOW_END   = dt_time(16, 0)

# Wall-clock validity windows (ET). A session decision is only meaningful
# while it can still act on THIS session: the open sell shortly after the
# open, the MOC entry before the ~15:50 submission cutoff. A session bar
# arriving outside its window is stale — observed live: IB re-delivers the
# day's 15:45 bar through the live-update path on an after-hours
# (re)subscribe, which sailed past the backfill/live gate and placed an MOC
# at 19:53 ET that IB queued for the NEXT day's close. The bar-level gates
# (is_live + high-water-mark) dedupe and filter replay; this wall-clock
# check is the absolute bound that makes late firing impossible.
_OPEN_WINDOW_ET  = ((9, 30),  (9, 45))
_CLOSE_WINDOW_ET = ((15, 45), (15, 55))

# Alert when an order has had no fill/terminal status for this long. (The
# watchdog plugin runs an independent wall-clock check; this in-plugin check
# only advances on bar callbacks, so it mainly covers intraday sells.)
_PENDING_ORDER_ALERT_SECONDS = 1800

# When a pending order stops being actionable, keyed by order type (ET clock).
# Alerting forever is not a resolution: an order that cannot fill has to leave
# the tracker, or the hold flag and the stuck-order alerter both keep reasoning
# from it. On 2026-09-14 a rejected MOC BUY sat in pending_orders across a
# restart and flipped holding_gld to True, which would have made the next
# close skip its re-entry entirely.
#
# Expiry CANCELS at IB before clearing. Clearing alone is unsafe: an order the
# plugin has forgotten but IB is still working would fill into a tracker that
# no longer knows its action, and on_order_fill would drop the fill on the
# floor with holdings never updated. Cancelling first makes "no longer viable"
# true rather than assumed; a cancel of an already-dead order just returns
# 10147/10148, both of which are terminal codes here anyway.
#
# MKT orders are placed in the open window and fill in seconds, so anything
# still pending once that window has passed is not going to fill usefully.
# MOC orders stay live until the closing auction prints at 16:00, so they must
# NOT be expired before it is over and the fill has had time to arrive.
_MKT_PENDING_EXPIRY_ET = (9, 50)    # just past _OPEN_WINDOW_ET's end
_MOC_PENDING_EXPIRY_ET = (16, 15)   # just past the 16:00 auction print
# ...and the same 15-minute grace measured from an early close instead.
_MOC_EXPIRY_AFTER_CLOSE = timedelta(minutes=15)

# Alert after this many consecutive unparseable bar timestamps — session
# decisions match on the parsed clock time, so a format/timezone drift would
# otherwise silently disable all trading (including exits) with zero errors.
_PARSE_FAILURE_ALERT_THRESHOLD = 10

# IB error codes that mean an order was outright rejected and no orderStatus
# transition will follow. Treated as terminal in on_ib_error: the pending-order
# tracker is cleared so the stuck-order alerter (and the watchdog plugin) stop
# re-firing every 30 min. Codes not on this list stay alert-only — some IB
# order-attributed codes are advisories, not rejections.
#
# The placement rejects live in ib.models.TERMINAL_ORDER_REJECT_CODES, shared
# with Portfolio.error() so the engine's own order records and this plugin's
# pending-order tracker can never disagree about what is terminal. Add new
# placement rejects there; the two codes below are cancel-path only and mean
# nothing to a freshly placed order, so they stay local.
_TERMINAL_REJECT_CODES = TERMINAL_ORDER_REJECT_CODES | frozenset({
    10147,  # OrderId to cancel not found
    10148,  # OrderId to cancel is in a state that cannot be cancelled
})

# After (re)subscribing, IB replays a burst of already-completed backfill bars
# (via historicalData) before live updates start (via historicalDataUpdate).
# Session decisions must never fire from a replayed bar — a backfilled
# 09:30/15:45 bar on startup/resume would place a stale real order.  The
# subscription delivers backfill and live bars through separate callbacks
# (subscribe_live_bars on_bar vs on_live_bar), so gating is positive
# identification, not a timing heuristic: only bars arriving through the
# live-update callback, with a timestamp strictly newer than any bar seen,
# may trigger session decisions.


# ---------------------------------------------------------------------------
# StreamingTriangleTooth — inlined from volomom/volmon.py
# ---------------------------------------------------------------------------
class _StreamingTriangleTooth:
    """
    Slope-limited streaming interpolator.

    push(value) → [ramp_pt_1, …, ramp_pt_n, value]
    For moves within the slope limit the list contains only [value].
    mean(push(value)) attenuates spike moves toward the previous sample,
    damping the SMA's reaction to outlier bars without changing bar count.
    """

    def __init__(self, target_derivative: float, step: float = 1.0):
        if step <= 0:
            raise ValueError("step must be positive")
        if target_derivative == 0:
            raise ValueError("target_derivative cannot be zero")
        self.max_slope = abs(target_derivative)
        self.step      = step
        self._prev: float | None = None

    def push(self, value: float) -> List[float]:
        if self._prev is None:
            self._prev = value
            return [value]
        ramp       = self._ramp_between(self._prev, value)
        self._prev = value
        return ramp + [value]

    def _ramp_between(self, start: float, end: float) -> List[float]:
        distance    = end - start
        direction   = 1 if distance > 0 else -1
        dy_per_step = direction * self.max_slope * self.step
        if (direction > 0 and start + dy_per_step >= end) or \
           (direction < 0 and start + dy_per_step <= end):
            return []
        ramp, cur = [], start
        while (direction > 0 and cur + dy_per_step < end) or \
              (direction < 0 and cur + dy_per_step > end):
            cur += dy_per_step
            ramp.append(cur)
        return ramp

    def seed(self, value: float) -> None:
        """Prime the smoother with a known price (no output emitted)."""
        self._prev = value


# ---------------------------------------------------------------------------
# Per-instrument state container (avoids repetitive attribute naming)
# ---------------------------------------------------------------------------
class _InstrumentState:
    """Adaptive smoother + rolling SMA state for a single ETF."""

    def __init__(self, init_derivative: float, maxlen_closes: int = 80,
                 maxlen_moves: int = 200):
        self.smoother:      _StreamingTriangleTooth = _StreamingTriangleTooth(init_derivative)
        self.derivative:    float = init_derivative
        self.closes:        deque = deque(maxlen=maxlen_closes)
        self.abs_moves:     deque = deque(maxlen=maxlen_moves)
        self._sorted_moves: list  = []   # sorted mirror of abs_moves for O(log n) percentile
        self.prev_close:    float = 0.0
        self.price:         float = 0.0
        self.fast_sma:      float = 0.0
        self.slow_sma:      float = 0.0

    def push(self, close: float, vol_window: int, percentile: int,
             fast: int, slow: int, change_thresh: float = 0.05) -> None:
        """Feed one bar. Updates closes, SMAs, and adapts derivative."""
        if self.prev_close > 0:
            move = abs(close - self.prev_close)
            if len(self.abs_moves) == self.abs_moves.maxlen:
                # Evict oldest before the deque drops it
                evicted = self.abs_moves[0]
                del self._sorted_moves[bisect.bisect_left(self._sorted_moves, evicted)]
            self.abs_moves.append(move)
            bisect.insort(self._sorted_moves, move)
            self._adapt(percentile, change_thresh)
        self.prev_close = close
        self.price      = close

        out = self.smoother.push(close)
        self.closes.append(sum(out) / len(out))

        if len(self.closes) >= slow:
            cl = list(self.closes)
            self.fast_sma = sum(cl[-fast:]) / fast
            self.slow_sma = sum(cl[-slow:]) / slow

    def warmed_up(self, slow: int) -> bool:
        return len(self.closes) >= slow

    def _adapt(self, percentile: int, change_thresh: float) -> None:
        n = len(self._sorted_moves)
        if n < 5:
            return
        idx       = max(0, int(n * percentile / 100) - 1)
        new_deriv = self._sorted_moves[idx]
        if new_deriv <= 0:
            return
        if abs(new_deriv - self.derivative) / self.derivative > change_thresh:
            self.derivative = new_deriv
            s = _StreamingTriangleTooth(new_deriv)
            if self.prev_close > 0:
                s.seed(self.prev_close)
            self.smoother = s

    def save(self) -> dict:
        return {"derivative": self.derivative, "price": self.price,
                "prev_close": self.prev_close}

    def restore(self, d: dict, init_derivative: float) -> None:
        self.derivative = d.get("derivative", init_derivative)
        self.price      = d.get("price",      0.0)
        self.prev_close = d.get("prev_close", 0.0)
        self.smoother   = _StreamingTriangleTooth(self.derivative)
        if self.prev_close > 0:
            self.smoother.seed(self.prev_close)


# ---------------------------------------------------------------------------
# Plugin
# ---------------------------------------------------------------------------
class GldUsdSwapPlugin(PluginBase):
    """Session-aware GLD/USD swap — see module docstring for full details."""

    VERSION = "3.0.0"
    IS_SYSTEM_PLUGIN = False

    def __init__(self, base_path=None, portfolio=None,
                 shared_holdings=None, message_bus=None):
        super().__init__("gld_usd_swap", base_path, portfolio,
                         shared_holdings, message_bus)

        # --- tunable parameters ---
        self.fast_bars:             int   = 5
        self.slow_bars:             int   = 20
        self.meta_fast_bars:        int   = 20   # GLD trend fast SMA
        self.meta_slow_bars:        int   = 60   # GLD trend slow SMA
        self.vol_window:            int   = 20
        self.derivative_percentile: int   = 50
        # 0 = uncapped: deploy whatever this plugin holds. A positive value
        # is an explicit ceiling. See _deployable_capital() for why the
        # constant is no longer the size itself.
        self.allocation_dollars:    float = 0.0
        # Minimum fractional gap fast/slow must show for a per-ETF gold/cash
        # vote to count.  Prevents float64 summation associativity (fast=
        # sum(buf[-5:])/5 vs slow=sum(buf)/20) from choosing the tie-break
        # on a genuinely stationary tape.  Ties bias toward NOT-gold, which
        # in the composite AND-OR reduces to the cash-lean side — the
        # conservative default matching how the plugin already treats
        # warm-up.  1e-8 leaves ~6 orders of margin above ULP noise (~1e-14
        # for these price magnitudes) while sitting far below any real bar-
        # tick contribution to a 20-sample SMA (a $0.01 tick moves a 20-bar
        # average by 5e-4 — five orders above this threshold).
        self.regime_deadband:       float = 1e-8

        # --- reset-cadence overlay (opt-in; see module docstring) ---
        self.reset_cadence_enabled: bool  = False
        self.reset_lookback_days:   int   = 42
        self.reset_cooldown_days:   int   = 126
        self.reset_threshold:       float = -0.08

        # --- per-instrument signal state ---
        self._uup  = _InstrumentState(_INIT_DERIV_UUP)
        self._tlt  = _InstrumentState(_INIT_DERIV_TLT)
        self._rinf = _InstrumentState(_INIT_DERIV_RINF)

        # --- GLD meta-signal state (structural trend gate for RINF) ---
        self._gld_meta_closes: deque = deque(maxlen=80)   # raw closes, no smoother
        self._gld_meta_fast:   float = 0.0
        self._gld_meta_slow:   float = 0.0
        self._gld_in_uptrend:  bool  = False

        # --- composite regime ---
        self._regime:                str = REGIME_UNKNOWN
        self._regime_at_prior_close: str = REGIME_UNKNOWN

        # --- session / position state ---
        self._gld_price:    float = 0.0
        self._holding_gld:  bool  = False

        # --- reset-cadence overlay state ---
        self._short_gld:                 bool          = False
        self._reset_cooldown_remaining:  int           = 0
        self._daily_returns:             deque         = deque(maxlen=self.reset_lookback_days)
        self._prior_nav:                 Optional[float] = None

        # --- GLL fallback (cash accounts/IRAs cannot sell short at all) ---
        # None = not yet checked; True/False = confirmed via a real whatIf
        # order test (see _maybe_check_short_selling_capability). Checked
        # once and persisted — not re-checked every restart, since account
        # permissions don't change session to session.
        self._short_selling_permitted: Optional[bool] = None
        self._gll_price: float = 0.0
        self._holding_gll: bool = False   # overnight-only GLL hedge, half notional

        # --- live-bar gating (hazard: backfill replay must not fire orders) ---
        # Session events fire only for bars delivered through the live-update
        # callback AND strictly newer than any bar seen (the high-water-mark
        # also dedupes repeated in-progress updates of a forming bar).
        self._hwm_ts:              Optional[datetime] = None   # high-water-mark bar time
        self._open_fired_date:     Optional[object]   = None   # date the open decision ran
        self._close_fired_date:    Optional[object]   = None   # date the close decision ran

        # --- one push per completed bar (see _accept_bar) ---
        # symbol -> (bar time, latest close) of the bar still forming
        self._forming_bars:        Dict[str, Tuple[datetime, float]] = {}
        # symbol -> time of the newest bar already pushed into the signal state
        self._committed_bar_ts:    Dict[str, datetime] = {}

        # IB's trading schedule for GLD, so an early close moves the MOC
        # decision instead of skipping it. Deliberately NOT persisted: a
        # schedule cached across a restart is a schedule nobody re-checked,
        # and the whole point is to notice the day the exchange differs.
        self._calendar = None                                  # MarketCalendar
        self._calendar_day: Optional[object] = None            # day it was fetched

        # True when state restore found orders still in flight from a previous
        # session (e.g. crash between MOC placement and the 16:00 fill).  Makes
        # startup reconciliation conservative so the plugin can never place a
        # duplicate overnight buy for an unresolved order.
        self._restored_pending_buy: bool = False

        # --- pending order tracking (order_id → "BUY"/"SELL") ---
        self._pending_order_actions: Dict[int, str] = {}
        self._pending_order_placed_at: Dict[int, float] = {}  # order_id → time.time()
        self._pending_order_types: Dict[int, str] = {}   # order_id → "MKT"/"MOC"
        self._pending_alerted: set = set()   # order_ids already alerted as stuck

        # --- bar-timestamp parse failure tracking (timezone/format drift) ---
        self._bar_parse_failures: int = 0

        # --- diagnostics ---
        self._trade_count:      int               = 0
        self._overnight_holds:  int               = 0
        self._intraday_holds:   int               = 0
        self._last_trade_time:  Optional[str]     = None

        # --- last signal factors (for logging / status) ---
        self._last_factors: dict = {}

    @property
    def description(self) -> str:
        return (
            "Session-aware GLD/USD swap v3: overnight hold every night + intraday "
            "hold when composite signal is gold. Signal: UUP+TLT primary, "
            "RINF extension gated by GLD structural uptrend (20/60 SMA)."
        )

    # =========================================================================
    # LIFECYCLE
    # =========================================================================

    def start(self) -> bool:
        saved = self.load_state()
        if saved:
            self._holding_gld            = saved.get("holding_gld",            False)
            self._regime_at_prior_close  = saved.get("regime_at_prior_close",  REGIME_UNKNOWN)
            self._trade_count            = saved.get("trade_count",            0)
            self._overnight_holds        = saved.get("overnight_holds",        0)
            self._intraday_holds         = saved.get("intraday_holds",         0)
            self._last_trade_time        = saved.get("last_trade_time")
            self.fast_bars               = saved.get("fast_bars",               self.fast_bars)
            self.slow_bars               = saved.get("slow_bars",               self.slow_bars)
            self.meta_fast_bars          = saved.get("meta_fast_bars",          self.meta_fast_bars)
            self.meta_slow_bars          = saved.get("meta_slow_bars",          self.meta_slow_bars)
            self.vol_window              = saved.get("vol_window",              self.vol_window)
            self.derivative_percentile   = saved.get("derivative_percentile",   self.derivative_percentile)
            self.allocation_dollars      = saved.get("allocation_dollars",      self.allocation_dollars)
            self.regime_deadband         = saved.get("regime_deadband",         self.regime_deadband)
            self.reset_cadence_enabled   = saved.get("reset_cadence_enabled",   self.reset_cadence_enabled)
            self.reset_lookback_days     = saved.get("reset_lookback_days",     self.reset_lookback_days)
            self.reset_cooldown_days     = saved.get("reset_cooldown_days",     self.reset_cooldown_days)
            self.reset_threshold         = saved.get("reset_threshold",         self.reset_threshold)
            self._short_gld              = saved.get("short_gld",               False)
            self._reset_cooldown_remaining = saved.get("reset_cooldown_remaining", 0)
            self._daily_returns          = deque(saved.get("daily_returns", []),
                                                  maxlen=self.reset_lookback_days)
            self._prior_nav              = saved.get("prior_nav")
            self._short_selling_permitted = saved.get("short_selling_permitted")
            self._holding_gll            = saved.get("holding_gll", False)
            self._uup.restore(saved.get("uup",  {}), _INIT_DERIV_UUP)
            self._tlt.restore(saved.get("tlt",  {}), _INIT_DERIV_TLT)
            self._rinf.restore(saved.get("rinf", {}), _INIT_DERIV_RINF)
            # Session guards. A malformed or absent value restores as None,
            # i.e. exactly the old behaviour — this can only ever refuse a
            # decision that already ran, never permit one that has not.
            self._open_fired_date  = _as_date(saved.get("open_fired_date"))
            self._close_fired_date = _as_date(saved.get("close_fired_date"))
            self._hwm_ts           = _as_aware_dt(saved.get("hwm_ts"))
            self._pending_order_actions = {
                int(oid): action
                for oid, action in saved.get("pending_orders", {}).items()
            }
            # Restore placed_at from the previous save if available; fall
            # back to "now" for entries missing a timestamp (older state
            # files pre-persistence).
            saved_placed_at = saved.get("pending_orders_placed_at", {}) or {}
            _now = time.time()
            self._pending_order_placed_at = {
                oid: float(saved_placed_at.get(str(oid), _now))
                for oid in self._pending_order_actions
            }
            # Order type decides the expiry deadline. State files written
            # before this was tracked have none, so an unknown type takes the
            # MOC deadline — the later of the two, which never expires an
            # order that might still be working.
            saved_types = saved.get("pending_order_types", {}) or {}
            self._pending_order_types = {
                oid: str(saved_types.get(str(oid), "MOC"))
                for oid in self._pending_order_actions
            }
            # All orders this plugin places are DAY-TIF (MKT and MOC). A DAY
            # order that hasn't hit a terminal status within one full session
            # cycle (~20h covers overnight + the next morning restart) is
            # certainly dead at IB — either filled long ago or expired at the
            # close. Sweep them so the stuck-order alerter and the
            # _restored_pending_buy hold-flag stop firing on ghost state.
            # For bit-exact confirmation of borderline cases, snapshot
            # reqAllOpenOrders() at start and drop any local entry IB doesn't
            # know about — not yet wired here; the age sweep is sufficient
            # for the observed failure mode (permId isn't tracked, so cross-
            # session correlation isn't possible without that plumbing).
            _MAX_PENDING_AGE_SECS = 20 * 3600
            _stale = [oid for oid, ts in self._pending_order_placed_at.items()
                      if _now - ts > _MAX_PENDING_AGE_SECS]
            for oid in _stale:
                action = self._pending_order_actions.pop(oid, None)
                self._pending_order_placed_at.pop(oid, None)
                self._pending_order_types.pop(oid, None)
                age_h = (_now - float(saved_placed_at.get(str(oid), _now))) / 3600
                logger.warning(
                    f"Sweeping stale pending {action} order {oid} "
                    f"(age {age_h:.1f}h > 20h; DAY-TIF orders can't survive "
                    f"past the following market close)"
                )
            logger.info(
                f"Restored: holding={self._holding_gld}, "
                f"prior_regime={self._regime_at_prior_close}, "
                f"trades={self._trade_count}"
            )

        if self._pending_order_actions:
            # Orders were in flight when the previous session ended (e.g. crash
            # between the 15:45 MOC placement and the 16:00 fill).  We cannot
            # attribute their fills after a restart, so fail safe:
            #   - a pending BUY is treated as holding (prevents a duplicate
            #     overnight buy at the next close; worst case is a missed trade)
            #   - the operator must verify the fill in TWS and, if it filled,
            #     transfer the GLD shares into this plugin's holdings.
            self._restored_pending_buy = (
                "BUY" in self._pending_order_actions.values()
            )
            logger.error(
                f"Restored {len(self._pending_order_actions)} unresolved order(s) "
                f"from previous session: {self._pending_order_actions} — verify "
                f"fills in TWS; if a BUY filled while the engine was down, "
                f"transfer the GLD shares into this plugin's holdings "
                f"(ibctl transfer position _unassigned {self.name} GLD <qty>)"
            )
            if self._restored_pending_buy and not self._holding_gld:
                self._holding_gld = True
                logger.warning(
                    "Unresolved BUY in flight → conservatively assuming "
                    "holding_gld=True until manually reconciled"
                )

        if self.portfolio:
            actual = self._current_gld_shares()
            if actual > 0 and not self._holding_gld:
                logger.info(f"Reconcile: found {actual} GLD shares → holding_gld=True")
                self._holding_gld = True
            elif actual == 0 and self._holding_gld and not self._restored_pending_buy:
                # Skipped when a BUY is unresolved: its shares may have filled
                # into the account (and been swept to _unassigned) without ever
                # reaching this plugin's holdings — flipping to False here would
                # trigger a duplicate overnight buy at the next close.
                logger.info("Reconcile: no GLD in portfolio → holding_gld=False")
                self._holding_gld = False

            # Signed reconciliation for the reset-cadence short leg — the plain
            # _current_gld_shares() clamps negative to zero, which would hide
            # an actual short position instead of detecting it.
            actual_signed = self._current_gld_shares_signed()
            if actual_signed < 0 and not self._short_gld:
                logger.info(f"Reconcile: found {actual_signed:.0f} GLD shares (short) → short_gld=True")
                self._short_gld = True
            elif actual_signed == 0 and self._short_gld:
                logger.info("Reconcile: no short GLD in portfolio → short_gld=False")
                self._short_gld = False

        self._refresh_calendar()
        # Before warm-up and before any subscription: this can set the
        # session guards, and a guard learned after the decision bar has
        # already been replayed is a guard learned too late.
        self._resync_from_broker()
        self._warm_up_from_history()
        self._maybe_backfill_reset_cadence()
        self._maybe_check_short_selling_capability()
        self._start_subscriptions()

        logger.info(
            f"Started GLD/USD swap v{self.VERSION}: "
            f"fast={self.fast_bars} slow={self.slow_bars}, "
            f"meta={self.meta_fast_bars}/{self.meta_slow_bars}, "
            f"alloc={'uncapped' if self.allocation_dollars <= 0 else f'${self.allocation_dollars:,.0f} cap'}, "
            f"holding={self._holding_gld}, prior_regime={self._regime_at_prior_close}"
        )
        return True

    def stop(self) -> bool:
        self._cancel_subscriptions()
        self._save_state()
        return True

    def freeze(self) -> bool:
        # Cancel subscriptions so no bars — and therefore no session decisions
        # or orders — can occur while frozen.  resume() re-subscribes.
        self._cancel_subscriptions()
        self._save_state()
        return True

    def resume(self) -> bool:
        # Cancel stale req_ids (no-op if the connection dropped) then
        # re-subscribe so live bars are guaranteed after any freeze.
        self._cancel_subscriptions()
        self._start_subscriptions()
        return True

    def trading_hours(self) -> List[Tuple[dt_time, dt_time]]:
        return [(_TRADING_WINDOW_START, _TRADING_WINDOW_END)]

    def on_reconnect(self) -> None:
        # keepUpToDate subscriptions are not restored by the connection
        # manager's stream recovery. Without this the plugin runs blind after
        # any TWS reconnect — holding a position with no bars, no session
        # decisions, and no errors logged.
        logger.warning("Reconnected — re-creating live bar subscriptions")
        self._cancel_subscriptions()
        self._start_subscriptions()

    def _start_subscriptions(self) -> None:
        """Subscribe to live 5-min bars for all four symbols (five when the
        reset-cadence overlay is enabled — see below).

        Backfill bars (historicalData replay) arrive via on_bar and only feed
        the signal state; live updates (historicalDataUpdate) arrive via
        on_live_bar and may additionally trigger session decisions.  This
        positive backfill/live separation is what guarantees a replayed
        09:30/15:45 bar can never fire a real order on startup/resume.

        UUP/TLT/RINF are signal-only (weight 0.0, never held) and thin enough
        that a TRADES-basis feed — which only produces a bar when the exchange
        prints an actual trade — goes stale for long stretches (observed live:
        the watchdog's stale_feed alert firing on these three on nearly every
        session, most persistently on RINF). MIDPOINT instead derives from the
        live bid/ask, so it updates continuously regardless of print activity.
        GLD stays on TRADES (the default) since it is the instrument actually
        filled and its signal should track real transaction prices.

        GLL (the fallback hedge when this account can't sell short) is
        subscribed only when reset_cadence_enabled — no reason to carry a
        fifth live feed for every plugin instance that never uses it. It's a
        potential trade, not signal-only, so it stays on TRADES too.
        """
        symbols = ["GLD", "UUP", "TLT", "RINF"]
        if self.reset_cadence_enabled:
            symbols.append("GLL")

        self._live_bar_req_ids: Dict[str, Optional[int]] = {}
        for symbol in symbols:
            kwargs = {} if symbol in ("GLD", "GLL") else {"what_to_show": "MIDPOINT"}
            req_id = self.subscribe_live_bars(
                contract=ContractBuilder.etf(symbol),
                on_bar=lambda b, s=symbol: self._on_bar(s, b, is_live=False),
                on_live_bar=lambda b, s=symbol: self._on_bar(s, b, is_live=True),
                **kwargs,
            )
            self._live_bar_req_ids[symbol] = req_id

    def _cancel_subscriptions(self) -> None:
        for req_id in getattr(self, "_live_bar_req_ids", {}).values():
            if req_id is not None:
                self.cancel_live_bars(req_id)
        self._live_bar_req_ids = {}

    def get_state_for_save(self) -> dict:
        """The plugin's full persistable state.

        Also consumed by the executive's periodic auto-save. Implementing
        this is what keeps the executive from ever writing its generic
        stub over state.json (which would destroy the regime, counters,
        and the pending-order records that back crash recovery).
        """
        return {
            "holding_gld":           self._holding_gld,
            "regime_at_prior_close": self._regime_at_prior_close,
            "trade_count":           self._trade_count,
            "overnight_holds":       self._overnight_holds,
            "intraday_holds":        self._intraday_holds,
            "last_trade_time":       self._last_trade_time,
            "fast_bars":             self.fast_bars,
            "slow_bars":             self.slow_bars,
            "meta_fast_bars":        self.meta_fast_bars,
            "meta_slow_bars":        self.meta_slow_bars,
            "vol_window":            self.vol_window,
            "derivative_percentile": self.derivative_percentile,
            "allocation_dollars":    self.allocation_dollars,
            "regime_deadband":       self.regime_deadband,
            "reset_cadence_enabled": self.reset_cadence_enabled,
            "reset_lookback_days":   self.reset_lookback_days,
            "reset_cooldown_days":   self.reset_cooldown_days,
            "reset_threshold":       self.reset_threshold,
            "short_gld":             self._short_gld,
            "reset_cooldown_remaining": self._reset_cooldown_remaining,
            "daily_returns":         list(self._daily_returns),
            "prior_nav":             self._prior_nav,
            "short_selling_permitted": self._short_selling_permitted,
            "holding_gll":           self._holding_gll,
            "uup":                   self._uup.save(),
            "tlt":                   self._tlt.save(),
            "rinf":                  self._rinf.save(),
            # In-flight orders survive a restart so an unresolved MOC buy can
            # never be silently forgotten (and duplicated) after a crash.
            # placed_at is persisted alongside so the load-time sweep can
            # judge age against real elapsed wall-clock, not "restarted now."
            "pending_orders":        {str(oid): action for oid, action
                                      in self._pending_order_actions.items()},
            "pending_orders_placed_at": {str(oid): ts for oid, ts
                                         in self._pending_order_placed_at.items()},
            "pending_order_types":   {str(oid): t for oid, t
                                      in self._pending_order_types.items()},
            # Once-per-session guards and the bar high-water-mark. These were
            # memory-only, which made a restart inside a decision window able
            # to run that session's decision a SECOND time: _hwm_ts back to
            # None means a re-delivered bar reads as new (IB does re-deliver
            # the day's 15:45 bar on an after-hours resubscribe — see
            # _is_live_bar), the wall-clock check still passes because 15:47
            # is inside 15:45–15:55, and the fired-date guard that would have
            # refused is gone. The wall-clock window bounds LATE firing; it
            # was never a defence against firing twice inside it.
            "open_fired_date":  (self._open_fired_date.isoformat()
                                 if self._open_fired_date else None),
            "close_fired_date": (self._close_fired_date.isoformat()
                                 if self._close_fired_date else None),
            "hwm_ts":           (self._hwm_ts.isoformat()
                                 if self._hwm_ts else None),
        }

    def _save_state(self) -> None:
        self.save_state(self.get_state_for_save())

    # =========================================================================
    # HISTORICAL WARM-UP
    # =========================================================================

    def _warm_up_from_history(self) -> None:
        """
        Seed all SMAs and derivative estimators on startup from the last
        WARMUP_SESSIONS trading sessions of 5-min bars for UUP, TLT, RINF
        and GLD.

        SESSIONS, NOT CALENDAR DAYS. This used to ask for the last 2 calendar
        days. Started on a Monday before the open (or the day after a
        holiday) that window holds no RTH bars at all: IB answered with the
        prior trading days, BarStore stored them — correctly, outside the
        window — and the warm-up got nothing back and began with regime
        "unknown" (seen 2026-09-28 06:50 UTC). Now it asks for
        WARMUP_LOOKBACK_DAYS calendar days, enough to span a weekend plus a
        holiday run, and replays only the last WARMUP_SESSIONS sessions
        present (anchored on GLD), so a normal weekday pre-market start
        replays exactly what it did before.

        Bars are replayed in chronological order across all symbols so that
        _recompute_regime() sees a consistent multi-signal snapshot at each
        bar time.  The regime at the last 15:45 bar is captured as the
        prior-close regime.
        """
        if not self.portfolio:
            logger.info("Warm-up skipped — no portfolio (test mode)")
            return

        _UTC = timezone.utc
        _now = datetime.now(_UTC)
        _start = _now - timedelta(days=WARMUP_LOOKBACK_DAYS)

        # --- fetch all symbols upfront ---
        signal_configs = [
            ("UUP",  self._uup),
            ("TLT",  self._tlt),
            ("RINF", self._rinf),
        ]
        bars_by_symbol: Dict[str, list] = {}
        for symbol, _ in signal_configs + [("GLD", None)]:
            bars = self.get_bars_cached(
                contract=ContractBuilder.etf(symbol),
                start_dt=_start,
                end_dt=_now,
                bar_size_setting="5 mins",
                what_to_show="TRADES",
                use_rth=True,
            )
            bars_by_symbol[symbol] = bars or []

        bars_by_symbol = last_sessions(bars_by_symbol, WARMUP_SESSIONS, anchor="GLD")
        for symbol, bars in bars_by_symbol.items():
            if not bars:
                logger.warning(f"Warm-up: no historical data for {symbol}")

        # --- merge into a single chronological stream ---
        # Keyed on the PARSED instant, not the raw IB string. The grouping
        # below aligns the four symbols by equal key, so a string key silently
        # de-aligns them the moment two requests come back in different
        # formats or timezones — which IB does do, varying the zone by
        # Gateway setting and, on one host, between requests. Two spellings
        # of the same moment would land in separate groups and each symbol
        # would push into the regime alone.
        merged: List[tuple] = []
        for symbol, bars in bars_by_symbol.items():
            for b in bars:
                try:
                    when = parse_ib_bar_dt(str(b.date)).astimezone(_NY_TZ)
                except (ValueError, TypeError, AttributeError):
                    continue
                merged.append((when, symbol, float(b.close)))
        merged.sort(key=lambda x: x[0])

        # --- replay in time order, capturing regime at each close bar ---
        # Through the same _accept_bar as live bars, so the regime captured
        # at a close bar sees exactly what the live decision would: every
        # bar before it, none of its own. It also records which bars are
        # already counted, so the subscription's backfill replay of these
        # same bars is not pushed a second time.
        last_close_regime = REGIME_UNKNOWN
        for ts, group in groupby(merged, key=lambda x: x[0]):
            for _, symbol, close in group:
                if symbol == "GLD":
                    self._gld_price = close
                else:
                    self._signal_states()[symbol].price = close
                self._accept_bar(symbol, ts, close)

            if (self._is_close_bar(ts) and self._regime != REGIME_UNKNOWN):
                last_close_regime = self._regime

        # --- log per-symbol stats ---
        for symbol, state in signal_configs:
            bars = bars_by_symbol[symbol]
            if bars:
                logger.info(
                    f"Warm-up {symbol}: {len(bars)} bars, "
                    f"price={state.price:.4f}, deriv={state.derivative:.5f}, "
                    f"fast={state.fast_sma:.4f}, slow={state.slow_sma:.4f}"
                )

        if self._regime_at_prior_close == REGIME_UNKNOWN and last_close_regime != REGIME_UNKNOWN:
            self._regime_at_prior_close = last_close_regime
            logger.info(f"Warm-up derived prior-close regime: {last_close_regime}")

        logger.info(
            f"Warm-up complete: regime={self._regime}, "
            f"prior_close={self._regime_at_prior_close}, "
            f"gld_uptrend={self._gld_in_uptrend}, "
            f"factors={self._last_factors}"
        )

    # =========================================================================
    # RESET-CADENCE SHADOW BACKFILL
    # =========================================================================

    def _maybe_backfill_reset_cadence(self) -> None:
        """
        On a fresh enable (self._daily_returns empty), reconstruct
        reset_lookback_days of the composite strategy's own daily returns
        from historical market data instead of waiting reset_lookback_days
        real trading days to accumulate them live.

        Runs synchronously in the same start() phase as _warm_up_from_history
        — before _start_subscriptions() — so no live bar can reach a session
        decision (open/close, real orders) until this returns. That ordering
        is what makes the backfill safe: there's no window where a real
        decision could fire on a still-cold trigger.

        Deliberately reconstructs from market data rather than any real
        operational history this plugin might have (persisted daily NAV from
        a previous run, if any): actual uptime has gaps — crashes, feed
        staleness, TWS relogin cycles, the plugin being frozen — that would
        make 42 CONSECUTIVE real trading days unreliable to assemble. Market
        data doesn't care whether this engine was running.

        Never touches self._uup/_tlt/_rinf/_gld_meta_closes/_regime — see
        _compute_reset_cadence_backfill, which builds entirely separate
        shadow state. Only two lines of the live instance are set here, both
        after the shadow computation has fully finished: _daily_returns and
        _prior_nav.
        """
        if not self.reset_cadence_enabled or self._daily_returns:
            return   # disabled, or already has real or previously-backfilled history

        returns, ok = self._compute_reset_cadence_backfill(self.reset_lookback_days)
        if not ok:
            logger.warning(
                "Reset-cadence backfill: could not reconstruct history — "
                "starting cold, trigger will warm up from live trading instead"
            )
            return

        self._daily_returns = deque(returns, maxlen=self.reset_lookback_days)
        # Seed from the REAL current NAV, not anything from the shadow
        # computation (which is a hypothetical parallel strategy, not this
        # plugin's actual position) — today's first live daily return must
        # be measured from where the real portfolio actually stands right now.
        self._prior_nav = self._current_nav()
        logger.info(
            f"Reset-cadence backfill: reconstructed {len(returns)}/"
            f"{self.reset_lookback_days} days from history, "
            f"seeded prior_nav=${self._prior_nav:,.2f}"
        )

    def _compute_reset_cadence_backfill(self, lookback_days: int) -> Tuple[List[float], bool]:
        """
        Reconstruct lookback_days of the composite strategy's own daily
        returns from historical 5-min bars, using throwaway shadow signal
        state — fresh _InstrumentState objects and local variables, never
        self._uup/_tlt/_rinf/_gld_meta_closes/_regime. Mirrors
        volomom's plugin_proxy_daily_returns exactly (overnight leg always
        held, intraday leg conditional on the regime decided at the PRIOR
        day's close) but computed from this plugin's own live signal logic
        (5-min bars, adaptive smoothing, the meta gate) rather than
        volomom's daily-bar approximation.

        Returns (daily_returns, ok). ok is False only when historical data
        could not be fetched at all; a shorter-than-requested but non-empty
        reconstruction (e.g. near a data-availability boundary) is still ok
        — the live tracker fills the remainder from real trading days.
        """
        if not self.portfolio:
            return [], False

        _UTC = timezone.utc
        _now = datetime.now(_UTC)
        # Comfortably more calendar days than lookback_days trading days:
        # the shadow signal needs under a day to warm up (meta_slow_bars=60
        # 5-min bars ≈ 5h), so this is mostly slack for weekends/holidays.
        _start = _now - timedelta(days=int(lookback_days * 1.6) + 10)

        fetch_started = time.time()
        logger.info(
            f"Reset-cadence backfill: requesting 5-min bars "
            f"{_start.date()} → {_now.date()} for GLD/UUP/TLT/RINF "
            f"(lookback_days={lookback_days})"
        )

        bars_by_symbol: Dict[str, list] = {}
        for symbol in ("GLD", "UUP", "TLT", "RINF"):
            what_to_show = "TRADES" if symbol == "GLD" else "MIDPOINT"
            symbol_started = time.time()
            bars = self.get_bars_cached(
                contract=ContractBuilder.etf(symbol),
                start_dt=_start,
                end_dt=_now,
                bar_size_setting="5 mins",
                what_to_show=what_to_show,
                use_rth=True,
            )
            if not bars:
                logger.warning(f"Reset-cadence backfill: no historical data for {symbol}")
                return [], False
            logger.info(
                f"Reset-cadence backfill: {symbol} {len(bars)} bars "
                f"({_bar_when(bars[0])} → {_bar_when(bars[-1])}) in "
                f"{time.time() - symbol_started:.1f}s"
            )
            bars_by_symbol[symbol] = bars

        # Parsed instant as the key — see the note in the warm-up merge.
        merged: List[tuple] = []
        for symbol, bars in bars_by_symbol.items():
            for b in bars:
                try:
                    when = parse_ib_bar_dt(str(b.date)).astimezone(_NY_TZ)
                except (ValueError, TypeError, AttributeError):
                    continue
                merged.append((when, symbol, float(b.open), float(b.close)))
        merged.sort(key=lambda x: x[0])

        # --- shadow state: isolated from self.*, discarded after this call ---
        shadow_uup  = _InstrumentState(_INIT_DERIV_UUP)
        shadow_tlt  = _InstrumentState(_INIT_DERIV_TLT)
        shadow_rinf = _InstrumentState(_INIT_DERIV_RINF)
        shadow_meta_closes: deque = deque(maxlen=80)
        shadow = {
            "meta_fast": 0.0, "meta_slow": 0.0, "gld_uptrend": False,
            "regime": REGIME_UNKNOWN, "regime_at_prior_close": REGIME_UNKNOWN,
        }
        day_open: Dict[object, float] = {}
        day_close: Dict[object, float] = {}
        daily_returns: List[float] = []
        prev_close_price: Optional[float] = None

        def _shadow_recompute_regime() -> None:
            if not shadow_uup.warmed_up(self.slow_bars):
                return
            uup_gold = shadow_uup.fast_sma < shadow_uup.slow_sma
            if shadow_tlt.warmed_up(self.slow_bars):
                tlt_gold = shadow_tlt.fast_sma > shadow_tlt.slow_sma
                if shadow["gld_uptrend"] and shadow_rinf.warmed_up(self.slow_bars):
                    rinf_gold = shadow_rinf.fast_sma > shadow_rinf.slow_sma
                    gold = uup_gold and (tlt_gold or rinf_gold)
                else:
                    gold = uup_gold and tlt_gold
            else:
                gold = uup_gold
            shadow["regime"] = REGIME_GOLD if gold else REGIME_CASH

        for ts, group in groupby(merged, key=lambda x: x[0]):
            date = ts.date()

            for _, symbol, o, c in group:
                if symbol == "GLD":
                    day_open.setdefault(date, o)
                    day_close[date] = c
                    shadow_meta_closes.append(c)
                    if len(shadow_meta_closes) >= self.meta_slow_bars:
                        cl = list(shadow_meta_closes)
                        shadow["meta_fast"] = sum(cl[-self.meta_fast_bars:]) / self.meta_fast_bars
                        shadow["meta_slow"] = sum(cl[-self.meta_slow_bars:]) / self.meta_slow_bars
                        shadow["gld_uptrend"] = shadow["meta_fast"] > shadow["meta_slow"]
                    _shadow_recompute_regime()
                elif symbol == "UUP":
                    shadow_uup.push(c, self.vol_window, self.derivative_percentile,
                                     self.fast_bars, self.slow_bars)
                    _shadow_recompute_regime()
                elif symbol == "TLT":
                    shadow_tlt.push(c, self.vol_window, self.derivative_percentile,
                                     self.fast_bars, self.slow_bars)
                    _shadow_recompute_regime()
                elif symbol == "RINF":
                    shadow_rinf.push(c, self.vol_window, self.derivative_percentile,
                                      self.fast_bars, self.slow_bars)
                    _shadow_recompute_regime()

            if self._is_close_bar(ts):
                # Session close for `date`: settle the day's realized return
                # (overnight from the previous close into today's open, plus
                # intraday conditional on the PRIOR day's close regime —
                # never today's, which isn't known until this same instant),
                # then roll the regime forward for tomorrow's decision.
                o_today = day_open.get(date)
                c_today = day_close.get(date)
                if (prev_close_price and o_today and c_today
                        and shadow["regime_at_prior_close"] != REGIME_UNKNOWN):
                    cash = 1.0 + (o_today / prev_close_price - 1.0)
                    if shadow["regime_at_prior_close"] == REGIME_GOLD:
                        cash *= 1.0 + (c_today / o_today - 1.0)
                    daily_returns.append(cash - 1.0)
                if shadow["regime"] != REGIME_UNKNOWN:
                    shadow["regime_at_prior_close"] = shadow["regime"]
                prev_close_price = c_today

        elapsed = time.time() - fetch_started
        if not daily_returns:
            logger.warning(
                f"Reset-cadence backfill: fetched bars but reconstructed 0 "
                f"days (in {elapsed:.1f}s) — shadow regime never warmed up "
                f"or no valid close-to-close pairs in range"
            )
            return [], False
        if len(daily_returns) < lookback_days:
            logger.warning(
                f"Reset-cadence backfill: only reconstructed {len(daily_returns)} "
                f"of {lookback_days} requested days (in {elapsed:.1f}s)"
            )
            return daily_returns, True

        logger.info(
            f"Reset-cadence backfill: reconstructed {len(daily_returns)} days "
            f"(kept last {lookback_days}) in {elapsed:.1f}s total"
        )
        return daily_returns[-lookback_days:], True

    # =========================================================================
    # RESET-CADENCE GLL FALLBACK
    # =========================================================================

    def _maybe_check_short_selling_capability(self) -> None:
        """
        Confirm via a real IB whatIf order — not an assumption, not an
        account-type tag — whether this account can sell short at all.
        Cash accounts and IRAs cannot; AccountSummaryTags.AccountType
        describes legal structure (Individual, IRA, ...), not margin/
        shorting permissions, so it isn't a substitute for actually asking.

        Checked once and persisted (self._short_selling_permitted stays
        None only until the first successful check) — account permissions
        don't change session to session, so there's no reason to repeat a
        blocking IB round-trip on every restart.

        Runs synchronously in start(), alongside _maybe_backfill_reset_cadence
        and before _start_subscriptions() — the capability is known before
        any real trading decision can occur, not discovered reactively via a
        rejected order at the worst possible moment.
        """
        if not self.reset_cadence_enabled or self._short_selling_permitted is not None:
            return
        if not self.portfolio:
            return

        target_shares = (
            max(1, int(self._deployable_capital() / self._gld_price))
            if self._gld_price > 0 else 1
        )
        logger.info(
            f"Reset-cadence: submitting whatIf SELL {target_shares} GLD "
            f"to test short-selling capability (gld_price=${self._gld_price:.2f})"
        )
        checked_at = time.time()
        result = self.portfolio.check_short_selling_permitted(
            ContractBuilder.etf("GLD"), target_shares,
        )
        self._short_selling_permitted = result["permitted"]
        elapsed = time.time() - checked_at

        if result["permitted"]:
            raw = result.get("raw") or {}
            logger.info(
                f"Reset-cadence: short selling confirmed permitted on this "
                f"account (whatIf order test, {elapsed:.1f}s) — "
                f"status={raw.get('status')} "
                f"initMargin {raw.get('initMarginBefore')}->{raw.get('initMarginAfter')}"
            )
        else:
            logger.warning(
                f"Reset-cadence: whatIf check ({elapsed:.1f}s) found short "
                f"selling NOT permitted — reject_reason={result['reject_reason']!r} "
                f"raw={result.get('raw')}"
            )
            self._alert(
                "short_selling_not_permitted",
                f"Reset-cadence: short selling NOT permitted on this account "
                f"({result['reject_reason']}) — falling back to 1/2 GLL "
                f"(ProShares UltraShort Gold) during pauses instead",
                reject_reason=result["reject_reason"],
            )
        self._save_state()

    def _current_gll_shares_signed(self) -> float:
        """Signed GLL share count in this plugin's holdings. GLL is always
        held long (never short) when it's held at all, so this is really
        just a same-shaped accessor alongside _current_gld_shares_signed —
        but add_position()/get_position() are shared machinery regardless
        of symbol, so there's nothing GLL-specific about it."""
        if self.holdings:
            pos = self.holdings.get_position("GLL")
            if pos:
                return pos.quantity
        return 0.0

    # =========================================================================
    # MARKET DATA
    # =========================================================================

    def _on_bar(self, symbol: str, bar, is_live: bool = False) -> None:
        """Process one 5-min bar for the given symbol.

        Called by subscribe_live_bars: backfill bars arrive with is_live=False
        (historicalData replay), live updates with is_live=True
        (historicalDataUpdate).  All bars feed the signal state; only live
        bars may trigger session decisions.

        TIMESTAMPS ARE PARSED, NOT SLICED, AND ts IS NEW-YORK TIME.

        This used to read chars 0-7 and 9-16 of the raw IB string and build
        a naive datetime from them, then compare that against ET session
        constants. That is correct only while IB formats bars in Eastern,
        which is not a property of the exchange but of the Gateway's
        configured timezone: the same request comes back "US/Eastern" on a
        Pacific host and "Africa/Abidjan" on a UTC one. A UTC-labelled bar
        still slices cleanly — it just describes a moment four hours from
        the one the session checks assume, so 09:30 and 15:45 match at the
        wrong times and the day's decisions fire early, late, or never.
        Nothing would have reported it: _bar_parse_failures only counts
        strings it cannot parse, and that string parses perfectly.

        Bars now arrive as epoch seconds (formatDate=2), and parse_ib_bar_dt
        also accepts every formatted variant. Whatever the form, the result
        is an absolute instant, explicitly converted to New York here. The
        session constants below then compare like against like.
        """
        if self._state == PluginState.FROZEN:
            # Backstop: freeze() cancels subscriptions, but an in-flight
            # callback must never process data or trade while frozen.
            return

        close = float(bar.close)

        try:
            ts = parse_ib_bar_dt(str(bar.date)).astimezone(_NY_TZ)
        except (ValueError, TypeError, AttributeError):
            ts = None

        # Session decisions match on the parsed clock time; a bar-date format
        # or timezone drift would silently disable all trading (incl. exits).
        if ts is None:
            self._bar_parse_failures += 1
            if self._bar_parse_failures == _PARSE_FAILURE_ALERT_THRESHOLD:
                self._alert(
                    "bar_parse_failure",
                    f"{self._bar_parse_failures} consecutive unparseable bar "
                    f"timestamps (last: {getattr(bar, 'date', None)!r}) — "
                    f"session decisions CANNOT fire; check TWS date format "
                    f"and timezone",
                )
        else:
            self._bar_parse_failures = 0

        if is_live:
            # At most one fetch per calendar day, and it must happen before
            # any session decision: on an early close the decision bar is
            # 12:45, so learning about it at 15:45 is learning too late.
            # In the background: this is IB's reader thread (see
            # _refresh_calendar). Even when the day's first live bar is
            # 09:30, the earliest decision the schedule moves is 12:45.
            self._refresh_calendar(background=True)
            self._check_pending_order_age()
            self._expire_stale_pending_orders()

        # Prices track every update: they size orders and show in status.
        if symbol == "GLD":
            self._gld_price = close
        elif symbol == "GLL":
            # Fallback hedge instrument — just needs a current price to size
            # orders against; no signal role, nothing feeds the regime.
            self._gll_price = close
        elif symbol in self._signal_states():
            self._signal_states()[symbol].price = close

        # The SMAs take one close per completed RTH bar. A bar with no
        # parseable time cannot be placed, and an off-hours bar is not part
        # of the series the SMAs are specified in; both update the price
        # above and no more.
        if ts is not None and symbol in _REGIME_SYMBOLS and _in_rth(ts):
            self._accept_bar(symbol, ts, close)

        if symbol == "GLD" and ts and self._is_live_bar(ts, is_live):
            self._handle_session_event(ts)

    def _signal_states(self) -> Dict[str, "_InstrumentState"]:
        return {"UUP": self._uup, "TLT": self._tlt, "RINF": self._rinf}

    def _accept_bar(self, symbol: str, ts: datetime, close: float) -> None:
        """Route one delivered bar into the signal state, once per bar.

        IB delivers the same bar many times: historicalDataUpdate re-sends
        the forming bar every few seconds, and every resubscription (the
        Gateway's nightly restart, a reconnect, resume) replays the day's
        completed bars through historicalData. The SMAs are specified in
        5-minute bars, so each of those deliveries pushed as its own "bar"
        made fast_bars=5 / slow_bars=20 span roughly 25 s / 100 s of
        quotes. UUP's midpoint seldom moves in 100 s, so at the 15:45
        decision its fast and slow SMAs were identical on 35 of 35 live
        closes (2026-09-24..11-24), the tie voted cash, and the plugin
        never once held GLD intraday.

        Now a bar is held as "forming" — its close updated by each
        re-delivery — and pushed exactly once, when it is known complete:
        when any symbol's bar with a later time arrives (time has passed
        it; this is what completes the signal ETFs' 15:40 bars when GLD's
        15:45 bar fires the close decision). Bars at or before the newest
        one already pushed are replays and are dropped.
        """
        last = self._committed_bar_ts.get(symbol)
        if last is not None and ts <= last:
            return                                  # replay of a counted bar
        forming = self._forming_bars.get(symbol)
        if forming is not None and ts < forming[0]:
            return                                  # older than what is forming
        # Collect what this bar completes BEFORE it replaces its own symbol's
        # forming bar, which is usually the one it completes.
        done = sorted(
            ((fts, sym, fclose)
             for sym, (fts, fclose) in self._forming_bars.items() if fts < ts),
            key=lambda x: x[0],
        )
        for fts, sym, fclose in done:
            del self._forming_bars[sym]
            self._push_completed_bar(sym, fts, fclose)
        self._forming_bars[symbol] = (ts, close)
        if done:
            self._recompute_regime()

    def _push_completed_bar(self, symbol: str, ts: datetime, close: float) -> None:
        self._committed_bar_ts[symbol] = ts
        if symbol == "GLD":
            self._push_gld_meta(close)
        elif symbol in self._signal_states():
            state = self._signal_states()[symbol]
            live_price = state.price
            state.push(close, self.vol_window, self.derivative_percentile,
                       self.fast_bars, self.slow_bars)
            # push() sets price to the bar it pushed, which is now the bar
            # BEFORE the one already quoting; keep the newer quote.
            if live_price:
                state.price = live_price

    def _is_live_bar(self, ts: datetime, is_live: bool) -> bool:
        """Gate session decisions to genuinely-new bars from the live callback.

        Two hazards this blocks, both of which would otherwise place real orders:
          1. Startup/resume backfill — subscribe_live_bars replays already-completed
             bars (incl. today's 09:30/15:45). Those arrive with is_live=False
             (historicalData vs historicalDataUpdate) and never fire decisions.
          2. Repeated in-progress updates — historicalDataUpdate fires multiple times
             for the same forming bar (same timestamp). Only the first, strictly newer
             than any bar seen, is treated as new.

        The high-water-mark advances on every bar, including backfill, so the
        forming bar already replayed at subscribe time can't fire again when its
        live updates start arriving.
        """
        is_new = self._hwm_ts is None or ts > self._hwm_ts
        if is_new:
            self._hwm_ts = ts
        return is_live and is_new

    def _push_gld_meta(self, close: float) -> None:
        """Feed GLD close into the meta-signal SMA (no smoother — structural trend only)."""
        self._gld_meta_closes.append(close)
        if len(self._gld_meta_closes) >= self.meta_slow_bars:
            cl = list(self._gld_meta_closes)
            self._gld_meta_fast = sum(cl[-self.meta_fast_bars:]) / self.meta_fast_bars
            self._gld_meta_slow = sum(cl[-self.meta_slow_bars:]) / self.meta_slow_bars
            self._gld_in_uptrend = self._gld_meta_fast > self._gld_meta_slow

    # -- session clock (calendar-aware) ------------------------------------
    #
    # The open and close decisions used to match fixed 09:30 and 15:45
    # constants. 09:30 is right on every day the exchange trades, but 15:45
    # assumes a 16:00 bell. On an early close — the day after Thanksgiving,
    # Christmas Eve, a handful of others — NYSE ARCA shuts at 13:00, the
    # 15:45 bar never exists, and the MOC entry simply never fires. Nothing
    # errors; the strategy just sits out a session it meant to trade, and the
    # only trace is a missing order.
    #
    # The close is now read from IB's own schedule and the decision placed
    # _CLOSE_LEAD ahead of it, so a 13:00 close yields 12:45 by the same
    # arithmetic that yields 15:45 from 16:00.

    # -- resynchronise from the broker ------------------------------------

    def _query_broker_orders(self, timeout: float = 20.0):
        """Open orders at IB that carry one of OUR refs, as {order_id: parsed}.

        reqAllOpenOrders rather than reqOpenOrders: the latter returns only
        orders bound to this client id, and an engine that reconnected with a
        different id — or a restart after a crash — would see none of its own
        work. Completion is openOrderEnd, not a timeout, so "still
        downloading" is never mistaken for "no open orders"; that distinction
        is the difference between adopting our order and placing a second.
        """
        # A portfolio with no callback registry is a stand-in (tests,
        # backtests), not a live connection. Return None — "unknown" —
        # rather than an empty result, so the caller changes nothing.
        if not isinstance(getattr(self.portfolio, "_callbacks", None), dict):
            return None
        found, done = {}, threading.Event()

        def on_open_order(order_id, contract, order, state):
            parsed = parse_order_ref(getattr(order, "orderRef", ""))
            if parsed and parsed["slot"] == (self.slot or self.name):
                found[int(order_id)] = {
                    **parsed,
                    "ref": getattr(order, "orderRef", ""),
                    "symbol": getattr(contract, "symbol", ""),
                    "order_type": getattr(order, "orderType", ""),
                    "qty": float(getattr(order, "totalQuantity", 0) or 0),
                }

        prev_open = self.portfolio._callbacks.get("openOrder")
        prev_end = self.portfolio._callbacks.get("openOrderEnd")
        self.portfolio._callbacks["openOrder"] = on_open_order
        self.portfolio._callbacks["openOrderEnd"] = lambda: done.set()
        try:
            self.portfolio._open_orders_done.clear()
            self.portfolio.reqAllOpenOrders()
            if not done.wait(timeout):
                logger.warning(
                    "Open-order query timed out after %.0fs — treating the "
                    "result as UNKNOWN, not empty", timeout)
                return None
        except Exception as exc:
            logger.warning(f"Open-order query failed ({exc}) — result unknown")
            return None
        finally:
            self._restore_cb("openOrder", prev_open)
            self._restore_cb("openOrderEnd", prev_end)
        return found

    def _query_broker_executions(self, timeout: float = 20.0):
        """Today's fills at IB carrying one of our refs, as a list of dicts."""
        # A portfolio with no callback registry is a stand-in (tests,
        # backtests), not a live connection. Return None — "unknown" —
        # rather than an empty result, so the caller changes nothing.
        if not isinstance(getattr(self.portfolio, "_callbacks", None), dict):
            return None
        fills, done = [], threading.Event()

        def on_exec(req_id, contract, execution):
            parsed = parse_order_ref(getattr(execution, "orderRef", ""))
            if parsed and parsed["slot"] == (self.slot or self.name):
                fills.append({
                    **parsed,
                    "order_id": int(getattr(execution, "orderId", 0) or 0),
                    "symbol": getattr(contract, "symbol", ""),
                    "shares": float(getattr(execution, "shares", 0) or 0),
                    "side": getattr(execution, "side", ""),
                    "price": float(getattr(execution, "avgPrice", 0) or 0),
                })

        prev_exec = self.portfolio._callbacks.get("execDetails")
        prev_end = self.portfolio._callbacks.get("execDetailsEnd")
        self.portfolio._callbacks["execDetails"] = on_exec
        self.portfolio._callbacks["execDetailsEnd"] = lambda rid: done.set()
        try:
            from ibapi.execution import ExecutionFilter
            req_id = self.portfolio.get_next_req_id()
            # An empty filter is today's executions for this account, which is
            # the window that matters: the refs carry their own session date,
            # so anything older is rejected by date on the way in anyway.
            self.portfolio.reqExecutions(req_id, ExecutionFilter())
            if not done.wait(timeout):
                logger.warning(
                    "Execution query timed out after %.0fs — treating the "
                    "result as UNKNOWN, not empty", timeout)
                return None
        except Exception as exc:
            logger.warning(f"Execution query failed ({exc}) — result unknown")
            return None
        finally:
            self._restore_cb("execDetails", prev_exec)
            self._restore_cb("execDetailsEnd", prev_end)
        return fills

    def _restore_cb(self, name: str, previous) -> None:
        if previous is not None:
            self.portfolio._callbacks[name] = previous
        else:
            self.portfolio._callbacks.pop(name, None)

    def _resync_from_broker(self) -> None:
        """Rebuild what we can from IB's record of our own orders.

        This is the answer to the gap that local state cannot close: an order
        placed and then lost, because we died between IB accepting it and the
        next write. Order ids are useless for that — they are per-connection
        — but orderRef is ours and IB keeps it, so its copy is the one thing
        that survives us.

        Three things are recovered, in increasing order of how much they
        matter:

          adopted      an open order of ours we had no record of, put back
                       into the pending tracker so the stale-order expiry and
                       fill callbacks apply to it again
          fired guards a fill or an order for today's open/close session
                       means that decision ALREADY TRADED, so the guard is
                       set from the broker rather than from a file we may
                       never have written. This is what stops a restart
                       inside a decision window trading the session twice.
          unclaimed    a fill that never reached our holdings, because we
                       were down when it happened. Reported, not silently
                       adopted: moving shares between plugins is an
                       accounting decision with a real position behind it,
                       and the operator gets the exact command.

        UNKNOWN IS NOT EMPTY. If either query fails or times out we change
        nothing at all. Acting on a partial answer here means concluding "no
        open order exists" from a slow response and placing a duplicate,
        which is the precise failure this exists to prevent.
        """
        if not self.portfolio or not getattr(self.portfolio, "connected", False):
            return

        try:
            open_orders = self._query_broker_orders()
            fills = self._query_broker_executions()
        except Exception as exc:
            # Nothing this function learns is worth failing to start over.
            # Without this the plugin does not run at all, which is strictly
            # worse than running with the state it already had on disk.
            logger.warning(
                "Broker resync aborted (%s) — local state unchanged", exc)
            return
        if open_orders is None or fills is None:
            logger.warning(
                "Broker resync skipped: the account's open orders or fills "
                "could not be read, and a partial answer is worse than none. "
                "Local state is unchanged; a live order placed just before a "
                "restart may be untracked.")
            return

        today = self._now_ny().date()
        adopted, guards, unclaimed = [], [], []

        # 1. adopt open orders we have lost track of
        for oid, info in open_orders.items():
            if oid in self._pending_order_actions:
                continue
            self._pending_order_actions[oid] = info["action"]
            self._pending_order_placed_at[oid] = time.time()
            self._pending_order_types[oid] = info["order_type"] or "MOC"
            self.register_order(oid)
            adopted.append(f"{oid} {info['action']} {info['order_type']} "
                           f"{info['qty']:.0f} {info['symbol']} "
                           f"ref={info.get('ref', '?')}")

        # 2. set the session guards from what actually traded today
        for info in list(open_orders.values()) + list(fills):
            if info["date"] != today:
                continue
            if info["session"] == "open" and self._open_fired_date != today:
                self._open_fired_date = today
                guards.append("open")
            elif info["session"] == "close" and self._close_fired_date != today:
                self._close_fired_date = today
                guards.append("close")

        # 3. fills the plugin's holdings never saw
        held = self._current_gld_shares_signed()
        bought = sum(f["shares"] for f in fills
                     if f["symbol"] == "GLD" and f["side"].upper().startswith("B"))
        if bought and held <= 0:
            unclaimed.append(
                f"{bought:.0f} GLD bought today under our ref but not in this "
                f"plugin's holdings (plugin holds {held:.0f}). The shares are "
                f"almost certainly in _unassigned; claim them with: "
                f"ibctl transfer position _unassigned {self.name} GLD {bought:.0f}")

        if adopted:
            logger.warning("Broker resync ADOPTED %d untracked order(s): %s",
                           len(adopted), "; ".join(adopted))
        if guards:
            logger.warning(
                "Broker resync: today's %s decision already traded at IB — "
                "guard set from the broker, so it will not run again",
                "/".join(sorted(set(guards))))
        for msg in unclaimed:
            self._alert("unclaimed_fill", msg)
        if adopted or guards:
            self._save_state()
        if not (adopted or guards or unclaimed):
            logger.info("Broker resync: IB agrees with local state "
                        "(%d open order(s), %d fill(s) today)",
                        len(open_orders), len(fills))

    def _refresh_calendar(self, background: bool = False) -> None:
        """(Re)fetch GLD's trading schedule, at most once per calendar day.

        Called at start (blocking — start does not run on IB's reader thread)
        and then once a day from the bar path with background=True.

        THE BAR-PATH FETCH MUST NOT BLOCK. _on_bar runs on IB's reader
        thread, which is also the thread that delivers contractDetailsEnd.
        Waiting there for the reply guarantees it cannot arrive: every daily
        refresh from 2026-09-21 to 11-29 timed out (36 of 36), only the
        startup fetch ever succeeded, and the schedule loaded at the last
        restart did not reach far enough ahead. On the 2026-11-27 13:00 early
        close the plugin sold at the open, waited for a 15:45 bar that never
        came, and sat flat through the weekend. The daily fetch now runs on
        its own thread and swaps the calendar in when IB answers.

        Failure is not fatal: _session_close_et falls back to the regular
        16:00 close. But a day the schedule does not cover is a day an early
        close would be missed, so that case raises an alert instead of a
        log line nobody reads.
        """
        today = self._now_ny().date()
        # Latch on the ATTEMPT, not on success. Latching only on success means
        # a failing fetch is retried on every live bar, and this call blocks
        # for its whole timeout inside the bar callback — so a broker that
        # stops answering reqContractDetails does not degrade the calendar,
        # it starves the bar thread and stops the strategy trading entirely.
        # Observed live on 2026-09-21: the ET date rolled at midnight, the
        # guard expired, contract details began timing out at 20s, and the
        # engine spent market hours in a 20-second retry loop with zero bars
        # processed and the 09:30 decision never firing.
        if self._calendar_day == today:
            return
        if not self.portfolio:
            return
        self._calendar_day = today

        if background:
            threading.Thread(target=self._fetch_calendar,
                             args=(today, _CALENDAR_BACKGROUND_TIMEOUT),
                             name=f"{self.name}-calendar", daemon=True).start()
        else:
            self._fetch_calendar(today, _CALENDAR_FETCH_TIMEOUT)

    def _fetch_calendar(self, today, timeout: float) -> None:
        """Fetch the schedule and install it; see _refresh_calendar."""
        try:
            cal = fetch_market_calendar(
                self.portfolio, ContractBuilder.etf("GLD"), timeout=timeout)
        except Exception as exc:
            logger.warning(f"Trading calendar fetch failed: {exc}")
            cal = None
        if cal is None:
            self._calendar_unavailable(today)
            return
        # One assignment, so the bar thread sees the old calendar or the new
        # one, never a mix.
        self._calendar = cal
        close = self._session_close_et(today)
        h, m = self._close_decision_hm(today)
        if close != _REGULAR_CLOSE:
            logger.warning(
                f"EARLY CLOSE today: exchange shuts {close:%H:%M} ET, so the "
                f"close decision moves to the {h:02d}:{m:02d} bar (normally "
                f"{_CLOSE_HOUR:02d}:{_CLOSE_MIN:02d})."
            )
        else:
            logger.info(f"Trading calendar loaded: close {close:%H:%M} ET, "
                        f"decision bar {h:02d}:{m:02d}")

    def _calendar_unavailable(self, today) -> None:
        """The fetch failed. IB's schedule runs several days ahead, so the
        calendar from an earlier fetch may still cover today; only a weekday
        it does not cover is one where an early close would be missed."""
        cal = self._calendar
        try:
            covered = cal is not None and cal.sessions(rth=True).covers(
                datetime.combine(today, dt_time(12, 0)))
        except Exception:                                   # pragma: no cover
            covered = False
        if covered:
            logger.warning("Trading calendar fetch failed — using the schedule "
                           "from an earlier fetch, which covers today")
            return
        msg = (f"Trading calendar unavailable for {today} — assuming a regular "
               f"{_REGULAR_CLOSE:%H:%M} close. If today closes early, the close "
               f"decision (MOC re-buy) will not run and the plugin stays flat "
               f"overnight.")
        if today.weekday() < 5:
            self._alert("calendar_unavailable", msg)
        else:
            logger.warning(msg)

    def _session_close_et(self, day) -> dt_time:
        """Exchange close for `day`, from IB's schedule; _REGULAR_CLOSE if unknown."""
        cal = self._calendar
        if cal is not None:
            try:
                sessions = cal.sessions(rth=True).sessions_on(day)
                if sessions:
                    # Last session's end: a split session day still closes once.
                    return sessions[-1].end.timetz().replace(tzinfo=None)
            except Exception as exc:                       # pragma: no cover
                logger.debug(f"calendar lookup failed for {day}: {exc}")
        return _REGULAR_CLOSE

    def _close_decision_hm(self, day) -> Tuple[int, int]:
        """(hour, minute) of the bar that triggers the close decision."""
        close = self._session_close_et(day)
        anchor = (datetime.combine(day, close) - _CLOSE_LEAD)
        return anchor.hour, anchor.minute

    def _is_open_bar(self, ts: datetime) -> bool:
        return ts.hour == _OPEN_HOUR and ts.minute == _OPEN_MIN

    def _is_close_bar(self, ts: datetime) -> bool:
        return (ts.hour, ts.minute) == self._close_decision_hm(ts.date())

    def _close_window_et(self, day):
        """Validity window for the close decision, tracking an early close."""
        h, m = self._close_decision_hm(day)
        end = (datetime.combine(day, dt_time(h, m)) + timedelta(minutes=10))
        return ((h, m), (end.hour, end.minute))

    def _handle_session_event(self, ts: datetime) -> None:
        if self._is_open_bar(ts):
            if self._session_decision_valid(ts, _OPEN_WINDOW_ET, "Open"):
                self._on_market_open(ts)
        elif self._is_close_bar(ts):
            if self._session_decision_valid(
                    ts, self._close_window_et(ts.date()), "Close"):
                self._on_market_close(ts)

    def _now_ny(self) -> datetime:
        """Current wall-clock time in New York (overridable in tests)."""
        return datetime.now(_NY_TZ)

    def _session_slot_now(self) -> str:
        """Which session decision the order being placed belongs to.

        Derived from the wall clock rather than threaded through six
        placement signatures: the placement methods are only ever reached
        from _on_market_open / _on_market_close (inside their validity
        windows) or from an operator command, and "intraday" is the honest
        label for the latter.
        """
        now = self._now_ny()
        minutes = now.hour * 60 + now.minute
        (osh, osm), (oeh, oem) = _OPEN_WINDOW_ET
        if osh * 60 + osm <= minutes < oeh * 60 + oem:
            return "open"
        (csh, csm), (ceh, cem) = self._close_window_et(now.date())
        if csh * 60 + csm <= minutes < ceh * 60 + cem:
            return "close"
        return "intraday"

    def _next_order_ref(self, action: str) -> str:
        """orderRef for an order about to be placed, tagged with this plugin,
        today's ET session, which decision it serves, and the action."""
        return build_order_ref(
            self.slot or self.name, self._now_ny().date(),
            self._session_slot_now(), action,
        )

    def _session_decision_valid(self, ts: datetime, window, label: str) -> bool:
        """A session decision must be for TODAY's bar and executed while it
        can still act on this session (see _OPEN/_CLOSE_WINDOW_ET). Refusing
        outside the window turns a stale re-delivered session bar (e.g. on an
        after-hours restart) into a logged no-op instead of a next-session
        order."""
        now = self._now_ny()
        (sh, sm), (eh, em) = window
        minutes = now.hour * 60 + now.minute
        ok = (ts.date() == now.date()
              and sh * 60 + sm <= minutes < eh * 60 + em)
        if not ok:
            logger.warning(
                f"{label} decision for bar {ts} refused — wall clock "
                f"{now:%Y-%m-%d %H:%M %Z} is outside the decision's validity "
                f"window ({sh:02d}:{sm:02d}–{eh:02d}:{em:02d} ET). Stale "
                f"session bar (e.g. re-delivered on an after-hours restart); "
                f"acting now would produce a next-session order."
            )
        return ok

    # =========================================================================
    # COMPOSITE REGIME
    # =========================================================================

    def _recompute_regime(self) -> None:
        """
        Compute composite gold/cash regime from UUP, TLT, RINF, and GLD meta.

        Requires UUP to be warmed up (primary signal). Falls back gracefully
        as TLT, RINF, and meta warm up over the first session.
        """
        if not self._uup.warmed_up(self.slow_bars):
            return   # primary signal not ready

        # Dead-band: require a positive gap of at least regime_deadband
        # (relative to slow_sma) for a per-ETF vote to lean gold. A tie
        # falls to False, matching the conservative cash-lean default.
        eps = self.regime_deadband
        uup_gold = (self._uup.slow_sma - self._uup.fast_sma) > abs(self._uup.slow_sma) * eps

        if self._tlt.warmed_up(self.slow_bars):
            tlt_gold = (self._tlt.fast_sma - self._tlt.slow_sma) > abs(self._tlt.slow_sma) * eps

            if (self._gld_in_uptrend and self._rinf.warmed_up(self.slow_bars)):
                # GLD structural uptrend: extend with RINF (stagflation scenario)
                rinf_gold = (self._rinf.fast_sma - self._rinf.slow_sma) > abs(self._rinf.slow_sma) * eps
                gold = uup_gold and (tlt_gold or rinf_gold)
                mode = "UUP+TLT|RINF(meta)"
            else:
                # No GLD uptrend (or RINF not warmed): UUP AND TLT only
                gold = uup_gold and tlt_gold
                mode = "UUP+TLT"
        else:
            # TLT not warmed up yet — fall back to UUP only
            gold = uup_gold
            mode = "UUP(fallback)"

        self._regime = REGIME_GOLD if gold else REGIME_CASH
        self._last_factors = {
            "mode":         mode,
            "uup_fast":     round(self._uup.fast_sma,  4),
            "uup_slow":     round(self._uup.slow_sma,  4),
            "tlt_fast":     round(self._tlt.fast_sma,  4),
            "tlt_slow":     round(self._tlt.slow_sma,  4),
            "rinf_fast":    round(self._rinf.fast_sma, 4),
            "rinf_slow":    round(self._rinf.slow_sma, 4),
            "gld_uptrend":  self._gld_in_uptrend,
            "gld_meta_fast": round(self._gld_meta_fast, 2),
            "gld_meta_slow": round(self._gld_meta_slow, 2),
            "regime":       self._regime,
        }

    # =========================================================================
    # SESSION DECISIONS
    # =========================================================================

    def _on_market_open(self, ts: datetime) -> None:
        """
        09:30 — overnight position matures.
        Normal: sell if prior-close regime was cash; hold through day if gold.
        Reset-cadence pause: cover the overnight short regardless of regime;
        stay flat intraday (see module docstring).
        """
        if self._open_fired_date == ts.date():
            return   # already decided this session (guard against repeated bars)

        if self.reset_cadence_enabled and self._reset_cooldown_remaining > 0:
            self._open_fired_date = ts.date()
            # Checked against actual position flags (set from the resulting
            # fill, not assumed) rather than re-deriving from
            # _short_selling_permitted — self-correcting the same way
            # on_order_fill already is.
            if self._short_gld:
                qty = -self._current_gld_shares_signed()   # positive shares to buy back
                if qty > 0:
                    self._place_cover_buy(
                        int(qty),
                        reason=(
                            f"Open {ts.date()}: reset-cadence pause "
                            f"({self._reset_cooldown_remaining}d remaining) — "
                            f"MKT cover short, sit out intraday"
                        ),
                    )
                else:
                    logger.warning(
                        f"Open {ts.date()}: reset-cadence pause active but plugin "
                        f"holds no short GLD to cover (short_gld flag was "
                        f"{self._short_gld})"
                    )
            elif self._holding_gll:
                qty = self._current_gll_shares_signed()
                if qty > 0:
                    self._place_gll_sell(
                        int(qty),
                        reason=(
                            f"Open {ts.date()}: reset-cadence pause "
                            f"({self._reset_cooldown_remaining}d remaining) — "
                            f"MKT sell GLL hedge, sit out intraday"
                        ),
                    )
                else:
                    logger.warning(
                        f"Open {ts.date()}: reset-cadence pause active but plugin "
                        f"holds no GLL to sell (holding_gll flag was "
                        f"{self._holding_gll})"
                    )
            self._reset_cooldown_remaining = max(0, self._reset_cooldown_remaining - 1)
            if self._reset_cooldown_remaining == 0:
                logger.info(
                    f"Open {ts.date()}: reset-cadence pause ended — "
                    f"resuming normal long/cash operation"
                )
            self._save_state()
            return

        if not self._holding_gld:
            return
        self._open_fired_date = ts.date()

        if self._regime_at_prior_close == REGIME_CASH:
            # Sell only this plugin's own GLD slice — never account-wide GLD that
            # may belong to other plugins or unrelated activity (hazard #2).
            qty = self._current_gld_shares()
            if qty > 0:
                self._emit_sell(
                    qty=qty,
                    reason=(
                        f"Open {ts.date()}: composite CASH — MKT sell; "
                        f"sit out intraday, re-buy via MOC at 15:50. "
                        f"factors={self._last_factors}"
                    ),
                )
            else:
                logger.warning(
                    f"Open {ts.date()}: composite CASH but plugin holds 0 GLD in its "
                    f"holdings — skipping sell (holding_gld flag was {self._holding_gld})"
                )
        else:
            self._intraday_holds += 1
            logger.info(
                f"Open {ts.date()}: holding GLD intraday "
                f"(regime={self._regime_at_prior_close}, factors={self._last_factors})"
            )
        # Persist immediately: a crash before the next scheduled save must not
        # lose today's decision (pending order, counters).
        self._save_state()

    def _on_market_close(self, ts: datetime) -> None:
        """
        15:45 bar (completes ~15:50) — inside NYSE ARCA MOC submission cutoff.
        Save current composite regime for tomorrow's open decision.
        Normal: place MOC order to buy GLD overnight if not already long.
        Reset-cadence: evaluate the trigger on today's realized NAV return,
        then either enter/continue the short-overnight pause or buy long as
        usual (see module docstring).
        """
        if self._close_fired_date == ts.date():
            return   # already decided this session (guard against repeated bars)
        self._close_fired_date = ts.date()

        self._regime_at_prior_close = self._regime

        if self.reset_cadence_enabled:
            self._update_reset_cadence()

        if self.reset_cadence_enabled and self._reset_cooldown_remaining > 0:
            if self._short_selling_permitted:
                # Paused: short overnight instead of buying long. Sized as
                # any existing long shares (first pause evening only — every
                # other evening this is already flat from that morning's
                # cover) plus the short target; one order correctly crosses
                # through zero in a single fill (see
                # _apply_signed_fill_to_holdings).
                target_short = (
                    int(self._deployable_capital() / self._gld_price)
                    if self._gld_price > 0 else 0
                )
                current_signed = self._current_gld_shares_signed()
                sell_qty = max(0, int(current_signed)) + target_short
                if sell_qty > 0:
                    self._place_moc_short(
                        sell_qty,
                        reason=(
                            f"Close {ts.date()}: reset-cadence pause "
                            f"({self._reset_cooldown_remaining}d remaining) — "
                            f"MOC short overnight entry"
                        ),
                    )
                elif self.portfolio and self._gld_price > 0:
                    logger.error(
                        f"Close {ts.date()}: reset-cadence short skipped — "
                        f"computed 0 shares at ${self._gld_price:.2f}"
                    )
            else:
                # GLL fallback: this account can't sell short (or capability
                # is unconfirmed — treated the same as "can't", conservatively).
                # Two separate orders, since GLL is a different symbol from
                # GLD and the single-order crossing-through-zero trick only
                # works within one symbol: sell any existing GLD long first
                # (first pause evening only), then buy GLL at half notional
                # for the overnight hedge (every paused evening — flat again
                # each morning, same cadence as the direct short).
                gld_qty = self._current_gld_shares()
                if gld_qty > 0:
                    self._emit_sell(
                        qty=gld_qty,
                        reason=(
                            f"Close {ts.date()}: reset-cadence pause, GLL fallback "
                            f"— MKT sell existing GLD long before hedging with GLL"
                        ),
                    )
                gll_shares = (
                    int(_GLL_WEIGHT * self._deployable_capital() / self._gll_price)
                    if self._gll_price > 0 else 0
                )
                if gll_shares > 0:
                    self._place_gll_buy(
                        gll_shares,
                        reason=(
                            f"Close {ts.date()}: reset-cadence pause "
                            f"({self._reset_cooldown_remaining}d remaining) — "
                            f"MOC BUY GLL (1/2 notional) overnight hedge, "
                            f"short selling not permitted on this account"
                        ),
                    )
                elif self.portfolio and self._gll_price > 0:
                    logger.error(
                        f"Close {ts.date()}: reset-cadence GLL hedge skipped — "
                        f"computed 0 shares at ${self._gll_price:.2f}"
                    )
            self._save_state()
            return

        if not self._holding_gld:
            # Never spends beyond what this plugin actually holds — an
            # unfunded plugin places no orders rather than drawing on
            # account-wide capital — but it now deploys ALL of it rather than
            # whatever a constant permitted. Flat here by definition, so this
            # is cash.
            budget = self._deployable_capital()
            shares = int(budget / self._gld_price) if self._gld_price > 0 else 0
            if shares > 0:
                self._place_moc_buy(
                    shares,
                    reason=(
                        f"Close {ts.date()}: MOC overnight entry "
                        f"(tomorrow regime={self._regime}, factors={self._last_factors})"
                    ),
                )
            elif self.portfolio and self._gld_price > 0:
                logger.error(
                    f"Close {ts.date()}: MOC buy skipped — plugin cash "
                    f"${budget:,.2f} buys 0 shares at ${self._gld_price:.2f}. "
                    f"Fund the plugin: ibctl transfer cash _unassigned "
                    f"{self.name} {self.allocation_dollars:.0f} --confirm"
                )
        else:
            self._overnight_holds += 1
            logger.info(
                f"Close {ts.date()}: rolling overnight (no order), "
                f"regime={self._regime}, factors={self._last_factors}"
            )
        # Persist immediately: the regime saved here drives tomorrow's open
        # decision and must survive an overnight crash/restart.
        self._save_state()

    # =========================================================================
    # ORDER EXECUTION
    # =========================================================================

    def _record_trade(self, when: str) -> None:
        """Count a trade, once IB has accepted the order.

        These counters used to increment at the top of each order method,
        before placement — so anything that stopped an order short still
        counted it. On 2026-08-05 a dry_run engine suppressed a live MKT SELL
        of 26 GLD and trade_count still went 19 -> 20, recording a trade that
        never reached the market. A rejection did the same.

        The rule is that the plugin counts a trade unless it has been told the
        order failed. A portfolio returning None said no — suppressed by
        dry_run, or rejected. No portfolio at all (backtests, unit tests) is
        not a refusal: there is nothing there to refuse, the order method logs
        "[no portfolio]" and the trade is assumed, so it still counts.

        The published signal keeps its own timestamp, taken when the decision
        was made: the signal genuinely happened even when the order did not.
        """
        self._trade_count += 1
        self._last_trade_time = when

    def _place_moc_buy(self, shares: int, reason: str) -> None:
        now = datetime.now(timezone.utc).isoformat()

        self.publish(
            "gld_usd_swap_signals",
            {
                "timestamp":  now,
                "action":     "BUY",
                "order_type": "MOC",
                "quantity":   shares,
                "gld_price":  self._gld_price,
                "factors":    self._last_factors,
                "reason":     reason,
            },
            message_type="signal",
        )

        if not self.portfolio:
            self._record_trade(now)
            logger.info(f"[no portfolio] MOC BUY {shares} GLD — {reason}")
            return

        contract               = ContractBuilder.etf("GLD")
        order                  = IbOrder()
        order.action           = "BUY"
        order.totalQuantity    = shares
        order.orderType        = "MOC"
        order.tif              = "DAY"
        order.transmit         = True

        order.orderRef         = self._next_order_ref("BUY")
        oid = self.portfolio.place_order_custom(
            contract, order, decision_price=self._gld_price)
        if oid is not None:
            self._record_trade(now)
            self._pending_order_actions[oid] = "BUY"
            self._pending_order_placed_at[oid] = time.time()
            self._pending_order_types[oid] = order.orderType
            self.register_order(oid)
            # Durable BEFORE we return: the pending-order tracker, trade_count
            # and last_trade_time were memory-only until the 5-minute auto-save,
            # so an ungraceful death inside that window left a live order at IB
            # that the restarted plugin had no record of — and the
            # _restored_pending_buy safety net needs exactly this entry to fire.
            self._save_state()
            logger.info(f"MOC BUY {shares} GLD (order_id={oid} ref={order.orderRef}) — {reason}")
        else:
            logger.error(f"Failed to place MOC BUY {shares} GLD — {reason}")

    def _emit_sell(self, qty: int, reason: str) -> None:
        now = datetime.now(timezone.utc).isoformat()

        self.publish(
            "gld_usd_swap_signals",
            {
                "timestamp":  now,
                "action":     "SELL",
                "order_type": "MKT",
                "quantity":   qty,
                "gld_price":  self._gld_price,
                "factors":    self._last_factors,
                "reason":     reason,
            },
            message_type="signal",
        )

        if not self.portfolio:
            self._record_trade(now)
            logger.info(f"[no portfolio] MKT SELL {qty} GLD — {reason}")
            return

        contract            = ContractBuilder.etf("GLD")
        order               = IbOrder()
        order.action        = "SELL"
        order.totalQuantity = qty
        order.orderType     = "MKT"
        order.tif           = "DAY"
        order.transmit      = True

        order.orderRef         = self._next_order_ref("SELL")
        oid = self.portfolio.place_order_custom(
            contract, order, decision_price=self._gld_price)
        if oid is not None:
            self._record_trade(now)
            self._pending_order_actions[oid] = "SELL"
            self._pending_order_placed_at[oid] = time.time()
            self._pending_order_types[oid] = order.orderType
            self.register_order(oid)
            # Durable BEFORE we return: the pending-order tracker, trade_count
            # and last_trade_time were memory-only until the 5-minute auto-save,
            # so an ungraceful death inside that window left a live order at IB
            # that the restarted plugin had no record of — and the
            # _restored_pending_buy safety net needs exactly this entry to fire.
            self._save_state()
            logger.info(f"MKT SELL {qty} GLD (order_id={oid} ref={order.orderRef}) — {reason}")
        else:
            logger.error(f"Failed to place MKT SELL {qty} GLD — {reason}")

    def _place_moc_short(self, shares: int, reason: str) -> None:
        """Reset-cadence pause: sell to open (or extend into) a short
        position at the closing auction. shares may include both closing an
        existing long and continuing into the short target in one order —
        _apply_signed_fill_to_holdings handles that crossing-through-zero
        correctly on fill, so this is just a SELL like _emit_sell, tagged
        differently so on_order_fill knows to set _short_gld."""
        now = datetime.now(timezone.utc).isoformat()

        self.publish(
            "gld_usd_swap_signals",
            {
                "timestamp":  now,
                "action":     "SELL",
                "order_type": "MOC",
                "quantity":   shares,
                "gld_price":  self._gld_price,
                "factors":    self._last_factors,
                "reason":     reason,
            },
            message_type="signal",
        )

        if not self.portfolio:
            self._record_trade(now)
            logger.info(f"[no portfolio] MOC SHORT SELL {shares} GLD — {reason}")
            return

        contract               = ContractBuilder.etf("GLD")
        order                  = IbOrder()
        order.action           = "SELL"
        order.totalQuantity    = shares
        order.orderType        = "MOC"
        order.tif              = "DAY"
        order.transmit         = True

        order.orderRef         = self._next_order_ref("SHORT_OPEN")
        oid = self.portfolio.place_order_custom(
            contract, order, decision_price=self._gld_price)
        if oid is not None:
            self._record_trade(now)
            self._pending_order_actions[oid] = "SHORT_OPEN"
            self._pending_order_placed_at[oid] = time.time()
            self._pending_order_types[oid] = order.orderType
            self.register_order(oid)
            # Durable BEFORE we return: the pending-order tracker, trade_count
            # and last_trade_time were memory-only until the 5-minute auto-save,
            # so an ungraceful death inside that window left a live order at IB
            # that the restarted plugin had no record of — and the
            # _restored_pending_buy safety net needs exactly this entry to fire.
            self._save_state()
            logger.info(f"MOC SHORT SELL {shares} GLD (order_id={oid} ref={order.orderRef}) — {reason}")
        else:
            logger.error(f"Failed to place MOC SHORT SELL {shares} GLD — {reason}")

    def _place_cover_buy(self, shares: int, reason: str) -> None:
        """Reset-cadence pause: buy to cover the overnight short at the
        market open, going flat for the intraday session."""
        now = datetime.now(timezone.utc).isoformat()

        self.publish(
            "gld_usd_swap_signals",
            {
                "timestamp":  now,
                "action":     "BUY",
                "order_type": "MKT",
                "quantity":   shares,
                "gld_price":  self._gld_price,
                "factors":    self._last_factors,
                "reason":     reason,
            },
            message_type="signal",
        )

        if not self.portfolio:
            self._record_trade(now)
            logger.info(f"[no portfolio] MKT COVER BUY {shares} GLD — {reason}")
            return

        contract            = ContractBuilder.etf("GLD")
        order               = IbOrder()
        order.action        = "BUY"
        order.totalQuantity = shares
        order.orderType     = "MKT"
        order.tif           = "DAY"
        order.transmit      = True

        order.orderRef         = self._next_order_ref("SHORT_COVER")
        oid = self.portfolio.place_order_custom(
            contract, order, decision_price=self._gld_price)
        if oid is not None:
            self._record_trade(now)
            self._pending_order_actions[oid] = "SHORT_COVER"
            self._pending_order_placed_at[oid] = time.time()
            self._pending_order_types[oid] = order.orderType
            self.register_order(oid)
            # Durable BEFORE we return: the pending-order tracker, trade_count
            # and last_trade_time were memory-only until the 5-minute auto-save,
            # so an ungraceful death inside that window left a live order at IB
            # that the restarted plugin had no record of — and the
            # _restored_pending_buy safety net needs exactly this entry to fire.
            self._save_state()
            logger.info(f"MKT COVER BUY {shares} GLD (order_id={oid} ref={order.orderRef}) — {reason}")
        else:
            logger.error(f"Failed to place MKT COVER BUY {shares} GLD — {reason}")

    def _place_gll_buy(self, shares: int, reason: str) -> None:
        """Reset-cadence pause, GLL fallback: buy GLL at the closing auction
        for the overnight hedge — used instead of a GLD short when this
        account can't sell short. Mirrors _place_moc_short's cadence exactly
        (fresh position every paused evening, closed every paused morning),
        just on a different symbol via an ordinary long purchase."""
        now = datetime.now(timezone.utc).isoformat()

        self.publish(
            "gld_usd_swap_signals",
            {
                "timestamp":  now,
                "action":     "BUY",
                "order_type": "MOC",
                "quantity":   shares,
                "gll_price":  self._gll_price,
                "factors":    self._last_factors,
                "reason":     reason,
            },
            message_type="signal",
        )

        if not self.portfolio:
            self._record_trade(now)
            logger.info(f"[no portfolio] MOC BUY {shares} GLL — {reason}")
            return

        contract               = ContractBuilder.etf("GLL")
        order                  = IbOrder()
        order.action           = "BUY"
        order.totalQuantity    = shares
        order.orderType        = "MOC"
        order.tif              = "DAY"
        order.transmit         = True

        order.orderRef         = self._next_order_ref("GLL_OPEN")
        oid = self.portfolio.place_order_custom(
            contract, order, decision_price=self._gll_price)
        if oid is not None:
            self._record_trade(now)
            self._pending_order_actions[oid] = "GLL_OPEN"
            self._pending_order_placed_at[oid] = time.time()
            self._pending_order_types[oid] = order.orderType
            self.register_order(oid)
            # Durable BEFORE we return: the pending-order tracker, trade_count
            # and last_trade_time were memory-only until the 5-minute auto-save,
            # so an ungraceful death inside that window left a live order at IB
            # that the restarted plugin had no record of — and the
            # _restored_pending_buy safety net needs exactly this entry to fire.
            self._save_state()
            logger.info(f"MOC BUY {shares} GLL (order_id={oid} ref={order.orderRef}) — {reason}")
        else:
            logger.error(f"Failed to place MOC BUY {shares} GLL — {reason}")

    def _place_gll_sell(self, shares: int, reason: str) -> None:
        """Reset-cadence pause, GLL fallback: sell the overnight GLL hedge
        at the market open, going flat for the intraday session — mirrors
        _place_cover_buy's cadence, an ordinary sell instead of a cover."""
        now = datetime.now(timezone.utc).isoformat()

        self.publish(
            "gld_usd_swap_signals",
            {
                "timestamp":  now,
                "action":     "SELL",
                "order_type": "MKT",
                "quantity":   shares,
                "gll_price":  self._gll_price,
                "factors":    self._last_factors,
                "reason":     reason,
            },
            message_type="signal",
        )

        if not self.portfolio:
            self._record_trade(now)
            logger.info(f"[no portfolio] MKT SELL {shares} GLL — {reason}")
            return

        contract            = ContractBuilder.etf("GLL")
        order               = IbOrder()
        order.action        = "SELL"
        order.totalQuantity = shares
        order.orderType     = "MKT"
        order.tif           = "DAY"
        order.transmit      = True

        order.orderRef         = self._next_order_ref("GLL_CLOSE")
        oid = self.portfolio.place_order_custom(
            contract, order, decision_price=self._gll_price)
        if oid is not None:
            self._record_trade(now)
            self._pending_order_actions[oid] = "GLL_CLOSE"
            self._pending_order_placed_at[oid] = time.time()
            self._pending_order_types[oid] = order.orderType
            self.register_order(oid)
            # Durable BEFORE we return: the pending-order tracker, trade_count
            # and last_trade_time were memory-only until the 5-minute auto-save,
            # so an ungraceful death inside that window left a live order at IB
            # that the restarted plugin had no record of — and the
            # _restored_pending_buy safety net needs exactly this entry to fire.
            self._save_state()
            logger.info(f"MKT SELL {shares} GLL (order_id={oid} ref={order.orderRef}) — {reason}")
        else:
            logger.error(f"Failed to place MKT SELL {shares} GLL — {reason}")

    def _alert(self, kind: str, message: str, **data) -> None:
        """Log at ERROR and publish to the 'alerts' channel.

        The watchdog plugin's sink turns alerts-channel messages into
        alerts.jsonl entries and optional webhook notifications — the path
        that reaches a human when nobody is watching the logs.
        """
        logger.error(f"[alert:{kind}] {message}")
        if self._message_bus is not None:
            self.publish(
                "alerts",
                {
                    "kind":      kind,
                    "message":   message,
                    "plugin":    self.name,
                    "timestamp": datetime.now(timezone.utc).isoformat(),
                    **data,
                },
                message_type="alert",
            )

    def _resync_holding_flag(self) -> str:
        """Re-derive holding_gld from the plugin's own holdings.

        Nothing but a fill removes shares from holdings, so once an order is
        dead the holdings ARE the truth: shares that failed to sell are still
        held, and a buy that never filled bought nothing. Without this the flag
        drifts from them — a rejected MOC BUY left holding_gld=True across a
        restart on 2026-09-14, which would have made the next close take the
        "rolling overnight" branch and skip its re-entry.

        Refuses to act on a ledger it cannot read: with holdings unloaded
        every accessor reports 0, and flipping the flag to False on that would
        make the next close place a duplicate entry. An unreadable ledger is
        not evidence of being flat.

        Returns a short description of what changed, for the caller's alert.
        """
        if self.holdings is None:
            return f"holding_gld={self._holding_gld} (holdings unavailable, not resynced)"
        signed = self._current_gld_shares_signed()
        was, self._holding_gld = self._holding_gld, signed > 0
        if was == self._holding_gld:
            return f"holding_gld={self._holding_gld} (unchanged, {signed:g} shares)"
        logger.warning(
            f"holding_gld {was} -> {self._holding_gld}: resynced from holdings "
            f"({signed:g} GLD shares)"
        )
        return f"holding_gld={was} -> {self._holding_gld} ({signed:g} shares)"

    def _expire_stale_pending_orders(self) -> None:
        """Drop pending orders whose session moment has passed.

        An order that can no longer do anything useful must leave the tracker,
        or the hold flag and the stuck-order alerter keep reasoning from it
        forever. See _MKT_PENDING_EXPIRY_ET / _MOC_PENDING_EXPIRY_ET for why
        the deadline differs by order type, and why this cancels at IB first
        rather than only clearing local state.
        """
        now_et = datetime.now(_NY_TZ)
        for oid in list(self._pending_order_actions):
            placed = self._pending_order_placed_at.get(oid)
            if placed is None:
                continue
            order_type = self._pending_order_types.get(oid, "MOC")
            placed_et = datetime.fromtimestamp(placed, tz=_NY_TZ)
            if order_type == "MOC":
                # A MOC stays live until the closing auction prints, so its
                # expiry hangs off the real bell: 16:15 on a normal day,
                # 13:15 when the exchange shuts at 13:00. Expiring at a fixed
                # 16:15 on a half day would leave a dead order tracked for
                # three hours after the auction it was meant for.
                hh, mm = _MOC_PENDING_EXPIRY_ET
                close = self._session_close_et(placed_et.date())
                if close != _REGULAR_CLOSE:
                    after = (datetime.combine(placed_et.date(), close)
                             + _MOC_EXPIRY_AFTER_CLOSE)
                    hh, mm = after.hour, after.minute
            else:
                hh, mm = _MKT_PENDING_EXPIRY_ET
            deadline = placed_et.replace(
                hour=hh, minute=mm, second=0, microsecond=0
            )
            if now_et <= deadline:
                continue

            action = self._pending_order_actions.pop(oid, None)
            self._pending_order_placed_at.pop(oid, None)
            self._pending_order_types.pop(oid, None)
            self._pending_alerted.discard(oid)

            cancelled = False
            if self.portfolio:
                try:
                    cancelled = bool(self.portfolio.cancel_order(oid))
                except Exception as e:
                    logger.error(f"cancel_order({oid}) failed during expiry: {e}")

            holding = self._resync_holding_flag()
            self._alert(
                "order_expired",
                f"{action} order {oid} ({order_type}) expired — past its "
                f"{hh:02d}:{mm:02d} ET deadline with no fill; "
                f"cancel_sent={cancelled}; unsold shares remain in holdings, "
                f"{holding}",
                order_id=oid, action=action, order_type=order_type,
                cancel_sent=cancelled,
            )
            self._save_state()

    def _check_pending_order_age(self) -> None:
        """Alert once per order that has no fill/terminal status past the
        threshold. Runs on live bar callbacks, so it covers intraday orders;
        the watchdog plugin covers the overnight MOC window on wall clock.
        Retiring those orders is _expire_stale_pending_orders' job — this pass
        only reads the tracker, that one mutates it."""
        now = time.time()
        for oid, placed in self._pending_order_placed_at.items():
            if oid in self._pending_alerted:
                continue
            age = now - placed
            if age > _PENDING_ORDER_ALERT_SECONDS:
                self._pending_alerted.add(oid)
                action = self._pending_order_actions.get(oid, "?")
                self._alert(
                    "stuck_order",
                    f"{action} order {oid} unresolved for {age / 60:.0f} min — "
                    f"no fill or terminal status from IB; check TWS",
                    order_id=oid, action=action, age_seconds=int(age),
                )

    def _current_gld_shares(self) -> int:
        """GLD shares in THIS plugin's holdings (its allocated slice) — not the
        account-wide GLD position. Reading portfolio.positions here would let the
        plugin sell GLD held by other plugins or unrelated account activity
        (hazard #2); scope strictly to the plugin's own holdings instead.

        Clamped to >= 0: only ever used by the long-side flow, where a
        negative reading would mean something is already wrong. Use
        _current_gld_shares_signed() for anything that needs to see a short."""
        if self.holdings:
            pos = self.holdings.get_position("GLD")
            if pos:
                return max(0, int(pos.quantity))
        return 0

    def _current_gld_shares_signed(self) -> float:
        """Signed GLD share count in this plugin's holdings — negative means
        short. HoldingPosition.quantity has no non-negative guard (that guard
        lives only in remove_position(), which the short leg doesn't use), so
        this is a plain read, not a special short-aware accessor."""
        if self.holdings:
            pos = self.holdings.get_position("GLD")
            if pos:
                return pos.quantity
        return 0.0

    def _deployable_capital(self) -> float:
        """What this plugin may put to work: its own NAV, optionally capped.

        Size follows the capital the plugin actually holds rather than a fixed
        dollar figure. A fixed figure ratchets, and only downward: a losing
        plugin is held down by its shrunken cash, while a winning one has its
        gains stranded as idle cash it may never redeploy. Position size can
        decay but never grow.

        It also silently ignored funding. Transferring shares in raises
        holdings but not the amount the plugin would trade, which is how a
        50-share seed came to re-enter at 25 on 2026-09-14 — the plugin sold
        what it had been given and bought back what the constant allowed.

        Cash is exact; a position is mark-to-market and only as good as the
        last print. That distinction does not bite here: entries are placed
        when flat, where NAV is simply cash.

        allocation_dollars is now an optional CEILING rather than the size
        itself — 0 means uncapped, use what it has. Offline (a backtest, or
        no portfolio attached) there is no NAV to read and the constant is
        the only size available, so it is used directly and must be set.
        """
        if self.portfolio is None or self.holdings is None:
            return self.allocation_dollars
        nav = max(0.0, self._current_nav())
        cap = self.allocation_dollars
        return min(nav, cap) if cap > 0 else nav

    def _current_nav(self) -> float:
        """Mark-to-market NAV: cash + signed shares * current price.

        Equivalent to holdings.total_value now that HoldingPosition.market_value
        is a derived property (plugins/base.py) rather than a field add_position()
        could forget to set — computed explicitly here anyway to stay scoped to
        this plugin's own GLD position specifically, rather than summing every
        position in holdings. Sign-agnostic: a short's mark-to-market P&L falls
        out correctly (price up -> position value more negative -> NAV down)
        with no special-casing.
        """
        if not self.holdings:
            return 0.0
        return self.holdings.current_cash + self._current_gld_shares_signed() * self._gld_price

    def _update_reset_cadence(self) -> None:
        """Track daily NAV return and evaluate the reset-cadence trigger.

        Only accumulates/evaluates while NOT already paused (mirrors
        apply_reset_cadence in volomom: paused days are `continue`d without
        touching the trailing window at all, so the window doesn't fill with
        paused-period returns and a fresh window builds once normal
        operation resumes). _prior_nav still updates unconditionally so the
        first post-pause day computes a real return instead of comparing
        against a stale pre-pause NAV.
        """
        nav = self._current_nav()
        if (self._prior_nav is not None and self._prior_nav > 0
                and self._reset_cooldown_remaining == 0):
            daily_ret = nav / self._prior_nav - 1.0
            self._daily_returns.append(daily_ret)
            if len(self._daily_returns) == self.reset_lookback_days:
                trailing = 1.0
                for r in self._daily_returns:
                    trailing *= (1 + r)
                trailing -= 1.0
                if trailing < self.reset_threshold:
                    self._reset_cooldown_remaining = self.reset_cooldown_days
                    self._daily_returns.clear()
                    # Safety net: normally checked once at startup, but if
                    # reset_cadence_enabled was turned on mid-session (after
                    # start() already ran), this is the first point a pause
                    # is about to act — capability must be known before that,
                    # not discovered via a rejected order this same evening.
                    self._maybe_check_short_selling_capability()
                    self._alert(
                        "reset_cadence_triggered",
                        f"Trailing {self.reset_lookback_days}d return {trailing:+.1%} "
                        f"below threshold {self.reset_threshold:+.1%} — entering "
                        f"{self.reset_cooldown_days}-trading-day short-overnight pause "
                        f"({'short GLD' if self._short_selling_permitted else '1/2 GLL fallback'})",
                        trailing_return=trailing, threshold=self.reset_threshold,
                    )
        self._prior_nav = nav

    def _apply_signed_fill_to_holdings(self, signed_qty: float, price: float,
                                        symbol: str = "GLD") -> None:
        """Apply a fill's signed share delta to holdings — positive for a
        buy, negative for a sell — regardless of whether the resulting
        position ends up long, short, or flat.

        add_position() has no non-negative guard (unlike remove_position(),
        which isn't used here), so a single call handles every transition:
        opening a short, covering one, or a combined sell that closes an
        existing long and continues into a new short in one fill. Also used
        for the GLL fallback hedge (always a plain long, never negative),
        which is why symbol is a parameter rather than hardcoded.
        """
        if not self.holdings or signed_qty == 0:
            return
        default_price = self._gld_price if symbol == "GLD" else self._gll_price
        px = price if price > 0 else default_price
        self.holdings.add_position(symbol, signed_qty, cost_basis=px, current_price=px)
        self.holdings.add_cash(-signed_qty * price)
        self.save_holdings()

    # =========================================================================
    # SIGNALS
    # =========================================================================

    def calculate_signals(self) -> List[TradeSignal]:
        # Orders are placed directly; the signal queue is not used.
        return []

    # =========================================================================
    # ORDER FILL / STATUS
    # =========================================================================

    def on_order_fill(self, order_record) -> None:
        action = self._pending_order_actions.pop(order_record.order_id, None)
        self._pending_order_placed_at.pop(order_record.order_id, None)
        self._pending_order_types.pop(order_record.order_id, None)
        self._pending_alerted.discard(order_record.order_id)
        qty    = float(order_record.filled_quantity or 0)
        price  = float(order_record.avg_fill_price or 0.0)

        if action == "BUY":
            self._holding_gld = True
            self._overnight_holds += 1
            self._apply_fill_to_holdings("BUY", qty, price)
            logger.info(f"MOC BUY filled: {qty:.0f} GLD @ ${price:.2f}")
        elif action == "SELL":
            self._holding_gld = False
            self._apply_fill_to_holdings("SELL", qty, price)
            logger.info(f"MKT SELL filled: {qty:.0f} GLD @ ${price:.2f}")
        elif action in ("SHORT_OPEN", "SHORT_COVER"):
            # Signed delta, not a fixed direction: a SHORT_OPEN sell may
            # cross through zero in one fill if it was also closing an
            # existing long (see _place_moc_short), so the resulting flags
            # are read back from the position after the fill lands rather
            # than assumed from the action tag.
            signed_qty = -qty if action == "SHORT_OPEN" else qty
            self._apply_signed_fill_to_holdings(signed_qty, price)
            resulting = self._current_gld_shares_signed()
            self._holding_gld = resulting > 0
            self._short_gld   = resulting < 0
            verb = "SHORT SELL" if action == "SHORT_OPEN" else "COVER BUY"
            logger.info(
                f"{verb} filled: {qty:.0f} GLD @ ${price:.2f} "
                f"(resulting position: {resulting:+.0f})"
            )
        elif action in ("GLL_OPEN", "GLL_CLOSE"):
            # GLL is only ever held long (it's the no-shorting-required
            # fallback), so the sign is fixed by the action, unlike the
            # GLD short leg above.
            signed_qty = qty if action == "GLL_OPEN" else -qty
            self._apply_signed_fill_to_holdings(signed_qty, price, symbol="GLL")
            self._holding_gll = self._current_gll_shares_signed() > 0
            verb = "BUY" if action == "GLL_OPEN" else "SELL"
            logger.info(
                f"GLL {verb} filled: {qty:.0f} GLL @ ${price:.2f} "
                f"(holding_gll={self._holding_gll})"
            )
        if action:
            self._save_state()

    def _apply_fill_to_holdings(self, action: str, qty: float, price: float) -> None:
        """Record a fill in this plugin's holdings ledger.

        Without this, bought shares never enter holdings.json: the open-time
        sell would always find 0 shares (strategy stuck long), and after a
        restart the startup account reconciliation would sweep the shares to
        _unassigned while this plugin — seeing empty holdings — buys another
        full allocation.  Holdings are the plugin's source of truth for what
        it may sell and how much cash it may spend, so every fill must land
        here.  (MOC can fill above the 15:45 close; a small negative cash
        balance after slippage is bookkeeping, corrected by reconciliation.)
        """
        if not self.holdings or qty <= 0:
            return
        if action == "BUY":
            self.holdings.add_position("GLD", qty, cost_basis=price,
                                       current_price=price)
            self.holdings.add_cash(-qty * price)
        else:
            self.holdings.remove_position("GLD", qty)
            self.holdings.add_cash(qty * price)
        self.save_holdings()

    def on_commission(self, exec_id: str, commission: float,
                      realized_pnl: float, currency: str) -> None:
        """Charge the execution's commission to this plugin's cash.

        Fills book price × quantity only. Until this existed, every
        commission ($1.00-$1.37 a trade live) was left in the ledger and
        resurfaced as a cash_mismatch the reconcile pushed onto _unassigned.
        The executive only calls this for new executions, not replays after
        a reconnect or restart, so each commission is charged once.
        """
        if not self.holdings or not commission or commission <= 0:
            return
        if currency and currency.upper() != "USD":
            logger.warning(f"Commission {commission} {currency} on {exec_id} "
                           f"not booked: ledger is USD-only")
            return
        self.holdings.add_cash(-commission)
        self.save_holdings()
        logger.info(f"Commission ${commission:.2f} booked to cash (exec {exec_id})")

    def on_order_status(self, order_record) -> None:
        from ib.models import OrderStatus
        if order_record.status not in (
            OrderStatus.CANCELLED, OrderStatus.INACTIVE, OrderStatus.ERROR
        ):
            return
        action = self._pending_order_actions.pop(order_record.order_id, None)
        self._pending_order_placed_at.pop(order_record.order_id, None)
        self._pending_order_types.pop(order_record.order_id, None)
        self._pending_alerted.discard(order_record.order_id)
        if action:
            # Any fills that did happen have already been applied by
            # on_order_fill, so holdings carry both the filled part and the
            # unsold remainder. Derive the flag from them.
            holding = self._resync_holding_flag()
            self._alert(
                "order_terminal",
                f"{action} order {order_record.order_id} "
                f"{order_record.status.value} — "
                f"unsold shares remain in holdings, {holding}",
                order_id=order_record.order_id,
                action=action,
                status=order_record.status.value,
            )
            self._save_state()   # drop the terminal order from persisted pending

    def on_ib_error(self, req_id: int, error_code: int, error_string: str) -> None:
        is_order = req_id in self._pending_order_actions

        # Outright rejection: clear pending-order state so the stuck-order
        # alerter and watchdog stop re-firing every 30 min. Idempotent with
        # on_order_status (whichever fires second finds nothing to pop and
        # no-ops via the `if action` guard there).
        if is_order and error_code in _TERMINAL_REJECT_CODES:
            action = self._pending_order_actions.pop(req_id, None)
            self._pending_order_placed_at.pop(req_id, None)
            self._pending_order_types.pop(req_id, None)
            self._pending_alerted.discard(req_id)
            # A reject means no fill, so the holdings are already correct:
            # unsold shares are still there, an unfilled buy bought nothing.
            # Resync the flag to them rather than leaving it where the order
            # left it — a stale True here is what would make the next close
            # skip its re-entry.
            holding = self._resync_holding_flag()
            self._alert(
                "order_rejected",
                f"{action} order {req_id} rejected by IB "
                f"[code={error_code}] {error_string} — "
                f"no fill occurred; unsold shares remain in holdings, "
                f"{holding}",
                order_id=req_id, action=action,
                error_code=error_code, error_string=error_string,
            )
            self._save_state()
            return

        self._alert(
            "ib_error",
            f"IB error on {'order' if is_order else 'request'} {req_id}: "
            f"code={error_code} {error_string}",
            req_id=req_id, error_code=error_code, is_order=is_order,
        )

    # =========================================================================
    # REQUESTS / CLI
    # =========================================================================

    def handle_request(self, request_type: str, payload: Dict) -> Dict:
        if request_type == "get_status":
            return {
                "success": True,
                "data": {
                    "version":               self.VERSION,
                    "holding_gld":           self._holding_gld,
                    "regime":                self._regime,
                    "regime_at_prior_close": self._regime_at_prior_close,
                    "signal_factors":        self._last_factors,
                    "gld_price":             self._gld_price,
                    "uup_price":             self._uup.price,
                    "tlt_price":             self._tlt.price,
                    "rinf_price":            self._rinf.price,
                    "gld_in_uptrend":        self._gld_in_uptrend,
                    "gld_meta_fast":         round(self._gld_meta_fast, 2),
                    "gld_meta_slow":         round(self._gld_meta_slow, 2),
                    "uup_warmed_up":         self._uup.warmed_up(self.slow_bars),
                    "tlt_warmed_up":         self._tlt.warmed_up(self.slow_bars),
                    "rinf_warmed_up":        self._rinf.warmed_up(self.slow_bars),
                    "meta_warmed_up":        len(self._gld_meta_closes) >= self.meta_slow_bars,
                    "uup_bars":              len(self._uup.closes),
                    "tlt_bars":              len(self._tlt.closes),
                    "rinf_bars":             len(self._rinf.closes),
                    "uup_derivative":        round(self._uup.derivative,  5),
                    "tlt_derivative":        round(self._tlt.derivative,  5),
                    "rinf_derivative":       round(self._rinf.derivative, 5),
                    "trade_count":           self._trade_count,
                    "overnight_holds":       self._overnight_holds,
                    "intraday_holds":        self._intraday_holds,
                    "last_trade_time":       self._last_trade_time,
                    "reset_cadence_enabled": self.reset_cadence_enabled,
                    "short_gld":             self._short_gld,
                    "reset_cooldown_remaining": self._reset_cooldown_remaining,
                    "daily_returns_tracked": len(self._daily_returns),
                    "current_nav":           round(self._current_nav(), 2),
                },
            }

        if request_type == "get_parameters":
            return {
                "success": True,
                "data": {
                    "fast_bars":             self.fast_bars,
                    "slow_bars":             self.slow_bars,
                    "meta_fast_bars":        self.meta_fast_bars,
                    "meta_slow_bars":        self.meta_slow_bars,
                    "vol_window":            self.vol_window,
                    "derivative_percentile": self.derivative_percentile,
                    "allocation_dollars":    self.allocation_dollars,
                    "reset_cadence_enabled": self.reset_cadence_enabled,
                    "reset_lookback_days":   self.reset_lookback_days,
                    "reset_cooldown_days":   self.reset_cooldown_days,
                    "reset_threshold":       self.reset_threshold,
                },
            }

        if request_type == "set_parameter":
            key, value = payload.get("key"), payload.get("value")
            if not key or value is None:
                return {"success": False, "message": "Requires 'key' and 'value'"}
            return self._set_parameter(key, value)

        if request_type == "force_regime":
            regime = payload.get("regime")
            if regime not in (REGIME_GOLD, REGIME_CASH, REGIME_UNKNOWN):
                return {"success": False, "message": f"Invalid regime '{regime}'"}
            self._regime_at_prior_close = regime
            logger.info(f"Prior-close regime forced to: {regime}")
            return {"success": True, "message": f"regime_at_prior_close={regime}"}

        return {"success": False, "message": f"Unknown request: {request_type}"}

    def _set_parameter(self, key: str, value) -> Dict:
        try:
            if key == "fast_bars":
                v = max(1, int(value))
                if v >= self.slow_bars:
                    return {"success": False, "message": "fast_bars must be < slow_bars"}
                self.fast_bars = v
            elif key == "slow_bars":
                self.slow_bars = max(self.fast_bars + 1, int(value))
                for state in (self._uup, self._tlt, self._rinf):
                    state.closes = deque(list(state.closes),
                                        maxlen=max(80, self.slow_bars + 10))
            elif key == "meta_fast_bars":
                v = max(1, int(value))
                if v >= self.meta_slow_bars:
                    return {"success": False, "message": "meta_fast_bars must be < meta_slow_bars"}
                self.meta_fast_bars = v
            elif key == "meta_slow_bars":
                self.meta_slow_bars = max(self.meta_fast_bars + 1, int(value))
                self._gld_meta_closes = deque(list(self._gld_meta_closes),
                                              maxlen=max(80, self.meta_slow_bars + 10))
            elif key == "vol_window":
                self.vol_window = max(5, int(value))
            elif key == "derivative_percentile":
                self.derivative_percentile = max(1, min(99, int(value)))
            elif key == "allocation_dollars":
                self.allocation_dollars = max(0.0, float(value))
            elif key == "regime_deadband":
                v = float(value)
                if v < 0:
                    return {"success": False, "message": "regime_deadband must be >= 0"}
                self.regime_deadband = v
            elif key == "reset_cadence_enabled":
                self.reset_cadence_enabled = bool(value)
            elif key == "reset_lookback_days":
                v = max(1, int(value))
                self.reset_lookback_days = v
                self._daily_returns = deque(list(self._daily_returns), maxlen=v)
            elif key == "reset_cooldown_days":
                self.reset_cooldown_days = max(1, int(value))
            elif key == "reset_threshold":
                v = float(value)
                if v >= 0:
                    return {"success": False, "message": "reset_threshold must be negative (a drawdown)"}
                self.reset_threshold = v
            else:
                return {"success": False, "message": f"Unknown parameter: {key}"}
        except (TypeError, ValueError) as exc:
            return {"success": False, "message": f"Invalid value for {key}: {exc}"}
        logger.info(f"Parameter updated: {key}={value}")
        return {"success": True, "message": f"Set {key}={value}"}

    def cli_help(self) -> str:
        return (
            "gld_usd_swap v3 commands:\n"
            "  plugin request gld_usd_swap get_status {}\n"
            "  plugin request gld_usd_swap get_parameters {}\n"
            "  plugin request gld_usd_swap set_parameter '{\"key\": \"fast_bars\",             \"value\": 5}'\n"
            "  plugin request gld_usd_swap set_parameter '{\"key\": \"slow_bars\",             \"value\": 20}'\n"
            "  plugin request gld_usd_swap set_parameter '{\"key\": \"meta_fast_bars\",        \"value\": 20}'\n"
            "  plugin request gld_usd_swap set_parameter '{\"key\": \"meta_slow_bars\",        \"value\": 60}'\n"
            "  plugin request gld_usd_swap set_parameter '{\"key\": \"vol_window\",            \"value\": 20}'\n"
            "  plugin request gld_usd_swap set_parameter '{\"key\": \"derivative_percentile\", \"value\": 50}'\n"
            "  plugin request gld_usd_swap set_parameter '{\"key\": \"allocation_dollars\",    \"value\": 10000}'\n"
            "  plugin request gld_usd_swap set_parameter '{\"key\": \"regime_deadband\",       \"value\": 1e-8}'\n"
            "  plugin request gld_usd_swap set_parameter '{\"key\": \"reset_cadence_enabled\", \"value\": true}'\n"
            "  plugin request gld_usd_swap set_parameter '{\"key\": \"reset_lookback_days\",   \"value\": 42}'\n"
            "  plugin request gld_usd_swap set_parameter '{\"key\": \"reset_cooldown_days\",   \"value\": 126}'\n"
            "  plugin request gld_usd_swap set_parameter '{\"key\": \"reset_threshold\",       \"value\": -0.08}'\n"
            "  plugin request gld_usd_swap force_regime '{\"regime\": \"gold\"}'\n"
            "  plugin request gld_usd_swap force_regime '{\"regime\": \"cash\"}'\n"
        )
