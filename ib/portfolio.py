"""
portfolio.py - Portfolio loading and management

Handles downloading positions, market data, and account information
from Interactive Brokers. Supports both snapshot and streaming market data.
"""

import asyncio
import json
import logging
import threading
import time
from pathlib import Path
from typing import Any, Dict, List, Optional, Callable
import re
from datetime import datetime, timezone

from ibapi.contract import Contract
from ibapi.ticktype import TickTypeEnum
from ibapi.account_summary_tags import AccountSummaryTags

from ibapi.order import Order

from .client import IBClient
from .models import (
    Position,
    AssetType,
    AccountSummary,
    Bar,
    BarSize,
    OrderRecord,
    OrderStatus,
    TERMINAL_ORDER_REJECT_CODES,
    CommissionAndFeesReport,
    PnLData,
)
from .execution_db import (
    ExecutionDatabase,
    ExecutionRecord,
    CommissionRecord,
    get_execution_db,
)
logger = logging.getLogger(__name__)


# IB error codes that are purely advisory notices about an order preset/
# parameter, not a rejection — a whatIf order can still receive a clean
# openOrder response afterward. Confirmed live: 10349 ("Order TIF was set
# to DAY based on order preset") fired on a whatIf SELL for an account
# later confirmed permitted via openOrder in the same request — treating
# it as terminal would have reported a false rejection.
_WHATIF_ADVISORY_CODES = frozenset({10349})

# IB errors that end a historical data request (historicalDataEnd never
# follows). 162 covers both "HMDS query returned no data" — a real answer —
# and pacing violations and cancellations, which are not; see
# historical_error_is_no_data. 200 = no security definition, 321 = request
# validation error, 354 = market data not subscribed.
HISTORICAL_REQUEST_ERRORS = frozenset({162, 200, 321, 354})


def historical_error_is_no_data(code: int, message: str) -> bool:
    """True only when IB is saying the range genuinely holds no bars."""
    return code == 162 and "no data" in (message or "").lower()


# Tick types we care about for price updates
PRICE_TICK_TYPES = (
    TickTypeEnum.LAST,
    TickTypeEnum.CLOSE,
    TickTypeEnum.DELAYED_LAST,
    TickTypeEnum.DELAYED_CLOSE,
    TickTypeEnum.BID,
    TickTypeEnum.ASK,
    TickTypeEnum.DELAYED_BID,
    TickTypeEnum.DELAYED_ASK,
)

# Mapping tick type to name for display
TICK_TYPE_NAMES = {
    TickTypeEnum.LAST: "LAST",
    TickTypeEnum.CLOSE: "CLOSE",
    TickTypeEnum.DELAYED_LAST: "DELAYED_LAST",
    TickTypeEnum.DELAYED_CLOSE: "DELAYED_CLOSE",
    TickTypeEnum.BID: "BID",
    TickTypeEnum.ASK: "ASK",
    TickTypeEnum.DELAYED_BID: "DELAYED_BID",
    TickTypeEnum.DELAYED_ASK: "DELAYED_ASK",
    TickTypeEnum.HIGH: "HIGH",
    TickTypeEnum.LOW: "LOW",
    TickTypeEnum.OPEN: "OPEN",
    TickTypeEnum.VOLUME: "VOLUME",
}

# Size tick types (from tickSize callback)
SIZE_TICK_TYPES = (
    TickTypeEnum.BID_SIZE,
    TickTypeEnum.ASK_SIZE,
    TickTypeEnum.LAST_SIZE,
    TickTypeEnum.VOLUME,
    TickTypeEnum.DELAYED_BID_SIZE,
    TickTypeEnum.DELAYED_ASK_SIZE,
    TickTypeEnum.DELAYED_LAST_SIZE,
    TickTypeEnum.DELAYED_VOLUME,
)

# Mapping size tick type to name
SIZE_TICK_TYPE_NAMES = {
    TickTypeEnum.BID_SIZE: "BID_SIZE",
    TickTypeEnum.ASK_SIZE: "ASK_SIZE",
    TickTypeEnum.LAST_SIZE: "LAST_SIZE",
    TickTypeEnum.VOLUME: "VOLUME",
    TickTypeEnum.DELAYED_BID_SIZE: "DELAYED_BID_SIZE",
    TickTypeEnum.DELAYED_ASK_SIZE: "DELAYED_ASK_SIZE",
    TickTypeEnum.DELAYED_LAST_SIZE: "DELAYED_LAST_SIZE",
    TickTypeEnum.DELAYED_VOLUME: "DELAYED_VOLUME",
}


# A zone label on an IB time: "Area/Location", or a bare UTC/GMT.
_EXEC_TIME_HAS_ZONE = re.compile(r"\s([A-Za-z_]+/[A-Za-z_]+|UTC|GMT)\s*$")


def _parse_ib_exec_time(time_str: str) -> datetime:
    """Parse IB's execution.time into a UTC-aware datetime.

    THIS USED TO RETURN THE WRONG THING, SILENTLY. It tried two strptime
    formats and, when both failed, returned datetime.now() — so the column
    recorded when we PROCESSED a fill, in whatever zone the host happened to
    be, rather than when the fill happened. Both formats failed on every
    execution this system has ever recorded: IB appends a timezone
    ("20260918 09:30:06 US/Eastern"), which neither pattern accepts. The
    giveaway was microseconds in stored values, which strptime of a
    seconds-resolution format cannot produce; 9 of 9 rows had them.

    So it now shares the bar parser, which already reads IB's whole date
    grammar — epoch, labelled clock time, and the legacy unlabelled form —
    and already maps IB's zone spellings. One parser for one vendor format,
    rather than two that drift.

    An unlabelled time carries no zone of its own, and IB formats in the
    GATEWAY's configured timezone, which the API never reports. It is read as
    US/Eastern, the shared parser's legacy default — a guess, so it is logged
    rather than made quietly. Modern IB labels the zone and this path is not
    reached; if the warning starts appearing, the zone in jts.ini is what
    decides what the value actually meant.
    """
    from .bar_store import parse_ib_bar_dt   # local: avoids an import cycle

    raw = (time_str or "").strip()
    try:
        parsed = parse_ib_bar_dt(raw).astimezone(timezone.utc)
    except (ValueError, TypeError, AttributeError):
        parsed = None
    if parsed is not None:
        if not _EXEC_TIME_HAS_ZONE.search(raw):
            logger.warning(
                "IB execution time %r carries no timezone; reading it as "
                "US/Eastern. If this Gateway is configured to another zone "
                "(jts.ini TimeZone=), the stored instant is wrong by that "
                "offset.", raw)
        return parsed

    logger.warning(
        "Unparseable IB execution time %r — recording the current instant "
        "instead. The stored time is when this fill was PROCESSED, not when "
        "it executed; if this repeats, IB has changed the format again.", raw)
    return datetime.now(timezone.utc)


class Portfolio(IBClient):
    """
    Portfolio manager for Interactive Brokers.

    Extends IBClient with position tracking, market data,
    and account summary functionality.

    Usage:
        portfolio = Portfolio()
        if portfolio.connect():
            portfolio.load()
            for pos in portfolio.positions:
                print(pos)
            portfolio.disconnect()
    """

    def __init__(self, **kwargs):
        """Initialize the portfolio manager"""
        super().__init__(**kwargs)

        # Position storage
        self._positions: Dict[str, Position] = {}
        self._positions_done = asyncio.Event()

        # Market data tracking (for snapshots)
        self._market_data_requests: Dict[int, str] = {}  # reqId -> symbol
        self._market_data_done = asyncio.Event()
        self._market_data_pending = 0
        self._market_data_received = 0

        # Streaming market data (ticks)
        self._streaming: bool = False
        self._stream_subscriptions: Dict[int, str] = {}  # reqId -> symbol
        self._stream_req_ids: Dict[str, int] = {}  # symbol -> reqId
        self._on_tick: Optional[Callable[[str, float, str], None]] = None
        self._on_tick_size: Optional[Callable[[str, int, str], None]] = None
        self._last_prices: Dict[str, Dict[str, float]] = {}  # symbol -> {type: price}
        self._last_sizes: Dict[str, Dict[str, int]] = {}  # symbol -> {type: size}

        # Streaming bar data
        self._bar_streaming: bool = False
        self._bar_subscriptions: Dict[int, str] = {}  # reqId -> symbol
        self._bar_req_ids: Dict[str, int] = {}  # symbol -> reqId
        self._on_bar: Optional[Callable[[Bar], None]] = None
        self._last_bars: Dict[str, Bar] = {}  # symbol -> last bar

        # Historical data requests (one-shot, per-requester callbacks)
        # reqId -> (on_bar_cb, on_end_cb, accumulated_bars)
        self._historical_requests: Dict[int, tuple] = {}
        # req_id -> on_error(code, message) for requests that asked to hear
        # about failures separately from a genuinely empty result
        self._historical_on_error: Dict[int, Callable] = {}

        # keepUpToDate feed monitoring: symbol and last-bar wall-clock time per
        # live-bar subscription, so a watchdog can detect a silently dead feed
        # (e.g. a subscription lost across a reconnect).
        self._kutd_symbols: Dict[int, str] = {}     # reqId -> symbol
        self._kutd_last_bar: Dict[int, float] = {}  # reqId -> time.time() of last bar

        # Contract details requests
        # reqId -> (on_details_cb, on_end_cb, accumulated_details)
        self._contract_details_requests: Dict[int, tuple] = {}

        # Account data
        self._account_summary: Dict[str, AccountSummary] = {}
        self._account_summary_done = asyncio.Event()
        # time.time() of the last COMPLETE summary (accountSummaryEnd), and
        # per-request threading events for refresh_account_summary(), which
        # waits from a thread other than the IB event loop.
        self.account_summary_at: float = 0.0
        self._account_summary_waiters: Dict[int, threading.Event] = {}

        # Forex cash balances (for synthetic forex positions from short sales)
        # When you sell EUR.USD, you get negative EUR cash balance instead of a position
        self._forex_cash: Dict[str, float] = {}  # currency -> cash balance (e.g., {"EUR": -20000})
        self._forex_rates: Dict[str, float] = {}  # currency -> exchange rate to USD
        self._forex_positions: Dict[str, Position] = {}  # symbol -> synthetic forex position
        self._forex_cost_basis: Dict[str, float] = {}  # currency -> original cost basis (persisted)
        self._account_updates_done = asyncio.Event()

        # Execution tracking
        self._executions_done = asyncio.Event()
        self._execution_db: Optional[ExecutionDatabase] = None

        # Open-order download completion. A threading.Event, not asyncio: it
        # is set from the IB reader thread and waited on by synchronous
        # callers (plugin start-up resync), where an asyncio.Event would be
        # signalled off-loop and might not wake the waiter promptly.
        self._open_orders_done = threading.Event()

        # Load persisted forex cost basis
        self._load_forex_cost_basis()

        # The account every order from this engine is tagged with. Set once at
        # startup from --account (see environment.resolve_account); left None
        # for callers that never resolved one, in which case placeOrder falls
        # back to a sole managed account and refuses when there are several.
        self.trading_account: Optional[str] = None

        # IB requires every order message from an automated trading system —
        # placements, revisions and cancellations alike — to carry the ID of
        # the team or individual operating the system at the time. The field
        # is Order.extOperator / OrderCancel.extOperator (ibapi, gated by
        # MIN_SERVER_VER_EXT_OPERATOR = 105).
        #
        # Two identities, because IB distinguishes who is at the controls:
        # anything the strategies place on their own is automated; anything a
        # person initiates through ibctl is manual. Both are set at startup
        # from configuration and are deliberately NOT defaults in code — they
        # identify real people and belong with the account id, outside the
        # repository.
        self.operator_id: Optional[str] = None          # automated
        self.manual_operator_id: Optional[str] = None   # human via ibctl

        # Order tracking
        self._orders: Dict[int, OrderRecord] = {}  # orderId -> OrderRecord
        self._pending_orders: Dict[int, asyncio.Event] = {}  # orderId -> completion event
        self._on_order_status: Optional[Callable[[OrderRecord], None]] = None

        # whatIf order responses, keyed by orderId — separate from the single-
        # slot self._callbacks["openOrder"]/error dispatch (unclaimed elsewhere
        # in this codebase) so a whatIf probe never collides with it, and so
        # concurrent whatIf calls from different callers never collide with
        # each other. See check_short_selling_permitted().
        self._whatif_open_order: Dict[int, Callable] = {}
        self._whatif_error: Dict[int, Callable] = {}

        # When True, every order placement method (place_order, place_order_raw,
        # and therefore place_order_custom) logs and suppresses the order instead
        # of transmitting it to IB.  Set by TradingEngine when the engine runs in
        # OrderExecutionMode.DRY_RUN so that orders placed directly against the
        # portfolio — bypassing the executive's reconciler, e.g. by plugins —
        # are gated by dry-run mode too.
        self.dry_run: bool = False

        # Commission tracking - maps exec_id to commission report
        self._commission_reports: Dict[str, "CommissionAndFeesReport"] = {}
        self._on_commission: Optional[Callable[[str, float, float, str], None]] = None
        # time.time() of the last commission report for a NEW execution (a
        # fill), not a replay. Cash reconciliation needs an account snapshot
        # taken after this, or it books the fill's cash twice.
        self.last_fill_at: float = 0.0

        # Tick-by-tick subscriptions
        self._tbt_subscriptions: Dict[int, str] = {}   # reqId -> symbol
        self._tbt_req_ids: Dict[str, Dict[str, int]] = {}  # symbol -> {tick_type -> reqId}
        self._on_tick_by_tick: Optional[Callable] = None

        # Market depth subscriptions and books
        self._depth_subscriptions: Dict[int, str] = {}       # reqId -> symbol
        self._depth_req_ids: Dict[str, int] = {}              # symbol -> reqId
        self._depth_books: Dict[str, dict] = {}               # symbol -> {"bids": {pos: level}, "asks": {pos: level}}
        self._depth_is_smart: Dict[int, bool] = {}            # reqId -> isSmartDepth
        self._on_depth: Optional[Callable] = None

        # P&L subscriptions
        self._pnl_req_id: Optional[int] = None                  # account-level reqId
        self._pnl_single_req_ids: Dict[int, str] = {}           # reqId -> symbol
        self._pnl_single_symbols: Dict[str, int] = {}           # symbol -> reqId
        self._on_pnl: Optional[Callable[[PnLData], None]] = None  # fires for both account + single

    @property
    def positions(self) -> List[Position]:
        """Get list of all positions including synthetic forex positions"""
        # Combine regular positions with synthetic forex positions
        all_positions = list(self._positions.values())
        all_positions.extend(self._forex_positions.values())
        return all_positions

    @property
    def positions_ready(self) -> bool:
        """Whether ``positions`` can be treated as authoritative RIGHT NOW.

        True only while connected AND the reqPositions snapshot has completed.
        This goes False again on every reconnect: _on_connected re-runs
        ``load()``, which clears both the position dict and _positions_done
        before re-requesting — so for a few seconds after any recovered
        connection, ``positions`` is empty because it has been RESET, not
        because the account is empty. Anything that reconciles against
        ``positions`` must check this, not just ``connected``.

        The ``connected`` conjunction also covers shutdown, where
        _positions_done is set merely to unblock waiters: without it,
        "ready" would read True over a torn-down connection.
        """
        return self.connected and self._positions_done.is_set()

    async def wait_for_positions(self, timeout: float = 30.0) -> bool:
        """Wait until reqPositions has delivered a complete position snapshot.

        Anything that compares plugin ledgers against the account must await
        this first. ``positions`` is an empty list both when the account really
        holds nothing and when the download simply has not happened yet, and the
        two are indistinguishable to a caller — reconciling on the second reads
        every plugin holding as a phantom and deletes it.

        Returns True once the snapshot is complete, False on timeout. A False
        return means the caller must NOT treat ``positions`` as authoritative.
        """
        try:
            await asyncio.wait_for(self._positions_done.wait(), timeout=timeout)
            return True
        except asyncio.TimeoutError:
            logger.warning(
                f"Timed out after {timeout:.0f}s waiting for the position "
                "snapshot; positions are not yet authoritative"
            )
            return False

    @property
    def total_value(self) -> float:
        """Get total portfolio market value"""
        return sum(p.market_value for p in self.positions)

    @property
    def total_pnl(self) -> float:
        """Get total unrealized P&L"""
        return sum(p.unrealized_pnl for p in self.positions)

    @property
    def is_streaming(self) -> bool:
        """Check if streaming is active"""
        return self._streaming and len(self._stream_subscriptions) > 0

    @property
    def streaming_symbols(self) -> List[str]:
        """Get list of symbols currently being streamed"""
        return list(self._stream_subscriptions.values())

    @property
    def is_bar_streaming(self) -> bool:
        """Check if bar streaming is active"""
        return self._bar_streaming and len(self._bar_subscriptions) > 0

    @property
    def bar_streaming_symbols(self) -> List[str]:
        """Get list of symbols currently streaming bars"""
        return list(self._bar_subscriptions.values())

    def get_position(self, symbol: str) -> Optional[Position]:
        """Get a specific position by symbol (including synthetic forex positions)"""
        # Check regular positions first
        pos = self._positions.get(symbol)
        if pos:
            return pos
        # Then check synthetic forex positions
        return self._forex_positions.get(symbol)

    def get_last_price(self, symbol: str, tick_type: str = "LAST") -> Optional[float]:
        """
        Get the last received price for a symbol.

        Args:
            symbol: The symbol to get price for
            tick_type: Type of price (LAST, BID, ASK, etc.)

        Returns:
            Last price or None if not available
        """
        if symbol in self._last_prices:
            return self._last_prices[symbol].get(tick_type)
        return None

    def get_last_bar(self, symbol: str) -> Optional[Bar]:
        """
        Get the last received bar for a symbol.

        Args:
            symbol: The symbol to get bar for

        Returns:
            Last Bar or None if not available
        """
        return self._last_bars.get(symbol)

    @property
    def is_shutting_down(self) -> bool:
        """Check if shutdown is in progress"""
        return getattr(self, '_shutting_down', False)

    def get_account_summary(self, account: Optional[str] = None) -> Optional[AccountSummary]:
        """
        Get account summary.

        Args:
            account: Account ID. If None, uses first managed account.
        """
        if account is None and self.managed_accounts:
            account = self.managed_accounts[0]
        return self._account_summary.get(account)

    def account_snapshot_is_current(self) -> bool:
        """True if the account summary was taken after the latest fill.

        Plugin ledgers book a fill the moment it arrives; the account
        summary is a snapshot. Anything that derives cash from the two
        together (the _unassigned residual) must not use a snapshot older
        than the last fill, or it counts that fill's cash twice."""
        return self.account_summary_at >= self.last_fill_at

    def refresh_account_summary(self, timeout: float = 10.0) -> bool:
        """Re-request the account summary and block until it has arrived.

        For callers on a worker thread (the watchdog's monitor, the startup
        reconcile's to_thread). The answer is delivered on the IB event loop,
        so waiting ON that loop would deadlock: there it returns False at
        once and the caller keeps the snapshot it has.

        Returns True if a complete summary arrived within `timeout`.
        """
        try:
            asyncio.get_running_loop()
            return False
        except RuntimeError:
            pass
        if not self.connected:
            return False
        req_id = self.get_next_req_id()
        done = threading.Event()
        self._account_summary_waiters[req_id] = done
        try:
            self.reqAccountSummary(req_id, "All", AccountSummaryTags.AllTags)
            ok = done.wait(timeout)
        finally:
            self._account_summary_waiters.pop(req_id, None)
            try:
                self.cancelAccountSummary(req_id)
            except Exception:                                  # pragma: no cover
                pass
        if not ok:
            logger.warning(f"Account summary refresh timed out after {timeout:.0f}s")
        return ok

    # =========================================================================
    # P&L Subscriptions
    # =========================================================================

    def request_pnl(self, account: str, model_code: str = "") -> int:
        """
        Subscribe to account-level P&L updates via IB's reqPnL.

        Args:
            account: IB account ID
            model_code: Model code for FA accounts (empty string for single account)

        Returns:
            Request ID used for this subscription
        """
        self.cancel_pnl()
        req_id = self.get_next_req_id()
        self._pnl_req_id = req_id
        self.reqPnL(req_id, account, model_code)
        logger.debug(f"Requested P&L for account {account} (reqId={req_id})")
        return req_id

    def cancel_pnl(self) -> None:
        """Cancel the account-level P&L subscription."""
        if self._pnl_req_id is not None:
            self.cancelPnL(self._pnl_req_id)
            logger.debug(f"Cancelled P&L subscription (reqId={self._pnl_req_id})")
            self._pnl_req_id = None

    def request_pnl_single(
        self, account: str, symbol: str, model_code: str = ""
    ) -> int:
        """
        Subscribe to per-position P&L updates via IB's reqPnLSingle.

        Looks up the contract's conId from current positions.

        Args:
            account: IB account ID
            symbol: Symbol to subscribe to
            model_code: Model code for FA accounts

        Returns:
            Request ID used for this subscription
        """
        self.cancel_pnl_single(symbol)
        con_id = 0
        pos = self._positions.get(symbol)
        if pos and pos.contract:
            con_id = pos.contract.conId

        req_id = self.get_next_req_id()
        self._pnl_single_req_ids[req_id] = symbol
        self._pnl_single_symbols[symbol] = req_id
        self.reqPnLSingle(req_id, account, model_code, con_id)
        logger.debug(
            f"Requested single P&L for {symbol} conId={con_id} (reqId={req_id})"
        )
        return req_id

    def cancel_pnl_single(self, symbol: str) -> None:
        """
        Cancel a per-position P&L subscription.

        Args:
            symbol: Symbol to cancel subscription for
        """
        req_id = self._pnl_single_symbols.get(symbol)
        if req_id is not None:
            self.cancelPnLSingle(req_id)
            logger.debug(f"Cancelled single P&L for {symbol} (reqId={req_id})")
            del self._pnl_single_req_ids[req_id]
            del self._pnl_single_symbols[symbol]

    # =========================================================================
    # P&L EWrapper Callbacks
    # =========================================================================

    def pnl(self, reqId: int, dailyPnL: float, unrealizedPnL: float, realizedPnL: float):
        """Called by IB for account-level P&L updates (reqPnL)."""
        if not self.managed_accounts:
            logger.warning("pnl() called but managed_accounts is empty; account will be ''")
        account = self.managed_accounts[0] if self.managed_accounts else ""
        pnl_data = PnLData(
            account=account,
            daily_pnl=dailyPnL,
            unrealized_pnl=unrealizedPnL,
            realized_pnl=realizedPnL,
        )
        logger.debug(
            f"Account P&L: daily={dailyPnL:.2f} unrealized={unrealizedPnL:.2f} "
            f"realized={realizedPnL:.2f}"
        )
        if self._on_pnl:
            self._on_pnl(pnl_data)

    def pnlSingle(
        self,
        reqId: int,
        pos: int,
        dailyPnL: float,
        unrealizedPnL: float,
        realizedPnL: float,
        value: float,
    ):
        """Called by IB for per-position P&L updates (reqPnLSingle)."""
        symbol = self._pnl_single_req_ids.get(reqId)
        if symbol is None:
            logger.warning(
                f"pnlSingle() received unknown reqId={reqId}; "
                "callback may have fired after cancel"
            )
            symbol = ""
        account = self.managed_accounts[0] if self.managed_accounts else ""
        pnl_data = PnLData(
            account=account,
            daily_pnl=dailyPnL,
            unrealized_pnl=unrealizedPnL,
            realized_pnl=realizedPnL,
            symbol=symbol,
            position=pos,
            value=value,
        )
        logger.debug(
            f"Single P&L {symbol}: pos={pos} daily={dailyPnL:.2f} "
            f"unrealized={unrealizedPnL:.2f} value={value:.2f}"
        )
        if self._on_pnl:
            self._on_pnl(pnl_data)

    def shutdown(self):
        """
        Gracefully shutdown all portfolio operations.

        Stops all streams, cancels pending orders, and disconnects.
        Call this on SIGINT for orderly shutdown.
        """
        if getattr(self, '_shutting_down', False):
            return  # Already shutting down
        self._shutting_down = True

        logger.info("Portfolio shutdown initiated...")

        # Stop tick streaming
        if self._streaming:
            try:
                self.stop_streaming()
            except Exception as e:
                logger.error(f"Error stopping tick streams: {e}")

        # Stop bar streaming
        if self._bar_streaming:
            try:
                self.stop_bar_streaming()
            except Exception as e:
                logger.error(f"Error stopping bar streams: {e}")

        # Cancel tick-by-tick subscriptions
        for req_id in list(self._tbt_subscriptions.keys()):
            try:
                self.cancelTickByTick(req_id)
            except Exception:
                pass
        self._tbt_subscriptions.clear()
        self._tbt_req_ids.clear()

        # Cancel market depth subscriptions
        for req_id, symbol in list(self._depth_subscriptions.items()):
            try:
                self.cancelMktDepth(req_id, self._depth_is_smart.get(req_id, False))
            except Exception:
                pass
        self._depth_subscriptions.clear()
        self._depth_req_ids.clear()
        self._depth_books.clear()
        self._depth_is_smart.clear()

        # Cancel pending market data requests
        for req_id in list(self._market_data_requests.keys()):
            try:
                self.cancelMktData(req_id)
            except Exception:
                pass
        self._market_data_requests.clear()
        self._market_data_done.set()

        # Cancel P&L subscriptions
        if self._pnl_req_id is not None:
            try:
                self.cancelPnL(self._pnl_req_id)
            except Exception:
                pass
            self._pnl_req_id = None
        for req_id in list(self._pnl_single_req_ids):
            try:
                self.cancelPnLSingle(req_id)
            except Exception:
                pass
        self._pnl_single_req_ids.clear()
        self._pnl_single_symbols.clear()

        # Signal any waiting operations to complete
        self._positions_done.set()
        self._account_summary_done.set()

        # Signal pending order events
        for event in self._pending_orders.values():
            event.set()

        logger.info("Portfolio shutdown complete")

    async def load(
        self,
        fetch_prices: bool = True,
        fetch_account: bool = True,
        fetch_executions: bool = True,
        timeout: float = 30.0,
    ) -> bool:
        """
        Load portfolio data from IB.

        Args:
            fetch_prices: Whether to fetch current market prices
            fetch_account: Whether to fetch account summary
            fetch_executions: Whether to fetch today's executions for database
            timeout: Timeout in seconds

        Returns:
            True if successful
        """
        if not self.connected:
            logger.error("Not connected to IB")
            return False

        # Clear previous data
        self._positions.clear()
        self._forex_positions.clear()
        self._forex_cash.clear()
        self._forex_rates.clear()
        self._account_summary.clear()
        self._positions_done.clear()
        self._account_updates_done.clear()

        # Request positions
        logger.info("Requesting positions...")
        self.reqPositions()

        # Wait for positions
        try:
            await asyncio.wait_for(self._positions_done.wait(), timeout=timeout)
        except asyncio.TimeoutError:
            logger.warning("Timeout waiting for positions")

        logger.info(f"Loaded {len(self._positions)} positions from reqPositions")

        # Request account updates for forex cash balances
        # This captures short forex positions that appear as negative cash balances
        logger.info("Requesting account updates for forex positions...")
        self.reqAccountUpdates(True, "")  # Empty string for all accounts

        # Wait for account updates
        try:
            await asyncio.wait_for(self._account_updates_done.wait(), timeout=timeout)
        except asyncio.TimeoutError:
            logger.warning("Timeout waiting for account updates")

        # Cancel subscription after initial load
        self.reqAccountUpdates(False, "")

        if self._forex_positions:
            logger.info(f"Loaded {len(self._forex_positions)} synthetic forex positions")

        # Apply exchange rates to any forex positions from reqPositions
        self._apply_forex_rates()

        # Fetch market prices
        if fetch_prices and self._positions:
            logger.info("Fetching market prices...")
            await self._fetch_market_data(timeout=timeout)

        # Calculate allocations
        self._calculate_allocations()

        # Fetch account summary
        if fetch_account:
            logger.info("Fetching account summary...")
            await self._fetch_account_summary(timeout=timeout)

        # Fetch today's executions to populate database
        if fetch_executions:
            logger.info("Fetching today's executions...")
            await self.request_executions(timeout=timeout)

        return True

    # =========================================================================
    # Streaming Market Data
    # =========================================================================

    def start_streaming(
        self,
        on_tick: Optional[Callable[[str, float, str], None]] = None,
        use_delayed: bool = True,
    ) -> bool:
        """
        Start streaming market data for all portfolio positions.

        Args:
            on_tick: Callback function(symbol, price, tick_type) called on each tick
            use_delayed: Use delayed data (free) vs live data (requires subscription)

        Returns:
            True if streaming started successfully
        """
        if not self.connected:
            logger.error("Not connected to IB")
            return False

        if not self._positions:
            logger.warning("No positions to stream - load portfolio first")
            return False

        if self._streaming:
            logger.warning("Already streaming - stop first")
            return False

        self._on_tick = on_tick
        self._streaming = True

        # Set market data type
        data_type = 3 if use_delayed else 1  # 3=delayed, 1=live
        self.reqMarketDataType(data_type)

        logger.info(f"Starting streams for {len(self._positions)} positions...")

        for symbol, pos in self._positions.items():
            if pos.contract:
                self._start_stream(symbol, pos.contract)

        logger.info(f"Streaming {len(self._stream_subscriptions)} symbols")
        return True

    def _start_stream(self, symbol: str, contract: Contract) -> int:
        """Start streaming for a single symbol"""
        req_id = self.get_next_req_id()

        self._stream_subscriptions[req_id] = symbol
        self._stream_req_ids[symbol] = req_id
        self._last_prices[symbol] = {}

        # Request streaming data (snapshot=False for continuous updates)
        # Generic tick types: 233=RTVolume, 236=Shortable, etc.
        self.reqMktData(req_id, contract, "", False, False, [])

        logger.debug(f"Started stream for {symbol} (reqId={req_id})")
        return req_id

    def stop_streaming(self):
        """Stop all streaming market data subscriptions"""
        if not self._streaming:
            return

        logger.info(f"Stopping {len(self._stream_subscriptions)} streams...")

        for req_id, symbol in list(self._stream_subscriptions.items()):
            self.cancelMktData(req_id)
            logger.debug(f"Stopped stream for {symbol}")

        self._stream_subscriptions.clear()
        self._stream_req_ids.clear()
        self._streaming = False
        self._on_tick = None

        logger.info("All streams stopped")

    def stream_symbol(
        self,
        symbol: str,
        contract: Optional[Contract] = None,
    ) -> bool:
        """
        Add a single symbol to the stream.

        Args:
            symbol: Symbol to stream
            contract: IB Contract (uses position's contract if None)

        Returns:
            True if added successfully
        """
        if not self.connected:
            return False

        # Get contract from position if not provided
        if contract is None:
            pos = self.get_position(symbol)
            if pos and pos.contract:
                contract = pos.contract
            else:
                logger.error(f"No contract for {symbol}")
                return False

        if symbol in self._stream_req_ids:
            logger.debug(f"{symbol} already streaming")
            return True

        self._streaming = True
        self._start_stream(symbol, contract)
        return True

    def unstream_symbol(self, symbol: str):
        """Remove a single symbol from the stream"""
        if symbol not in self._stream_req_ids:
            return

        req_id = self._stream_req_ids[symbol]
        self.cancelMktData(req_id)

        del self._stream_subscriptions[req_id]
        del self._stream_req_ids[symbol]

        logger.debug(f"Stopped stream for {symbol}")

    # =========================================================================
    # Streaming Bar Data (5-second real-time bars)
    # =========================================================================

    def start_bar_streaming(
        self,
        on_bar: Optional[Callable[[Bar], None]] = None,
        what_to_show: str = "TRADES",
        use_rth: bool = True,
    ) -> bool:
        """
        Start streaming 5-second bars for all portfolio positions.

        Uses IB's reqRealTimeBars which provides 5-second OHLCV bars.
        This is the only bar size available for real-time streaming.
        For other bar sizes, use historical data with keepUpToDate=True.

        Args:
            on_bar: Callback function(bar: Bar) called on each new bar
            what_to_show: Type of data - TRADES, MIDPOINT, BID, ASK
            use_rth: Use regular trading hours only

        Returns:
            True if streaming started successfully
        """
        if not self.connected:
            logger.error("Not connected to IB")
            return False

        if not self._positions:
            logger.warning("No positions to stream - load portfolio first")
            return False

        if self._bar_streaming:
            logger.warning("Already streaming bars - stop first")
            return False

        self._on_bar = on_bar
        self._bar_streaming = True

        logger.info(f"Starting bar streams for {len(self._positions)} positions...")

        for symbol, pos in self._positions.items():
            if pos.contract:
                self._start_bar_stream(symbol, pos.contract, what_to_show, use_rth)

        logger.info(f"Streaming bars for {len(self._bar_subscriptions)} symbols")
        return True

    def _start_bar_stream(
        self,
        symbol: str,
        contract: Contract,
        what_to_show: str = "TRADES",
        use_rth: bool = True,
    ) -> int:
        """Start bar streaming for a single symbol"""
        req_id = self.get_next_req_id()

        self._bar_subscriptions[req_id] = symbol
        self._bar_req_ids[symbol] = req_id

        # Request real-time 5-second bars
        # barSize is always 5 seconds for reqRealTimeBars
        self.reqRealTimeBars(
            req_id,
            contract,
            5,  # bar size in seconds (must be 5)
            what_to_show,
            use_rth,
            [],  # realTimeBarsOptions
        )

        logger.debug(f"Started bar stream for {symbol} (reqId={req_id})")
        return req_id

    def stop_bar_streaming(self):
        """Stop all bar streaming subscriptions"""
        if not self._bar_streaming:
            return

        logger.info(f"Stopping {len(self._bar_subscriptions)} bar streams...")

        for req_id, symbol in list(self._bar_subscriptions.items()):
            self.cancelRealTimeBars(req_id)
            logger.debug(f"Stopped bar stream for {symbol}")

        self._bar_subscriptions.clear()
        self._bar_req_ids.clear()
        self._bar_streaming = False
        self._on_bar = None

        logger.info("All bar streams stopped")

    def bar_stream_symbol(
        self,
        symbol: str,
        contract: Optional[Contract] = None,
        what_to_show: str = "TRADES",
        use_rth: bool = True,
    ) -> bool:
        """
        Add a single symbol to bar streaming.

        Args:
            symbol: Symbol to stream
            contract: IB Contract (uses position's contract if None)
            what_to_show: Type of data - TRADES, MIDPOINT, BID, ASK
            use_rth: Use regular trading hours only

        Returns:
            True if added successfully
        """
        if not self.connected:
            return False

        # Get contract from position if not provided
        if contract is None:
            pos = self.get_position(symbol)
            if pos and pos.contract:
                contract = pos.contract
            else:
                logger.error(f"No contract for {symbol}")
                return False

        if symbol in self._bar_req_ids:
            logger.debug(f"{symbol} already streaming bars")
            return True

        self._bar_streaming = True
        self._start_bar_stream(symbol, contract, what_to_show, use_rth)
        return True

    def unstream_bar_symbol(self, symbol: str):
        """Remove a single symbol from bar streaming"""
        if symbol not in self._bar_req_ids:
            return

        req_id = self._bar_req_ids[symbol]
        self.cancelRealTimeBars(req_id)

        del self._bar_subscriptions[req_id]
        del self._bar_req_ids[symbol]

        logger.debug(f"Stopped bar stream for {symbol}")

    # =========================================================================
    # Tick-by-Tick Data (reqTickByTick)
    # =========================================================================

    def request_tick_by_tick(
        self,
        symbol: str,
        contract,
        tick_type: str = "Last",
        numberOfTicks: int = 0,
        ignoreSize: bool = False,
    ) -> int:
        """
        Subscribe to tick-by-tick data for a symbol.

        Args:
            symbol: Symbol identifier
            contract: IB Contract
            tick_type: "Last", "AllLast", "BidAsk", or "MidPoint"
            numberOfTicks: Historical ticks to deliver first (0 = streaming only)
            ignoreSize: Ignore size in BidAsk filter

        Returns:
            Request ID
        """
        req_id = self.get_next_req_id()

        self._tbt_subscriptions[req_id] = symbol
        if symbol not in self._tbt_req_ids:
            self._tbt_req_ids[symbol] = {}
        self._tbt_req_ids[symbol][tick_type] = req_id

        self.reqTickByTick(req_id, contract, tick_type, numberOfTicks, ignoreSize)
        logger.debug(f"Started tick-by-tick stream for {symbol} type={tick_type} (reqId={req_id})")
        return req_id

    def cancel_tick_by_tick(self, symbol: str, tick_type: Optional[str] = None):
        """
        Cancel tick-by-tick subscriptions for a symbol.

        Args:
            symbol: Symbol to cancel
            tick_type: Specific type to cancel, or None to cancel all types
        """
        if symbol not in self._tbt_req_ids:
            return

        if tick_type is not None:
            req_id = self._tbt_req_ids[symbol].pop(tick_type, None)
            if req_id is not None:
                self.cancelTickByTick(req_id)
                self._tbt_subscriptions.pop(req_id, None)
                logger.debug(f"Stopped tick-by-tick {tick_type} for {symbol}")
        else:
            for tt, req_id in list(self._tbt_req_ids[symbol].items()):
                self.cancelTickByTick(req_id)
                self._tbt_subscriptions.pop(req_id, None)
                logger.debug(f"Stopped tick-by-tick {tt} for {symbol}")
            del self._tbt_req_ids[symbol]

    # =========================================================================
    # Market Depth Data (reqMktDepth)
    # =========================================================================

    def request_market_depth(
        self,
        symbol: str,
        contract,
        numRows: int = 10,
        isSmartDepth: bool = False,
    ) -> int:
        """
        Subscribe to L2 market depth for a symbol.

        Args:
            symbol: Symbol identifier
            contract: IB Contract
            numRows: Number of depth levels to receive
            isSmartDepth: Use SMART depth aggregation

        Returns:
            Request ID
        """
        req_id = self.get_next_req_id()

        self._depth_subscriptions[req_id] = symbol
        self._depth_req_ids[symbol] = req_id
        self._depth_books[symbol] = {"bids": {}, "asks": {}}
        self._depth_is_smart[req_id] = isSmartDepth

        self.reqMktDepth(req_id, contract, numRows, isSmartDepth, [])
        logger.debug(f"Started market depth for {symbol} (reqId={req_id})")
        return req_id

    def cancel_market_depth(self, symbol: str):
        """
        Cancel market depth subscription for a symbol.

        Args:
            symbol: Symbol to cancel
        """
        req_id = self._depth_req_ids.pop(symbol, None)
        if req_id is None:
            return

        is_smart = self._depth_is_smart.pop(req_id, False)
        self.cancelMktDepth(req_id, is_smart)
        self._depth_subscriptions.pop(req_id, None)
        self._depth_books.pop(symbol, None)
        logger.debug(f"Stopped market depth for {symbol}")

    # =========================================================================
    # Historical Data
    # =========================================================================

    def request_historical_data(
        self,
        contract,
        end_date_time: str = "",
        duration_str: str = "1 W",
        bar_size_setting: str = "1 day",
        what_to_show: str = "TRADES",
        use_rth: bool = True,
        on_bar: Optional[Callable] = None,
        on_end: Optional[Callable] = None,
        keep_up_to_date: bool = False,
        on_bar_update: Optional[Callable] = None,
        on_error: Optional[Callable] = None,
    ) -> int:
        """
        Request historical bar data from IB.

        Each call allocates its own request ID so multiple concurrent
        requests from different plugins never interfere.

        Args:
            contract:         IB Contract to fetch data for
            end_date_time:    End of the requested period ("" = now, or
                              "YYYYMMDD-HH:MM:SS" in UTC — e.g.
                              "20260318-21:00:00" for 4 PM ET / 9 PM UTC)
            duration_str:     How far back to go, e.g. "1 W", "3 M", "1 Y"
            bar_size_setting: Bar width, e.g. "1 day", "1 hour", "5 mins"
            what_to_show:     TRADES, MIDPOINT, BID, ASK, etc.
            use_rth:          Regular trading hours only
            on_bar:           Optional callback(bar) called for each bar as it arrives
            on_end:           Callback(bars, start, end) called when request completes
            keep_up_to_date:  Keep the subscription open for live bar updates
            on_bar_update:    Optional callback(bar) for live bars delivered via
                              historicalDataUpdate (keep_up_to_date=True only).
                              When set, backfill bars (historicalData) go to
                              on_bar and live update bars go to on_bar_update,
                              letting callers distinguish replayed history from
                              genuinely-live data. When None, all bars go to
                              on_bar (backward compatible).
            on_error:         Optional callback(code, message) for a request
                              IB REFUSED — pacing violation, invalid request,
                              no subscription, unknown contract. When given,
                              such a request ends here and on_end is NOT
                              called, so the caller can tell a failure from
                              IB genuinely having no bars ("HMDS query
                              returned no data" still ends via on_end with
                              an empty list). When None, a refusal ends via
                              on_end([]) as it always has.

        Returns:
            Request ID (pass to cancel_historical_data() to abort early)
        """
        req_id = self.get_next_req_id()
        self._historical_requests[req_id] = (
            on_bar, on_bar_update, on_end, keep_up_to_date, []
        )
        if on_error is not None:
            self._historical_on_error[req_id] = on_error
        if keep_up_to_date:
            self._kutd_symbols[req_id] = contract.symbol
            self._kutd_last_bar[req_id] = time.time()
        logger.debug(
            f"reqHistoricalData req_id={req_id} "
            f"duration={duration_str} bar_size={bar_size_setting} "
            f"what_to_show={what_to_show}"
        )
        self.reqHistoricalData(
            req_id,
            contract,
            end_date_time,
            duration_str,
            bar_size_setting,
            what_to_show,
            1 if use_rth else 0,
            2,      # formatDate=2 → epoch seconds; see below
            keep_up_to_date,
            [],
        )
        # Why epoch rather than formatDate=1's "20260917 09:30:00 US/Eastern":
        # the zone IB stamps on a formatted bar follows the Gateway's
        # configured timezone, not the exchange's. The same request answered
        # "US/Eastern" on a Pacific host and "Africa/Abidjan" on a UTC one,
        # and a reader that assumes Eastern puts those bars 3 and 4 hours
        # from where they belong. It also differed BETWEEN requests on one
        # host, which silently breaks the cross-symbol alignment the
        # strategies do by grouping bars on equal timestamps.
        #
        # An epoch second is an instant. There is no label to read, to get
        # wrong, or to disagree between two requests. Readers must still go
        # through bar_store.parse_ib_bar_dt, which accepts both this and
        # every formatted variant already sitting in bars.db.
        return req_id

    def cancel_historical_data(self, req_id: int) -> None:
        """Cancel an in-progress historical data request."""
        if req_id in self._historical_requests:
            self.cancelHistoricalData(req_id)
            del self._historical_requests[req_id]
            self._historical_on_error.pop(req_id, None)
            self._kutd_symbols.pop(req_id, None)
            self._kutd_last_bar.pop(req_id, None)
            logger.debug(f"Cancelled historical data request req_id={req_id}")

    def keep_up_to_date_feeds(self) -> List[Dict[str, Any]]:
        """Active keepUpToDate bar feeds with seconds since the last bar.

        Used by monitoring (the watchdog plugin) to detect a silently dead
        live-bar feed: a subscription that exists but has stopped delivering
        bars — e.g. lost across a TWS reconnect — shows a growing
        seconds_since_last_bar during market hours.
        """
        now = time.time()
        return [
            {
                "req_id": req_id,
                "symbol": symbol,
                "seconds_since_last_bar": now - self._kutd_last_bar.get(req_id, now),
            }
            for req_id, symbol in self._kutd_symbols.items()
        ]

    def request_contract_details(
        self,
        contract,
        on_details=None,
        on_end=None,
    ) -> int:
        """
        Request contract details from IB.

        Args:
            contract:   IB Contract to look up
            on_details: Optional callback(ContractDetails) called for each result
            on_end:     Callback(details_list) called when the request is complete

        Returns:
            Request ID (unique per call; IB sends back this reqId in callbacks)
        """
        req_id = self.get_next_req_id()
        self._contract_details_requests[req_id] = (on_details, on_end, [])
        logger.debug(f"reqContractDetails req_id={req_id} symbol={getattr(contract, 'symbol', '?')}")
        self.reqContractDetails(req_id, contract)
        return req_id

    # =========================================================================
    # Order Placement and Management
    # =========================================================================

    def placeOrder(self, orderId: int, contract: Contract, order: Order) -> None:
        # Stamp the account tag before the order leaves this process. IB
        # Gateway rejects an order with no account with error code 435
        # ("You must specify an account.") at OrderValidationProcessor —
        # locally, so no orderStatus callback ever fires and the caller
        # thinks the order is still pending. A caller that already picked a
        # specific sub-account is left alone; otherwise use the account this
        # engine resolved at startup. Never resolve it positionally:
        # managed_accounts[0] is whichever account IB happened to list first,
        # and a login with several would route real orders to the wrong one
        # with no error anywhere.
        if not getattr(order, "account", ""):
            account = self.trading_account
            if not account and len(self.managed_accounts) == 1:
                account = self.managed_accounts[0]
            if account:
                order.account = account
            elif not self.managed_accounts:
                logger.error(
                    f"Refusing to place order {orderId} for {contract.symbol}: "
                    f"no managed account known yet (IB error 435 would follow)"
                )
                return
            else:
                logger.error(
                    f"Refusing to place order {orderId} for {contract.symbol}: "
                    f"IB reports {len(self.managed_accounts)} accounts "
                    f"({', '.join(self.managed_accounts)}) and no trading account "
                    f"was resolved. Start the engine with --account <id>."
                )
                return
        # Same class of defect, different required field: ibapi's Order()
        # leaves tif empty, and Gateway rejects an empty time-in-force with
        # error 10052 ("Invalid time in force:Empty") at the same local
        # validation step — again with no orderStatus callback, so the order
        # looks pending forever. Seen live 2026-09-14 on a MOC buy that never
        # reached the closing auction. DAY is the right default for every
        # order type this system places; a caller wanting GTC/IOC/FOK sets it
        # explicitly and is left alone.
        if not getattr(order, "tif", ""):
            order.tif = "DAY"
        # Operator ID. A caller that already set one has said which human or
        # team is responsible — a manual order from ibctl does exactly that —
        # so it is never overwritten here; everything else is the automated
        # system acting on its own.
        if not getattr(order, "extOperator", "") and self.operator_id:
            order.extOperator = self.operator_id
        super().placeOrder(orderId, contract, order)

    @property
    def orders(self) -> List[OrderRecord]:
        """Get list of all tracked orders"""
        return list(self._orders.values())

    @property
    def pending_orders(self) -> List[OrderRecord]:
        """Get list of pending (non-complete) orders"""
        return [o for o in self._orders.values() if not o.is_complete]

    def get_order(self, order_id: int) -> Optional[OrderRecord]:
        """Get an order by ID"""
        return self._orders.get(order_id)

    def place_order(
        self,
        contract: Contract,
        action: str,
        quantity: float,
        order_type: str = "MKT",
        limit_price: float = 0.0,
        stop_price: float = 0.0,
        tif: str = "DAY",
        operator_id: Optional[str] = None,
    ) -> Optional[int]:
        """
        Place an order through IB.

        Args:
            contract: IB Contract to trade
            action: "BUY" or "SELL"
            quantity: Number of shares
            order_type: "MKT", "LMT", "STP", "STP LMT"
            limit_price: Limit price (for LMT orders)
            stop_price: Stop price (for STP orders)
            tif: Time in force - "DAY", "GTC", "IOC", "FOK"

        Returns:
            Order ID if submitted, None if failed
        """
        if self.dry_run:
            logger.info(
                f"[DRY RUN] Order suppressed: {action} {quantity} "
                f"{contract.symbol} @ {order_type}"
            )
            return None

        if not self.connected:
            logger.error("Not connected to IB")
            return None

        if self._next_order_id is None:
            logger.error("No valid order ID available")
            return None

        # Get next order ID
        order_id = self._next_order_id
        self._next_order_id += 1

        # Create order object
        order = Order()
        order.action = action
        order.totalQuantity = quantity
        order.orderType = order_type
        order.tif = tif

        if order_type in ("LMT", "STP LMT"):
            order.lmtPrice = limit_price
        if order_type in ("STP", "STP LMT"):
            order.auxPrice = stop_price
        # Identifies a human-initiated order; placeOrder leaves it alone and
        # only fills in the automated id when this is empty.
        if operator_id:
            order.extOperator = operator_id

        # Create order record for tracking
        order_record = OrderRecord(
            order_id=order_id,
            symbol=contract.symbol,
            action=action,
            quantity=quantity,
            order_type=order_type,
            submitted_time=datetime.now().isoformat(),
        )

        # Set up completion event
        completion_event = asyncio.Event()

        self._orders[order_id] = order_record
        self._pending_orders[order_id] = completion_event

        # Submit order
        try:
            self.placeOrder(order_id, contract, order)
            logger.info(f"Placed order {order_id}: {action} {quantity} {contract.symbol} @ {order_type}")
            return order_id
        except Exception as e:
            logger.error(f"Error placing order: {e}")
            order_record.status = OrderStatus.ERROR
            order_record.error_message = str(e)
            completion_event.set()
            return None

    def place_market_order(
        self,
        contract: Contract,
        action: str,
        quantity: float,
        operator_id: Optional[str] = None,
    ) -> Optional[int]:
        """Place a market order (convenience method)"""
        return self.place_order(contract, action, quantity, order_type="MKT",
                                operator_id=operator_id)

    def place_limit_order(
        self,
        contract: Contract,
        action: str,
        quantity: float,
        limit_price: float,
    ) -> Optional[int]:
        """Place a limit order (convenience method)"""
        return self.place_order(
            contract, action, quantity,
            order_type="LMT", limit_price=limit_price
        )

    def cancel_order(self, order_id: int,
                     operator_id: Optional[str] = None) -> bool:
        """
        Cancel an order.

        Args:
            order_id: Order ID to cancel

        Returns:
            True if cancel request sent
        """
        if not self.connected:
            return False

        try:
            from ibapi.order_cancel import OrderCancel
            cancel = OrderCancel()
            # A cancellation is an order message like any other and carries
            # the same operator identity — see the note on self.operator_id.
            cancel.extOperator = operator_id or self.operator_id or ""
            self.cancelOrder(order_id, cancel)
            logger.info(f"Sent cancel request for order {order_id}")
            return True
        except Exception as e:
            logger.error(f"Error cancelling order {order_id}: {e}")
            return False

    def allocate_order_ids(self, count: int = 1) -> List[int]:
        """
        Allocate a block of consecutive order IDs.

        Use with place_order_raw() for multi-leg orders (bracket, OCA).

        Args:
            count: Number of consecutive IDs to allocate

        Returns:
            List of allocated order IDs, empty list if not connected
        """
        if self._next_order_id is None:
            return []
        start_id = self._next_order_id
        self._next_order_id += count
        return list(range(start_id, start_id + count))

    def place_order_raw(self, order_id: int, contract: Contract, order: Order,
                        decision_price: Optional[float] = None,
                        operator_id: Optional[str] = None) -> bool:
        """
        Place a pre-allocated order, registering it for status tracking.

        Use together with allocate_order_ids() for multi-leg orders
        (bracket, OCA, conditions) where consecutive IDs must be pre-reserved.

        Args:
            order_id: Pre-allocated order ID
            contract: IB Contract to trade
            order: Fully-configured Order object

        Returns:
            True if submitted successfully
        """
        if self.dry_run:
            logger.info(
                f"[DRY RUN] Order suppressed: {order.action} {order.totalQuantity} "
                f"{contract.symbol} @ {order.orderType}"
            )
            return False

        if not self.connected:
            logger.error("Not connected to IB")
            return False

        record = OrderRecord(
            order_id=order_id,
            symbol=contract.symbol,
            action=order.action,
            quantity=float(order.totalQuantity),
            order_type=order.orderType,
            submitted_time=datetime.now().isoformat(),
            decision_price=decision_price,
        )
        if operator_id:
            order.extOperator = operator_id
        completion_event = asyncio.Event()
        self._orders[order_id] = record
        self._pending_orders[order_id] = completion_event

        try:
            self.placeOrder(order_id, contract, order)
            logger.info(
                f"Placed order {order_id}: {order.action} {order.totalQuantity} "
                f"{contract.symbol} @ {order.orderType}"
            )
            return True
        except Exception as e:
            logger.error(f"Error placing order {order_id}: {e}")
            record.status = OrderStatus.ERROR
            record.error_message = str(e)
            completion_event.set()
            return False

    def place_order_custom(self, contract: Contract, order: Order,
                           decision_price: Optional[float] = None,
                           operator_id: Optional[str] = None) -> Optional[int]:
        """
        Place an arbitrary Order object, allocating the next order ID.

        For plugins/tests that need order types beyond the simple place_order()
        interface (midprice, trailing, pegged, conditions, etc.).

        Args:
            contract: IB Contract to trade
            order: Fully-configured Order object (action, orderType, qty, etc.)

        Returns:
            Order ID if submitted, None if failed
        """
        ids = self.allocate_order_ids(1)
        if not ids:
            logger.error("No valid order ID available")
            return None
        order_id = ids[0]
        order.orderId = order_id
        return order_id if self.place_order_raw(
            order_id, contract, order, decision_price, operator_id) else None

    def check_short_selling_permitted(
        self, contract: Contract, quantity: int, timeout: float = 15.0
    ) -> Dict[str, Any]:
        """
        Test whether this account can sell short, via an IB whatIf order —
        never places a real order (whatIf orders are pre-trade impact checks
        only; IB never fills them). Cash accounts and IRAs cannot sell short
        at all, and this is the reliable way to find out: account-summary
        tags like AccountType describe legal structure (Individual, IRA,
        etc.), not margin/shorting permissions directly.

        Blocks the calling thread (same style as get_contract_details in
        plugins/base.py) until IB responds or timeout elapses.

        Returns a dict:
            {"permitted": bool, "reject_reason": str, "raw": dict or None}

        Conservative by design: anything other than a clean pre-trade impact
        report (a populated rejectReason, an error() callback for this order,
        a timeout, or dry_run mode where no order can be tested at all) comes
        back permitted=False. The cost of wrongly assuming shorting works is
        a rejected real order at the worst possible moment — see
        gld_usd_swap's reset-cadence overlay, which calls this before ever
        attempting to short live.
        """
        if self.dry_run:
            return {
                "permitted": False,
                "reject_reason": "dry_run mode — cannot test against IB",
                "raw": None,
            }
        if not self.connected:
            return {"permitted": False, "reject_reason": "not connected", "raw": None}

        ids = self.allocate_order_ids(1)
        if not ids:
            return {"permitted": False, "reject_reason": "no order id available", "raw": None}
        order_id = ids[0]

        done = threading.Event()
        result: Dict[str, Any] = {"permitted": False, "reject_reason": "", "raw": None}

        def on_open_order(oid, c, o, order_state) -> None:
            reject = getattr(order_state, "rejectReason", "") or ""
            result["raw"] = {
                "status": order_state.status,
                "initMarginBefore": order_state.initMarginBefore,
                "initMarginChange": order_state.initMarginChange,
                "initMarginAfter": order_state.initMarginAfter,
                "warningText": order_state.warningText,
                "rejectReason": reject,
            }
            result["permitted"] = (
                not reject and order_state.status not in ("Cancelled", "Inactive")
            )
            result["reject_reason"] = reject
            done.set()

        def on_error(oid, error_code, error_string) -> None:
            result["permitted"] = False
            result["reject_reason"] = f"IB error {error_code}: {error_string}"
            done.set()

        self._whatif_open_order[order_id] = on_open_order
        self._whatif_error[order_id] = on_error

        order = Order()
        order.action = "SELL"
        order.totalQuantity = quantity
        order.orderType = "MOC"
        order.whatIf = True
        order.transmit = True
        order.orderId = order_id

        if not self.place_order_raw(order_id, contract, order):
            self._whatif_open_order.pop(order_id, None)
            self._whatif_error.pop(order_id, None)
            return {"permitted": False, "reject_reason": "order submission failed", "raw": None}

        if not done.wait(timeout=timeout):
            self._whatif_open_order.pop(order_id, None)
            self._whatif_error.pop(order_id, None)
            return {
                "permitted": False,
                "reject_reason": f"timeout after {timeout}s waiting for IB response",
                "raw": None,
            }

        return result

    async def wait_for_order(self, order_id: int, timeout: float = 30.0) -> Optional[OrderRecord]:
        """
        Wait for an order to complete (fill, cancel, or error).

        Args:
            order_id: Order ID to wait for
            timeout: Maximum time to wait in seconds

        Returns:
            OrderRecord when complete, or None if timeout
        """
        event = self._pending_orders.get(order_id)
        if not event:
            return self.get_order(order_id)

        try:
            await asyncio.wait_for(event.wait(), timeout=timeout)
        except asyncio.TimeoutError:
            logger.warning(f"Timeout waiting for order {order_id}")
        return self.get_order(order_id)

    async def wait_for_all_orders(self, timeout: float = 60.0) -> bool:
        """
        Wait for all pending orders to complete.

        Args:
            timeout: Maximum time to wait in seconds

        Returns:
            True if all orders completed, False if timeout
        """
        start = datetime.now()
        while True:
            pending = self.pending_orders
            if not pending:
                return True

            elapsed = (datetime.now() - start).total_seconds()
            if elapsed >= timeout:
                logger.warning(f"Timeout waiting for {len(pending)} orders")
                return False

            await asyncio.sleep(0.1)

    async def request_executions(self, timeout: float = 10.0) -> bool:
        """
        Request today's executions from IB.

        This downloads execution reports for today's trades. The executions
        are automatically stored in the execution database via the
        execDetails callback.

        Args:
            timeout: Timeout in seconds

        Returns:
            True if request completed successfully
        """
        if not self.connected:
            logger.error("Not connected to IB")
            return False

        from ibapi.execution import ExecutionFilter

        self._executions_done.clear()

        req_id = self.get_next_req_id()
        exec_filter = ExecutionFilter()
        # Empty filter gets all executions for today

        logger.info("Requesting today's executions...")
        self.reqExecutions(req_id, exec_filter)

        try:
            await asyncio.wait_for(self._executions_done.wait(), timeout=timeout)
        except asyncio.TimeoutError:
            logger.warning("Timeout waiting for executions")
            return False

        db = get_execution_db()
        logger.info(f"Executions stored: {db.get_execution_count()} total in database")
        return True

    async def _fetch_market_data(self, timeout: float = 30.0):
        """Fetch market data for all positions"""
        self._market_data_requests.clear()
        self._market_data_done.clear()
        self._market_data_received = 0

        for symbol, pos in self._positions.items():
            if pos.contract:
                req_id = self.get_next_req_id()
                self._market_data_requests[req_id] = symbol
                # Market data type already set by the engine before load() is called
                self.reqMktData(req_id, pos.contract, "", True, False, [])

        self._market_data_pending = len(self._market_data_requests)
        if self._market_data_pending == 0:
            return

        try:
            await asyncio.wait_for(self._market_data_done.wait(), timeout=timeout)
        except asyncio.TimeoutError:
            logger.warning("Timeout waiting for market data")

    async def _fetch_account_summary(self, timeout: float = 10.0):
        """Fetch account summary"""
        self._account_summary_done.clear()

        req_id = self.get_next_req_id()
        self.reqAccountSummary(req_id, "All", AccountSummaryTags.AllTags)

        try:
            await asyncio.wait_for(self._account_summary_done.wait(), timeout=timeout)
        except asyncio.TimeoutError:
            logger.warning("Timeout waiting for account summary")
        self.cancelAccountSummary(req_id)

    def _calculate_allocations(self):
        """
        Calculate allocation percentages for all positions including forex.

        Uses gross portfolio value (sum of absolute market values) as denominator.
        This ensures:
        - Long positions show positive allocation
        - Short positions show negative allocation (since they're obligations)
        """
        # Calculate gross portfolio value (sum of absolute values)
        # This gives a better picture of total exposure
        all_positions = list(self._positions.values()) + list(self._forex_positions.values())
        gross_value = sum(abs(p.market_value) for p in all_positions)

        if gross_value > 0:
            # Calculate for regular positions
            for pos in self._positions.values():
                pos.allocation_pct = (pos.market_value / gross_value) * 100
            # Calculate for synthetic forex positions
            for pos in self._forex_positions.values():
                pos.allocation_pct = (pos.market_value / gross_value) * 100

    def to_dataframe(self):
        """
        Convert positions to pandas DataFrame.

        Returns:
            pandas.DataFrame with position data
        """
        try:
            import pandas as pd
            data = [pos.to_dict() for pos in self.positions]
            return pd.DataFrame(data)
        except ImportError:
            raise ImportError("pandas required: pip install pandas")

    # =========================================================================
    # EWrapper Callbacks for Positions
    # =========================================================================

    def position(self, account: str, contract: Contract, pos: float, avgCost: float):
        """Handle position data from IB"""
        if pos == 0:
            return  # Skip closed positions

        # Use localSymbol for forex (CASH) to get full pair (e.g., "EUR.USD" instead of "EUR")
        # For other asset types, use symbol
        if contract.secType == "CASH" and contract.localSymbol:
            symbol = contract.localSymbol
        else:
            symbol = contract.symbol

        asset_type = AssetType.from_sec_type(contract.secType)
        position = Position(
            symbol=symbol,
            asset_type=asset_type,
            quantity=float(pos),  # Ensure float conversion from Decimal
            avg_cost=float(avgCost),
            contract=contract,
            account=account,
        )

        self._positions[symbol] = position

        logger.debug(f"Position: {symbol} {pos} @ ${avgCost:.2f}")

        if "position" in self._callbacks:
            self._callbacks["position"](position)

    def positionEnd(self):
        """Called when all positions have been received"""
        logger.debug(f"Position download complete: {len(self._positions)} positions")
        self._positions_done.set()

        if "positionEnd" in self._callbacks:
            self._callbacks["positionEnd"]()

    # =========================================================================
    # EWrapper Callbacks for Market Data
    # =========================================================================

    def tickPrice(self, reqId, tickType, price, attrib):
        """Handle market data price updates (both snapshot and streaming)"""
        # Check if this is a streaming subscription
        if reqId in self._stream_subscriptions:
            self._handle_stream_tick(reqId, tickType, price)
            return

        # Handle snapshot request
        if reqId not in self._market_data_requests:
            return

        # Accept last, close, or delayed prices for snapshots
        valid_types = (
            TickTypeEnum.LAST,
            TickTypeEnum.CLOSE,
            TickTypeEnum.DELAYED_LAST,
            TickTypeEnum.DELAYED_CLOSE,
        )

        if tickType in valid_types and price > 0:
            symbol = self._market_data_requests[reqId]

            if symbol in self._positions:
                self._positions[symbol].update_market_data(price)
                logger.debug(f"Price update: {symbol} = ${price:.2f}")

            # Cancel subscription after receiving price
            self.cancelMktData(reqId)
            del self._market_data_requests[reqId]
            self._market_data_received += 1

            if self._market_data_received >= self._market_data_pending:
                self._market_data_done.set()

    def _handle_stream_tick(self, reqId: int, tickType: int, price: float):
        """Handle a streaming tick update"""
        if price <= 0:
            return

        symbol = self._stream_subscriptions.get(reqId)
        if not symbol:
            return

        # Get tick type name
        tick_name = TICK_TYPE_NAMES.get(tickType, f"TICK_{tickType}")

        # Only process price-related ticks
        if tickType not in PRICE_TICK_TYPES:
            return

        # Store the price
        if symbol not in self._last_prices:
            self._last_prices[symbol] = {}
        self._last_prices[symbol][tick_name] = price

        # Update position with LAST price
        if tickType in (TickTypeEnum.LAST, TickTypeEnum.DELAYED_LAST):
            if symbol in self._positions:
                self._positions[symbol].update_market_data(price)
                self._calculate_allocations()

        # Call the callback if registered
        if self._on_tick:
            try:
                self._on_tick(symbol, price, tick_name)
            except Exception as e:
                logger.error(f"Error in tick callback: {e}")

        # Also invoke registered callback
        if "tick" in self._callbacks:
            self._callbacks["tick"](symbol, price, tick_name)

    def tickSize(self, reqId: int, tickType: int, size: int):
        """Handle market data size updates (bid size, ask size, last size, volume)"""
        if reqId in self._stream_subscriptions:
            self._handle_stream_tick_size(reqId, tickType, size)

    def _handle_stream_tick_size(self, reqId: int, tickType: int, size: int):
        """Handle a streaming size tick update"""
        if size < 0:
            return

        symbol = self._stream_subscriptions.get(reqId)
        if not symbol:
            return

        # Only process size-related ticks
        if tickType not in SIZE_TICK_TYPES:
            return

        # Get tick type name
        tick_name = SIZE_TICK_TYPE_NAMES.get(tickType, f"SIZE_{tickType}")

        # Store the size
        if symbol not in self._last_sizes:
            self._last_sizes[symbol] = {}
        self._last_sizes[symbol][tick_name] = size

        # Call the size callback if registered
        if self._on_tick_size:
            try:
                self._on_tick_size(symbol, size, tick_name)
            except Exception as e:
                logger.error(f"Error in tick size callback: {e}")

    def tickSnapshotEnd(self, reqId: int):
        """Called when snapshot is complete"""
        if reqId in self._market_data_requests:
            self._market_data_received += 1
            if self._market_data_received >= self._market_data_pending:
                self._market_data_done.set()

    # =========================================================================
    # EWrapper Callbacks for Real-Time Bars
    # =========================================================================

    def realtimeBar(
        self,
        reqId: int,
        time: int,
        open_: float,
        high: float,
        low: float,
        close: float,
        volume: int,
        wap: float,
        count: int,
    ):
        """Handle real-time bar data (5-second bars)"""
        if reqId not in self._bar_subscriptions:
            return

        symbol = self._bar_subscriptions[reqId]

        # Convert Unix timestamp to ISO format
        timestamp = datetime.fromtimestamp(time).isoformat()

        bar = Bar(
            symbol=symbol,
            timestamp=timestamp,
            open=open_,
            high=high,
            low=low,
            close=close,
            volume=volume,
            wap=wap,
            bar_count=count,
        )

        # Store last bar
        self._last_bars[symbol] = bar

        # Update position with close price
        if symbol in self._positions:
            self._positions[symbol].update_market_data(close)
            self._calculate_allocations()

        # Call the callback if registered
        if self._on_bar:
            try:
                self._on_bar(bar)
            except Exception as e:
                logger.error(f"Error in bar callback: {e}")

        # Also invoke registered callback
        if "bar" in self._callbacks:
            self._callbacks["bar"](bar)

    # =========================================================================
    # EWrapper Callbacks for Tick-by-Tick Data
    # =========================================================================

    def tickByTickAllLast(
        self, reqId, tickType, time, price, size,
        tickAttribLast, exchange, specialConditions,
    ):
        """IB callback: tick-by-tick Last or AllLast trade event"""
        from .data_feed import TickByTickData
        symbol = self._tbt_subscriptions.get(reqId)
        if not symbol:
            return

        tbt = TickByTickData(
            symbol=symbol,
            tick_type="Last" if tickType == 1 else "AllLast",
            timestamp=datetime.fromtimestamp(time),
            price=price,
            size=int(size),
            exchange=exchange,
            special_conditions=specialConditions,
            past_limit=bool(getattr(tickAttribLast, 'pastLimit', False)),
            unreported=bool(getattr(tickAttribLast, 'unreported', False)),
        )

        if self._on_tick_by_tick:
            try:
                self._on_tick_by_tick(symbol, tbt)
            except Exception as e:
                logger.error(f"Error in tick_by_tick callback for {symbol}: {e}")

    def tickByTickBidAsk(
        self, reqId, tickType, time, bidPrice, askPrice,
        bidSize, askSize, tickAttribBidAsk,
    ):
        """IB callback: tick-by-tick BidAsk quote event"""
        from .data_feed import TickByTickData
        symbol = self._tbt_subscriptions.get(reqId)
        if not symbol:
            return

        tbt = TickByTickData(
            symbol=symbol,
            tick_type="BidAsk",
            timestamp=datetime.fromtimestamp(time),
            bid_price=bidPrice,
            ask_price=askPrice,
            bid_size=int(bidSize),
            ask_size=int(askSize),
            bid_past_low=bool(getattr(tickAttribBidAsk, 'bidPastLow', False)),
            ask_past_high=bool(getattr(tickAttribBidAsk, 'askPastHigh', False)),
        )

        if self._on_tick_by_tick:
            try:
                self._on_tick_by_tick(symbol, tbt)
            except Exception as e:
                logger.error(f"Error in tick_by_tick callback for {symbol}: {e}")

    def tickByTickMidPoint(self, reqId, tickType, time, midPoint):
        """IB callback: tick-by-tick MidPoint event"""
        from .data_feed import TickByTickData
        symbol = self._tbt_subscriptions.get(reqId)
        if not symbol:
            return

        tbt = TickByTickData(
            symbol=symbol,
            tick_type="MidPoint",
            timestamp=datetime.fromtimestamp(time),
            mid_point=midPoint,
        )

        if self._on_tick_by_tick:
            try:
                self._on_tick_by_tick(symbol, tbt)
            except Exception as e:
                logger.error(f"Error in tick_by_tick callback for {symbol}: {e}")

    # =========================================================================
    # EWrapper Callbacks for Market Depth
    # =========================================================================

    def _apply_depth_update(self, symbol, position, operation, side, price, size, market_maker=""):
        """Apply a depth book update and fire the depth callback."""
        from .data_feed import DepthLevel, MarketDepth
        book = self._depth_books.get(symbol)
        if book is None:
            return

        side_key = "bids" if side == 1 else "asks"
        if operation in (0, 1):  # insert or update
            book[side_key][position] = DepthLevel(price=price, size=int(size), market_maker=market_maker)
        elif operation == 2:  # delete
            book[side_key].pop(position, None)

        bids = sorted(book["bids"].values(), key=lambda l: -l.price)
        asks = sorted(book["asks"].values(), key=lambda l: l.price)
        depth = MarketDepth(symbol=symbol, bids=bids, asks=asks)

        if self._on_depth:
            try:
                self._on_depth(symbol, depth)
            except Exception as e:
                logger.error(f"Error in depth callback for {symbol}: {e}")

    def updateMktDepth(self, reqId, position, operation, side, price, size):
        """IB callback: L1 market depth update"""
        symbol = self._depth_subscriptions.get(reqId)
        if not symbol:
            return
        self._apply_depth_update(symbol, position, operation, side, price, size)

    def updateMktDepthL2(self, reqId, position, marketMaker, operation, side, price, size, isSmartDepth):
        """IB callback: L2 market depth update (includes market maker)"""
        symbol = self._depth_subscriptions.get(reqId)
        if not symbol:
            return
        self._apply_depth_update(symbol, position, operation, side, price, size, market_maker=marketMaker)

    # =========================================================================
    # EWrapper Callbacks for Historical Data
    # =========================================================================

    def error(self, reqId: int, errorTime: int, errorCode: int, errorString: str,
              advancedOrderRejectJson: str = "") -> None:
        """Override to release any waiting historical data requests on fatal errors."""
        super().error(reqId, errorTime, errorCode, errorString, advancedOrderRejectJson)
        # A historical request IB answers with an error never gets
        # historicalDataEnd, so it is released here. WHICH way matters: a
        # genuine "no data" (162 "HMDS query returned no data") is an answer
        # and ends as an empty result, but 162 is also IB's code for a pacing
        # violation, and 321/354/200 are an invalid request, a missing
        # subscription and an unknown contract. Ending those as an empty
        # result told BarStore "IB has no bars here", which it records as
        # coverage — a permanent hole from one refused request.
        if (errorCode in HISTORICAL_REQUEST_ERRORS
                and reqId in self._historical_requests):
            on_error = self._historical_on_error.get(reqId)
            if on_error is None or historical_error_is_no_data(errorCode, errorString):
                self.historicalDataEnd(reqId, "", "")
            else:
                self._historical_requests.pop(reqId, None)
                self._historical_on_error.pop(reqId, None)
                self._kutd_symbols.pop(reqId, None)
                self._kutd_last_bar.pop(reqId, None)
                try:
                    on_error(errorCode, errorString)
                except Exception as e:
                    logger.error(f"Error in historical on_error callback: {e}")
        # A whatIf order rejected outright (e.g. short selling not permitted)
        # arrives here instead of via openOrder — release the waiting caller
        # with the rejection instead of letting it time out. Advisory codes
        # (e.g. 10349, an order-preset notice) are not a rejection and can
        # still be followed by a clean openOrder response, so they must not
        # resolve or clear the pending whatIf callbacks.
        if reqId in self._whatif_error and errorCode not in _WHATIF_ADVISORY_CODES:
            whatif_cb = self._whatif_error.pop(reqId)
            self._whatif_open_order.pop(reqId, None)
            whatif_cb(reqId, errorCode, errorString)
        # An order rejected at Gateway-side validation is reported ONLY here —
        # no orderStatus callback ever follows — so without this the record
        # stays PENDING and the order sits in pending_orders indefinitely,
        # re-triggering stuck-order alerts. For order-attributed errors IB
        # sends the order id as reqId. Mirrors the terminal-state bookkeeping
        # in orderStatus() so awaiting callers are released too.
        # _next_req_id and _next_order_id are independent counters, so a
        # request id and an order id can collide (order 8 and market-data
        # reqId 8 coexisted live on 2026-09-14). Codes like 321 are shared
        # between order validation and request validation, so an error is only
        # read as an order reject when it names a still-pending order AND its
        # reqId is not currently claimed by a live non-order request.
        record = (
            self._orders.get(reqId)
            if errorCode in TERMINAL_ORDER_REJECT_CODES
            else None
        )
        if record is not None and not record.is_complete:
            claimed_by_request = (
                reqId in self._historical_requests
                or reqId in self._contract_details_requests
                or reqId in self._market_data_requests
                or reqId in self._whatif_error
            )
            if not claimed_by_request:
                record.status = OrderStatus.ERROR
                record.error_message = f"[{errorCode}] {errorString}"
                record.filled_time = datetime.now().isoformat()
                event = self._pending_orders.get(reqId)
                if event:
                    event.set()
                logger.error(
                    f"Order {reqId} rejected by IB [{errorCode}]: {errorString} "
                    f"— marked terminal (no orderStatus will follow)"
                )

    def historicalData(self, reqId: int, bar) -> None:
        """IB callback: one bar of historical data has arrived (backfill).

        Logged unconditionally, before the entry lookup, so this is direct
        proof IB called us — the base ibapi.wrapper.EWrapper.historicalData
        would log this itself via logAnswer(), but our override replaces the
        base method entirely and never replicated that call, leaving zero
        evidence in the log of a bar's arrival either way. Without this, a
        silently-dropped entry (entry is None, next line) and IB genuinely
        never delivering a bar are indistinguishable from the log alone.
        """
        logger.info(
            f"historicalData reqId={reqId} date={getattr(bar, 'date', '?')} "
            f"close={getattr(bar, 'close', '?')} "
            f"entry_found={reqId in self._historical_requests}"
        )
        entry = self._historical_requests.get(reqId)
        if entry is None:
            return
        on_bar, _on_bar_update, _on_end, _keep_up_to_date, bars = entry
        bars.append(bar)
        if reqId in self._kutd_last_bar:
            self._kutd_last_bar[reqId] = time.time()
        if on_bar:
            try:
                on_bar(bar)
            except Exception as e:
                logger.error(f"Error in historicalData on_bar callback: {e}")

    def historicalDataEnd(self, reqId: int, start: str, end: str) -> None:
        """IB callback: initial historical batch is complete.

        For keep_up_to_date=True requests the subscription stays open and new
        bars continue to arrive via historicalDataUpdate.  The entry is kept in
        _historical_requests so the on_bar callback keeps firing.
        For one-shot requests the entry is removed and on_end is called.
        """
        entry = self._historical_requests.get(reqId)
        if entry is None:
            return
        _on_bar, _on_bar_update, on_end, keep_up_to_date, bars = entry
        logger.debug(
            f"historicalDataEnd req_id={reqId} bars={len(bars)} "
            f"start={start} end={end}"
        )
        if on_end:
            try:
                on_end(bars, start, end)
            except Exception as e:
                logger.error(f"Error in historicalDataEnd on_end callback: {e}")
        # Keep the entry alive for keep_up_to_date subscriptions so that
        # historicalDataUpdate can continue routing bars to on_bar.
        if not keep_up_to_date:
            self._historical_requests.pop(reqId, None)
            self._historical_on_error.pop(reqId, None)

    def historicalDataUpdate(self, reqId: int, bar) -> None:
        """IB callback: a new bar has arrived for a keep_up_to_date subscription.

        Routes to on_bar_update when the requester provided one (so callers can
        tell live bars from the backfill replay); falls back to on_bar otherwise.

        This used to log every bar at INFO, unconditionally and before the
        entry lookup — see historicalData's docstring for why: our override
        replaces the base ibapi wrapper method (which would have logged this
        itself), so a genuinely-delivered bar and a silently-dropped one were
        otherwise indistinguishable from the log alone.

        That fires per bar, per subscription, every few seconds, and by
        2026-08-05 it was 205k lines — 59% of a 42MB engine.log — which is a
        large part of why a real outage sat unnoticed in that file for eight
        hours. The distinction it was protecting is kept, and sharpened: a
        dropped bar is the anomaly, so it stays visible at WARNING, while the
        routine delivered bar drops to DEBUG.
        """
        entry = self._historical_requests.get(reqId)
        if entry is None:
            logger.warning(
                f"historicalDataUpdate reqId={reqId} "
                f"date={getattr(bar, 'date', '?')} "
                f"close={getattr(bar, 'close', '?')} dropped: no such request"
            )
            return
        logger.debug(
            f"historicalDataUpdate reqId={reqId} date={getattr(bar, 'date', '?')} "
            f"close={getattr(bar, 'close', '?')} entry_found=True"
        )
        on_bar, on_bar_update, _on_end, _keep_up_to_date, bars = entry
        bars.append(bar)
        if reqId in self._kutd_last_bar:
            self._kutd_last_bar[reqId] = time.time()
        cb = on_bar_update or on_bar
        if cb:
            try:
                cb(bar)
            except Exception as e:
                logger.error(f"Error in historicalDataUpdate on_bar callback: {e}")

    # =========================================================================
    # EWrapper Callbacks for Contract Details
    # =========================================================================

    def contractDetails(self, reqId: int, contractDetails) -> None:
        """IB callback: one ContractDetails object has arrived."""
        entry = self._contract_details_requests.get(reqId)
        if entry is None:
            return
        on_details, _on_end, accumulated = entry
        accumulated.append(contractDetails)
        if on_details:
            try:
                on_details(contractDetails)
            except Exception as e:
                logger.error(f"Error in contractDetails on_details callback: {e}")

    def contractDetailsEnd(self, reqId: int) -> None:
        """IB callback: all ContractDetails for this reqId have arrived."""
        entry = self._contract_details_requests.pop(reqId, None)
        if entry is None:
            return
        _on_details, on_end, accumulated = entry
        logger.debug(f"contractDetailsEnd req_id={reqId} count={len(accumulated)}")
        if on_end:
            try:
                on_end(accumulated)
            except Exception as e:
                logger.error(f"Error in contractDetailsEnd on_end callback: {e}")

    # =========================================================================
    # EWrapper Callbacks for Account Summary
    # =========================================================================

    def accountSummary(
        self, reqId: int, account: str, tag: str, value: str, currency: str
    ):
        """Handle account summary data"""
        if account not in self._account_summary:
            self._account_summary[account] = AccountSummary(account_id=account)

        summary = self._account_summary[account]
        summary.values[tag] = {"value": value, "currency": currency}

        # Parse key values
        try:
            if tag == "NetLiquidation":
                summary.net_liquidation = float(value)
            elif tag == "TotalCashValue":
                summary.total_cash = float(value)
            elif tag == "BuyingPower":
                summary.buying_power = float(value)
            elif tag == "AvailableFunds":
                summary.available_funds = float(value)
        except ValueError:
            pass

        # Invoke registered callback if present
        if "accountSummary" in self._callbacks:
            self._callbacks["accountSummary"](reqId, account, tag, value, currency)

    def accountSummaryEnd(self, reqId: int):
        """Called when account summary is complete"""
        logger.debug("Account summary complete")
        self.account_summary_at = time.time()
        self._account_summary_done.set()
        waiter = self._account_summary_waiters.pop(reqId, None)
        if waiter is not None:
            waiter.set()

        if "accountSummaryEnd" in self._callbacks:
            self._callbacks["accountSummaryEnd"]()

    # =========================================================================
    # EWrapper Callbacks for Account Updates (Forex Cash Balances)
    # =========================================================================

    def updateAccountValue(self, key: str, val: str, currency: str, accountName: str):
        """
        Handle account value updates from reqAccountUpdates.

        Used to track forex cash balances for synthetic position construction.
        When you sell EUR.USD, you get a negative EUR CashBalance instead of a position.
        Also updates exchange rates for forex positions from reqPositions.
        """
        try:
            value = float(val)
        except (ValueError, TypeError):
            return

        # Track cash balances by currency for forex position construction
        if key == "CashBalance" and currency != "BASE":
            self._forex_cash[currency] = value
            self._update_forex_positions()

        # Track exchange rates to USD and update forex position prices
        elif key == "ExchangeRate" and currency != "BASE":
            self._forex_rates[currency] = value
            self._update_forex_positions()
            self._update_forex_prices(currency, value)

    def accountDownloadEnd(self, accountName: str):
        """Called when account update download is complete"""
        logger.debug(f"Account download complete for {accountName}")
        self._account_updates_done.set()

        if "accountDownloadEnd" in self._callbacks:
            self._callbacks["accountDownloadEnd"]()

    def _update_forex_prices(self, currency: str, rate: float):
        """
        Update forex position prices using exchange rates from updateAccountValue.

        Forex positions from reqPositions() have price=0. We use the ExchangeRate
        from updateAccountValue to fill in the current price.
        """
        # Build the symbol pattern to look for (e.g., "GBP.USD" for currency "GBP")
        symbol = f"{currency}.USD"

        # Check if we have a position with this symbol
        if symbol in self._positions:
            pos = self._positions[symbol]
            if pos.asset_type == AssetType.FOREX:
                pos.current_price = rate
                pos.market_value = pos.quantity * rate
                pos.unrealized_pnl = pos.market_value - (pos.quantity * pos.avg_cost)
                logger.debug(f"Updated forex price: {symbol} rate={rate} value={pos.market_value}")

    def _apply_forex_rates(self):
        """
        Apply stored exchange rates to all forex positions.

        Called after loading to ensure forex positions have correct prices.
        """
        for symbol, pos in self._positions.items():
            if pos.asset_type == AssetType.FOREX:
                # Extract currency from symbol (e.g., "GBP" from "GBP.USD")
                currency = symbol.split(".")[0] if "." in symbol else symbol
                rate = self._forex_rates.get(currency)
                if rate:
                    pos.current_price = rate
                    pos.market_value = pos.quantity * rate
                    pos.unrealized_pnl = pos.market_value - (pos.quantity * pos.avg_cost)
                    logger.info(f"Applied forex rate to {symbol}: rate={rate} value={pos.market_value}")

    def _load_forex_cost_basis(self):
        """Load persisted forex cost basis from ~/.ib_forex_cost_basis.json."""
        forex_file = Path.home() / ".ib_forex_cost_basis.json"
        if forex_file.exists():
            try:
                self._forex_cost_basis = json.loads(forex_file.read_text())
            except Exception as e:
                logger.warning(f"Failed to load forex cost basis: {e}")
                self._forex_cost_basis = {}
        else:
            self._forex_cost_basis = {}
        logger.debug(f"Loaded forex cost basis: {self._forex_cost_basis}")

    def _save_forex_cost_basis(self):
        """Save forex cost basis to ~/.ib_forex_cost_basis.json."""
        forex_file = Path.home() / ".ib_forex_cost_basis.json"
        try:
            forex_file.write_text(json.dumps(self._forex_cost_basis))
            logger.debug(f"Saved forex cost basis: {self._forex_cost_basis}")
        except Exception as e:
            logger.error(f"Failed to save forex cost basis: {e}")

    def _update_forex_positions(self):
        """
        Construct synthetic forex positions from non-USD cash balances.

        When you sell EUR.USD, IB reports a negative EUR cash balance.
        We convert this to a synthetic position for display.

        Note: We skip currencies that already have positions from reqPositions()
        to avoid duplicates (e.g., buying GBP.USD creates both a position AND a cash balance).
        """
        for currency, cash_balance in self._forex_cash.items():
            # Skip USD - that's not a forex position
            if currency == "USD":
                continue

            # Skip zero balances - remove any existing synthetic position
            if cash_balance == 0:
                symbol = f"{currency}.USD"
                self._forex_positions.pop(symbol, None)
                continue

            # Construct symbol as CURRENCY.USD (e.g., EUR.USD)
            symbol = f"{currency}.USD"

            # Skip if we already have this position from reqPositions()
            # This avoids duplicates when buying forex (creates both position and cash balance)
            if symbol in self._positions:
                continue

            # Get exchange rate (default to 1 if not available)
            rate = self._forex_rates.get(currency, 1.0)

            # Get cost basis - use persisted value if available, else current rate
            cost_basis = self._forex_cost_basis.get(currency, rate)

            # Check if we already have this synthetic position
            existing = self._forex_positions.get(symbol)
            if existing:
                # Update existing position with new rate, preserve cost basis
                existing.quantity = cash_balance
                existing.current_price = rate
                existing.market_value = cash_balance * rate
                # P&L: for short (negative qty), profit when rate drops
                existing.unrealized_pnl = (rate - existing.avg_cost) * cash_balance
                logger.debug(f"Updated synthetic forex: {symbol} qty={cash_balance} rate={rate} pnl={existing.unrealized_pnl:.2f}")
            else:
                # Create new synthetic position
                # For a short EUR position (negative cash), quantity is negative
                position = Position(
                    symbol=symbol,
                    asset_type=AssetType.FOREX,
                    quantity=cash_balance,
                    avg_cost=cost_basis,  # Use persisted cost basis or current rate
                    current_price=rate,
                    market_value=cash_balance * rate,
                    unrealized_pnl=(rate - cost_basis) * cash_balance,
                )
                self._forex_positions[symbol] = position

                # Persist cost basis if this is a new position
                if currency not in self._forex_cost_basis:
                    self._forex_cost_basis[currency] = rate
                    self._save_forex_cost_basis()

                logger.debug(f"New synthetic forex: {symbol} qty={cash_balance} cost={cost_basis} rate={rate}")

    # =========================================================================
    # EWrapper Callbacks for Orders
    # =========================================================================

    def orderStatus(
        self,
        orderId: int,
        status: str,
        filled: float,
        remaining: float,
        avgFillPrice: float,
        permId: int,
        parentId: int,
        lastFillPrice: float,
        clientId: int,
        whyHeld: str,
        mktCapPrice: float = 0.0,
    ):
        """Handle order status updates"""
        order_record = self._orders.get(orderId)
        if not order_record:
            return

        # Update order record
        order_record.status = OrderStatus.from_ib_status(status)
        order_record.filled_quantity = filled
        order_record.remaining = remaining
        order_record.avg_fill_price = avgFillPrice
        order_record.last_fill_price = lastFillPrice
        if whyHeld:
            order_record.why_held = whyHeld

        # Mark completion time if terminal state
        if order_record.is_complete:
            order_record.filled_time = datetime.now().isoformat()

            # Signal completion event
            event = self._pending_orders.get(orderId)
            if event:
                event.set()

        logger.info(
            f"Order {orderId} status: {status}, "
            f"filled={filled}/{order_record.quantity} @ ${avgFillPrice:.2f}"
        )

        # Call callback if registered
        if self._on_order_status:
            try:
                self._on_order_status(order_record)
            except Exception as e:
                logger.error(f"Error in order status callback: {e}")

        if "orderStatus" in self._callbacks:
            self._callbacks["orderStatus"](order_record)

    def openOrder(
        self,
        orderId: int,
        contract: Contract,
        order: Order,
        orderState,
    ):
        """Handle open order information"""
        logger.debug(f"Open order {orderId}: {order.action} {order.totalQuantity} {contract.symbol}")

        whatif_cb = self._whatif_open_order.pop(orderId, None)
        if whatif_cb:
            self._whatif_error.pop(orderId, None)
            whatif_cb(orderId, contract, order, orderState)
            return

        if "openOrder" in self._callbacks:
            self._callbacks["openOrder"](orderId, contract, order, orderState)

    def execDetails(self, reqId: int, contract: Contract, execution):
        """Handle execution details and store to database"""
        logger.info(
            f"Execution: {execution.execId} {execution.side} "
            f"{float(execution.shares):.0f} {contract.symbol} @ ${execution.avgPrice:.4f}"
        )

        # Store to database
        try:
            # Use localSymbol for forex (e.g., "EUR.USD" instead of "EUR")
            symbol = contract.localSymbol if contract.secType == "CASH" and contract.localSymbol else contract.symbol

            exec_record = ExecutionRecord(
                exec_id=execution.execId,
                order_id=execution.orderId,
                symbol=symbol,
                sec_type=contract.secType,
                exchange=execution.exchange or contract.exchange or "",
                currency=contract.currency or "",
                local_symbol=contract.localSymbol or "",
                shares=float(execution.shares),
                cum_qty=float(execution.cumQty) if execution.cumQty else 0,
                avg_price=execution.avgPrice,
                side=execution.side,  # BOT or SLD
                account=execution.acctNumber or "",
                timestamp=_parse_ib_exec_time(execution.time),
                # Recovered from the order this fill belongs to. IB's
                # execution report has no notion of why we traded, so the
                # decision price has to be carried forward from placement or
                # the fill can only ever be compared with itself.
                decision_price=getattr(
                    self._orders.get(execution.orderId), "decision_price", None),
            )

            db = get_execution_db()
            db.insert_execution(exec_record)

            # Update forex cost basis if this is a forex trade
            if contract.secType == "CASH":
                currency = contract.symbol  # Base currency (e.g., "EUR")
                if execution.side == "SLD":
                    # Selling currency - this creates/adds to short position
                    # Store the rate as cost basis
                    self._forex_cost_basis[currency] = execution.avgPrice
                    self._save_forex_cost_basis()
                    logger.info(f"Updated forex cost basis for {currency}: {execution.avgPrice}")

        except Exception as e:
            logger.error(f"Failed to store execution: {e}")

        if "execDetails" in self._callbacks:
            self._callbacks["execDetails"](reqId, contract, execution)

    def execDetailsEnd(self, reqId: int):
        """Called when execution details download is complete"""
        logger.debug(f"Execution details download complete (reqId={reqId})")
        self._executions_done.set()

        if "execDetailsEnd" in self._callbacks:
            self._callbacks["execDetailsEnd"](reqId)

    def openOrderEnd(self):
        """Called when the open-order download from reqAllOpenOrders finishes.

        The counterpart to execDetailsEnd, and the only way to know an open
        order download is COMPLETE rather than merely quiet. Without it a
        caller has to guess with a timeout, and a slow answer is
        indistinguishable from "no open orders" — which, for code deciding
        whether an order it placed is still working, is the difference
        between adopting it and placing a second one.
        """
        logger.debug("Open order download complete")
        self._open_orders_done.set()

        if "openOrderEnd" in self._callbacks:
            self._callbacks["openOrderEnd"]()

    def commissionReport(self, commissionReport):
        """Legacy callback name - forwards to commissionAndFeesReport"""
        self.commissionAndFeesReport(commissionReport)

    def commissionAndFeesReport(self, commissionAndFeesReport):
        """
        Handle commission and fees report from IB.

        This callback is called after each execution fill with commission
        and fee details. The exec_id links this to the corresponding execution.

        Args:
            commissionAndFeesReport: IB CommissionAndFeesReport object containing:
                - execId: Execution ID linking to execDetails
                - commissionAndFees: Commission amount
                - currency: Commission currency
                - realizedPNL: Realized P&L for closing trades
                - yield_: Yield for bonds
                - yieldRedemptionDate: Redemption date for bonds
        """
        exec_id = commissionAndFeesReport.execId
        commission = commissionAndFeesReport.commissionAndFees
        realized_pnl = commissionAndFeesReport.realizedPNL
        currency = getattr(commissionAndFeesReport, "currency", "USD")

        # Check for max float value (IB uses this to indicate no realized PNL)
        # 1.7976931348623157e+308 is approximately sys.float_info.max
        if realized_pnl > 1e307:
            realized_pnl_display = "N/A"
            realized_pnl_db = None  # Store as NULL in database
        else:
            realized_pnl_display = f"${realized_pnl:.2f}"
            realized_pnl_db = realized_pnl

        logger.info(
            f"Commission: exec_id={exec_id}, "
            f"commission=${commission:.2f} {currency}, realized_pnl={realized_pnl_display}"
        )

        # A commission for an exec_id already seen is a REPLAY: IB re-sends
        # the day's executions and their commission reports whenever they are
        # re-requested (every reconnect runs load(), including the nightly
        # Gateway restart, and every engine start). Only a new one is a cost
        # anyone should book. The DB check makes that hold across restarts.
        is_new = exec_id not in self._commission_reports

        # Store to database
        try:
            db = get_execution_db()
            if is_new and db.has_commission(exec_id):
                is_new = False
            comm_record = CommissionRecord(
                exec_id=exec_id,
                commission=commission,
                currency=currency,
                realized_pnl=realized_pnl_db,
                timestamp=datetime.now(),
            )

            db.insert_commission(comm_record)

        except Exception as e:
            logger.error(f"Failed to store commission: {e}")

        # Store the commission report keyed by execution ID (legacy support)
        report = CommissionAndFeesReport(
            execId=exec_id,
            commissionAndFees=commission,
            currency=currency,
            realizedPNL=realized_pnl_db if realized_pnl_db is not None else 0.0,
            yield_=getattr(commissionAndFeesReport, "yield_", 0.0),
            yieldRedemptionDate=getattr(commissionAndFeesReport, "yieldRedemptionDate", 0),
        )
        self._commission_reports[exec_id] = report

        # Notify the cost-booking callback for new executions only.
        if is_new:
            self.last_fill_at = time.time()
            if self._on_commission:
                self._on_commission(exec_id, commission, realized_pnl, currency)
        else:
            logger.debug(f"Commission for exec_id={exec_id} is a replay; not re-dispatched")

        if "commissionReport" in self._callbacks:
            self._callbacks["commissionReport"](commissionAndFeesReport)
        if "commissionAndFeesReport" in self._callbacks:
            self._callbacks["commissionAndFeesReport"](commissionAndFeesReport)

    def get_commission_report(self, exec_id: str) -> Optional[CommissionAndFeesReport]:
        """
        Get commission report for a specific execution.

        Args:
            exec_id: The execution ID

        Returns:
            CommissionAndFeesReport if found, None otherwise
        """
        return self._commission_reports.get(exec_id)

    def get_all_commission_reports(self) -> Dict[str, CommissionAndFeesReport]:
        """
        Get all stored commission reports.

        Returns:
            Dictionary mapping exec_id to CommissionAndFeesReport
        """
        return self._commission_reports.copy()


async def quick_load(
    host: str = "127.0.0.1",
    port: int = 7497,
    client_id: int = 1,
    fetch_prices: bool = True,
) -> List[Position]:
    """
    Convenience function to quickly load portfolio positions.

    Args:
        host: IB Gateway/TWS host
        port: IB Gateway/TWS port
        client_id: Client ID for connection
        fetch_prices: Whether to fetch current prices

    Returns:
        List of Position objects
    """
    portfolio = Portfolio(host=host, port=port, client_id=client_id)

    if not await portfolio.connect():
        return []

    try:
        await portfolio.load(fetch_prices=fetch_prices)
        return portfolio.positions
    finally:
        await portfolio.disconnect()
