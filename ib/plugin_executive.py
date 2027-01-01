"""
plugin_executive.py - Plugin lifecycle manager and execution engine

Provides:
- Dynamic plugin loading/unloading via file paths
- Plugin lifecycle management (start, stop, freeze, resume)
- Custom request handling for plugins
- Continuous execution feeding real-time data
- Trade signal execution with order reconciliation
- Circuit breaker fault tolerance
- MessageBus integration for indicator feeds
"""

import asyncio
import logging
import os
from decimal import Decimal
from typing import Optional, Callable, Dict, List, Set, Any, Tuple
from datetime import datetime, timedelta, time as dt_time
from dataclasses import dataclass, field
from enum import Enum
from collections import OrderedDict
from pathlib import Path
import time
import traceback

from ibapi.contract import Contract
from ibapi.order import Order

from plugins.base import PluginBase, PluginResult, TradeSignal, PluginState
from .plugin_store import get_plugin_store
from plugins.unassigned import UnassignedPlugin, UNASSIGNED_PLUGIN_NAME
from .data_feed import DataFeed, DataType, TickData, TickByTickData, MarketDepth
from .models import Bar, PnLData
from .message_bus import MessageBus
from .order_reconciler import OrderReconciler, ReconciledOrder, ReconciliationMode
from .rate_limiter import OrderRateLimiter
from .plugin_execution_log import PluginExecutionLog, ExecutionLogWriter

logger = logging.getLogger(__name__)

# IB error codes that are informational/system-level and not plugin-actionable
_IB_INFO_CODES: frozenset = frozenset({2104, 2106, 2158, 2119, 10167})

# "Data farm connection is broken" family (market data / HMDS / sec-def
# farms respectively). Genuinely req_id == -1 system messages like the
# _IB_INFO_CODES above, so they'd otherwise never reach a plugin — but
# unlike those, a farm outage is actionable (see WatchdogPlugin.
# on_farm_broken), so it's dispatched to every started plugin as a special
# case ahead of the req_id == -1 filter, not folded into the info-codes
# exclusion.
_FARM_BROKEN_CODES: frozenset = frozenset({2103, 2105, 2157})

# A single farm can flap repeatedly within seconds (observed live: cashfarm
# reported broken 5 times in under 15 seconds on 2026-07-15) — this bounds
# alert volume per farm without needing a full watchdog-style dedup/cooldown
# setting for what is meant to be a cheap, always-on early warning, not a
# tunable feature.
_FARM_BROKEN_ALERT_COOLDOWN_SECONDS = 300.0


@dataclass
class PluginStreamCallbacks:
    """Per-plugin, per-symbol callbacks for stream data"""
    on_tick: Optional[Callable] = None           # (tick: TickData) -> None
    on_bar: Optional[Callable] = None            # (bar) -> None
    on_tick_by_tick: Optional[Callable] = None   # (tbt: TickByTickData) -> None
    on_depth: Optional[Callable] = None          # (depth: MarketDepth) -> None


class StreamManager:
    """
    Manages stream subscriptions on behalf of plugins.

    Wraps DataFeed.subscribe/unsubscribe, adds per-plugin callback
    routing, and auto-cleans up when plugins are stopped/unloaded.
    """

    def __init__(self, data_feed: Optional[DataFeed] = None):
        self._data_feed = data_feed
        # plugin_name -> {symbol -> PluginStreamCallbacks}
        self._plugin_streams: Dict[str, Dict[str, PluginStreamCallbacks]] = {}

        # Install our dispatchers on the data feed's portfolio callbacks.
        # StreamManager is created in PluginExecutive.__init__ before
        # _setup_data_callbacks runs, so the executive's wrappers will
        # chain through our dispatchers correctly.
        self._original_on_tick = None
        self._original_on_bar = None
        self._original_on_tick_by_tick = None
        self._original_on_depth = None
        if data_feed is not None:
            self._original_on_tick = data_feed.on_tick
            self._original_on_bar = data_feed.on_bar
            self._original_on_tick_by_tick = data_feed.on_tick_by_tick
            self._original_on_depth = data_feed.on_depth
            data_feed.on_tick = self._dispatch_tick
            data_feed.on_bar = self._dispatch_bar
            data_feed.on_tick_by_tick = self._dispatch_tick_by_tick
            data_feed.on_depth = self._dispatch_depth

    def request_stream(
        self,
        plugin_name: str,
        symbol: str,
        contract: Contract,
        data_types: Optional[Set[DataType]] = None,
        on_tick: Optional[Callable] = None,
        on_bar: Optional[Callable] = None,
        on_tick_by_tick: Optional[Callable] = None,
        on_depth: Optional[Callable] = None,
        what_to_show: str = "TRADES",
        use_rth: bool = True,
    ) -> bool:
        """
        Request a data stream for a plugin.

        Args:
            plugin_name: Name of the requesting plugin
            symbol: Symbol to stream
            contract: IB Contract
            data_types: Set of DataType values (defaults to TICK + BAR_5SEC)
            on_tick: Callback(tick: TickData) for tick data (price or size)
            on_bar: Callback(bar) for bar data
            on_tick_by_tick: Callback(tbt: TickByTickData) for tick-by-tick events
            on_depth: Callback(depth: MarketDepth) for market depth updates
            what_to_show: IB data type (TRADES, MIDPOINT, BID, ASK)
            use_rth: Regular trading hours only

        Returns:
            True if stream requested successfully
        """
        if not self._data_feed:
            logger.warning("StreamManager: no data feed available")
            return False

        if data_types is None:
            data_types = {DataType.TICK, DataType.BAR_5SEC}

        if plugin_name not in self._plugin_streams:
            self._plugin_streams[plugin_name] = {}
        self._plugin_streams[plugin_name][symbol] = PluginStreamCallbacks(
            on_tick=on_tick,
            on_bar=on_bar,
            on_tick_by_tick=on_tick_by_tick,
            on_depth=on_depth,
        )

        success = self._data_feed.subscribe(
            symbol, contract, data_types,
            subscriber=plugin_name,
            what_to_show=what_to_show,
            use_rth=use_rth,
        )

        logger.info(
            f"StreamManager: plugin '{plugin_name}' requested stream for {symbol} "
            f"(what_to_show={what_to_show}, use_rth={use_rth})"
        )
        return success

    def cancel_stream(self, plugin_name: str, symbol: str) -> bool:
        """
        Cancel a stream for a plugin.

        DataFeed handles ref-counting: the IB stream is only stopped
        when no subscribers remain.

        Args:
            plugin_name: Name of the plugin
            symbol: Symbol to cancel

        Returns:
            True if cancelled successfully
        """
        if plugin_name in self._plugin_streams:
            self._plugin_streams[plugin_name].pop(symbol, None)
            if not self._plugin_streams[plugin_name]:
                del self._plugin_streams[plugin_name]

        if self._data_feed:
            self._data_feed.unsubscribe(symbol, subscriber=plugin_name)
        logger.info(f"StreamManager: plugin '{plugin_name}' cancelled stream for {symbol}")
        return True

    def plugins_for_symbol(self, symbol: str) -> List[str]:
        """Return plugin names currently subscribed to the given symbol."""
        return [
            name for name, streams in self._plugin_streams.items()
            if symbol in streams
        ]

    def cancel_all_streams(self, plugin_name: str):
        """
        Cancel all streams for a plugin.

        Called automatically when a plugin is stopped or unloaded.

        Args:
            plugin_name: Name of the plugin
        """
        symbols = list(self._plugin_streams.get(plugin_name, {}).keys())

        for symbol in symbols:
            self.cancel_stream(plugin_name, symbol)

        self._plugin_streams.pop(plugin_name, None)

        if symbols:
            logger.info(
                f"StreamManager: cancelled all streams for plugin '{plugin_name}' "
                f"({len(symbols)} streams)"
            )

    def _dispatch_tick(self, symbol: str, tick: TickData):
        """Dispatch tick data to subscribed plugins and chain to original callback."""
        # Chain to original callback (preserves existing behavior)
        if self._original_on_tick:
            try:
                self._original_on_tick(symbol, tick)
            except Exception as e:
                logger.error(f"Error in chained tick callback: {e}")

        # Route to plugin callbacks
        callbacks = [
            cb.on_tick
            for streams in self._plugin_streams.values()
            if symbol in streams and streams[symbol].on_tick
            for cb in [streams[symbol]]
        ]

        for callback in callbacks:
            try:
                callback(tick)
            except Exception as e:
                logger.error(f"Error in plugin tick callback for {symbol}: {e}")

    def _dispatch_bar(self, symbol: str, bar: Bar, data_type: DataType):
        """Dispatch bar data to subscribed plugins and chain to original callback."""
        # Chain to original callback
        if self._original_on_bar:
            try:
                self._original_on_bar(symbol, bar, data_type)
            except Exception as e:
                logger.error(f"Error in chained bar callback: {e}")

        # Route to plugin callbacks
        callbacks = [
            cb.on_bar
            for streams in self._plugin_streams.values()
            if symbol in streams and streams[symbol].on_bar
            for cb in [streams[symbol]]
        ]

        for callback in callbacks:
            try:
                callback(bar)
            except Exception as e:
                logger.error(f"Error in plugin bar callback for {symbol}: {e}")

    def _dispatch_tick_by_tick(self, symbol: str, tbt: TickByTickData):
        """Dispatch tick-by-tick data to subscribed plugins and chain to original callback."""
        if self._original_on_tick_by_tick:
            try:
                self._original_on_tick_by_tick(symbol, tbt)
            except Exception as e:
                logger.error(f"Error in chained tick_by_tick callback: {e}")

        callbacks = [
            cb.on_tick_by_tick
            for streams in self._plugin_streams.values()
            if symbol in streams and streams[symbol].on_tick_by_tick
            for cb in [streams[symbol]]
        ]

        for callback in callbacks:
            try:
                callback(tbt)
            except Exception as e:
                logger.error(f"Error in plugin tick_by_tick callback for {symbol}: {e}")

    def _dispatch_depth(self, symbol: str, depth: MarketDepth):
        """Dispatch market depth data to subscribed plugins and chain to original callback."""
        if self._original_on_depth:
            try:
                self._original_on_depth(symbol, depth)
            except Exception as e:
                logger.error(f"Error in chained depth callback: {e}")

        callbacks = [
            cb.on_depth
            for streams in self._plugin_streams.values()
            if symbol in streams and streams[symbol].on_depth
            for cb in [streams[symbol]]
        ]

        for callback in callbacks:
            try:
                callback(depth)
            except Exception as e:
                logger.error(f"Error in plugin depth callback for {symbol}: {e}")

    def get_status(self) -> Dict[str, Any]:
        """
        Get stream manager status.

        Returns:
            Dict with per-plugin stream info and summary
        """
        plugin_streams = {}
        total_streams = 0
        for plugin_name, streams in self._plugin_streams.items():
            symbols = list(streams.keys())
            plugin_streams[plugin_name] = {
                "symbols": symbols,
                "stream_count": len(symbols),
                "has_tick_callbacks": [
                    s for s in symbols if streams[s].on_tick is not None
                ],
                "has_bar_callbacks": [
                    s for s in symbols if streams[s].on_bar is not None
                ],
            }
            total_streams += len(symbols)

        # Include DataFeed subscription info
        feed_subs = {}
        if self._data_feed:
            for symbol in self._data_feed.subscriptions:
                sub = self._data_feed._subscriptions.get(symbol)
                if sub:
                    feed_subs[symbol] = {
                        "active": sub.active,
                        "subscriber_count": len(sub.subscribers),
                        "subscribers": list(sub.subscribers),
                        "data_types": [d.value for d in sub.data_types],
                        "what_to_show": sub.what_to_show,
                        "use_rth": sub.use_rth,
                    }

        return {
            "plugin_streams": plugin_streams,
            "data_feed_subscriptions": feed_subs,
            "total_plugin_streams": total_streams,
            "total_plugins_streaming": len(plugin_streams),
        }


class ExecutionMode(Enum):
    """How plugins are triggered"""
    ON_BAR = "on_bar"  # Execute on every new bar
    ON_TICK = "on_tick"  # Execute on every tick
    SCHEDULED = "scheduled"  # Execute on a schedule
    MANUAL = "manual"  # Manual trigger only


class OrderExecutionMode(Enum):
    """How plugin orders are executed"""
    IMMEDIATE = "immediate"  # Execute immediately
    QUEUED = "queued"  # Queue for execution
    DRY_RUN = "dry_run"  # Simulate only


@dataclass
class CircuitBreaker:
    """
    Circuit breaker for plugin fault tolerance.

    Automatically disables plugins that fail repeatedly,
    then auto-resets after a cooldown period.

    States:
        CLOSED: Normal operation, plugin runs
        OPEN: Tripped due to failures, plugin blocked
        HALF_OPEN: Testing if plugin recovered
    """
    max_failures: int = 5  # Failures before tripping
    reset_after_seconds: float = 300.0  # Auto-reset after 5 minutes
    half_open_max_failures: int = 2  # Failures in half-open before re-tripping

    # State tracking
    consecutive_failures: int = 0
    total_failures: int = 0
    last_failure_time: Optional[datetime] = None
    tripped_at: Optional[datetime] = None
    state: str = "closed"  # closed, open, half_open

    def record_success(self):
        """Record a successful execution"""
        self.consecutive_failures = 0
        if self.state == "half_open":
            # Recovered - close the circuit
            self.state = "closed"
            self.tripped_at = None
            logger.info("Circuit breaker closed (plugin recovered)")

    def record_failure(self) -> bool:
        """
        Record a failure. Returns True if circuit should trip.
        """
        self.consecutive_failures += 1
        self.total_failures += 1
        self.last_failure_time = datetime.now()

        if self.state == "closed":
            if self.consecutive_failures >= self.max_failures:
                self._trip()
                return True
        elif self.state == "half_open":
            if self.consecutive_failures >= self.half_open_max_failures:
                self._trip()
                return True

        return False

    def _trip(self):
        """Trip the circuit breaker"""
        self.state = "open"
        self.tripped_at = datetime.now()
        logger.warning(
            f"Circuit breaker TRIPPED after {self.consecutive_failures} consecutive failures"
        )

    def should_allow(self) -> bool:
        """Check if execution should be allowed"""
        if self.state == "closed":
            return True

        if self.state == "open":
            # Check if enough time has passed for auto-reset
            if self.tripped_at:
                elapsed = (datetime.now() - self.tripped_at).total_seconds()
                if elapsed >= self.reset_after_seconds:
                    # Move to half-open state to test
                    self.state = "half_open"
                    self.consecutive_failures = 0
                    logger.info("Circuit breaker entering HALF-OPEN state (testing recovery)")
                    return True
            return False

        # half_open - allow limited executions to test
        return True

    def reset(self):
        """Manually reset the circuit breaker"""
        self.consecutive_failures = 0
        self.state = "closed"
        self.tripped_at = None
        logger.info("Circuit breaker manually reset")

    def to_dict(self) -> Dict[str, Any]:
        """Get circuit breaker status as dictionary"""
        return {
            "state": self.state,
            "consecutive_failures": self.consecutive_failures,
            "total_failures": self.total_failures,
            "max_failures": self.max_failures,
            "last_failure_time": (
                self.last_failure_time.isoformat()
                if self.last_failure_time else None
            ),
            "tripped_at": (
                self.tripped_at.isoformat()
                if self.tripped_at else None
            ),
            "reset_after_seconds": self.reset_after_seconds,
        }


@dataclass
class PluginConfig:
    """Configuration for a registered plugin"""
    plugin: PluginBase
    execution_mode: ExecutionMode = ExecutionMode.ON_BAR
    bar_timeframe: DataType = DataType.BAR_1MIN
    enabled: bool = True
    max_signals_per_run: int = 10
    cooldown_seconds: float = 0.0  # Minimum time between runs
    last_run: Optional[datetime] = None
    run_count: int = 0
    error_count: int = 0
    last_error: Optional[str] = None

    # Circuit breaker for fault tolerance
    circuit_breaker: CircuitBreaker = field(default_factory=CircuitBreaker)

    # Runtime parameters (can be modified via commands)
    parameters: Dict[str, Any] = field(default_factory=dict)

    # Dynamic loading info
    source_file: Optional[Path] = None


@dataclass
class PendingOrder:
    """An order pending execution"""
    plugin_name: str
    signal: TradeSignal
    contract: Contract
    order: Order
    created_at: datetime = field(default_factory=datetime.now)
    status: str = "pending"


@dataclass
class ExecutionResult:
    """Result of order execution"""
    plugin_name: str
    symbol: str
    action: str
    quantity: int
    order_id: Optional[int] = None
    success: bool = True
    error: Optional[str] = None
    executed_at: datetime = field(default_factory=datetime.now)


@dataclass
class DepartureEntry:
    """Record of an unloaded plugin's final status"""
    plugin_name: str
    instance_id: str
    message: str
    unloaded_at: float = field(default_factory=time.time)


class PluginExecutive:
    """
    Plugin lifecycle manager and execution engine.

    Manages the execution of trading plugins, including:
    - Dynamic loading/unloading from file paths
    - Lifecycle management (start, stop, freeze, resume)
    - Custom request handling
    - Feeding real-time market data
    - Executing trade signals
    - MessageBus integration for indicator feeds

    Usage:
        from portfolio import Portfolio
        from data_feed import DataFeed
        from message_bus import MessageBus

        portfolio = Portfolio()
        portfolio.connect()
        portfolio.load()

        feed = DataFeed(portfolio)
        bus = MessageBus()
        executive = PluginExecutive(portfolio, feed, message_bus=bus)

        # Load plugin from file
        executive.load_plugin_from_file("/path/to/my_plugin.py")

        # Or register directly
        plugin = MyPlugin()
        plugin.load()
        executive.register_plugin(plugin)

        # Control lifecycle
        executive.start_plugin("my_plugin")
        executive.freeze_plugin("my_plugin")
        executive.resume_plugin("my_plugin")
        executive.stop_plugin("my_plugin")

        # Send custom requests
        response = executive.send_request("my_plugin", "get_metrics", {})

        # Start continuous execution
        feed.start()
        executive.start()

        # ... runs continuously ...

        executive.stop()
        feed.stop()
    """

    def __init__(
        self,
        portfolio,
        data_feed: DataFeed,
        message_bus: Optional[MessageBus] = None,
        connection_manager: Optional[Any] = None,
        order_mode: OrderExecutionMode = OrderExecutionMode.DRY_RUN,
        reconciliation_mode: ReconciliationMode = ReconciliationMode.NET,
        circuit_breaker_failures: int = 5,
        circuit_breaker_reset_seconds: float = 300.0,
        health_check_interval: float = 5.0,
        order_rate_limit: float = 10.0,
        order_burst_size: int = 10,
        auto_save_interval: float = 300.0,  # Auto-save state every 5 minutes
    ):
        """
        Initialize plugin executive.

        Args:
            portfolio: Portfolio instance for order execution
            data_feed: DataFeed instance for market data
            message_bus: Optional MessageBus for pub/sub communication
            connection_manager: Optional ConnectionManager — wired so
                force_reconnect() can trigger an on-demand disconnect/
                reconnect cycle (e.g. the watchdog's stale-feed escalation)
                without every caller needing its own reference
            order_mode: How orders should be executed
            reconciliation_mode: How to reconcile orders from multiple plugins
            circuit_breaker_failures: Consecutive failures before disabling plugin
            circuit_breaker_reset_seconds: Seconds before auto-resetting circuit breaker
            health_check_interval: Seconds between thread health checks
            order_rate_limit: Maximum orders per second (IB compliance)
            order_burst_size: Maximum burst capacity for orders
            auto_save_interval: Seconds between automatic state saves
        """
        self.portfolio = portfolio
        self.data_feed = data_feed
        self.message_bus = message_bus or MessageBus()
        self.connection_manager = connection_manager
        self.order_mode = order_mode

        # Stream manager for plugin stream lifecycle
        self.stream_manager = StreamManager(data_feed)

        # Circuit breaker defaults for new plugins
        self._default_cb_failures = circuit_breaker_failures
        self._default_cb_reset_seconds = circuit_breaker_reset_seconds

        # Health monitoring config
        self._health_check_interval = health_check_interval
        self._auto_save_interval = auto_save_interval

        # Order rate limiting for IB compliance
        self._order_rate_limiter = OrderRateLimiter(
            orders_per_second=order_rate_limit,
            burst_size=order_burst_size,
        )

        # Order reconciler for netting orders from multiple plugins
        self._reconciler = OrderReconciler(mode=reconciliation_mode)

        # State
        self._running = False
        self._paused = False
        self._shutdown_event = asyncio.Event()
        self._loop: Optional[asyncio.AbstractEventLoop] = None

        # Registered plugins
        self._plugins: Dict[str, PluginConfig] = {}

        # Per-farm cooldown for _maybe_alert_farm_broken (farm name -> epoch
        # of last alert)
        self._farm_broken_last_alert: Dict[str, float] = {}

        # Order execution
        self._order_queue: asyncio.Queue = asyncio.Queue()
        self._pending_orders: Dict[int, PendingOrder] = {}
        self._execution_history: List[ExecutionResult] = []
        self._max_history = 1000

        # Tasks (replaces Threads)
        self._executor_task: Optional[asyncio.Task] = None
        self._health_task: Optional[asyncio.Task] = None

        # Task restart tracking
        self._executor_restart_count = 0
        self._max_executor_restarts = 10

        # Auto-save tracking
        self._last_auto_save: Optional[datetime] = None

        # Active account (set by run_engine after connect)
        self._account: str = ""

        # Callbacks
        self.on_signal: Optional[Callable[[str, TradeSignal], None]] = None
        self.on_execution: Optional[Callable[[ExecutionResult], None]] = None
        self.on_reconciled: Optional[Callable[[ReconciledOrder], None]] = None
        self.on_error: Optional[Callable[[str, Exception], None]] = None
        self.on_circuit_breaker_trip: Optional[Callable[[str], None]] = None
        self.on_plugin_state_change: Optional[Callable[[str, PluginState], None]] = None

        # Execution logging with commission tracking
        self._execution_log_writer = ExecutionLogWriter()
        self._pending_commissions: Dict[int, Dict] = {}  # order_id -> execution info
        self._exec_id_to_order: Dict[str, int] = {}  # exec_id -> order_id
        self._order_id_to_plugins: Dict[int, List[str]] = {}  # order_id -> plugin names

        # Register portfolio callbacks if available
        if portfolio and hasattr(portfolio, "_on_commission"):
            portfolio._on_commission = self._handle_commission_report
        if portfolio and hasattr(portfolio, "_callbacks"):
            portfolio._callbacks["orderStatus"] = self._handle_order_status_for_plugins
            portfolio._callbacks["error"] = self._handle_ib_error_for_plugins
            portfolio._callbacks["execDetails"] = self._handle_exec_details_for_commission
        if portfolio and hasattr(portfolio, "_on_pnl"):
            portfolio._on_pnl = self._dispatch_pnl

        # Statistics
        self._stats = {
            "started_at": None,
            "total_runs": 0,
            "total_signals": 0,
            "total_orders": 0,
            "total_errors": 0,
            "shares_saved_by_netting": 0,
            "executor_restarts": 0,
            "circuit_breaker_trips": 0,
            "rate_limit_delays": 0,
            "rate_limit_rejects": 0,
            "plugins_loaded": 0,
            "plugins_unloaded": 0,
        }

        # Departure board — final status messages from unloaded plugins
        self._departures: OrderedDict[str, DepartureEntry] = OrderedDict()
        self._max_departures = 32

        # Initialize the system unassigned plugin for tracking unattributed
        # positions and cash
        self._init_unassigned_plugin()

    # =========================================================================
    # Properties
    # =========================================================================

    @property
    def is_running(self) -> bool:
        """Check if executive is running"""
        return self._running

    @property
    def is_paused(self) -> bool:
        """Check if executive is paused"""
        return self._paused

    @property
    def plugins(self) -> List[str]:
        """Get list of registered plugin instance IDs"""
        return list(self._plugins.keys())

    def get_plugin_by_id(self, instance_id: str) -> Optional[Any]:
        """Return the plugin object for the given instance UUID, or None."""
        config = self._plugins.get(instance_id)
        return config.plugin if config else None

    @property
    def stats(self) -> Dict[str, Any]:
        """Get executive statistics"""
        return self._stats.copy()

    def _resolve_plugin(
        self, name_or_id: str
    ) -> Tuple[Optional[str], Optional[PluginConfig]]:
        """
        Resolve a plugin name or instance_id to its registry entry.

        Checks instance_id first (direct key), then falls back to
        matching by plugin name (returns first match).

        Args:
            name_or_id: Plugin name or instance_id

        Returns:
            Tuple of (instance_id, PluginConfig), or (None, None) if not found
        """
        # Direct instance_id lookup
        if name_or_id in self._plugins:
            return name_or_id, self._plugins[name_or_id]
        # Fall back to slot or name lookup (first match)
        for iid, config in self._plugins.items():
            plugin_slot = getattr(config.plugin, "slot", None)
            if plugin_slot == name_or_id or config.plugin.name == name_or_id:
                return iid, config
        return None, None

    @property
    def unassigned_plugin(self) -> Optional[UnassignedPlugin]:
        """Get the system unassigned plugin"""
        _, config = self._resolve_plugin(UNASSIGNED_PLUGIN_NAME)
        if config:
            return config.plugin
        return None

    @property
    def account_cash(self) -> float:
        """Get account cash balance from unassigned plugin"""
        plugin = self.unassigned_plugin
        if plugin:
            return plugin.cash_balance
        return 0.0

    # =========================================================================
    # Unassigned Plugin Management
    # =========================================================================

    def _init_unassigned_plugin(self):
        """Initialize the system unassigned plugin"""
        try:
            plugin = UnassignedPlugin(
                portfolio=self.portfolio,
                message_bus=self.message_bus,
            )

            if plugin.load():
                # Register with MANUAL execution mode - it doesn't generate signals
                self.register_plugin(
                    plugin,
                    execution_mode=ExecutionMode.MANUAL,
                    enabled=True,
                )
                plugin.start()
                logger.info("Initialized system unassigned plugin")
            else:
                logger.error("Failed to load unassigned plugin")

        except Exception as e:
            logger.error(f"Failed to initialize unassigned plugin: {e}")

    def sync_unassigned_holdings(self) -> bool:
        """
        Sync unassigned plugin with current portfolio state.

        Calculates which symbols are claimed by other plugins and
        syncs the remainder (plus cash) to the unassigned plugin.

        Returns:
            True if sync successful
        """
        plugin = self.unassigned_plugin
        if not plugin:
            logger.warning("No unassigned plugin to sync")
            return False

        # Collect claimed symbols and per-symbol quantities from all other
        # plugins. Quantities make the sync quantity-level: a partially
        # claimed symbol keeps its remainder in _unassigned instead of
        # vanishing from the ledger entirely.
        claimed_symbols = self._get_claimed_symbols()
        claimed_quantities = self._get_claimed_quantities()

        # Calculate claimed cash (sum of cash in other plugin holdings)
        claimed_cash = self._get_claimed_cash()

        # Sync unassigned plugin
        return plugin.sync_from_portfolio(
            claimed_symbols, claimed_cash,
            claimed_quantities=claimed_quantities,
        )

    def _get_claimed_symbols(self) -> Set[str]:
        """Get all symbols with actual positions held by non-system plugins"""
        claimed = set()

        for name, config in self._plugins.items():
            plugin = config.plugin

            # Skip system plugins
            if plugin.is_system_plugin:
                continue

            # Only claim symbols the plugin actually holds positions in
            # (not just instruments it can trade)
            if plugin.holdings:
                for pos in plugin.holdings.current_positions:
                    if pos.quantity != 0:  # Only non-zero positions
                        claimed.add(pos.symbol.upper())

        return claimed

    def _get_claimed_quantities(self) -> Dict[str, float]:
        """Per-symbol quantities held by non-system plugins (summed)."""
        claimed: Dict[str, float] = {}

        for name, config in self._plugins.items():
            plugin = config.plugin
            if plugin.is_system_plugin:
                continue
            if plugin.holdings:
                for pos in plugin.holdings.current_positions:
                    if pos.quantity:
                        sym = pos.symbol.upper()
                        claimed[sym] = claimed.get(sym, 0.0) + pos.quantity

        return claimed

    def _get_claimed_cash(self) -> float:
        """Get total cash claimed by non-system plugins"""
        total = 0.0

        for name, config in self._plugins.items():
            plugin = config.plugin

            # Skip system plugins
            if plugin.is_system_plugin:
                continue

            # Add cash from plugin holdings
            if plugin.holdings:
                total += plugin.holdings.current_cash

        return total

    def get_holdings_summary(self) -> Dict[str, Any]:
        """
        Get a summary of holdings across all plugins including cash.

        Returns:
            Dict with account overview, plugin breakdown, and unassigned
        """
        summary = {
            "account": {
                "total_value": 0.0,
                "total_cash": 0.0,
                "total_positions_value": 0.0,
            },
            "plugins": {},
            "unassigned": None,
        }

        # Get account totals from portfolio
        if self.portfolio:
            summary["account"]["total_value"] = self.portfolio.total_value
            summary["account"]["total_positions_value"] = sum(
                p.market_value for p in self.portfolio.positions
            )
            account = self.portfolio.get_account_summary()
            if account and account.is_valid:
                cash = getattr(account, "cash", None)
                if not isinstance(cash, (int, float)):
                    cash = account.available_funds or 0.0
                summary["account"]["total_cash"] = cash

        for iid, config in self._plugins.items():
            plugin = config.plugin
            holdings = plugin.get_effective_holdings()

            plugin_summary = {
                "is_system_plugin": plugin.is_system_plugin,
                "state": plugin.state.value,
                "cash": holdings.get("cash", 0.0),
                "positions": holdings.get("positions", []),
                "total_value": holdings.get("total_value", 0.0),
            }

            # Check specifically for _unassigned plugin (not just any system plugin)
            if plugin.name == UNASSIGNED_PLUGIN_NAME:
                summary["unassigned"] = plugin_summary
            elif not plugin.is_system_plugin:
                # Only include non-system plugins in the plugins dict
                summary["plugins"][plugin.name] = plugin_summary

        return summary

    # =========================================================================
    # Internal Transfers (Bookkeeping Only - No Actual Trades)
    # =========================================================================

    def transfer_cash(
        self,
        from_plugin: str,
        to_plugin: str,
        amount: float,
    ) -> Tuple[bool, str]:
        """
        Transfer cash between plugins (internal bookkeeping only).

        Args:
            from_plugin: Source plugin name
            to_plugin: Destination plugin name
            amount: Amount to transfer (positive)

        Returns:
            Tuple of (success, message)
        """
        if amount <= 0:
            return False, "Transfer amount must be positive"

        # Get source plugin
        _, from_config = self._resolve_plugin(from_plugin)
        if not from_config:
            return False, f"Source plugin '{from_plugin}' not found"

        # Get destination plugin
        _, to_config = self._resolve_plugin(to_plugin)
        if not to_config:
            return False, f"Destination plugin '{to_plugin}' not found"

        from_plugin_obj = from_config.plugin
        to_plugin_obj = to_config.plugin

        # Check source has sufficient cash
        source_cash = from_plugin_obj.get_effective_cash()
        if source_cash < amount:
            return False, f"Insufficient cash in '{from_plugin}': ${source_cash:,.2f} < ${amount:,.2f}"

        # Perform transfer
        # For plugins with Holdings object
        if from_plugin_obj.holdings:
            from_plugin_obj.holdings.add_cash(-amount)
            from_plugin_obj.save_holdings()
        elif hasattr(from_plugin_obj, '_cash_balance'):
            # For UnassignedPlugin
            from_plugin_obj._cash_balance -= amount
            from_plugin_obj.save_holdings()

        if to_plugin_obj.holdings:
            to_plugin_obj.holdings.add_cash(amount)
            to_plugin_obj.save_holdings()
        elif hasattr(to_plugin_obj, '_cash_balance'):
            to_plugin_obj._cash_balance += amount
            to_plugin_obj.save_holdings()

        logger.info(f"Transferred ${amount:,.2f} cash: {from_plugin} -> {to_plugin}")
        return True, f"Transferred ${amount:,.2f} from '{from_plugin}' to '{to_plugin}'"

    def transfer_position(
        self,
        from_plugin: str,
        to_plugin: str,
        symbol: str,
        quantity: float,
        price: Optional[float] = None,
    ) -> Tuple[bool, str]:
        """
        Transfer a position between plugins (internal bookkeeping only).

        Args:
            from_plugin: Source plugin name
            to_plugin: Destination plugin name
            symbol: Symbol to transfer
            quantity: Quantity to transfer (positive)
            price: Current price (optional, will use portfolio price if available)

        Returns:
            Tuple of (success, message)
        """
        if quantity <= 0:
            return False, "Transfer quantity must be positive"

        symbol = symbol.upper()

        # Get source plugin
        _, from_config = self._resolve_plugin(from_plugin)
        if not from_config:
            return False, f"Source plugin '{from_plugin}' not found"

        # Get destination plugin
        _, to_config = self._resolve_plugin(to_plugin)
        if not to_config:
            return False, f"Destination plugin '{to_plugin}' not found"

        from_plugin_obj = from_config.plugin
        to_plugin_obj = to_config.plugin

        # Get current price from portfolio if not provided
        if price is None and self.portfolio:
            pos = self.portfolio.get_position(symbol)
            if pos:
                price = pos.current_price
            else:
                price = 0.0

        # Check source has sufficient quantity
        source_qty, _ = from_plugin_obj.get_effective_position(symbol)
        if source_qty < quantity:
            return False, f"Insufficient {symbol} in '{from_plugin}': {source_qty:.2f} < {quantity:.2f}"

        # Get cost basis from source
        cost_basis = 0.0
        if from_plugin_obj.holdings:
            pos = from_plugin_obj.holdings.get_position(symbol)
            if pos:
                cost_basis = pos.cost_basis
        elif hasattr(from_plugin_obj, '_holdings') and from_plugin_obj._holdings:
            # For UnassignedPlugin with _holdings list
            for hp in from_plugin_obj._holdings.current_positions:
                if hp.symbol == symbol:
                    cost_basis = hp.cost_basis
                    break

        # Perform transfer - remove from source
        if from_plugin_obj.holdings:
            if not from_plugin_obj.holdings.remove_position(symbol, quantity):
                return False, f"Failed to remove {quantity} {symbol} from '{from_plugin}'"
            from_plugin_obj.save_holdings()
        elif hasattr(from_plugin_obj, '_holdings') and from_plugin_obj._holdings:
            # UnassignedPlugin uses _holdings directly
            if not from_plugin_obj._holdings.remove_position(symbol, quantity):
                return False, f"Failed to remove {quantity} {symbol} from '{from_plugin}'"
            from_plugin_obj.save_holdings()

        # Add to destination
        if to_plugin_obj.holdings:
            to_plugin_obj.holdings.add_position(
                symbol=symbol,
                quantity=quantity,
                cost_basis=cost_basis,
                current_price=price or 0.0,
            )
            to_plugin_obj.save_holdings()
        elif hasattr(to_plugin_obj, '_holdings') and to_plugin_obj._holdings:
            to_plugin_obj._holdings.add_position(
                symbol=symbol,
                quantity=quantity,
                cost_basis=cost_basis,
                current_price=price or 0.0,
            )
            to_plugin_obj.save_holdings()

        value = quantity * (price or 0.0)
        logger.info(f"Transferred {quantity} {symbol} (${value:,.2f}): {from_plugin} -> {to_plugin}")
        return True, f"Transferred {quantity:.2f} {symbol} from '{from_plugin}' to '{to_plugin}'"

    def get_transferable_positions(self, plugin_name: str) -> List[Dict[str, Any]]:
        """
        Get positions that can be transferred from a plugin.

        Returns list of dicts with symbol, quantity, value.
        """
        _, config = self._resolve_plugin(plugin_name)
        if not config:
            return []

        plugin = config.plugin
        holdings = plugin.get_effective_holdings()
        positions = holdings.get("positions", [])

        return [
            {
                "symbol": p.get("symbol"),
                "quantity": p.get("quantity", 0),
                # market_value is rarely maintained in plugin ledgers (fills
                # and transfers record quantity/cost/price but not value), so
                # a stored 0.0 must not shadow the qty × price fallback.
                "value": (p.get("market_value")
                          or p.get("quantity", 0) * p.get("current_price", 0)),
            }
            for p in positions
            if p.get("quantity", 0) > 0
        ]

    def get_transferable_cash(self, plugin_name: str) -> float:
        """Get available cash that can be transferred from a plugin."""
        _, config = self._resolve_plugin(plugin_name)
        if not config:
            return 0.0

        return config.plugin.get_effective_cash()

    # =========================================================================
    # Account Reconciliation
    # =========================================================================

    def reconcile_with_account(self) -> Dict[str, Any]:
        """
        Reconcile plugin holdings with actual account positions.

        Compares what plugins think they hold versus actual account state.
        Discrepancies are reported and optionally adjusted by moving
        differences to/from the _unassigned plugin.

        Returns:
            Dict with reconciliation report including:
            - discrepancies: list of differences found
            - adjustments: list of adjustments made
            - summary: overall reconciliation summary
        """
        if not self.portfolio:
            return {"error": "No portfolio connected", "discrepancies": [], "adjustments": []}

        # The guard lives HERE, not at the call sites, because every caller
        # needs it and only one of them had it. The startup sequence awaits
        # wait_for_positions before calling; but the watchdog's periodic pass
        # and `ibctl reconcile` also land here, and the empty-positions window
        # is not a startup-only condition — Portfolio.load() re-runs on EVERY
        # reconnect and clears the position dict before re-requesting it. A
        # reconcile in that window reads every plugin holding as a phantom and
        # deletes it (observed live 2026-08-04, at startup; the reconnect
        # window is the same failure with a different clock).
        if not getattr(self.portfolio, "positions_ready", True):
            return {
                "error": "Position snapshot not ready (disconnected, or "
                         "reqPositions has not completed since the last "
                         "[re]connect); refusing to reconcile against a "
                         "position list that would read as falsely empty",
                "discrepancies": [],
                "adjustments": [],
            }

        report = {
            "timestamp": datetime.now().isoformat(),
            "discrepancies": [],
            "adjustments": [],
            "summary": {
                "account_positions": 0,
                "plugin_positions": 0,
                "positions_added_to_unassigned": 0,
                "positions_removed_from_plugins": 0,
                "quantity_adjustments": 0,
                "cash_adjustment": 0.0,
            },
        }

        # Get actual account positions
        account_positions = {}
        for pos in self.portfolio.positions:
            account_positions[pos.symbol] = {
                "quantity": pos.quantity,
                "avg_cost": pos.avg_cost,
                "current_price": pos.current_price,
                "market_value": pos.market_value,
            }
        report["summary"]["account_positions"] = len(account_positions)

        # Get positions claimed by all plugins (excluding system plugins)
        plugin_positions = {}  # symbol -> {plugin_name, quantity, ...}
        all_plugin_positions = {}  # symbol -> total quantity across all plugins

        for iid, config in self._plugins.items():
            plugin = config.plugin
            if plugin.is_system_plugin:
                continue

            holdings = plugin.get_effective_holdings()
            for pos in holdings.get("positions", []):
                symbol = pos.get("symbol")
                qty = pos.get("quantity", 0)
                if symbol and qty > 0:
                    if symbol not in plugin_positions:
                        plugin_positions[symbol] = []
                    plugin_positions[symbol].append({
                        "plugin": plugin.name,
                        "quantity": qty,
                        "cost_basis": pos.get("cost_basis", 0),
                        "current_price": pos.get("current_price", 0),
                    })
                    all_plugin_positions[symbol] = all_plugin_positions.get(symbol, 0) + qty

        report["summary"]["plugin_positions"] = len(all_plugin_positions)

        # Find discrepancies
        unassigned_plugin = self.unassigned_plugin

        # 1. Sync _unassigned to the remainder. For every account position,
        #    _unassigned must hold exactly (account − claimed) — quantity-level,
        #    so partially-claimed symbols keep their remainder visible (10 of
        #    471 GLD claimed leaves 461 in _unassigned, not zero). The
        #    remainder is SET, not added: reconciliation is idempotent, a
        #    steady-state web reports zero discrepancies, and the hourly
        #    watchdog run only alerts on real drift.
        for symbol, acct_pos in account_positions.items():
            # SHORT account positions are outside the plugin-ledger model:
            # plugin claims and _unassigned holdings are long-only (qty > 0
            # everywhere). Without this skip, a zero claim against a negative
            # account quantity satisfies claimed > account and re-reports the
            # same spurious "over_claimed" every reconcile, forever — 7 of
            # them, hourly, observed live on a paper account holding shorts.
            if acct_pos["quantity"] <= 0:
                continue

            claimed_qty = all_plugin_positions.get(symbol, 0)

            if claimed_qty > acct_pos["quantity"]:
                # Over-claimed - plugins claim more than account has
                difference = claimed_qty - acct_pos["quantity"]
                discrepancy = {
                    "type": "over_claimed",
                    "symbol": symbol,
                    "account_quantity": acct_pos["quantity"],
                    "claimed_quantity": claimed_qty,
                    "difference": -difference,
                    "claimed_by": plugin_positions.get(symbol, []),
                }
                report["discrepancies"].append(discrepancy)

                # Reduce from plugins proportionally (or from first plugin)
                remaining_to_remove = difference
                for plugin_info in plugin_positions.get(symbol, []):
                    if remaining_to_remove <= 0:
                        break
                    plugin_name = plugin_info["plugin"]
                    plugin_qty = plugin_info["quantity"]
                    remove_qty = min(remaining_to_remove, plugin_qty)

                    _, p_config = self._resolve_plugin(plugin_name)
                    if p_config and p_config.plugin.holdings:
                        p_config.plugin.holdings.remove_position(symbol, remove_qty)
                        report["adjustments"].append({
                            "action": "removed_from_plugin",
                            "plugin": plugin_name,
                            "symbol": symbol,
                            "quantity": remove_qty,
                        })
                        remaining_to_remove -= remove_qty
                        report["summary"]["positions_removed_from_plugins"] += 1

                claimed_qty = acct_pos["quantity"]   # after the reduction

            expected_unassigned = acct_pos["quantity"] - claimed_qty

            if not (unassigned_plugin and unassigned_plugin.holdings):
                continue
            current_pos = unassigned_plugin.holdings.get_position(symbol)
            current_qty = current_pos.quantity if current_pos else 0
            delta = expected_unassigned - current_qty
            if abs(delta) <= 1e-9:
                continue   # ledger already in sync — not a discrepancy

            report["discrepancies"].append({
                "type": "unclaimed_position" if claimed_qty == 0 else "under_claimed",
                "symbol": symbol,
                "account_quantity": acct_pos["quantity"],
                "claimed_quantity": claimed_qty,
                "difference": acct_pos["quantity"] - claimed_qty,
            })
            if delta > 0:
                unassigned_plugin.holdings.add_position(
                    symbol=symbol,
                    quantity=delta,
                    cost_basis=acct_pos["avg_cost"],
                    current_price=acct_pos["current_price"],
                )
                report["adjustments"].append({
                    "action": "added_to_unassigned",
                    "symbol": symbol,
                    "quantity": delta,
                })
                if claimed_qty == 0:
                    report["summary"]["positions_added_to_unassigned"] += 1
                else:
                    report["summary"]["quantity_adjustments"] += 1
            else:
                unassigned_plugin.holdings.remove_position(symbol, -delta)
                report["adjustments"].append({
                    "action": "removed_from_unassigned",
                    "symbol": symbol,
                    "quantity": -delta,
                })
                report["summary"]["quantity_adjustments"] += 1

        # 1b. Drop stale _unassigned entries for symbols the account no longer
        #     holds — bookkeeping left behind by fills, manual account trades,
        #     or the old symbol-level sync.
        if unassigned_plugin and unassigned_plugin.holdings:
            for pos in list(unassigned_plugin.holdings.current_positions):
                if pos.symbol not in account_positions and pos.quantity > 0:
                    report["discrepancies"].append({
                        "type": "stale_unassigned_position",
                        "symbol": pos.symbol,
                        "account_quantity": 0,
                        "claimed_quantity": 0,
                        "difference": -pos.quantity,
                    })
                    unassigned_plugin.holdings.remove_position(pos.symbol, pos.quantity)
                    report["adjustments"].append({
                        "action": "removed_from_unassigned",
                        "symbol": pos.symbol,
                        "quantity": pos.quantity,
                    })
                    report["summary"]["quantity_adjustments"] += 1

        # 2. Positions claimed by plugins but not in account
        for symbol, plugin_list in plugin_positions.items():
            if symbol not in account_positions:
                total_claimed = sum(p["quantity"] for p in plugin_list)
                discrepancy = {
                    "type": "phantom_position",
                    "symbol": symbol,
                    "account_quantity": 0,
                    "claimed_quantity": total_claimed,
                    "claimed_by": plugin_list,
                }
                report["discrepancies"].append(discrepancy)

                # Remove from all claiming plugins
                for plugin_info in plugin_list:
                    plugin_name = plugin_info["plugin"]
                    _, p_config = self._resolve_plugin(plugin_name)
                    if p_config and p_config.plugin.holdings:
                        p_config.plugin.holdings.remove_position(symbol, plugin_info["quantity"])
                        report["adjustments"].append({
                            "action": "removed_phantom",
                            "plugin": plugin_name,
                            "symbol": symbol,
                            "quantity": plugin_info["quantity"],
                        })
                        report["summary"]["positions_removed_from_plugins"] += 1

        # 3. Reconcile cash
        #
        # _unassigned cash is the residual (account cash − every plugin's
        # cash), so the account figure must be at least as new as the plugin
        # ledgers. It used to come from the snapshot taken at the last
        # load() (startup or reconnect) while plugin ledgers move at every
        # fill: each fill shifted the residual by its whole notional (a
        # 55-GLD sale moved ~$17.8k out of _unassigned until the nightly
        # reconnect reloaded the account), and a cash_mismatch was "fixed"
        # after every fill and again after every reload. So refresh first,
        # and if the snapshot still predates the latest fill, leave cash
        # alone rather than adjust against a stale number.
        account_summary = None
        if hasattr(self.portfolio, "refresh_account_summary"):
            try:
                self.portfolio.refresh_account_summary()
            except Exception as e:
                logger.warning(f"Account summary refresh failed: {e}")
        snapshot_at = getattr(self.portfolio, "account_summary_at", None)
        last_fill_at = getattr(self.portfolio, "last_fill_at", None)
        if (isinstance(snapshot_at, (int, float)) and isinstance(last_fill_at, (int, float))
                and snapshot_at < last_fill_at):
            logger.info("Cash reconciliation skipped: account snapshot predates "
                        "the latest fill")
            report["cash_skipped"] = "account snapshot predates the latest fill"
        else:
            account_summary = self.portfolio.get_account_summary()
        if account_summary and account_summary.is_valid:
            # TotalCashValue, not AvailableFunds: see AccountSummary.cash.
            # (getattr keeps duck-typed summaries without the property working.)
            account_cash = getattr(account_summary, "cash", None)
            if not isinstance(account_cash, (int, float)):
                account_cash = account_summary.available_funds or 0.0

            # Calculate total cash claimed by plugins
            total_claimed_cash = 0.0
            for name, config in self._plugins.items():
                if not config.plugin.is_system_plugin:
                    total_claimed_cash += config.plugin.get_effective_cash()

            # Unassigned gets the rest
            unassigned_cash = account_cash - total_claimed_cash
            if unassigned_plugin:
                current_unassigned_cash = unassigned_plugin.get_effective_cash()
                cash_diff = unassigned_cash - current_unassigned_cash

                if abs(cash_diff) > 0.01:  # Only adjust if significant
                    report["discrepancies"].append({
                        "type": "cash_mismatch",
                        "account_cash": account_cash,
                        "claimed_cash": total_claimed_cash,
                        "expected_unassigned": unassigned_cash,
                        "actual_unassigned": current_unassigned_cash,
                        "difference": cash_diff,
                    })

                    # Update EVERY representation of unassigned cash.
                    # set_cash_balance writes both _cash_balance and
                    # holdings.current_cash; writing only _cash_balance while
                    # get_effective_cash() reads holdings.current_cash made
                    # this adjustment unable to stick — the same cash_mismatch
                    # re-reported (and re-"adjusted") every hourly reconcile,
                    # observed live drifting by exactly the plugins' traded
                    # cash delta.
                    if hasattr(unassigned_plugin, 'set_cash_balance'):
                        unassigned_plugin.set_cash_balance(unassigned_cash)
                        unassigned_plugin.save_holdings()
                    elif hasattr(unassigned_plugin, '_cash_balance'):
                        unassigned_plugin._cash_balance = unassigned_cash
                        if unassigned_plugin.holdings:
                            unassigned_plugin.holdings.current_cash = unassigned_cash
                        unassigned_plugin.save_holdings()
                    elif unassigned_plugin.holdings:
                        unassigned_plugin.holdings.current_cash = unassigned_cash

                    report["adjustments"].append({
                        "action": "adjusted_unassigned_cash",
                        "old_value": current_unassigned_cash,
                        "new_value": unassigned_cash,
                        "difference": cash_diff,
                    })
                    report["summary"]["cash_adjustment"] = cash_diff

        # Save holdings for all modified plugins
        for name, config in self._plugins.items():
            if config.plugin.holdings:
                try:
                    config.plugin.save_holdings()
                except Exception as e:
                    logger.warning(f"Failed to save holdings for {name}: {e}")

        # Log summary
        if report["discrepancies"]:
            logger.warning(
                f"Reconciliation found {len(report['discrepancies'])} discrepancies, "
                f"made {len(report['adjustments'])} adjustments"
            )
        else:
            logger.info("Reconciliation complete: no discrepancies found")

        return report

    def format_reconciliation_report(self, report: Dict[str, Any]) -> str:
        """Format reconciliation report for display."""
        lines = [
            "=" * 60,
            "ACCOUNT RECONCILIATION REPORT",
            f"Time: {report.get('timestamp', 'N/A')}",
            "=" * 60,
        ]

        summary = report.get("summary", {})
        lines.extend([
            f"Account positions: {summary.get('account_positions', 0)}",
            f"Plugin positions:  {summary.get('plugin_positions', 0)}",
            "",
        ])

        discrepancies = report.get("discrepancies", [])
        if discrepancies:
            lines.append(f"DISCREPANCIES ({len(discrepancies)}):")
            lines.append("-" * 60)
            for d in discrepancies:
                dtype = d.get("type", "unknown")
                if dtype == "unclaimed_position":
                    lines.append(
                        f"  UNCLAIMED: {d['symbol']} - {d['account_quantity']:.2f} shares not assigned to any plugin"
                    )
                elif dtype == "under_claimed":
                    lines.append(
                        f"  UNDER-CLAIMED: {d['symbol']} - account has {d['account_quantity']:.2f}, "
                        f"plugins claim {d['claimed_quantity']:.2f}"
                    )
                elif dtype == "over_claimed":
                    lines.append(
                        f"  OVER-CLAIMED: {d['symbol']} - account has {d['account_quantity']:.2f}, "
                        f"plugins claim {d['claimed_quantity']:.2f}"
                    )
                elif dtype == "phantom_position":
                    lines.append(
                        f"  PHANTOM: {d['symbol']} - plugins claim {d['claimed_quantity']:.2f} but not in account"
                    )
                elif dtype == "cash_mismatch":
                    lines.append(
                        f"  CASH: Expected ${d['expected_unassigned']:,.2f} unassigned, "
                        f"was ${d['actual_unassigned']:,.2f}"
                    )
        else:
            lines.append("No discrepancies found.")

        adjustments = report.get("adjustments", [])
        if adjustments:
            lines.append("")
            lines.append(f"ADJUSTMENTS ({len(adjustments)}):")
            lines.append("-" * 60)
            for a in adjustments:
                action = a.get("action", "unknown")
                if action == "added_to_unassigned":
                    lines.append(f"  + Added {a['quantity']:.2f} {a['symbol']} to _unassigned")
                elif action == "removed_from_plugin":
                    lines.append(f"  - Removed {a['quantity']:.2f} {a['symbol']} from {a['plugin']}")
                elif action == "removed_phantom":
                    lines.append(f"  - Removed phantom {a['quantity']:.2f} {a['symbol']} from {a['plugin']}")
                elif action == "adjusted_unassigned_cash":
                    lines.append(
                        f"  $ Adjusted unassigned cash: ${a['old_value']:,.2f} -> ${a['new_value']:,.2f}"
                    )

        lines.append("=" * 60)
        return "\n".join(lines)

    # =========================================================================
    # Registry helpers
    # =========================================================================

    def _update_registry_status(self, plugin: PluginBase, status: str) -> None:
        """Write plugin lifecycle status to plugin_registry (non-system plugins only)."""
        if plugin.is_system_plugin:
            return
        cfg = self._plugins.get(plugin.instance_id)
        class_path = str(cfg.source_file) if (cfg and cfg.source_file) else ""
        if not class_path:
            return  # only track file-loaded plugins
        get_plugin_store().upsert_registry(
            slot=plugin.slot,
            class_path=class_path,
            version=plugin.VERSION,
            status=status,
            config=plugin.descriptor,
        )

    # =========================================================================
    # Dynamic Plugin Loading
    # =========================================================================

    def load_plugin_from_file(
        self,
        file_path: str,
        execution_mode: ExecutionMode = ExecutionMode.ON_BAR,
        bar_timeframe: DataType = DataType.BAR_1MIN,
        enabled: bool = True,
        descriptor: Any = None,
        slot: Optional[str] = None,
    ) -> Optional[Dict[str, Any]]:
        """
        Load a plugin from a Python file.

        The file must contain a class that inherits from PluginBase.
        The class will be instantiated and registered.

        Args:
            file_path: Path to the Python file containing the plugin
            execution_mode: When to trigger the plugin
            bar_timeframe: Which bar timeframe triggers ON_BAR mode
            enabled: Whether the plugin starts enabled
            descriptor: Opaque data passed to the plugin (plugin-defined semantics)
            slot: Stable instance storage key (overrides plugin.name as the
                  SQLite key, allowing multiple instances of the same class
                  with independent state/holdings).  Set via ``path=slot``
                  syntax on the CLI.

        Returns:
            Dict with plugin_name, slot, instance_id, and descriptor if loaded
            successfully, None otherwise
        """
        # Import plugin_loader here to avoid circular imports
        from .plugin_loader import PluginLoader

        try:
            loader = PluginLoader()
            plugin = loader.load_from_file(file_path)

            if not plugin:
                logger.error(f"Failed to load plugin from {file_path}")
                return None

            # Set slot before load() so state/holdings load from the right key
            if slot is not None:
                plugin.slot = slot

            # Set descriptor before loading so the plugin can use it during load()
            if descriptor is not None:
                plugin.descriptor = descriptor

            # Set up MessageBus
            plugin.set_message_bus(self.message_bus)

            # Root state paths under the active account before loading
            if self._account:
                plugin.set_account(self._account)

            # Load plugin data (instruments, holdings)
            if not plugin.load():
                logger.error(f"Failed to load plugin data for {plugin.name}")
                return None

            # Register with executive
            if not self.register_plugin(
                plugin,
                execution_mode=execution_mode,
                bar_timeframe=bar_timeframe,
                enabled=enabled,
            ):
                return None

            # Track source file
            self._plugins[plugin.instance_id].source_file = Path(file_path)

            self._update_registry_status(plugin, "unloaded")
            self._stats["plugins_loaded"] += 1
            logger.info(
                f"Loaded plugin '{plugin.name}' (slot='{plugin.slot}', "
                f"instance_id={plugin.instance_id[:8]}) from {file_path}"
            )
            return {
                "plugin_name": plugin.name,
                "slot": plugin.slot,
                "instance_id": plugin.instance_id,
                "descriptor": plugin.descriptor,
            }

        except Exception as e:
            logger.error(f"Error loading plugin from {file_path}: {e}")
            logger.debug(traceback.format_exc())
            return None

    def unload_plugin(self, name: str) -> bool:
        """
        Unload a plugin.

        Stops the plugin if running, then removes it from the executive.
        System plugins cannot be unloaded.

        Args:
            name: Plugin name

        Returns:
            True if unloaded successfully
        """
        iid, config = self._resolve_plugin(name)
        if not config:
            logger.warning(f"Plugin '{name}' not found")
            return False

        # Prevent unloading system plugins
        if config.plugin.is_system_plugin:
            logger.warning(f"Cannot unload system plugin '{name}'")
            return False

        plugin_name = config.plugin.name

        # Stop plugin if running
        if config.plugin.state in (PluginState.STARTED, PluginState.FROZEN):
            try:
                config.plugin.stop()
            except Exception as e:
                logger.error(f"Error stopping plugin '{plugin_name}': {e}")

        # Clean up any streams the plugin had open
        self.stream_manager.cancel_all_streams(plugin_name)

        # Unsubscribe from all channels
        config.plugin.unsubscribe_all()

        # Capture departure status
        try:
            departure_msg = config.plugin.on_unload()
        except Exception as e:
            departure_msg = f"on_unload() failed: {e}"

        key = f"{plugin_name}:{iid[:8]}"
        self._departures[key] = DepartureEntry(
            plugin_name=plugin_name,
            instance_id=iid,
            message=departure_msg,
        )
        # Evict oldest if over capacity
        while len(self._departures) > self._max_departures:
            self._departures.popitem(last=False)

        self._update_registry_status(config.plugin, "unloaded")

        # Remove from registry
        del self._plugins[iid]

        self._stats["plugins_unloaded"] += 1
        logger.info(f"Unloaded plugin '{plugin_name}' (instance_id={iid[:8]})")
        return True

    def deferred_unload_plugin(self, name: str) -> None:
        """
        Schedule a plugin unload as a background asyncio task.

        Safe to call from within a plugin's own handle_request() or
        callback — avoids re-entrancy since unload_plugin() calls plugin.stop().

        Args:
            name: Plugin name to unload
        """
        async def _do_unload():
            try:
                self.unload_plugin(name)
            except Exception as e:
                logger.error(f"Deferred unload of plugin '{name}' failed: {e}")

        try:
            # Normal case: called from within the event loop.
            asyncio.get_running_loop().create_task(_do_unload())
        except RuntimeError:
            # Called from a thread (e.g. asyncio.to_thread plugin execution).
            # Use the stored loop reference; avoid asyncio.get_event_loop() which
            # raises RuntimeError on non-main threads in Python 3.12+.
            loop = self._loop
            if loop and loop.is_running():
                asyncio.run_coroutine_threadsafe(_do_unload(), loop)
            else:
                # No event loop available — unload synchronously.
                try:
                    self.unload_plugin(name)
                except Exception as e:
                    logger.error(f"Deferred unload of plugin '{name}' failed: {e}")
                return
        logger.info(f"Deferred unload scheduled for plugin '{name}'")

    def get_departures(self, clear: bool = False) -> Dict[str, Dict[str, Any]]:
        """
        Get departure status messages from unloaded plugins.

        Args:
            clear: If True, clear entries after returning them

        Returns:
            Dict keyed by "name:instance_id_short" with departure info
        """
        result = {
            key: {
                "plugin_name": entry.plugin_name,
                "instance_id": entry.instance_id,
                "message": entry.message,
                "unloaded_at": entry.unloaded_at,
            }
            for key, entry in self._departures.items()
        }
        if clear:
            self._departures.clear()
        return result

    def clear_departures(self) -> int:
        """Clear all departure entries. Returns count cleared."""
        count = len(self._departures)
        self._departures.clear()
        return count

    # =========================================================================
    # Plugin Registration
    # =========================================================================

    def register_plugin(
        self,
        plugin: PluginBase,
        execution_mode: ExecutionMode = ExecutionMode.ON_BAR,
        bar_timeframe: DataType = DataType.BAR_1MIN,
        enabled: bool = True,
        circuit_breaker_failures: Optional[int] = None,
        circuit_breaker_reset_seconds: Optional[float] = None,
    ) -> bool:
        """
        Register a plugin with the executive.

        Args:
            plugin: Plugin instance
            execution_mode: When to trigger the plugin
            bar_timeframe: Which bar timeframe triggers ON_BAR mode
            enabled: Whether the plugin is enabled
            circuit_breaker_failures: Custom failure threshold
            circuit_breaker_reset_seconds: Custom reset time

        Returns:
            True if registered successfully
        """
        if not plugin.is_loaded:
            logger.warning(f"Plugin '{plugin.name}' not loaded, loading now...")
            if self._account:
                plugin.set_account(self._account)
            if not plugin.load():
                logger.error(f"Failed to load plugin '{plugin.name}'")
                return False

        # Set up MessageBus and executive reference
        plugin.set_message_bus(self.message_bus)
        plugin.set_executive(self)

        # Attach the live portfolio. Plugins loaded from file (ibctl plugin
        # load, session auto-reload) and factory-constructed plugins arrive
        # bare; without a portfolio they run in "test mode" — no warm-up, no
        # market data subscriptions, no orders — while reporting a healthy
        # started state. Never overrides a portfolio the caller already set.
        if self.portfolio is not None and plugin.portfolio is None:
            plugin.portfolio = self.portfolio

        if plugin.instance_id in self._plugins:
            logger.warning(f"Plugin instance '{plugin.instance_id}' already registered")
            return False

        # Create circuit breaker with custom or default settings
        cb = CircuitBreaker(
            max_failures=circuit_breaker_failures or self._default_cb_failures,
            reset_after_seconds=circuit_breaker_reset_seconds or self._default_cb_reset_seconds,
        )

        config = PluginConfig(
            plugin=plugin,
            execution_mode=execution_mode,
            bar_timeframe=bar_timeframe,
            enabled=enabled,
            circuit_breaker=cb,
        )
        self._plugins[plugin.instance_id] = config

        logger.info(
            f"Registered plugin '{plugin.name}' "
            f"(instance_id={plugin.instance_id[:8]}, "
            f"mode={execution_mode.value}, timeframe={bar_timeframe.value})"
        )
        return True

    def set_account(self, account_id: str) -> None:
        """Set the active account and scope all plugin state to it.

        Future plugin loads are rooted under this account (via the load paths
        that check self._account). Plugins already registered before the account
        was known — the system unassigned plugin created in __init__ and any
        system/example plugins registered at engine startup — are re-rooted here
        too, so their holdings/state persist under plugins/{slot}/{account}/
        rather than a shared accountless directory. Without this, paper and live
        sessions would comingle those plugins' state.
        """
        self._account = account_id
        for config in list(self._plugins.values()):
            plugin = getattr(config, "plugin", None)
            if plugin is None:
                continue
            try:
                plugin.rebind_account(account_id)
            except Exception as e:
                logger.warning(
                    f"Failed to rebind plugin "
                    f"'{getattr(plugin, 'slot', '?')}' to account {account_id}: {e}"
                )

    def unregister_plugin(self, name: str) -> bool:
        """
        Unregister a plugin (alias for unload_plugin).

        Args:
            name: Plugin name

        Returns:
            True if unregistered
        """
        return self.unload_plugin(name)

    # =========================================================================
    # Plugin Lifecycle Control
    # =========================================================================

    def start_plugin(self, name: str) -> bool:
        """
        Start a plugin.

        Transitions from LOADED to STARTED state.

        Args:
            name: Plugin name

        Returns:
            True if started successfully
        """
        iid, config = self._resolve_plugin(name)
        if not config:
            logger.warning(f"Plugin '{name}' not found")
            return False

        plugin = config.plugin

        if plugin.state not in (PluginState.LOADED, PluginState.STOPPED):
            logger.warning(
                f"Plugin '{name}' cannot start from state {plugin.state.value}"
            )
            return False

        try:
            if plugin.start():
                plugin.state = PluginState.STARTED
                self._update_registry_status(plugin, "started")
                logger.info(f"Plugin '{name}' started")
                if self.on_plugin_state_change:
                    self.on_plugin_state_change(name, PluginState.STARTED)
                return True
            else:
                plugin.state = PluginState.ERROR
                logger.error(f"Plugin '{name}' failed to start")
                return False

        except Exception as e:
            plugin.state = PluginState.ERROR
            logger.error(f"Error starting plugin '{name}': {e}")
            logger.debug(traceback.format_exc())
            return False

    def stop_plugin(self, name: str) -> bool:
        """
        Stop a plugin.

        Transitions from STARTED/FROZEN to STOPPED state.

        Args:
            name: Plugin name or instance_id

        Returns:
            True if stopped successfully
        """
        iid, config = self._resolve_plugin(name)
        if not config:
            logger.warning(f"Plugin '{name}' not found")
            return False

        plugin = config.plugin

        if plugin.state in (PluginState.LOADED, PluginState.STOPPED):
            logger.info(f"Plugin '{name}' is already stopped (state: {plugin.state.value})")
            return True

        if plugin.state not in (PluginState.STARTED, PluginState.FROZEN):
            logger.warning(
                f"Plugin '{name}' cannot stop from state {plugin.state.value}"
            )
            return False

        try:
            if plugin.stop():
                plugin.state = PluginState.STOPPED
                self._update_registry_status(plugin, "unloaded")
                # Clean up any streams the plugin had open
                self.stream_manager.cancel_all_streams(plugin.name)
                logger.info(f"Plugin '{name}' stopped")
                if self.on_plugin_state_change:
                    self.on_plugin_state_change(name, PluginState.STOPPED)
                return True
            else:
                plugin.state = PluginState.ERROR
                logger.error(f"Plugin '{name}' failed to stop")
                return False

        except Exception as e:
            plugin.state = PluginState.ERROR
            logger.error(f"Error stopping plugin '{name}': {e}")
            logger.debug(traceback.format_exc())
            return False

    def freeze_plugin(self, name: str) -> bool:
        """
        Freeze a plugin.

        Transitions from STARTED to FROZEN state.
        Plugin will save its state and pause processing.

        Args:
            name: Plugin name or instance_id

        Returns:
            True if frozen successfully
        """
        iid, config = self._resolve_plugin(name)
        if not config:
            logger.warning(f"Plugin '{name}' not found")
            return False

        plugin = config.plugin

        if plugin.state != PluginState.STARTED:
            logger.warning(
                f"Plugin '{name}' cannot freeze from state {plugin.state.value}"
            )
            return False

        try:
            if plugin.freeze():
                plugin.state = PluginState.FROZEN
                self._update_registry_status(plugin, "frozen")
                logger.info(f"Plugin '{name}' frozen")
                if self.on_plugin_state_change:
                    self.on_plugin_state_change(name, PluginState.FROZEN)
                return True
            else:
                plugin.state = PluginState.ERROR
                logger.error(f"Plugin '{name}' failed to freeze")
                return False

        except Exception as e:
            plugin.state = PluginState.ERROR
            logger.error(f"Error freezing plugin '{name}': {e}")
            logger.debug(traceback.format_exc())
            return False

    def resume_plugin(self, name: str) -> bool:
        """
        Resume a frozen plugin.

        Transitions from FROZEN to STARTED state.

        Args:
            name: Plugin name or instance_id

        Returns:
            True if resumed successfully
        """
        iid, config = self._resolve_plugin(name)
        if not config:
            logger.warning(f"Plugin '{name}' not found")
            return False

        plugin = config.plugin

        if plugin.state != PluginState.FROZEN:
            logger.warning(
                f"Plugin '{name}' cannot resume from state {plugin.state.value}"
            )
            return False

        try:
            if plugin.resume():
                plugin.state = PluginState.STARTED
                self._update_registry_status(plugin, "started")
                logger.info(f"Plugin '{name}' resumed")
                if self.on_plugin_state_change:
                    self.on_plugin_state_change(name, PluginState.STARTED)
                return True
            else:
                plugin.state = PluginState.ERROR
                logger.error(f"Plugin '{name}' failed to resume")
                return False

        except Exception as e:
            plugin.state = PluginState.ERROR
            logger.error(f"Error resuming plugin '{name}': {e}")
            logger.debug(traceback.format_exc())
            return False

    # =========================================================================
    # Custom Request Handling
    # =========================================================================

    def send_request(
        self,
        name: str,
        request_type: str,
        payload: Dict[str, Any],
    ) -> Dict[str, Any]:
        """
        Send a custom request to a plugin.

        Args:
            name: Plugin name
            request_type: Type of request (e.g., "get_metrics", "set_config")
            payload: Request payload

        Returns:
            Response dictionary with at least "success" key
        """
        # ── System-level commands intercepted before plugin dispatch ────────
        if request_type == "abandon":
            timeout = float(payload.get("timeout", 30.0))
            return self.abandon_plugin(name, timeout=timeout)

        iid, config = self._resolve_plugin(name)
        if not config:
            return {"success": False, "message": f"Plugin '{name}' not found"}

        plugin = config.plugin

        try:
            response = plugin.handle_request(request_type, payload)
            return response

        except Exception as e:
            logger.error(f"Error handling request for plugin '{name}': {e}")
            return {
                "success": False,
                "message": f"Error: {str(e)}",
            }

    # =========================================================================
    # Instrument Management
    # =========================================================================

    def get_plugin_instruments(self, name: str) -> Optional[list]:
        """Return the instrument list for a plugin, or None if not found."""
        iid, config = self._resolve_plugin(name)
        if not config:
            return None
        return config.plugin.instruments

    def add_plugin_instrument(self, name: str, instrument) -> bool:
        """Add/replace an instrument on a running plugin (persists immediately)."""
        iid, config = self._resolve_plugin(name)
        if not config:
            return False
        config.plugin.add_instrument(instrument)
        return True

    def remove_plugin_instrument(self, name: str, symbol: str) -> bool:
        """Remove an instrument from a running plugin (persists immediately)."""
        iid, config = self._resolve_plugin(name)
        if not config:
            return False
        return config.plugin.remove_instrument(symbol)

    def set_plugin_instrument_enabled(self, name: str, symbol: str, enabled: bool) -> bool:
        """Enable or disable a single instrument on a running plugin."""
        iid, config = self._resolve_plugin(name)
        if not config:
            return False
        plugin = config.plugin
        sym = symbol.upper()
        inst = plugin.get_instrument(sym)
        if inst is None:
            return False
        inst.enabled = enabled
        plugin._store.set_instrument_enabled(plugin.slot, sym, enabled)
        return True

    def clear_plugin_instruments(self, name: str) -> bool:
        """Remove all instruments from a running plugin (persists immediately)."""
        iid, config = self._resolve_plugin(name)
        if not config:
            return False
        plugin = config.plugin
        plugin._instruments.clear()
        plugin._store.clear_instruments(plugin.slot)
        return True

    def reload_plugin_instruments(self, name: str) -> Optional[int]:
        """Re-read instrument list from SQLite into a running plugin.
        Returns number of instruments loaded, or None if plugin not found."""
        iid, config = self._resolve_plugin(name)
        if not config:
            return None
        config.plugin.reload_instruments()
        return len(config.plugin.instruments)

    def send_help(self, name: str) -> Optional[str]:
        """
        Return the CLI help text for a plugin (via its cli_help() method).

        Args:
            name: Plugin name, slot, or instance_id

        Returns:
            Help string, or None if plugin not found
        """
        iid, config = self._resolve_plugin(name)
        if not config:
            return None
        return config.plugin.cli_help()

    # =========================================================================
    # Export / Import
    # =========================================================================

    def export_plugin(self, name: str) -> Optional[Dict[str, Any]]:
        """
        Export a plugin instance to a portable dict.

        Captures class path, slot, account, instruments, holdings, and current
        in-memory state.  The result can be serialized to JSON and later
        restored with import_plugin().

        Returns:
            Export dict, or None if the plugin is not found.
        """
        iid, config = self._resolve_plugin(name)
        if not config:
            return None
        plugin = config.plugin
        return {
            "export_version": "1.0",
            "exported_at": datetime.now().isoformat(),
            "class_path": str(config.source_file) if config.source_file else None,
            "slot": plugin.slot,
            "account_id": plugin._account_id,
            "plugin_version": plugin.VERSION,
            "descriptor": plugin.descriptor,
            "instruments": [i.to_dict() for i in plugin.instruments],
            "holdings": plugin._holdings.to_dict() if plugin._holdings else None,
            "state": plugin.get_state_for_save(),
        }

    def import_plugin(
        self,
        data: Dict[str, Any],
        slot_override: Optional[str] = None,
        account_override: Optional[str] = None,
    ) -> Optional[Dict[str, Any]]:
        """
        Load a plugin instance from an export dict.

        Writes instrument, holdings, and state files into place before calling
        load() so the plugin starts with the exported data intact.

        Args:
            data:             Dict produced by export_plugin() / loaded from JSON.
            slot_override:    Use a different slot name than the one in the export.
            account_override: Use a different account than the one in the export.

        Returns:
            Dict with plugin_name, slot, instance_id on success, None on failure.
        """
        import json as _json
        from pathlib import Path as _Path
        from .plugin_loader import PluginLoader

        class_path = data.get("class_path")
        if not class_path or not _Path(class_path).exists():
            logger.error(f"import_plugin: class_path not found: {class_path!r}")
            return None

        slot = slot_override or data.get("slot")
        account_id = account_override or data.get("account_id") or self._account

        try:
            loader = PluginLoader()
            plugin = loader.load_from_file(class_path)
            if not plugin:
                logger.error(f"import_plugin: failed to load class from {class_path}")
                return None

            if slot:
                plugin.slot = slot
            if plugin.descriptor is None and data.get("descriptor") is not None:
                plugin.descriptor = data["descriptor"]

            plugin.set_message_bus(self.message_bus)

            if account_id:
                plugin.set_account(account_id)
            elif self._account:
                plugin.set_account(self._account)

            # Write exported files before load() so they are picked up
            plugin._base_path.mkdir(parents=True, exist_ok=True)

            instruments = data.get("instruments", [])
            if instruments:
                plugin._instruments_file.write_text(
                    _json.dumps({"instruments": instruments}, default=str)
                )

            holdings = data.get("holdings")
            if holdings:
                plugin._holdings_file.write_text(
                    _json.dumps(holdings, default=str)
                )

            if not plugin.load():
                logger.error(f"import_plugin: load() failed for '{plugin.name}'")
                return None

            # Restore state after load() so start() picks it up via load_state()
            state = data.get("state")
            if state:
                plugin.save_state(state)

            if not self.register_plugin(plugin, execution_mode=ExecutionMode.MANUAL, enabled=True):
                return None

            self._plugins[plugin.instance_id].source_file = _Path(class_path)
            self._update_registry_status(plugin, "unloaded")

            logger.info(
                f"Imported plugin '{plugin.name}' (slot='{plugin.slot}', "
                f"instance_id={plugin.instance_id[:8]}) from export"
            )
            return {
                "plugin_name": plugin.name,
                "slot": plugin.slot,
                "instance_id": plugin.instance_id,
            }

        except Exception as e:
            logger.error(f"import_plugin: {e}")
            logger.debug(traceback.format_exc())
            return None

    # =========================================================================
    # Enable/Disable (for continuous execution)
    # =========================================================================

    def enable_plugin(self, name: str, enabled: bool = True) -> bool:
        """
        Enable or disable a plugin for continuous execution.

        A disabled plugin remains registered and in its current lifecycle state
        but is skipped during tick/bar dispatch until re-enabled.

        Args:
            name: Plugin name
            enabled: True to enable, False to disable

        Returns:
            True if plugin was found and updated, False if not found
        """
        iid, config = self._resolve_plugin(name)
        if config:
            config.enabled = enabled
            logger.info(f"Plugin '{name}' {'enabled' if enabled else 'disabled'}")
            return True
        return False

    # =========================================================================
    # Parameter Management
    # =========================================================================

    def set_plugin_parameter(
        self,
        name: str,
        key: str,
        value: Any,
    ) -> bool:
        """
        Set a runtime parameter for a plugin.

        Args:
            name: Plugin name
            key: Parameter key
            value: Parameter value

        Returns:
            True if set successfully
        """
        iid, config = self._resolve_plugin(name)
        if not config:
            logger.warning(f"Plugin '{name}' not found")
            return False

        config.parameters[key] = value

        # Also try to set on the plugin itself
        try:
            if hasattr(config.plugin, 'set_parameter'):
                config.plugin.set_parameter(key, value)
        except Exception as e:
            logger.warning(f"Plugin '{name}' set_parameter failed: {e}")

        logger.info(f"Plugin '{name}' parameter '{key}' set to '{value}'")
        return True

    def get_plugin_parameters(self, name: str) -> Optional[Dict[str, Any]]:
        """
        Get runtime parameters for a plugin.

        Merges executive-level parameters (set via set_plugin_parameter) with
        any parameters reported by the plugin's own get_parameters() method.
        Plugin-reported values serve as defaults; executive overrides take precedence.

        Args:
            name: Plugin name

        Returns:
            Dict of parameter key/value pairs, or None if plugin not found
        """
        iid, config = self._resolve_plugin(name)
        if not config:
            return None
        params = dict(config.parameters)

        try:
            if hasattr(config.plugin, 'get_parameters'):
                algo_params = config.plugin.get_parameters()
                if algo_params:
                    algo_params.update(params)
                    params = algo_params
        except Exception as e:
            logger.warning(f"Plugin '{name}' get_parameters failed: {e}")

        return params

    # =========================================================================
    # Circuit Breaker Management
    # =========================================================================

    def reset_circuit_breaker(self, name: str) -> bool:
        """
        Manually reset a plugin's circuit breaker.

        Clears the failure count and returns the breaker to closed (normal) state,
        allowing a plugin that was auto-disabled by repeated failures to run again.

        Args:
            name: Plugin name

        Returns:
            True if plugin was found and circuit breaker reset, False if not found
        """
        iid, config = self._resolve_plugin(name)
        if not config:
            logger.warning(f"Plugin '{name}' not found")
            return False

        config.circuit_breaker.reset()
        logger.info(f"Circuit breaker reset for plugin '{name}'")
        return True

    def get_circuit_breaker_status(self, name: str) -> Optional[Dict[str, Any]]:
        """
        Get circuit breaker status for a plugin.

        Args:
            name: Plugin name

        Returns:
            Dict with keys: state, consecutive_failures, max_failures,
            last_failure_time, reset_after_seconds. None if plugin not found.
        """
        iid, config = self._resolve_plugin(name)
        if not config:
            return None
        return config.circuit_breaker.to_dict()

    def get_all_circuit_breakers(self) -> Dict[str, Dict[str, Any]]:
        """
        Get circuit breaker status for all registered plugins.

        Returns:
            Dict mapping plugin name to circuit breaker status dict
            (same structure as get_circuit_breaker_status)
        """
        return {
            config.plugin.name: config.circuit_breaker.to_dict()
            for iid, config in self._plugins.items()
        }

    # =========================================================================
    # MessageBus / Feed Discovery
    # =========================================================================

    def list_feeds(self) -> List[Dict[str, Any]]:
        """
        List all available MessageBus channels (feeds).

        Returns:
            List of channel info dictionaries
        """
        channels = self.message_bus.list_channels()
        return [c.to_dict() for c in channels]

    def get_feed_history(
        self,
        channel: str,
        count: int = 100,
    ) -> List[Dict[str, Any]]:
        """
        Get message history for a channel.

        Args:
            channel: Channel name
            count: Maximum messages to return

        Returns:
            List of message dictionaries
        """
        messages = self.message_bus.get_history(channel, count=count)
        return [m.to_dict() for m in messages]

    # =========================================================================
    # Continuous Execution
    # =========================================================================

    async def start(self) -> bool:
        """
        Start continuous execution.

        Returns:
            True if started successfully
        """
        if self._running:
            logger.warning("Executive already running")
            return True

        if not self.data_feed.is_running:
            logger.error("Data feed not running - start it first")
            return False

        self._running = True
        self._paused = False
        self._shutdown_event.clear()
        self._loop = asyncio.get_event_loop()
        self._executor_restart_count = 0
        self._last_auto_save = datetime.now()
        self._stats["started_at"] = datetime.now().isoformat()

        # Set up data feed callbacks
        self._setup_data_callbacks()

        # Start executor task
        self._start_executor_task()

        # Start health monitoring task
        self._health_task = asyncio.create_task(self._health_monitor_loop())

        # Initial sync of unassigned holdings
        self.sync_unassigned_holdings()

        logger.info(f"Plugin executive started with {len(self._plugins)} plugins")
        return True

    def _start_executor_task(self):
        """Start or restart the executor task"""
        self._executor_task = asyncio.create_task(self._executor_loop_wrapper())

    async def stop(self):
        """Stop continuous execution"""
        if not self._running:
            return

        logger.info("Stopping plugin executive...")
        self._running = False
        self._shutdown_event.set()

        # Save state for all running plugins
        self._auto_save_all_states()

        # Cancel tasks
        tasks = [t for t in [self._executor_task, self._health_task] if t and not t.done()]
        for task in tasks:
            task.cancel()
        if tasks:
            await asyncio.gather(*tasks, return_exceptions=True)

        # Process any remaining orders
        self._drain_order_queue()

        logger.info("Plugin executive stopped")

    def pause(self):
        """
        Pause continuous execution without stopping data flow.

        While paused the executor loop skips plugin runs and order
        processing, but the DataFeed continues to receive and buffer
        ticks and bars.  Call resume() to restart execution; no data
        is lost during the pause window.
        """
        self._paused = True
        logger.info("Plugin executive paused")

    def resume(self):
        """
        Resume continuous execution after a pause.

        Clears the paused flag so the executor loop resumes dispatching
        data to plugins and processing order signals on the next cycle.
        Has no effect if the executive is not currently paused.
        """
        self._paused = False
        logger.info("Plugin executive resumed")

    def trigger_plugin(self, name: str) -> Optional[PluginResult]:
        """
        Manually trigger a plugin run.

        Args:
            name: Plugin name

        Returns:
            PluginResult or None
        """
        _, config = self._resolve_plugin(name)
        if not config:
            logger.error(f"Plugin '{name}' not found")
            return None

        return self._run_plugin(config)

    # =========================================================================
    # Data Feed Callbacks
    # =========================================================================

    def _setup_data_callbacks(self):
        """Set up callbacks on data feed"""
        # Store original callbacks
        self._original_on_tick = self.data_feed.on_tick
        self._original_on_bar = self.data_feed.on_bar

        def on_tick(symbol: str, tick: TickData):
            if self._original_on_tick:
                self._original_on_tick(symbol, tick)
            if not self._paused:
                self._on_tick(symbol, tick)

        def on_bar(symbol: str, bar: Bar, data_type: DataType):
            if self._original_on_bar:
                self._original_on_bar(symbol, bar, data_type)
            if not self._paused:
                self._on_bar(symbol, bar, data_type)

        self.data_feed.on_tick = on_tick
        self.data_feed.on_bar = on_bar

    def _on_tick(self, symbol: str, tick: TickData):
        """Handle incoming tick - trigger ON_TICK plugins"""
        for name, config in self._plugins.items():
            if (config.enabled and
                config.execution_mode == ExecutionMode.ON_TICK and
                config.plugin.state == PluginState.STARTED):
                self._schedule_run(config)

    def _on_bar(self, symbol: str, bar: Bar, data_type: DataType):
        """Handle incoming bar - trigger ON_BAR plugins"""
        for name, config in self._plugins.items():
            if (config.enabled and
                config.execution_mode == ExecutionMode.ON_BAR and
                config.bar_timeframe == data_type and
                config.plugin.state == PluginState.STARTED):
                self._schedule_run(config)

    def _schedule_run(self, config: PluginConfig):
        """Schedule a plugin run (respects cooldown and circuit breaker)"""
        now = datetime.now()

        # Check circuit breaker
        if not config.circuit_breaker.should_allow():
            return

        # Check cooldown
        if config.cooldown_seconds > 0 and config.last_run:
            elapsed = (now - config.last_run).total_seconds()
            if elapsed < config.cooldown_seconds:
                return

        # Run in executor task
        try:
            self._order_queue.put_nowait(("RUN", config.plugin.name))
        except Exception as e:
            logger.error(f"Failed to schedule plugin run: {e}")

    def _run_plugin(self, config: PluginConfig) -> PluginResult:
        """Run a single plugin"""
        plugin = config.plugin
        name = plugin.name

        # Check plugin state
        if plugin.state != PluginState.STARTED:
            return PluginResult(
                plugin_name=name,
                timestamp=datetime.now(),
                success=False,
                error=f"Plugin in {plugin.state.value} state",
            )

        # Check circuit breaker
        if not config.circuit_breaker.should_allow():
            return PluginResult(
                plugin_name=name,
                timestamp=datetime.now(),
                success=False,
                error="Circuit breaker open",
            )

        try:
            result = plugin.run()

            config.last_run = datetime.now()
            config.run_count += 1
            self._stats["total_runs"] += 1

            if result.success:
                config.circuit_breaker.record_success()

                # Process signals
                signals = result.actionable_signals[:config.max_signals_per_run]
                self._stats["total_signals"] += len(signals)

                for signal in signals:
                    self._process_signal(name, signal)

                    if self.on_signal:
                        try:
                            self.on_signal(name, signal)
                        except Exception as e:
                            logger.error(f"Error in signal callback: {e}")

                # Reconcile and execute
                self.reconcile_and_execute()

            else:
                config.error_count += 1
                config.last_error = result.error
                self._stats["total_errors"] += 1
                logger.error(f"Plugin '{name}' failed: {result.error}")

                if config.circuit_breaker.record_failure():
                    self._stats["circuit_breaker_trips"] += 1
                    logger.warning(f"Circuit breaker tripped for plugin '{name}'")
                    if self.on_circuit_breaker_trip:
                        try:
                            self.on_circuit_breaker_trip(name)
                        except Exception as e:
                            logger.error(f"Error in circuit breaker callback: {e}")

            return result

        except Exception as e:
            config.error_count += 1
            config.last_error = str(e)
            self._stats["total_errors"] += 1
            logger.error(f"Error running plugin '{name}': {e}")
            logger.debug(traceback.format_exc())

            if config.circuit_breaker.record_failure():
                self._stats["circuit_breaker_trips"] += 1
                if self.on_circuit_breaker_trip:
                    try:
                        self.on_circuit_breaker_trip(name)
                    except Exception:
                        pass

            if self.on_error:
                try:
                    self.on_error(name, e)
                except Exception:
                    pass

            return PluginResult(
                plugin_name=name,
                timestamp=datetime.now(),
                success=False,
                error=str(e),
            )

    def _process_signal(self, plugin_name: str, signal: TradeSignal):
        """Process a trade signal from a plugin"""
        if not signal.is_actionable:
            return

        # Resolve the plugin to enforce compliance if registered
        _, config = self._resolve_plugin(plugin_name)
        if config and config.plugin.INSTRUMENT_COMPLIANCE:
            allowed = {inst.symbol for inst in config.plugin.instruments}
            if signal.symbol not in allowed:
                logger.warning(
                    f"[{plugin_name}] Compliance: signal for '{signal.symbol}' blocked "
                    f"(not in registered instrument set: {sorted(allowed)})"
                )
                return

        logger.info(
            f"[{plugin_name}] Signal: {signal.action} {signal.quantity} {signal.symbol} "
            f"(confidence={signal.confidence:.2f}, reason={signal.reason})"
        )

        contract = self._get_contract(plugin_name, signal.symbol)
        if not contract:
            logger.error(f"No contract found for {signal.symbol}")
            return

        self._reconciler.add_signal(plugin_name, signal, contract)

    def reconcile_and_execute(self):
        """
        Net pending trade signals across plugins and dispatch orders.

        Passes all queued signals to the OrderReconciler, which nets
        opposing buy/sell signals for the same symbol across plugins
        (reducing unnecessary round-trips).  Each net order is then:

        - **DRY_RUN**: logged and recorded in execution history without
          placing a real order.
        - **IMMEDIATE / QUEUED**: pushed onto the order queue for the
          executor thread to place via IB.

        Also fires the on_reconciled callback for each net order and
        updates the shares-saved-by-netting statistic.
        """
        reconciled_orders = self._reconciler.reconcile()

        reconciler_stats = self._reconciler.stats
        self._stats["shares_saved_by_netting"] = reconciler_stats.get("shares_saved", 0)

        for reconciled in reconciled_orders:
            logger.info(
                f"Reconciled order: {reconciled.action} {reconciled.net_quantity} {reconciled.symbol}"
            )

            if self.on_reconciled:
                try:
                    self.on_reconciled(reconciled)
                except Exception as e:
                    logger.error(f"Error in on_reconciled callback: {e}")

            if self.order_mode == OrderExecutionMode.DRY_RUN:
                self._log_dry_run_reconciled(reconciled)
            else:
                try:
                    self._order_queue.put_nowait(("RECONCILED", reconciled))
                except Exception as e:
                    logger.error(f"Failed to queue reconciled order: {e}")

    def _log_dry_run_reconciled(self, reconciled: ReconciledOrder):
        """Log a dry run execution of a reconciled order"""
        for ps in reconciled.contributing_signals:
            result = ExecutionResult(
                plugin_name=ps.algorithm_name,
                symbol=reconciled.symbol,
                action=reconciled.action,
                quantity=ps.signal.quantity,
                success=True,
            )
            self._add_to_history(result)

            if self.on_execution:
                try:
                    self.on_execution(result)
                except Exception as e:
                    logger.error(f"Error in execution callback: {e}")

        plugin_names = [ps.algorithm_name for ps in reconciled.contributing_signals]
        logger.info(
            f"[DRY RUN] Net order: {reconciled.action} {reconciled.net_quantity} {reconciled.symbol} "
            f"(from: {', '.join(plugin_names)})"
        )

    def _get_contract(
        self,
        plugin_name: str,
        symbol: str,
    ) -> Optional[Contract]:
        """Get contract for a symbol from plugin instruments"""
        _, config = self._resolve_plugin(plugin_name)
        if not config:
            return None

        instrument = config.plugin.get_instrument(symbol)
        if instrument:
            return instrument.to_contract()

        pos = self.portfolio.get_position(symbol)
        if pos and pos.contract:
            return pos.contract

        return None

    # =========================================================================
    # Executor Thread
    # =========================================================================

    async def _executor_loop_wrapper(self):
        """Wrapper around executor loop that catches fatal exceptions"""
        try:
            await self._executor_loop()
        except asyncio.CancelledError:
            raise
        except Exception as e:
            logger.critical(f"Executor task crashed: {e}")
            logger.critical(traceback.format_exc())

    async def _executor_loop(self):
        """Background loop for order execution"""
        logger.debug("Executor task started")

        while not self._shutdown_event.is_set():
            try:
                item = await asyncio.wait_for(self._order_queue.get(), timeout=0.1)

                if item[0] == "RUN":
                    plugin_name = item[1]
                    _, config = self._resolve_plugin(plugin_name)
                    if config:
                        # Run in a thread so that blocking calls inside
                        # plugin.run() (e.g. threading.Event.wait() in
                        # get_historical_data) do not stall the event loop.
                        await asyncio.to_thread(self._run_plugin, config)

                elif item[0] == "RECONCILED":
                    reconciled = item[1]
                    if await self._acquire_rate_limit_token(timeout=5.0):
                        self._execute_reconciled_order(reconciled)
                    else:
                        logger.warning(
                            f"Order rate limit exceeded for {reconciled.symbol}, order dropped"
                        )

            except asyncio.TimeoutError:
                continue
            except asyncio.CancelledError:
                raise
            except Exception as e:
                logger.error(f"Executor error: {e}")
                logger.debug(traceback.format_exc())

        logger.debug("Executor task stopped")

    async def _acquire_rate_limit_token(self, timeout: float = 5.0) -> bool:
        """Acquire a rate limit token for order execution (async-friendly)"""
        prev_delayed = self._order_rate_limiter._limiter._stats.requests_delayed

        start = time.monotonic()
        while True:
            if self._order_rate_limiter.acquire(blocking=False):
                curr_delayed = self._order_rate_limiter._limiter._stats.requests_delayed
                if curr_delayed > prev_delayed:
                    self._stats["rate_limit_delays"] += 1
                return True
            elapsed = time.monotonic() - start
            if elapsed >= timeout:
                self._stats["rate_limit_rejects"] += 1
                return False
            await asyncio.sleep(0.01)  # yield and retry

    def _execute_reconciled_order(self, reconciled: ReconciledOrder):
        """Execute a reconciled order"""
        try:
            order = self._reconciler.create_ib_order(reconciled)

            order_id = self.portfolio.place_order(
                reconciled.contract,
                reconciled.action,
                reconciled.net_quantity,
                order_type="MKT",
            )

            if order_id:
                self._reconciler.register_execution(order_id, reconciled)
                self._register_pending_execution(order_id, reconciled)
                self._stats["total_orders"] += 1

                for ps in reconciled.contributing_signals:
                    result = ExecutionResult(
                        plugin_name=ps.algorithm_name,
                        symbol=reconciled.symbol,
                        action=reconciled.action,
                        quantity=ps.signal.quantity,
                        order_id=order_id,
                        success=True,
                    )
                    self._add_to_history(result)

                    if self.on_execution:
                        try:
                            self.on_execution(result)
                        except Exception as e:
                            logger.error(f"Error in execution callback: {e}")

                plugin_names = [ps.algorithm_name for ps in reconciled.contributing_signals]
                logger.info(
                    f"[EXECUTED] Net order: {reconciled.action} {reconciled.net_quantity} "
                    f"{reconciled.symbol} (order_id={order_id}, from: {', '.join(plugin_names)})"
                )
            else:
                logger.error(f"Failed to place reconciled order for {reconciled.symbol}")
                for ps in reconciled.contributing_signals:
                    result = ExecutionResult(
                        plugin_name=ps.algorithm_name,
                        symbol=reconciled.symbol,
                        action=reconciled.action,
                        quantity=ps.signal.quantity,
                        success=False,
                        error="Failed to place order",
                    )
                    self._add_to_history(result)

        except Exception as e:
            logger.error(f"Error executing reconciled order: {e}")
            for ps in reconciled.contributing_signals:
                result = ExecutionResult(
                    plugin_name=ps.algorithm_name,
                    symbol=reconciled.symbol,
                    action=reconciled.action,
                    quantity=ps.signal.quantity,
                    success=False,
                    error=str(e),
                )
                self._add_to_history(result)

    # =========================================================================
    # Health Monitor
    # =========================================================================

    async def _health_monitor_loop(self):
        """Background coroutine that monitors task health"""
        logger.debug("Health monitor task started")

        while not self._shutdown_event.is_set():
            try:
                try:
                    await asyncio.wait_for(
                        self._shutdown_event.wait(),
                        timeout=self._health_check_interval,
                    )
                    break  # Shutdown requested
                except asyncio.TimeoutError:
                    pass

                # Check executor task
                if self._executor_task and self._executor_task.done():
                    if self._running and not self._shutdown_event.is_set():
                        if self._executor_restart_count < self._max_executor_restarts:
                            self._executor_restart_count += 1
                            self._stats["executor_restarts"] += 1
                            logger.warning(
                                f"Executor task died - restarting "
                                f"(attempt {self._executor_restart_count}/{self._max_executor_restarts})"
                            )
                            self._start_executor_task()
                        else:
                            logger.critical(
                                f"Executor task died and max restarts exceeded"
                            )

                # Auto-save state periodically
                if self._last_auto_save:
                    elapsed = (datetime.now() - self._last_auto_save).total_seconds()
                    if elapsed >= self._auto_save_interval:
                        self._auto_save_all_states()
                        self._last_auto_save = datetime.now()

                # Log circuit breaker status
                for iid, config in self._plugins.items():
                    cb = config.circuit_breaker
                    if cb.state == "open":
                        elapsed = 0
                        if cb.tripped_at:
                            elapsed = (datetime.now() - cb.tripped_at).total_seconds()
                        remaining = cb.reset_after_seconds - elapsed
                        if remaining > 0:
                            logger.debug(
                                f"Circuit breaker for '{config.plugin.name}' is OPEN "
                                f"(resets in {remaining:.0f}s)"
                            )

            except asyncio.CancelledError:
                raise
            except Exception as e:
                logger.error(f"Health monitor error: {e}")
                logger.debug(traceback.format_exc())

        logger.debug("Health monitor task stopped")

    def _auto_save_all_states(self):
        """Auto-save state for running plugins that expose it.

        Only plugins implementing get_state_for_save() are saved. Plugins
        without it are SKIPPED ENTIRELY: the old fallback wrote a generic
        {"auto_saved": ...} stub over their state.json every health-monitor
        cycle, destroying whatever the plugin had persisted itself (for
        gld_usd_swap: regime, counters, and the pending-order records that
        back its crash recovery). A plugin's state file belongs to the
        plugin; the executive must never overwrite it with content of its
        own invention.
        """
        for iid, config in self._plugins.items():
            plugin = config.plugin
            if plugin.state not in (PluginState.STARTED, PluginState.FROZEN):
                continue
            if not hasattr(plugin, 'get_state_for_save'):
                continue
            try:
                plugin.save_state(plugin.get_state_for_save())
            except Exception as e:
                logger.error(f"Error auto-saving state for plugin '{plugin.name}': {e}")

    def _add_to_history(self, result: ExecutionResult):
        """Add result to execution history"""
        self._execution_history.append(result)
        if len(self._execution_history) > self._max_history:
            self._execution_history = self._execution_history[-self._max_history:]

    def _drain_order_queue(self):
        """Process remaining orders in queue on shutdown"""
        while not self._order_queue.empty():
            try:
                item = self._order_queue.get_nowait()
                if item[0] == "RECONCILED":
                    reconciled = item[1]
                    logger.warning(
                        f"Discarding unexecuted order: "
                        f"{reconciled.action} {reconciled.net_quantity} {reconciled.symbol}"
                    )
            except asyncio.QueueEmpty:
                break

    # =========================================================================
    # Status Methods
    # =========================================================================

    def get_plugin_status(self, name: str) -> Optional[Dict[str, Any]]:
        """
        Get detailed status for a single plugin.

        Args:
            name: Plugin name or instance UUID.

        Returns:
            Dict with keys: name, instance_id, version, state,
            is_system_plugin, enabled, execution_mode, bar_timeframe,
            run_count, error_count, last_run, last_error,
            circuit_breaker, parameters, subscribed_channels,
            source_file.  Returns None if the plugin is not found.
        """
        iid, config = self._resolve_plugin(name)
        if not config:
            return None

        plugin = config.plugin

        return {
            "name": plugin.name,
            "slot": plugin.slot,
            "instance_id": iid,
            "version": plugin.VERSION,
            "state": plugin.state.value,
            "is_system_plugin": plugin.is_system_plugin,
            "enabled": config.enabled,
            "execution_mode": config.execution_mode.value,
            "bar_timeframe": config.bar_timeframe.value,
            "run_count": config.run_count,
            "error_count": config.error_count,
            "last_run": config.last_run.isoformat() if config.last_run else None,
            "last_error": config.last_error,
            "circuit_breaker": config.circuit_breaker.to_dict(),
            "parameters": dict(config.parameters),
            "subscribed_channels": plugin.subscribed_channels,
            "source_file": str(config.source_file) if config.source_file else None,
        }

    def get_all_plugin_status(self) -> Dict[str, Dict[str, Any]]:
        """Return a name-keyed summary dict for every registered plugin."""
        return {
            config.plugin.name: {
                "instance_id": iid,
                "state": config.plugin.state.value,
                "enabled": config.enabled,
                "run_count": config.run_count,
                "error_count": config.error_count,
                "circuit_breaker_state": config.circuit_breaker.state,
            }
            for iid, config in self._plugins.items()
        }

    def get_status(self) -> Dict[str, Any]:
        """
        Get a snapshot of the executive's overall state.

        Returns a dict containing:

        - ``running`` / ``paused`` flags
        - ``order_mode``: current OrderExecutionMode value
        - ``plugins``: per-plugin summary (state, enabled, run_count,
          error_count, circuit_breaker_state)
        - ``stats``: aggregate counters (signals processed, orders
          placed, shares saved by netting, etc.)
        - ``pending_orders``: orders awaiting IB fill confirmation
        - ``queue_size``: orders currently in the executor queue
        - ``health``: executor/health thread liveness and restart count
        - ``open_circuit_breakers``: plugin names with open breakers
        - ``message_bus_channels``: number of active pub/sub channels
        - ``stream_manager``: StreamManager status dict
        """
        plugin_status = {
            config.plugin.name: {
                "instance_id": iid,
                "state": config.plugin.state.value,
                "enabled": config.enabled,
                "run_count": config.run_count,
                "error_count": config.error_count,
                "circuit_breaker_state": config.circuit_breaker.state,
            }
            for iid, config in self._plugins.items()
        }

        open_circuit_breakers = [
            config.plugin.name for iid, config in self._plugins.items()
            if config.circuit_breaker.state == "open"
        ]

        health_status = {
            "executor_task_alive": (
                self._executor_task is not None and not self._executor_task.done()
            ),
            "health_task_alive": (
                self._health_task is not None and not self._health_task.done()
            ),
            "executor_restart_count": self._executor_restart_count,
            "max_executor_restarts": self._max_executor_restarts,
        }

        return {
            "running": self._running,
            "paused": self._paused,
            "order_mode": self.order_mode.value,
            "plugins": plugin_status,
            "stats": self._stats,
            "pending_orders": len(self._pending_orders),
            "queue_size": self._order_queue.qsize(),
            "health": health_status,
            "open_circuit_breakers": open_circuit_breakers,
            "message_bus_channels": len(self.message_bus.list_channels()),
            "stream_manager": self.stream_manager.get_status(),
        }

    def _localize_class_path(self, slot: str, class_path: str) -> str:
        """Prefer the slot's plugin file under the ACTIVE plugin directory.

        The registry stores an absolute class_path in a home-scoped SQLite DB
        that outlives checkouts. Observed live: a slot registered months ago
        from a different working copy kept auto-reloading that stale tree's
        plugin code — the engine core ran current code while the strategy
        class silently predated every safety fix (and placed a real after-
        hours MOC). If the stored path already lives under the active plugin
        dir it is returned unchanged; otherwise, when the same slot exists
        locally, the local file wins, an alert is raised, and the registry is
        left to be rewritten by the subsequent load. A foreign path with no
        local counterpart is returned unchanged (deliberately-external
        plugins stay loadable).
        """
        active_dir = Path(
            os.environ.get("IB_PLUGIN_DIR",
                           Path(__file__).resolve().parent.parent / "plugins")
        ).resolve()
        stored = Path(class_path)
        try:
            if stored.resolve().is_relative_to(active_dir):
                return class_path
        except (OSError, ValueError):
            pass

        local = active_dir / slot / stored.name
        if not local.exists():
            # Fall back to the conventional entry file for the slot
            for candidate in (active_dir / slot / "plugin.py",
                              active_dir / slot / "__init__.py"):
                if candidate.exists():
                    local = candidate
                    break
            else:
                return class_path

        logger.warning(
            f"reload_registered_plugins: slot '{slot}' was registered from a "
            f"foreign tree ({class_path}); loading the active copy instead: "
            f"{local}"
        )
        self.publish_alert("stale_plugin_path", {
            "slot": slot,
            "registered_path": str(class_path),
            "loaded_path": str(local),
            "message": "Plugin registry pointed outside the active plugin "
                       "directory; the local copy was loaded instead",
        })
        return str(local)

    def load_registered_plugins(self) -> Dict[str, Any]:
        """
        Phase 1 of the reload: load plugins that were active at last shutdown,
        without starting any of them.

        Loading and starting are separable so the caller can reconcile in
        between. Reconciliation derives what plugins claim from the plugins
        loaded in memory, so it has to run after the load; but a plugin that
        trades on start would otherwise act on its own persisted holdings
        before those holdings had been squared against the real account. Load
        everything, reconcile, then start.

        - status='started' → loaded, and its slot returned in ``pending_start``
        - status='frozen'  → loaded only (operator resumes manually)

        Skips slots already loaded in memory and slots whose class_path file is
        missing (logs a warning for those).

        Returns a dict with lists: ``loaded``, ``pending_start``, ``skipped``,
        ``failed``.
        """
        result: Dict[str, Any] = {
            "loaded": [], "pending_start": [], "skipped": [], "failed": [],
        }

        # Collect already-loaded slots to avoid duplicates
        loaded_slots = {
            config.plugin.slot for config in self._plugins.values()
        }

        store = get_plugin_store()
        entries = store.list_registry()  # all statuses

        for entry in entries:
            slot = entry["slot"]
            status = entry["status"]
            class_path = entry["class_path"]

            if status not in ("started", "frozen"):
                continue

            if slot in loaded_slots:
                result["skipped"].append(slot)
                continue

            class_path = self._localize_class_path(slot, class_path)

            if not Path(class_path).exists():
                logger.warning(
                    f"load_registered_plugins: class_path not found for slot "
                    f"'{slot}': {class_path}"
                )
                result["skipped"].append(slot)
                continue

            load_result = self.load_plugin_from_file(
                class_path, slot=slot, descriptor=entry.get("config")
            )
            if load_result is None:
                logger.warning(f"load_registered_plugins: failed to load slot '{slot}'")
                result["failed"].append(slot)
                continue

            result["loaded"].append(slot)
            if status == "started":
                result["pending_start"].append(slot)

        return result

    def start_loaded_plugins(self, slots: List[str]) -> Dict[str, Any]:
        """
        Phase 2 of the reload: start slots already loaded by
        ``load_registered_plugins``.

        Returns a dict with lists: ``started``, ``failed``.
        """
        result: Dict[str, Any] = {"started": [], "failed": []}
        for slot in slots:
            if self.start_plugin(slot):
                result["started"].append(slot)
            else:
                logger.warning(
                    f"start_loaded_plugins: loaded but failed to start slot '{slot}'"
                )
                result["failed"].append(slot)
        return result

    def reload_registered_plugins(self) -> Dict[str, Any]:
        """
        Reload plugins that were active at last shutdown, loading and starting
        in one pass.

        Convenience wrapper over ``load_registered_plugins`` +
        ``start_loaded_plugins`` for callers with nothing to do between the two
        phases. The engine's own startup does NOT use this — it reconciles
        between the phases (see ib/run_engine.py).

        Returns a dict with lists: ``reloaded``, ``skipped``, ``failed``.
        """
        load = self.load_registered_plugins()
        start = self.start_loaded_plugins(load["pending_start"])

        failed = load["failed"] + start["failed"]
        return {
            "reloaded": [s for s in load["loaded"] if s not in set(start["failed"])],
            "skipped": load["skipped"],
            "failed": failed,
        }

    def get_execution_history(
        self,
        plugin_name: Optional[str] = None,
        count: int = 100,
    ) -> List[ExecutionResult]:
        """
        Return recent execution results from the in-memory ring buffer.

        Args:
            plugin_name: If given, filter to results attributed to this
                plugin only.
            count: Maximum number of results to return. Defaults to 100;
                the buffer retains up to ``_max_history`` entries total.

        Returns:
            List of ExecutionResult objects in chronological order
            (most-recent last).
        """
        history = self._execution_history

        if plugin_name:
            history = [r for r in history if r.plugin_name == plugin_name]

        return history[-count:]

    def get_rate_limiter_stats(self) -> Dict[str, Any]:
        """
        Return token-bucket statistics from the order rate limiter.

        Returns a dict with keys such as ``tokens_available``,
        ``orders_throttled``, and ``total_orders_placed`` that reflect
        the current state of the RateLimiter protecting the IB order
        API from burst overloads.
        """
        return self._order_rate_limiter.stats

    # =========================================================================
    # Order Status Routing to Plugins
    # =========================================================================

    def register_order_for_plugin(self, order_id: int, plugin_name: str) -> None:
        """
        Register an order placed directly by a plugin for fill/status callbacks.

        Call this when a plugin places an order via portfolio directly (i.e.
        not through the reconciler).  Reconciler-placed orders are registered
        automatically via _register_pending_execution.

        Args:
            order_id: The IB order ID
            plugin_name: Name of the plugin that owns the order
        """
        names = self._order_id_to_plugins.setdefault(order_id, [])
        if plugin_name not in names:
            names.append(plugin_name)

    def get_plugin_order_ids(self, plugin_name: str) -> List[int]:
        """Return all order IDs currently registered to a plugin."""
        return [oid for oid, names in self._order_id_to_plugins.items()
                if plugin_name in names]

    def abandon_plugin(self, name: str, timeout: float = 30.0) -> Dict[str, Any]:
        """
        Compulsory disengage sequence for a plugin:

        1. Cancel every non-terminal order registered to the plugin and wait
           up to *timeout* seconds for IB cancellation acknowledgements.
        2. Release holdings: zero current_positions and current_cash so those
           positions appear as 'unassigned' in the account summary.
        3. Cancel all market-data streams the plugin holds.
        4. Request self-unload (async — runs after this call returns).

        Designed to be called from send_request() so it works on every plugin
        without requiring subclasses to implement anything.

        Returns a result dict with keys:
            success, message,
            orders_cancelled, orders_already_terminal, orders_unacknowledged,
            positions_released, cash_released
        """
        from ib.models import OrderStatus
        from datetime import datetime as _dt

        iid, config = self._resolve_plugin(name)
        if not config:
            return {"success": False, "message": f"Plugin '{name}' not found"}

        plugin = config.plugin
        portfolio = plugin.portfolio

        # ── 1. Cancel all non-terminal orders ────────────────────────────
        order_ids = self.get_plugin_order_ids(name)
        to_cancel: List[int] = []
        already_terminal: List[int] = []

        if portfolio:
            for oid in order_ids:
                rec = portfolio.get_order(oid)
                if rec is not None and rec.is_complete:
                    already_terminal.append(oid)
                else:
                    to_cancel.append(oid)
                    portfolio.cancel_order(oid)
                    logger.info(f"[abandon:{name}] Cancelling order {oid}")

        # ── 2. Wait for cancellation acks ────────────────────────────────
        unacknowledged: List[int] = list(to_cancel)
        if unacknowledged and portfolio:
            deadline = time.time() + timeout
            while unacknowledged and time.time() < deadline:
                still_open = []
                for oid in unacknowledged:
                    rec = portfolio.get_order(oid)
                    if rec is None or not rec.is_complete:
                        still_open.append(oid)
                unacknowledged = still_open
                if unacknowledged:
                    time.sleep(0.25)

        if unacknowledged:
            logger.warning(
                f"[abandon:{name}] {len(unacknowledged)} order(s) did not ack "
                f"within {timeout}s: {unacknowledged}"
            )

        # ── 3. Release holdings to unassigned ────────────────────────────
        positions_released: List[str] = []
        cash_released: float = 0.0

        if plugin._holdings is not None:
            positions_released = [p.symbol for p in plugin._holdings.current_positions]
            cash_released = plugin._holdings.current_cash
            plugin._holdings.current_positions = []
            plugin._holdings.current_cash = 0.0
            plugin._holdings.last_updated = _dt.now()
            plugin.save_holdings()
            logger.info(
                f"[abandon:{name}] Released {len(positions_released)} position(s) "
                f"and ${cash_released:.2f} cash to unassigned"
            )

        # ── 4. Cancel all streams ─────────────────────────────────────────
        self.stream_manager.cancel_all_streams(plugin.name)

        # ── 5. Unload (deferred — safe to call from request thread) ──────
        self.deferred_unload_plugin(plugin.instance_id)

        n_cancelled = len(to_cancel) - len(unacknowledged)
        msg = (
            f"Abandoned '{name}': "
            f"{n_cancelled}/{len(to_cancel)} order(s) cancelled"
            + (f" ({len(unacknowledged)} unacknowledged after {timeout}s)" if unacknowledged else "")
            + f", {len(positions_released)} position(s) released to unassigned"
        )
        logger.info(f"[abandon:{name}] {msg}")

        return {
            "success": True,
            "message": msg,
            "orders_cancelled": to_cancel,
            "orders_already_terminal": already_terminal,
            "orders_unacknowledged": unacknowledged,
            "positions_released": positions_released,
            "cash_released": cash_released,
        }

    def publish_alert(self, kind: str, data: Dict[str, Any]) -> None:
        """Publish an operational alert to the MessageBus 'alerts' channel.

        Consumed by the watchdog plugin's alert sink (alerts.jsonl + optional
        webhook). Never raises — alerting must not break the calling path.
        """
        try:
            self.message_bus.publish(
                channel="alerts",
                payload={
                    "kind": kind,
                    "timestamp": datetime.now().isoformat(),
                    **data,
                },
                publisher="plugin_executive",
                message_type="alert",
            )
        except Exception as e:
            logger.error(f"Failed to publish alert '{kind}': {e}")

    def _maybe_alert_farm_broken(self, farm: str, error_code: int,
                                  error_string: str) -> None:
        """Early-warning alert for a data-farm outage (error 2103/2105/2157),
        rate-limited per farm.

        IB does not reliably announce recovery — confirmed against 5 days of
        live logs, the matching "connection is OK" message (2104/2106/2158)
        is only ever seen as part of a fresh connection's initial handshake
        burst, never as a standalone mid-session recovery notice. So this is
        deliberately a one-way notification ("something broke, watch
        closely"), not a state machine waiting to clear itself — there is no
        future signal to wait for. Bar staleness (the watchdog's own
        check_feed_staleness) remains the only reliable recovery signal, and
        the only thing that should ever trigger reconnect/relaunch action;
        this alert exists purely to get a human's attention faster than that
        multi-minute timeout would.
        """
        now = time.time()
        last = self._farm_broken_last_alert.get(farm, 0.0)
        if now - last < _FARM_BROKEN_ALERT_COOLDOWN_SECONDS:
            return
        self._farm_broken_last_alert[farm] = now
        self.publish_alert("farm_connection_broken", {
            "message": f"IB reports farm '{farm}' broken ({error_string}) — "
                       f"early warning only; IB does not reliably announce "
                       f"recovery, so watch feeds directly rather than "
                       f"waiting for a recovered signal",
            "farm": farm,
            "error_code": error_code,
        })

    def notify_reconnected(self) -> None:
        """Called by the engine after an unexpected disconnection is recovered.

        keepUpToDate historical subscriptions (subscribe_live_bars) are not
        restored by the ConnectionManager's stream recovery — without this,
        plugins like gld_usd_swap would hold positions with a silently dead
        bar feed. Gives every STARTED plugin the chance to re-create its
        subscriptions via on_reconnect(), and raises an alert so the event
        is visible outside the logs.
        """
        self._invoke_on_reconnect_all("reconnected", (
            "IB connection re-established after unexpected drop; "
            "notifying plugins to re-create live-bar subscriptions"
        ))

    def request_feed_resubscription(self, reason: str) -> List[str]:
        """Ask every STARTED plugin to re-create its live-bar subscriptions.

        The remediation lever for feeds that die WITHOUT a connection drop —
        observed live (2026-07-15): three of four keepUpToDate subscriptions
        delivered nothing for a full session while the API socket stayed
        healthy, so the reconnect chain never fired; only the watchdog's
        staleness check saw it. Reuses the plugins' on_reconnect() contract
        (cancel + resubscribe), under its own alert kind so the record
        distinguishes a nudge from a reconnect.

        Returns the names of the plugins notified.
        """
        return self._invoke_on_reconnect_all("feed_resubscription", reason)

    def force_reconnect(self, reason: str) -> bool:
        """Schedule ConnectionManager.force_reconnect() — a full API
        disconnect/reconnect cycle, TWS process untouched — from whichever
        thread the caller is on (the watchdog's escalation runs on its own
        monitor thread, not the engine's asyncio loop).

        Fire-and-forget: returns True once the reconnect has been scheduled,
        not once it completes. on_reconnect() firing on every started
        plugin (already wired to ConnectionManager's own reconnected
        callback) is what actually re-creates live-bar subscriptions
        afterward — same path a genuine network drop takes.
        """
        if not self.connection_manager:
            logger.error("force_reconnect: no connection_manager wired to this executive")
            return False

        async def _do_reconnect():
            try:
                await self.connection_manager.force_reconnect(reason)
            except Exception as e:
                logger.error(f"force_reconnect failed: {e}")

        try:
            asyncio.get_running_loop().create_task(_do_reconnect())
        except RuntimeError:
            # Called from a thread (e.g. the watchdog's monitor thread).
            # Use the stored loop reference; asyncio.get_event_loop() raises
            # RuntimeError on non-main threads in Python 3.12+.
            loop = self._loop
            if not (loop and loop.is_running()):
                logger.error("force_reconnect: no running event loop available")
                return False
            asyncio.run_coroutine_threadsafe(_do_reconnect(), loop)

        logger.info(f"Force-reconnect scheduled: {reason}")
        return True

    def _invoke_on_reconnect_all(self, alert_kind: str, message: str) -> List[str]:
        started = [
            config.plugin for config in list(self._plugins.values())
            if config.plugin.state == PluginState.STARTED
        ]
        names = [p.name for p in started]
        self.publish_alert(alert_kind, {
            "message": message,
            "plugins_notified": names,
        })
        for plugin in started:
            try:
                plugin.on_reconnect()
            except Exception as e:
                logger.error(f"[{plugin.name}] on_reconnect error: {e}")
        return names

    def aggregate_trading_windows(self) -> Optional[List[Tuple[dt_time, dt_time]]]:
        """
        Union every STARTED plugin's PluginBase.trading_hours() into one
        merged, disjoint list of (start, end) windows (America/New_York
        wall-clock). Used by infrastructure-level recovery (e.g. an
        automatic TWS relaunch) to tell "some plugin is actively trading
        right now" from "nothing is" without hardcoding a market calendar
        in the watchdog itself.

        Returns None if no loaded plugin expresses an opinion — callers
        should fall back to their own configured default window in that
        case, rather than treat "nobody answered" as "always off-hours".

        Assumes no individual plugin window wraps midnight (true of every
        current use: pre-market/regular/after-hours all sit within one
        calendar day for US equities).
        """
        windows: List[Tuple[time, time]] = []
        for config in list(self._plugins.values()):
            if config.plugin.state != PluginState.STARTED:
                continue
            try:
                declared = config.plugin.trading_hours()
            except Exception as e:
                logger.error(f"[{config.plugin.name}] trading_hours() error: {e}")
                continue
            if declared:
                windows.extend(declared)

        if not windows:
            return None

        windows.sort(key=lambda w: w[0])
        merged: List[Tuple[time, time]] = [windows[0]]
        for start, end in windows[1:]:
            last_start, last_end = merged[-1]
            if start <= last_end:   # overlaps or touches the open window
                if end > last_end:
                    merged[-1] = (last_start, end)
            else:
                merged.append((start, end))
        return merged

    def _handle_order_status_for_plugins(self, order_record) -> None:
        """
        Route an order status update to the plugins that own the order.

        Registered as portfolio._callbacks["orderStatus"] so it fires on
        every IB orderStatus callback.  Calls plugin.on_order_status() for
        all owning plugins and plugin.on_order_fill() when the order is
        fully filled.
        """
        order_id = order_record.order_id
        plugin_names = list(self._order_id_to_plugins.get(order_id, []))
        plugins = []
        for name in plugin_names:
            _, config = self._resolve_plugin(name)
            if config:
                plugins.append(config.plugin)

        for plugin in plugins:
            try:
                plugin.on_order_status(order_record)
            except Exception as e:
                logger.error(f"[{plugin.name}] on_order_status error: {e}")
            if order_record.is_filled:
                try:
                    plugin.on_order_fill(order_record)
                except Exception as e:
                    logger.error(f"[{plugin.name}] on_order_fill error: {e}")

    def _handle_ib_error_for_plugins(
        self, req_id: int, error_code: int, error_string: str
    ) -> None:
        """
        Route an IB error to the plugin(s) that own the failing request.

        Registered as portfolio._callbacks["error"]. Skips system messages
        (reqId == -1) and informational codes that are not plugin-actionable.

        Routing priority:
          1. Order errors   — req_id is in _order_id_to_plugins
          2. Stream errors  — req_id maps to a symbol subscribed by plugins
        """
        if error_code in _FARM_BROKEN_CODES:
            # "Market data farm connection is broken:hfarm" -> "hfarm". IB's
            # farm-status strings always end in ":<farm name>"; fall back to
            # the whole string if that ever isn't true rather than raise.
            farm = error_string.rsplit(":", 1)[-1].strip() or error_string
            self._maybe_alert_farm_broken(farm, error_code, error_string)

        if req_id == -1 or error_code in _IB_INFO_CODES:
            return

        plugins = []

        # Order-error routing
        order_names = list(self._order_id_to_plugins.get(req_id, []))
        for name in order_names:
            _, config = self._resolve_plugin(name)
            if config:
                plugins.append(config.plugin)

        # Stream-error routing (only if not already attributed to an order)
        if not plugins and self.portfolio:
            symbol = (
                self.portfolio._stream_subscriptions.get(req_id)
                or self.portfolio._bar_subscriptions.get(req_id)
            )
            if symbol:
                stream_names = self.stream_manager.plugins_for_symbol(symbol)
                for name in stream_names:
                    _, config = self._resolve_plugin(name)
                    if config:
                        plugins.append(config.plugin)

        if not plugins:
            logger.debug(
                f"IB error reqId={req_id} code={error_code} not attributed to any plugin"
            )
            return

        # Plugin-attributed errors (order rejections, stream failures) must be
        # visible outside the logs — raise an operational alert.
        self.publish_alert("ib_error", {
            "req_id": req_id,
            "error_code": error_code,
            "error_string": error_string,
            "plugins": [p.name for p in plugins],
            "is_order_error": bool(order_names),
        })

        for plugin in plugins:
            try:
                plugin.on_ib_error(req_id, error_code, error_string)
            except Exception as e:
                logger.error(f"[{plugin.name}] on_ib_error raised: {e}")

    # =========================================================================
    # Commission Tracking and Execution Logging
    # =========================================================================

    def _register_pending_execution(
        self,
        order_id: int,
        reconciled: ReconciledOrder,
    ):
        """
        Register an order execution for commission tracking.

        Called when an order is placed to track the execution details
        needed when the commission report arrives.

        Args:
            order_id: The IB order ID
            reconciled: The reconciled order details
        """
        self._pending_commissions[order_id] = {
            "symbol": reconciled.symbol,
            "action": reconciled.action,
            "net_quantity": reconciled.net_quantity,
            "contributing_signals": reconciled.contributing_signals,
            "created_at": datetime.now(),
        }
        self._order_id_to_plugins[order_id] = [
            ps.algorithm_name for ps in reconciled.contributing_signals
        ]

    def _handle_commission_report(
        self,
        exec_id: str,
        commission: float,
        realized_pnl: float,
        currency: str = "USD",
    ):
        """
        Handle commission report from Portfolio.

        This is called when Portfolio receives a commissionReport callback
        from IB. We use this to create PluginExecutionLog entries with
        commission apportionment for multi-plugin orders.

        Args:
            exec_id: The execution ID
            commission: Commission amount
            realized_pnl: Realized P&L for closing trades
            currency: Commission currency (e.g. "USD")
        """
        logger.debug(
            f"Commission report received: exec_id={exec_id}, "
            f"commission=${commission:.4f}, pnl=${realized_pnl:.2f}, currency={currency}"
        )

        # Find the order associated with this execution
        order_id = self._exec_id_to_order.get(exec_id)
        if not order_id:
            # Try to find by checking pending orders
            # This is a fallback if exec_id wasn't pre-registered
            logger.debug(f"No order found for exec_id={exec_id}, commission logged without allocation")
            return

        self._process_commission_for_order(order_id, exec_id, commission, realized_pnl, currency)

    def _process_commission_for_order(
        self,
        order_id: int,
        exec_id: str,
        commission: float,
        realized_pnl: float,
        currency: str = "USD",
    ):
        """
        Process commission for an order and write execution logs.

        Apportions commission among contributing plugins based on their
        allocation percentages, then calls plugin.on_commission() for each.

        Args:
            order_id: The IB order ID
            exec_id: The execution ID
            commission: Total commission
            realized_pnl: Total realized P&L
            currency: Commission currency (e.g. "USD")
        """
        pending = self._pending_commissions.get(order_id)
        if not pending:
            # Placed by a plugin straight through the portfolio (not the
            # reconciler), so there is no allocation record — but the owner
            # is known from register_order_for_plugin. Without this, no
            # direct-order plugin was ever told its costs, and every
            # commission leaked out of its ledger into the reconcile residual.
            owners = self._order_id_to_plugins.get(order_id, [])
            if not owners:
                logger.debug(f"No pending commission info for order {order_id}")
                return
            share = 1.0 / len(owners)
            for name in owners:
                _, cfg = self._resolve_plugin(name)
                if not (cfg and cfg.plugin):
                    continue
                try:
                    cfg.plugin.on_commission(exec_id, commission * share,
                                             realized_pnl * share, currency)
                except Exception as e:
                    logger.error(f"Plugin {name} raised in on_commission: {e}",
                                 exc_info=True)
            return

        # Get allocation percentages from reconciler
        allocation_pcts = self._reconciler.get_allocation_percentages(order_id)
        is_combined = len(allocation_pcts) > 1

        # Get order details
        symbol = pending["symbol"]
        action = pending["action"]
        total_qty = pending["net_quantity"]
        contributing_signals = pending["contributing_signals"]

        # Get fill price from portfolio if available
        fill_price = 0.0
        if self.portfolio and hasattr(self.portfolio, "_orders"):
            order_record = self.portfolio._orders.get(order_id)
            if order_record:
                fill_price = order_record.avg_fill_price

        # Create execution log for each contributing plugin
        for ps in contributing_signals:
            plugin_name = ps.algorithm_name
            alloc_pct = allocation_pcts.get(plugin_name, 0.0)

            # If no allocation percentages, fall back to even split
            if alloc_pct == 0.0 and len(contributing_signals) > 0:
                alloc_pct = 1.0 / len(contributing_signals)

            # Apportion commission and P&L
            plugin_commission = commission * alloc_pct
            plugin_pnl = realized_pnl * alloc_pct
            plugin_qty = int(total_qty * alloc_pct)

            # Get plugin's position info if available
            pos_before = 0
            pos_after = 0
            avg_cost_before = 0.0
            avg_cost_after = 0.0

            _, plugin_config = self._resolve_plugin(plugin_name)
            if plugin_config and plugin_config.plugin.holdings:
                holdings = plugin_config.plugin.holdings
                position = holdings.get_position(symbol)
                if position:
                    # These would be the values after the trade
                    pos_after = position.quantity
                    avg_cost_after = position.cost_basis / position.quantity if position.quantity else 0.0

            # Create and write log entry
            log_entry = PluginExecutionLog(
                timestamp=datetime.now(),
                plugin_name=plugin_name,
                order_id=order_id,
                exec_id=exec_id,
                symbol=symbol,
                action=action,
                quantity=plugin_qty,
                fill_price=fill_price,
                commission=plugin_commission,
                fees=0.0,  # IB includes fees in commission
                realized_pnl=plugin_pnl,
                is_combined_order=is_combined,
                allocation_pct=alloc_pct,
                total_order_quantity=total_qty,
                position_before=pos_before,
                position_after=pos_after,
                avg_cost_before=avg_cost_before,
                avg_cost_after=avg_cost_after,
            )

            # Write to log file
            if self._execution_log_writer.write(log_entry):
                logger.debug(
                    f"Logged execution for {plugin_name}: {action} {plugin_qty} {symbol} "
                    f"@ ${fill_price:.2f}, commission=${plugin_commission:.4f}"
                )
            else:
                logger.error(f"Failed to write execution log for {plugin_name}")

            # Notify the plugin itself (plugin_config already resolved above)
            if plugin_config and plugin_config.plugin:
                try:
                    plugin_config.plugin.on_commission(
                        exec_id, plugin_commission, plugin_pnl, currency
                    )
                except Exception as e:
                    logger.error(
                        f"Plugin {plugin_name} raised in on_commission: {e}",
                        exc_info=True,
                    )

    def register_execution_for_commission(
        self,
        order_id: int,
        exec_id: str,
    ):
        """
        Register an execution ID for commission tracking.

        Call this when execDetails callback is received to link
        the exec_id to the order_id for later commission processing.

        Args:
            order_id: The IB order ID
            exec_id: The execution ID from IB
        """
        self._exec_id_to_order[exec_id] = order_id

    def _handle_exec_details_for_commission(self, req_id, contract, execution) -> None:
        """
        Intercept execDetails callbacks to populate _exec_id_to_order.

        Registered as portfolio._callbacks["execDetails"] so that commission
        reports arriving later can be linked to the correct order.
        """
        self.register_execution_for_commission(execution.orderId, execution.execId)

    def _dispatch_pnl(self, pnl_data: PnLData) -> None:
        """
        Broadcast a P&L update to all started plugins.

        Registered as portfolio._on_pnl. Calls plugin.on_pnl(pnl_data) for
        every plugin in the STARTED state, mirroring the guard pattern used
        by other plugin dispatch methods.
        """
        configs = list(self._plugins.values())

        for config in configs:
            plugin = config.plugin
            if plugin.state != PluginState.STARTED:
                continue
            try:
                plugin.on_pnl(pnl_data)
            except Exception as e:
                logger.error(f"[{plugin.name}] on_pnl error: {e}")

    def get_execution_logs(
        self,
        plugin_name: Optional[str] = None,
    ) -> List[PluginExecutionLog]:
        """
        Get execution logs from the log file.

        Args:
            plugin_name: Filter by plugin name (None = all plugins)

        Returns:
            List of PluginExecutionLog entries
        """
        from .plugin_execution_log import ExecutionLogReader

        reader = ExecutionLogReader()
        if plugin_name:
            return reader.read_plugin(plugin_name)
        return reader.read_all()

    # =========================================================================
    # Manual Trade Execution with Plugin Attribution
    # =========================================================================

    def execute_manual_trade(
        self,
        plugin_name: str,
        symbol: str,
        action: str,
        quantity: int,
        reason: str = "manual_trade",
        dry_run: bool = True,
        operator_id: Optional[str] = None,
    ) -> Tuple[bool, Optional[int], str]:
        """
        Execute a manual trade attributed to a specific plugin.

        Routes the trade through the OrderReconciler to maintain full
        plugin attribution for commission tracking and P&L reporting.

        Args:
            plugin_name: Name of the plugin to attribute the trade to
            symbol: Trading symbol (e.g., "SPY")
            action: Trade action ("BUY" or "SELL")
            quantity: Number of shares
            reason: Reason for the trade (logged with signal)
            dry_run: If True, simulate only; if False, execute

        Returns:
            Tuple of (success, order_id, message)
            - success: True if trade was executed/simulated successfully
            - order_id: IB order ID if executed, None for dry run
            - message: Status message
        """
        action = action.upper()

        # Validate action
        if action not in ("BUY", "SELL"):
            return False, None, f"Invalid action: {action}. Must be BUY or SELL."

        # Validate plugin exists
        iid, config = self._resolve_plugin(plugin_name)
        if not config:
            available = [
                c.plugin.slot if c.plugin.slot != c.plugin.name
                else c.plugin.name
                for c in self._plugins.values()
            ]
            return False, None, f"Plugin '{plugin_name}' not found. Available: {available}"

        # Validate quantity
        if quantity <= 0:
            return False, None, f"Invalid quantity: {quantity}. Must be positive."

        # Get contract for symbol
        contract = self._get_contract(plugin_name, symbol)
        if not contract:
            # Try to build a basic stock contract
            contract = self._build_stock_contract(symbol)
            if not contract:
                return False, None, f"Cannot get contract for symbol: {symbol}"

        # Create trade signal with attribution
        signal = TradeSignal(
            symbol=symbol,
            action=action,
            quantity=Decimal(quantity),
            reason=f"[MANUAL] {reason}",
            confidence=1.0,
            urgency="Normal",
        )

        # Get current price for value estimate
        price_estimate = 0.0
        pos = self.portfolio.get_position(symbol) if self.portfolio else None
        if pos:
            price_estimate = pos.current_price
        value_estimate = quantity * price_estimate

        if dry_run:
            # Dry run - just return what would happen
            message = (
                f"[DRY RUN] Would execute for plugin '{plugin_name}':\n"
                f"  Action: {action} {quantity} {symbol}\n"
                f"  Estimated Value: ${value_estimate:,.2f}\n"
                f"  Use --confirm to execute"
            )
            return True, None, message

        # Add signal to reconciler with plugin attribution
        self._reconciler.add_signal(plugin_name, signal, contract)

        # Execute immediately (bypass normal batch window)
        reconciled_orders = self._reconciler.reconcile(symbol)

        if not reconciled_orders:
            return False, None, "No orders generated after reconciliation"

        # Execute the reconciled order
        order_id = None
        for reconciled in reconciled_orders:
            if self.order_mode == OrderExecutionMode.DRY_RUN:
                # System-level dry run mode
                self._log_dry_run_reconciled(reconciled)
                message = (
                    f"[DRY RUN - System Mode] Trade for plugin '{plugin_name}':\n"
                    f"  Action: {action} {quantity} {symbol}\n"
                    f"  System is in dry-run mode"
                )
                return True, None, message

            # Execute the order
            try:
                ib_order = self._reconciler.create_ib_order(reconciled)
                order_id = self.portfolio.place_order(
                    reconciled.contract,
                    reconciled.action,
                    reconciled.net_quantity,
                    order_type="MKT",
                    # Set only on the manual path; automated trades leave it
                    # None and placeOrder fills in the system's own id.
                    operator_id=operator_id,
                )

                if order_id:
                    self._reconciler.register_execution(order_id, reconciled)
                    self._register_pending_execution(order_id, reconciled)
                    self._stats["total_orders"] += 1

                    # Log execution for each contributing plugin
                    for ps in reconciled.contributing_signals:
                        result = ExecutionResult(
                            plugin_name=ps.algorithm_name,
                            symbol=reconciled.symbol,
                            action=reconciled.action,
                            quantity=ps.signal.quantity,
                            order_id=order_id,
                            success=True,
                        )
                        self._add_to_history(result)

                        if self.on_execution:
                            try:
                                self.on_execution(result)
                            except Exception as e:
                                logger.error(f"Error in execution callback: {e}")

                    message = (
                        f"[EXECUTED] Trade for plugin '{plugin_name}':\n"
                        f"  Order ID: {order_id}\n"
                        f"  Action: {action} {quantity} {symbol}\n"
                        f"  Status: Submitted"
                    )
                    return True, order_id, message
                else:
                    return False, None, f"Failed to place order for {symbol}"

            except Exception as e:
                logger.error(f"Error executing manual trade: {e}")
                return False, None, f"Execution error: {e}"

        return False, None, "No orders executed"

    def _build_stock_contract(self, symbol: str) -> Optional[Contract]:
        """Build a basic stock contract for a symbol"""
        try:
            contract = Contract()
            contract.symbol = symbol
            contract.secType = "STK"
            contract.currency = "USD"
            contract.exchange = "SMART"
            return contract
        except Exception as e:
            logger.error(f"Failed to build contract for {symbol}: {e}")
            return None
