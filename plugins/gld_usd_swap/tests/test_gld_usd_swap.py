"""
Unit tests for plugins/gld_usd_swap/plugin.py
"""
from collections import deque
from datetime import datetime
from zoneinfo import ZoneInfo
from unittest.mock import Mock
import pytest

from plugins.gld_usd_swap.plugin import GldUsdSwapPlugin, REGIME_GOLD, REGIME_CASH, REGIME_UNKNOWN


def _make_plugin(tmp_path, **kwargs):
    plugin = GldUsdSwapPlugin(base_path=tmp_path / "gld_usd_swap", **kwargs)
    return plugin


# ---------------------------------------------------------------------------
# Lifecycle
# ---------------------------------------------------------------------------

class TestLifecycle:
    def test_start_no_portfolio(self, tmp_path):
        plugin = _make_plugin(tmp_path)
        assert plugin.start() is True

    def test_stop(self, tmp_path):
        plugin = _make_plugin(tmp_path)
        plugin.start()
        assert plugin.stop() is True

    def test_freeze_and_resume(self, tmp_path):
        plugin = _make_plugin(tmp_path)
        plugin.start()
        assert plugin.freeze() is True
        assert plugin.resume() is True

    def test_state_persisted_on_stop(self, tmp_path):
        plugin = _make_plugin(tmp_path)
        plugin.start()
        plugin._regime_at_prior_close = REGIME_CASH
        plugin._trade_count = 4
        plugin.stop()

        plugin2 = _make_plugin(tmp_path)
        plugin2.start()
        assert plugin2._regime_at_prior_close == REGIME_CASH
        assert plugin2._trade_count == 4

    def test_stale_pending_orders_are_swept_on_load(self, tmp_path):
        """A pending entry older than the DAY-TIF horizon must not survive a
        restart — its order is certainly dead at IB by then, and keeping the
        record would keep _restored_pending_buy and the stuck-order alerter
        firing forever."""
        import time as _time

        plugin = _make_plugin(tmp_path)
        plugin.start()
        # Two entries: one fresh, one from 30 hours ago.
        plugin._pending_order_actions = {101: "SELL", 202: "BUY"}
        now = _time.time()
        plugin._pending_order_placed_at = {101: now, 202: now - 30 * 3600}
        plugin.stop()

        plugin2 = _make_plugin(tmp_path)
        plugin2.start()
        # Old one gone; fresh one preserved.
        assert 202 not in plugin2._pending_order_actions
        assert plugin2._pending_order_actions.get(101) == "SELL"

    def test_pending_order_types_survive_restart(self, tmp_path):
        """The expiry deadline is picked by order type, so the type has to
        outlive a restart or every restored order takes the MOC deadline."""
        import time as _time

        plugin = _make_plugin(tmp_path)
        plugin.start()
        plugin._pending_order_actions = {301: "SELL", 302: "BUY"}
        now = _time.time()
        plugin._pending_order_placed_at = {301: now, 302: now}
        plugin._pending_order_types = {301: "MKT", 302: "MOC"}
        plugin.stop()

        plugin2 = _make_plugin(tmp_path)
        plugin2.start()
        assert plugin2._pending_order_types == {301: "MKT", 302: "MOC"}

    def test_state_file_without_types_defaults_to_the_later_deadline(self, tmp_path):
        """State written before types were tracked has none. Defaulting to
        MOC (the later deadline) is the safe read: it can only delay an
        expiry, never expire an order that might still be working."""
        import json, time as _time

        plugin = _make_plugin(tmp_path)
        plugin.start()
        plugin._pending_order_actions = {401: "SELL"}
        plugin._pending_order_placed_at = {401: _time.time()}
        plugin.stop()

        # Strip the key, as a pre-upgrade state file would have it.
        state_file = tmp_path / "gld_usd_swap" / "state.json"
        doc = json.loads(state_file.read_text())
        doc["state"].pop("pending_order_types", None)
        state_file.write_text(json.dumps(doc))

        plugin2 = _make_plugin(tmp_path)
        plugin2.start()
        assert plugin2._pending_order_types == {401: "MOC"}

    def test_sweep_drops_the_type_entry_too(self, tmp_path):
        """A swept order must leave nothing behind, or the type dict grows
        without bound across restarts."""
        import time as _time

        plugin = _make_plugin(tmp_path)
        plugin.start()
        plugin._pending_order_actions = {501: "BUY"}
        plugin._pending_order_placed_at = {501: _time.time() - 30 * 3600}
        plugin._pending_order_types = {501: "MOC"}
        plugin.stop()

        plugin2 = _make_plugin(tmp_path)
        plugin2.start()
        assert 501 not in plugin2._pending_order_actions
        assert 501 not in plugin2._pending_order_types

    def test_placed_at_survives_restart(self, tmp_path):
        """The persisted placed_at is what makes the sweep decision correct
        — if it snapped back to "now" on load, no entry would ever age out."""
        import time as _time

        plugin = _make_plugin(tmp_path)
        plugin.start()
        plugin._pending_order_actions = {77: "SELL"}
        original_ts = _time.time() - 1234.5
        plugin._pending_order_placed_at = {77: original_ts}
        plugin.stop()

        plugin2 = _make_plugin(tmp_path)
        plugin2.start()
        assert plugin2._pending_order_placed_at[77] == pytest.approx(original_ts)


# ---------------------------------------------------------------------------
# Parameters
# ---------------------------------------------------------------------------

class TestParameters:
    def test_get_parameters(self, tmp_path):
        plugin = _make_plugin(tmp_path)
        plugin.start()
        result = plugin.handle_request("get_parameters", {})
        assert result["success"] is True
        data = result["data"]
        assert "fast_bars" in data
        assert "slow_bars" in data
        assert "allocation_dollars" in data

    def test_set_allocation_dollars(self, tmp_path):
        plugin = _make_plugin(tmp_path)
        plugin.start()
        result = plugin.handle_request("set_parameter",
                                       {"key": "allocation_dollars", "value": 25000})
        assert result["success"] is True
        assert plugin.allocation_dollars == 25000

    def test_set_fast_bars_valid(self, tmp_path):
        plugin = _make_plugin(tmp_path)
        plugin.start()
        result = plugin.handle_request("set_parameter",
                                       {"key": "fast_bars", "value": 3})
        assert result["success"] is True
        assert plugin.fast_bars == 3

    def test_set_fast_bars_must_be_less_than_slow(self, tmp_path):
        plugin = _make_plugin(tmp_path)
        plugin.start()
        # slow_bars default = 20; fast_bars >= slow_bars must fail
        result = plugin.handle_request("set_parameter",
                                       {"key": "fast_bars", "value": 20})
        assert result["success"] is False

    def test_set_meta_fast_bars_must_be_less_than_meta_slow(self, tmp_path):
        plugin = _make_plugin(tmp_path)
        plugin.start()
        result = plugin.handle_request("set_parameter",
                                       {"key": "meta_fast_bars", "value": 60})
        assert result["success"] is False

    def test_set_unknown_parameter(self, tmp_path):
        plugin = _make_plugin(tmp_path)
        plugin.start()
        result = plugin.handle_request("set_parameter",
                                       {"key": "nonexistent", "value": 1})
        assert result["success"] is False

    def test_set_parameter_missing_key(self, tmp_path):
        plugin = _make_plugin(tmp_path)
        plugin.start()
        result = plugin.handle_request("set_parameter", {"value": 5})
        assert result["success"] is False


# ---------------------------------------------------------------------------
# force_regime
# ---------------------------------------------------------------------------

class TestForceRegime:
    def test_force_gold(self, tmp_path):
        plugin = _make_plugin(tmp_path)
        plugin.start()
        result = plugin.handle_request("force_regime", {"regime": REGIME_GOLD})
        assert result["success"] is True
        assert plugin._regime_at_prior_close == REGIME_GOLD

    def test_force_cash(self, tmp_path):
        plugin = _make_plugin(tmp_path)
        plugin.start()
        result = plugin.handle_request("force_regime", {"regime": REGIME_CASH})
        assert result["success"] is True
        assert plugin._regime_at_prior_close == REGIME_CASH

    def test_force_unknown(self, tmp_path):
        plugin = _make_plugin(tmp_path)
        plugin.start()
        result = plugin.handle_request("force_regime", {"regime": REGIME_UNKNOWN})
        assert result["success"] is True
        assert plugin._regime_at_prior_close == REGIME_UNKNOWN

    def test_force_invalid_regime(self, tmp_path):
        plugin = _make_plugin(tmp_path)
        plugin.start()
        result = plugin.handle_request("force_regime", {"regime": "bullish"})
        assert result["success"] is False


# ---------------------------------------------------------------------------
# get_status
# ---------------------------------------------------------------------------

class TestGetStatus:
    def test_get_status_returns_all_fields(self, tmp_path):
        plugin = _make_plugin(tmp_path)
        plugin.start()
        result = plugin.handle_request("get_status", {})
        assert result["success"] is True
        data = result["data"]
        assert "holding_gld" in data
        assert "regime" in data
        assert "regime_at_prior_close" in data
        assert "gld_price" in data
        assert "trade_count" in data
        assert "overnight_holds" in data
        assert "intraday_holds" in data

    def test_initial_state_not_holding(self, tmp_path):
        plugin = _make_plugin(tmp_path)
        plugin.start()
        result = plugin.handle_request("get_status", {})
        assert result["data"]["holding_gld"] is False
        assert result["data"]["trade_count"] == 0


# ---------------------------------------------------------------------------
# Regime computation
# ---------------------------------------------------------------------------

class TestRegimeComputation:
    def _push_n_bars(self, state, n, price, vol_window, percentile, fast, slow):
        """Push n identical bars into an ETF state."""
        for _ in range(n):
            state.push(price, vol_window, percentile, fast, slow)

    def test_no_regime_before_warmup(self, tmp_path):
        plugin = _make_plugin(tmp_path)
        # With no bars pushed, UUP not warmed up → regime unchanged from init
        initial = plugin._regime
        plugin._recompute_regime()
        assert plugin._regime == initial

    def test_uup_only_fallback_regime(self, tmp_path):
        plugin = _make_plugin(tmp_path)
        # Push enough bars to warm UUP only (fast=5, slow=20)
        n = plugin.slow_bars + 1
        # UUP fast < slow → USD weakening → gold
        for _ in range(n):
            plugin._uup.push(28.0, plugin.vol_window, plugin.derivative_percentile,
                             plugin.fast_bars, plugin.slow_bars)
        # Now push a higher price to make fast > slow (USD strengthening → cash)
        for _ in range(plugin.fast_bars):
            plugin._uup.push(25.0, plugin.vol_window, plugin.derivative_percentile,
                             plugin.fast_bars, plugin.slow_bars)
        plugin._recompute_regime()
        # With UUP fast < slow (low recent prices), regime should be gold
        # (actual regime depends on the exact price series — just verify it ran)
        assert plugin._regime in (REGIME_GOLD, REGIME_CASH)

    def test_unknown_request(self, tmp_path):
        plugin = _make_plugin(tmp_path)
        result = plugin.handle_request("nonexistent", {})
        assert result["success"] is False


# ---------------------------------------------------------------------------
# Hazard #1 — backfill replay must not fire session orders (_is_live_bar)
# ---------------------------------------------------------------------------

class TestLiveBarGate:
    _TS_1545 = datetime(2026, 5, 15, 15, 45)
    _TS_1540 = datetime(2026, 5, 15, 15, 40)
    _TS_1550 = datetime(2026, 5, 15, 15, 50)

    def test_backfill_bars_never_live(self, tmp_path):
        """Bars from the historicalData replay (is_live=False) can never fire
        session decisions, no matter how new they look."""
        plugin = _make_plugin(tmp_path)
        assert plugin._is_live_bar(self._TS_1545, is_live=False) is False
        assert plugin._is_live_bar(self._TS_1550, is_live=False) is False

    def test_live_new_bar_accepted(self, tmp_path):
        plugin = _make_plugin(tmp_path)
        assert plugin._is_live_bar(self._TS_1545, is_live=True) is True

    def test_repeated_same_bar_deduped(self, tmp_path):
        plugin = _make_plugin(tmp_path)
        assert plugin._is_live_bar(self._TS_1545, is_live=True) is True
        assert plugin._is_live_bar(self._TS_1545, is_live=True) is False  # same forming-bar update

    def test_older_live_bar_rejected(self, tmp_path):
        plugin = _make_plugin(tmp_path)
        assert plugin._is_live_bar(self._TS_1545, is_live=True) is True
        assert plugin._is_live_bar(self._TS_1540, is_live=True) is False  # stale bar ≤ high-water-mark
        assert plugin._is_live_bar(self._TS_1550, is_live=True) is True   # genuine next live bar

    def test_hwm_advances_on_backfill(self, tmp_path):
        """A backfill bar advances the high-water-mark, so the forming bar
        already replayed at subscribe time can't fire when its live updates
        start arriving."""
        plugin = _make_plugin(tmp_path)
        assert plugin._is_live_bar(self._TS_1545, is_live=False) is False
        assert plugin._is_live_bar(self._TS_1545, is_live=True) is False  # not newer than hwm
        assert plugin._is_live_bar(self._TS_1550, is_live=True) is True

    def test_frozen_plugin_ignores_bars(self, tmp_path):
        """Backstop for freeze(): an in-flight bar callback on a FROZEN plugin
        must neither update signal state nor fire session decisions."""
        from plugins.base import PluginState

        plugin = _make_plugin(tmp_path)
        plugin._state = PluginState.FROZEN
        fired = []
        plugin._handle_session_event = lambda ts: fired.append(ts)

        bar = Mock(close=240.0, date="20260515 15:45:00")
        plugin._on_bar("GLD", bar, is_live=True)

        assert plugin._gld_price == 0.0    # signal state untouched
        assert fired == []

    def test_freeze_cancels_subscriptions(self, tmp_path):
        """freeze() must cancel live-bar subscriptions so no bars (and no
        orders) can occur while frozen."""
        plugin = _make_plugin(tmp_path)
        plugin._live_bar_req_ids = {"GLD": 1, "UUP": 2, "TLT": 3, "RINF": 4}
        cancelled = []
        plugin.cancel_live_bars = cancelled.append

        assert plugin.freeze() is True
        assert sorted(cancelled) == [1, 2, 3, 4]
        assert plugin._live_bar_req_ids == {}


# ---------------------------------------------------------------------------
# Session decisions — per-day dedupe + hazard #2 (plugin-scoped holdings)
# ---------------------------------------------------------------------------

class TestSessionDecisions:
    def _loaded(self, tmp_path, **kw):
        plugin = _make_plugin(tmp_path, **kw)
        plugin.load()   # populate self.holdings
        # Offline (no portfolio) there is no NAV to size from, so the
        # allocation constant is the only size available and must be given
        # explicitly — live sizing follows holdings instead. See
        # _deployable_capital().
        plugin.allocation_dollars = 10_000.0
        return plugin

    def test_close_fires_once_per_day(self, tmp_path):
        plugin = self._loaded(tmp_path)
        plugin._gld_price = 240.0
        plugin._holding_gld = False
        ts = datetime(2026, 5, 15, 15, 45)
        plugin._on_market_close(ts)
        assert plugin._trade_count == 1
        plugin._on_market_close(ts)          # repeated bar, same session
        assert plugin._trade_count == 1

    def test_open_sells_only_plugin_holdings(self, tmp_path):
        plugin = self._loaded(tmp_path)
        plugin._holding_gld = True
        plugin._regime_at_prior_close = REGIME_CASH
        plugin._gld_price = 240.0
        plugin.holdings.add_position("GLD", 7, 240.0)
        sells = []
        plugin._emit_sell = lambda qty, reason: sells.append(qty)
        plugin._on_market_open(datetime(2026, 5, 15, 9, 30))
        assert sells == [7]

    def test_open_deduped_per_day(self, tmp_path):
        plugin = self._loaded(tmp_path)
        plugin._holding_gld = True
        plugin._regime_at_prior_close = REGIME_CASH
        plugin._gld_price = 240.0
        plugin.holdings.add_position("GLD", 7, 240.0)
        sells = []
        plugin._emit_sell = lambda qty, reason: sells.append(qty)
        ts = datetime(2026, 5, 15, 9, 30)
        plugin._on_market_open(ts)
        plugin._on_market_open(ts)           # repeated bar, same session
        assert sells == [7]

    def test_open_skips_when_plugin_holds_nothing(self, tmp_path):
        """Account may hold GLD elsewhere, but with an empty plugin slice the
        plugin must NOT sell it (hazard #2)."""
        plugin = self._loaded(tmp_path)
        plugin._holding_gld = True           # stale flag
        plugin._regime_at_prior_close = REGIME_CASH
        plugin._gld_price = 240.0
        acct_pos = Mock(symbol="GLD", quantity=500)
        plugin.portfolio = Mock(positions=[acct_pos])
        sells = []
        plugin._emit_sell = lambda qty, reason: sells.append(qty)
        plugin._on_market_open(datetime(2026, 5, 15, 9, 30))
        assert sells == []                    # did NOT touch account-wide GLD

    def test_current_gld_shares_reads_holdings_not_account(self, tmp_path):
        plugin = self._loaded(tmp_path)
        acct_pos = Mock(symbol="GLD", quantity=500)
        plugin.portfolio = Mock(positions=[acct_pos])
        assert plugin._current_gld_shares() == 0      # account-wide GLD ignored
        plugin.holdings.add_position("GLD", 12, 240.0)
        assert plugin._current_gld_shares() == 12

    def test_close_persists_regime_for_next_open(self, tmp_path):
        """The regime saved at close drives tomorrow's open decision and must
        survive an overnight crash — even on a no-order (rolling) close."""
        import json

        plugin = self._loaded(tmp_path)
        plugin._holding_gld = True                    # rolling overnight: no order
        plugin._regime = REGIME_CASH
        plugin._on_market_close(datetime(2026, 5, 15, 15, 45))

        state = json.loads((plugin.plugin_dir / "state.json").read_text())["state"]
        assert state["regime_at_prior_close"] == REGIME_CASH

    def test_close_skips_buy_when_plugin_unfunded(self, tmp_path):
        """With a live portfolio, the MOC buy is bounded by the plugin's own
        funded cash — an unfunded plugin must not draw account-wide capital."""
        plugin = self._loaded(tmp_path)
        plugin.portfolio = Mock()
        plugin._gld_price = 240.0
        plugin._holding_gld = False
        assert plugin.holdings.current_cash == 0.0    # never funded

        plugin._on_market_close(datetime(2026, 5, 15, 15, 45))
        assert plugin._trade_count == 0
        plugin.portfolio.place_order_custom.assert_not_called()

    def test_close_buy_bounded_by_plugin_cash(self, tmp_path):
        """Funded below allocation_dollars: size to cash, not allocation."""
        plugin = self._loaded(tmp_path)
        plugin.portfolio = Mock()
        plugin.portfolio.place_order_custom.return_value = 77
        plugin.allocation_dollars = 10_000.0
        plugin.holdings.add_cash(2_400.0)             # only $2,400 funded
        plugin._gld_price = 240.0
        plugin._holding_gld = False

        plugin._on_market_close(datetime(2026, 5, 15, 15, 45))

        _, order = plugin.portfolio.place_order_custom.call_args[0]
        assert order.totalQuantity == 10               # int(2400 / 240)


# ---------------------------------------------------------------------------
# Fills update the plugin's holdings ledger
# ---------------------------------------------------------------------------

class TestFillsUpdateHoldings:
    def _loaded(self, tmp_path):
        plugin = _make_plugin(tmp_path)
        plugin.load()
        # Offline sizing needs an explicit allocation — see _deployable_capital().
        plugin.allocation_dollars = 10_000.0
        return plugin

    def _fill(self, order_id, action, qty, price):
        return Mock(order_id=order_id, filled_quantity=qty,
                    avg_fill_price=price)

    def test_buy_fill_adds_position_and_deducts_cash(self, tmp_path):
        plugin = self._loaded(tmp_path)
        plugin.holdings.add_cash(10_000.0)
        plugin._pending_order_actions[42] = "BUY"

        plugin.on_order_fill(self._fill(42, "BUY", 40, 240.0))

        pos = plugin.holdings.get_position("GLD")
        assert pos is not None and pos.quantity == 40
        assert plugin.holdings.current_cash == pytest.approx(10_000 - 40 * 240.0)

    def test_sell_fill_removes_position_and_credits_cash(self, tmp_path):
        plugin = self._loaded(tmp_path)
        plugin.holdings.add_position("GLD", 40, 240.0)
        plugin._holding_gld = True
        plugin._pending_order_actions[43] = "SELL"

        plugin.on_order_fill(self._fill(43, "SELL", 40, 245.0))

        assert plugin.holdings.get_position("GLD") is None
        assert plugin.holdings.current_cash == pytest.approx(40 * 245.0)

    def test_commission_charged_to_cash(self, tmp_path):
        """Commissions were never booked, so each one ($1.00-$1.37 live)
        leaked into the reconcile residual as a cash_mismatch."""
        import json
        plugin = self._loaded(tmp_path)
        plugin.holdings.add_cash(1_000.0)
        plugin.on_commission("00015964.6b35076d.01.01", 1.367591, -394.88, "USD")
        assert plugin.holdings.current_cash == pytest.approx(1_000.0 - 1.367591)
        data = json.loads((plugin.plugin_dir / "holdings.json").read_text())
        assert data["current_holdings"]["cash"] == pytest.approx(1_000.0 - 1.367591)

    def test_non_usd_or_empty_commission_not_booked(self, tmp_path):
        plugin = self._loaded(tmp_path)
        plugin.holdings.add_cash(1_000.0)
        plugin.on_commission("e1", 2.0, 0.0, "EUR")
        plugin.on_commission("e2", 0.0, 0.0, "USD")
        assert plugin.holdings.current_cash == pytest.approx(1_000.0)

    def test_fill_persists_holdings_to_disk(self, tmp_path):
        import json

        plugin = self._loaded(tmp_path)
        plugin.holdings.add_cash(10_000.0)
        plugin._pending_order_actions[44] = "BUY"
        plugin.on_order_fill(self._fill(44, "BUY", 40, 240.0))

        data = json.loads((plugin.plugin_dir / "holdings.json").read_text())
        symbols = [p["symbol"] for p in data["current_holdings"]["positions"]]
        assert "GLD" in symbols

    def test_full_cycle_open_sell_uses_filled_shares(self, tmp_path):
        """The shares bought via MOC must be sellable at the next cash-regime
        open — the exact loop that was broken before fills reached holdings."""
        plugin = self._loaded(tmp_path)
        plugin.holdings.add_cash(10_000.0)
        plugin._pending_order_actions[45] = "BUY"
        plugin.on_order_fill(self._fill(45, "BUY", 41, 240.0))

        plugin._regime_at_prior_close = REGIME_CASH
        sells = []
        plugin._emit_sell = lambda qty, reason: sells.append(qty)
        plugin._on_market_open(datetime(2026, 5, 16, 9, 30))
        assert sells == [41]

    def test_no_holdings_is_safe(self, tmp_path):
        """Offline plugin (never load()ed, holdings=None) must not crash."""
        plugin = _make_plugin(tmp_path)
        plugin._pending_order_actions[46] = "BUY"
        plugin.on_order_fill(self._fill(46, "BUY", 40, 240.0))
        assert plugin._holding_gld is True


# ---------------------------------------------------------------------------
# Crash safety — unresolved in-flight orders survive a restart
# ---------------------------------------------------------------------------

class TestPendingOrderRestore:
    def test_pending_orders_persisted_and_restored(self, tmp_path):
        plugin = _make_plugin(tmp_path)
        plugin.start()
        plugin._pending_order_actions[123] = "BUY"
        plugin._save_state()

        plugin2 = _make_plugin(tmp_path)
        plugin2.start()
        assert plugin2._pending_order_actions == {123: "BUY"}

    def test_restored_pending_buy_assumes_holding(self, tmp_path):
        """Crash between MOC placement and the 16:00 fill: on restart the
        plugin must assume the buy filled (worst case a missed trade), never
        place a duplicate overnight buy."""
        plugin = _make_plugin(tmp_path)
        plugin.start()
        plugin._pending_order_actions[123] = "BUY"
        plugin._holding_gld = False
        plugin._save_state()

        plugin2 = _make_plugin(tmp_path)
        plugin2.start()
        assert plugin2._holding_gld is True
        assert plugin2._restored_pending_buy is True

    def test_restored_pending_buy_blocks_reconcile_downgrade(self, tmp_path):
        """Startup reconciliation must not flip holding_gld back to False when
        an unresolved BUY may have filled into the account (its shares are in
        _unassigned, not this plugin's holdings)."""
        plugin = _make_plugin(tmp_path)
        plugin.load()
        plugin.start()
        plugin._pending_order_actions[123] = "BUY"
        plugin._holding_gld = False
        plugin._save_state()

        plugin2 = _make_plugin(tmp_path)
        plugin2.load()                      # holdings exist but hold no GLD
        plugin2.portfolio = Mock()
        plugin2._warm_up_from_history = lambda: None
        plugin2._start_subscriptions = lambda: None
        plugin2.start()
        assert plugin2._holding_gld is True  # not downgraded

    def test_no_pending_orders_restores_normally(self, tmp_path):
        plugin = _make_plugin(tmp_path)
        plugin.start()
        plugin._holding_gld = False
        plugin._save_state()

        plugin2 = _make_plugin(tmp_path)
        plugin2.start()
        assert plugin2._holding_gld is False
        assert plugin2._restored_pending_buy is False

    def test_terminal_status_drops_pending_from_state(self, tmp_path):
        """A cancelled/rejected order must not linger in persisted pending
        state (it would trip the conservative holding flag on next start)."""
        import json
        from ib.models import OrderStatus

        plugin = _make_plugin(tmp_path)
        plugin.start()
        plugin._pending_order_actions[123] = "BUY"
        plugin._save_state()

        rec = Mock(order_id=123, status=OrderStatus.CANCELLED)
        plugin.on_order_status(rec)

        state = json.loads((plugin.plugin_dir / "state.json").read_text())["state"]
        assert state["pending_orders"] == {}


# ---------------------------------------------------------------------------
# Session-decision wall-clock windows — stale bars must not act late
# ---------------------------------------------------------------------------

class TestSessionDecisionWindow:
    """Observed live: IB re-delivered the day's 15:45 bar through the
    live-update path on a 19:53 ET restart, and the close decision placed
    an MOC that IB queued for the NEXT day's close. The wall-clock window
    is the absolute bound: open decisions only 09:30-09:45 ET, close
    decisions only 15:45-15:55 ET, and only for today's bar."""

    def _clocked(self, tmp_path, now_et):
        plugin = _make_plugin(tmp_path)
        plugin._now_ny = lambda: now_et
        fired = {"open": 0, "close": 0}
        plugin._on_market_open = lambda ts: fired.__setitem__("open", fired["open"] + 1)
        plugin._on_market_close = lambda ts: fired.__setitem__("close", fired["close"] + 1)
        return plugin, fired

    def test_close_fires_inside_window(self, tmp_path):
        plugin, fired = self._clocked(tmp_path, datetime(2026, 7, 14, 15, 46))
        plugin._handle_session_event(datetime(2026, 7, 14, 15, 45))
        assert fired["close"] == 1

    def test_close_refused_after_hours(self, tmp_path):
        """The exact live incident: 15:45 bar re-delivered at 19:53 ET."""
        plugin, fired = self._clocked(tmp_path, datetime(2026, 7, 14, 19, 53))
        plugin._handle_session_event(datetime(2026, 7, 14, 15, 45))
        assert fired["close"] == 0

    def test_close_refused_past_moc_cutoff(self, tmp_path):
        plugin, fired = self._clocked(tmp_path, datetime(2026, 7, 14, 15, 56))
        plugin._handle_session_event(datetime(2026, 7, 14, 15, 45))
        assert fired["close"] == 0

    def test_close_refused_for_yesterdays_bar(self, tmp_path):
        plugin, fired = self._clocked(tmp_path, datetime(2026, 7, 15, 15, 46))
        plugin._handle_session_event(datetime(2026, 7, 14, 15, 45))
        assert fired["close"] == 0

    def test_open_fires_inside_window(self, tmp_path):
        plugin, fired = self._clocked(tmp_path, datetime(2026, 7, 14, 9, 31))
        plugin._handle_session_event(datetime(2026, 7, 14, 9, 30))
        assert fired["open"] == 1

    def test_open_refused_outside_window(self, tmp_path):
        plugin, fired = self._clocked(tmp_path, datetime(2026, 7, 14, 16, 34))
        plugin._handle_session_event(datetime(2026, 7, 14, 9, 30))
        assert fired["open"] == 0

    def test_non_session_bar_ignored(self, tmp_path):
        plugin, fired = self._clocked(tmp_path, datetime(2026, 7, 14, 12, 0))
        plugin._handle_session_event(datetime(2026, 7, 14, 12, 0))
        assert fired == {"open": 0, "close": 0}


# ---------------------------------------------------------------------------
# Auto-save protocol — the executive must persist REAL state, never a stub
# ---------------------------------------------------------------------------

class TestGetStateForSave:
    def test_contains_full_strategy_state(self, tmp_path):
        plugin = _make_plugin(tmp_path)
        plugin._holding_gld = True
        plugin._regime_at_prior_close = REGIME_CASH
        plugin._pending_order_actions[118] = "BUY"

        state = plugin.get_state_for_save()
        assert state["holding_gld"] is True
        assert state["regime_at_prior_close"] == REGIME_CASH
        assert state["pending_orders"] == {"118": "BUY"}

    def test_autosave_roundtrip_preserves_pending_orders(self, tmp_path):
        """Simulates the executive's periodic auto-save between the MOC
        placement and a crash: the pending order must survive into the
        next session (the clobbering stub destroyed it)."""
        plugin = _make_plugin(tmp_path)
        plugin.start()
        plugin._pending_order_actions[118] = "BUY"

        # What the executive's _auto_save_all_states now does
        plugin.save_state(plugin.get_state_for_save())

        plugin2 = _make_plugin(tmp_path)
        plugin2.start()
        assert plugin2._pending_order_actions == {118: "BUY"}
        assert plugin2._holding_gld is True   # conservative pending-BUY flag


# ---------------------------------------------------------------------------
# Reconnect handling — live-bar subscriptions must be re-created
# ---------------------------------------------------------------------------

class TestSubscriptionDataType:
    """UUP/TLT/RINF are thin, signal-only feeds; a TRADES-basis subscription
    goes stale whenever the exchange hasn't printed a trade recently (observed
    live: the watchdog's stale_feed alert firing on these three most trading
    sessions). MIDPOINT updates from the live quote instead, so it can't starve
    for want of a print. GLD is the instrument actually filled and stays on
    the TRADES default."""

    def test_signal_only_symbols_use_midpoint(self, tmp_path):
        plugin = _make_plugin(tmp_path)
        calls = {}

        def _fake_subscribe(contract, on_bar, on_live_bar=None, **kwargs):
            calls[contract.symbol] = kwargs.get("what_to_show")
            return 1

        plugin.subscribe_live_bars = _fake_subscribe
        plugin._start_subscriptions()

        assert calls["UUP"] == "MIDPOINT"
        assert calls["TLT"] == "MIDPOINT"
        assert calls["RINF"] == "MIDPOINT"

    def test_traded_symbol_keeps_trades_default(self, tmp_path):
        plugin = _make_plugin(tmp_path)
        calls = {}

        def _fake_subscribe(contract, on_bar, on_live_bar=None, **kwargs):
            calls[contract.symbol] = kwargs.get("what_to_show")
            return 1

        plugin.subscribe_live_bars = _fake_subscribe
        plugin._start_subscriptions()

        assert calls["GLD"] is None   # no override -> subscribe_live_bars' own TRADES default


class TestTradingHours:
    """Declared to PluginExecutive.aggregate_trading_windows() so the
    watchdog's auto-relaunch escalation knows when this plugin is actively
    trading (a little before the open through a little after the MOC
    submission cutoff) versus off-hours."""

    def test_declares_a_single_window_spanning_open_to_close(self, tmp_path):
        from datetime import time as dt_time
        plugin = _make_plugin(tmp_path)
        windows = plugin.trading_hours()
        assert windows == [(dt_time(9, 15), dt_time(16, 0))]


class TestOnReconnect:
    def test_on_reconnect_cancels_and_resubscribes(self, tmp_path):
        plugin = _make_plugin(tmp_path)
        plugin._live_bar_req_ids = {"GLD": 1, "UUP": 2, "TLT": 3, "RINF": 4}
        cancelled, resubscribed = [], []
        plugin.cancel_live_bars = cancelled.append
        plugin._start_subscriptions = lambda: resubscribed.append(True)

        plugin.on_reconnect()

        assert sorted(cancelled) == [1, 2, 3, 4]
        assert resubscribed == [True]


# ---------------------------------------------------------------------------
# Alerting — IB errors, stuck orders, bar-parse failures
# ---------------------------------------------------------------------------

class TestAlerting:
    def _bus_plugin(self, tmp_path):
        """Plugin wired to a real MessageBus with a capture subscriber."""
        from ib.message_bus import MessageBus

        bus = MessageBus()
        received = []
        bus.subscribe("alerts", received.append, subscriber="test")
        plugin = _make_plugin(tmp_path, message_bus=bus)
        return plugin, received

    def test_on_ib_error_publishes_alert(self, tmp_path):
        plugin, received = self._bus_plugin(tmp_path)
        plugin._pending_order_actions[55] = "BUY"

        # 201 is on _TERMINAL_REJECT_CODES since 1c01e41 — the plugin now
        # emits order_rejected (which also scrubs pending state) instead
        # of the generic ib_error for known-terminal codes on an order.
        plugin.on_ib_error(55, 201, "Order rejected - insufficient funds")

        assert len(received) == 1
        payload = received[0].payload
        assert payload["kind"] == "order_rejected"
        assert payload["error_code"] == 201
        assert payload["action"] == "BUY"
        # Terminal-reject path scrubs the pending record so the stuck-order
        # alerter and watchdog stop re-firing.
        assert 55 not in plugin._pending_order_actions

    def test_stuck_pending_order_alerts_once(self, tmp_path):
        import time as _time

        plugin, received = self._bus_plugin(tmp_path)
        plugin._pending_order_actions[55] = "SELL"
        plugin._pending_order_placed_at[55] = _time.time() - 3600  # 1h ago

        plugin._check_pending_order_age()
        plugin._check_pending_order_age()

        kinds = [m.payload["kind"] for m in received]
        assert kinds == ["stuck_order"]

    def test_recent_pending_order_no_alert(self, tmp_path):
        import time as _time

        plugin, received = self._bus_plugin(tmp_path)
        plugin._pending_order_actions[55] = "BUY"
        plugin._pending_order_placed_at[55] = _time.time() - 60

        plugin._check_pending_order_age()
        assert received == []

    def test_fill_clears_pending_age_tracking(self, tmp_path):
        import time as _time

        plugin = _make_plugin(tmp_path)
        plugin._pending_order_actions[55] = "BUY"
        plugin._pending_order_placed_at[55] = _time.time()
        plugin.on_order_fill(Mock(order_id=55, filled_quantity=40,
                                  avg_fill_price=240.0))
        assert 55 not in plugin._pending_order_placed_at

    def test_repeated_parse_failures_alert_once(self, tmp_path):
        from plugins.gld_usd_swap.plugin import _PARSE_FAILURE_ALERT_THRESHOLD

        plugin, received = self._bus_plugin(tmp_path)
        bad_bar = Mock(close=240.0, date=None)   # unparseable timestamp

        for _ in range(_PARSE_FAILURE_ALERT_THRESHOLD + 5):
            plugin._on_bar("GLD", bad_bar, is_live=True)

        kinds = [m.payload["kind"] for m in received]
        assert kinds == ["bar_parse_failure"]

    def test_parse_success_resets_failure_counter(self, tmp_path):
        plugin, received = self._bus_plugin(tmp_path)
        bad_bar = Mock(close=240.0, date=None)
        good_bar = Mock(close=240.0, date="20260515 10:00:00")

        for _ in range(5):
            plugin._on_bar("GLD", bad_bar, is_live=True)
        plugin._on_bar("GLD", good_bar, is_live=True)
        assert plugin._bar_parse_failures == 0
        assert received == []

    def test_terminal_order_publishes_alert(self, tmp_path):
        from ib.models import OrderStatus

        plugin, received = self._bus_plugin(tmp_path)
        plugin._pending_order_actions[77] = "BUY"
        plugin.on_order_status(Mock(order_id=77, status=OrderStatus.CANCELLED))

        kinds = [m.payload["kind"] for m in received]
        assert kinds == ["order_terminal"]


# ---------------------------------------------------------------------------
# Reset-cadence overlay — trigger detection
# ---------------------------------------------------------------------------

class TestResetCadenceTrigger:
    def _loaded(self, tmp_path, **kw):
        plugin = _make_plugin(tmp_path, **kw)
        plugin.load()
        plugin.reset_cadence_enabled = True
        plugin.reset_lookback_days = 5
        plugin.reset_cooldown_days = 3
        plugin.reset_threshold = -0.08
        # Offline sizing needs an explicit allocation — see _deployable_capital().
        plugin.allocation_dollars = 10_000.0
        return plugin

    def test_no_trigger_before_window_full(self, tmp_path):
        plugin = self._loaded(tmp_path)
        plugin.holdings.add_cash(1000.0)
        plugin._gld_price = 100.0
        for _ in range(4):   # first call only seeds _prior_nav (no return yet);
            plugin._update_reset_cadence()   # 3 more append, still < lookback_days=5
        assert plugin._reset_cooldown_remaining == 0
        assert len(plugin._daily_returns) == 3

    def test_trigger_fires_on_sustained_drawdown(self, tmp_path):
        plugin = self._loaded(tmp_path)
        plugin.holdings.add_cash(1000.0)
        plugin._gld_price = 100.0
        plugin._update_reset_cadence()   # seeds _prior_nav, no return yet
        for _ in range(5):
            plugin.holdings.add_cash(-30.0)   # steady erosion each "day"
            plugin._update_reset_cadence()
        assert plugin._reset_cooldown_remaining == plugin.reset_cooldown_days
        assert len(plugin._daily_returns) == 0   # cleared on trigger

    def test_no_trigger_on_small_loss(self, tmp_path):
        plugin = self._loaded(tmp_path)
        plugin.holdings.add_cash(1000.0)
        plugin._gld_price = 100.0
        plugin._update_reset_cadence()
        for _ in range(5):
            plugin.holdings.add_cash(-1.0)   # trivial daily loss
            plugin._update_reset_cadence()
        assert plugin._reset_cooldown_remaining == 0

    def test_window_frozen_while_paused(self, tmp_path):
        plugin = self._loaded(tmp_path)
        plugin.holdings.add_cash(1000.0)
        plugin._gld_price = 100.0
        plugin._reset_cooldown_remaining = 2   # already paused
        for _ in range(4):
            plugin.holdings.add_cash(-30.0)
            plugin._update_reset_cadence()
        assert len(plugin._daily_returns) == 0   # never accumulates while paused

    def test_trigger_publishes_alert(self, tmp_path):
        from ib.message_bus import MessageBus

        bus = MessageBus()
        received = []
        bus.subscribe("alerts", received.append, subscriber="test")
        plugin = _make_plugin(tmp_path, message_bus=bus)
        plugin.load()
        plugin.reset_cadence_enabled = True
        plugin.reset_lookback_days = 3
        plugin.reset_cooldown_days = 10
        plugin.reset_threshold = -0.08
        plugin.holdings.add_cash(1000.0)
        plugin._gld_price = 100.0
        plugin._update_reset_cadence()
        for _ in range(3):
            plugin.holdings.add_cash(-30.0)
            plugin._update_reset_cadence()

        kinds = [m.payload["kind"] for m in received]
        assert kinds == ["reset_cadence_triggered"]


# ---------------------------------------------------------------------------
# Reset-cadence overlay — session-decision branching
# ---------------------------------------------------------------------------

class TestResetCadenceSessionFlow:
    def _loaded(self, tmp_path, **kw):
        plugin = _make_plugin(tmp_path, **kw)
        plugin.load()
        plugin.reset_cadence_enabled = True
        plugin._gld_price = 100.0
        plugin.allocation_dollars = 1000.0   # -> 10 target shares at $100
        plugin._short_selling_permitted = True   # these tests exercise the short-GLD path
        return plugin

    def test_close_shorts_instead_of_buying_when_paused(self, tmp_path):
        plugin = self._loaded(tmp_path)
        plugin._reset_cooldown_remaining = 5
        shorts = []
        plugin._place_moc_short = lambda shares, reason: shorts.append(shares)
        buys = []
        plugin._place_moc_buy = lambda shares, reason: buys.append(shares)

        plugin._on_market_close(datetime(2026, 5, 15, 15, 45))

        assert shorts == [10]
        assert buys == []

    def test_close_short_qty_includes_existing_long(self, tmp_path):
        """First pause evening: still holding long from before the trigger —
        one order must close the long AND continue into the short target."""
        plugin = self._loaded(tmp_path)
        plugin.holdings.add_position("GLD", 7, 100.0)   # existing long
        plugin._reset_cooldown_remaining = 5
        shorts = []
        plugin._place_moc_short = lambda shares, reason: shorts.append(shares)

        plugin._on_market_close(datetime(2026, 5, 15, 15, 45))

        assert shorts == [7 + 10]

    def test_close_evaluates_trigger_before_deciding(self, tmp_path):
        """A trigger firing on THIS close must be actionable the same evening
        — no one-day lag."""
        plugin = self._loaded(tmp_path)
        plugin.reset_lookback_days = 2
        plugin.reset_cooldown_days = 10
        plugin.reset_threshold = -0.08
        plugin.holdings.add_cash(1000.0)
        plugin._prior_nav = 1000.0
        plugin._daily_returns.extend([-0.20])   # one more bad day tips it over

        shorts = []
        plugin._place_moc_short = lambda shares, reason: shorts.append(shares)
        plugin.holdings.add_cash(-200.0)   # this evening's own drawdown
        plugin._on_market_close(datetime(2026, 5, 15, 15, 45))

        assert plugin._reset_cooldown_remaining == 10
        assert shorts == [10]

    def test_open_covers_short_and_decrements_cooldown(self, tmp_path):
        plugin = self._loaded(tmp_path)
        plugin.holdings.add_position("GLD", -10, 100.0)   # currently short
        plugin._short_gld = True
        plugin._reset_cooldown_remaining = 5
        covers = []
        plugin._place_cover_buy = lambda shares, reason: covers.append(shares)

        plugin._on_market_open(datetime(2026, 5, 15, 9, 30))

        assert covers == [10]
        assert plugin._reset_cooldown_remaining == 4

    def test_open_skips_cover_when_not_short(self, tmp_path):
        """Cooldown ticking down with nothing to cover (e.g. a prior cover
        already landed) must not error or place a spurious order."""
        plugin = self._loaded(tmp_path)
        plugin._short_gld = False
        plugin._reset_cooldown_remaining = 2
        covers = []
        plugin._place_cover_buy = lambda shares, reason: covers.append(shares)

        plugin._on_market_open(datetime(2026, 5, 15, 9, 30))

        assert covers == []
        assert plugin._reset_cooldown_remaining == 1

    def test_pause_ends_when_cooldown_reaches_zero(self, tmp_path):
        plugin = self._loaded(tmp_path)
        plugin.holdings.add_position("GLD", -10, 100.0)
        plugin._short_gld = True
        plugin._reset_cooldown_remaining = 1
        plugin._place_cover_buy = lambda shares, reason: None

        plugin._on_market_open(datetime(2026, 5, 15, 9, 30))
        assert plugin._reset_cooldown_remaining == 0

        # Next close should now take the NORMAL path, not the short path.
        buys = []
        plugin._place_moc_buy = lambda shares, reason: buys.append(shares)
        plugin._holding_gld = False
        plugin._on_market_close(datetime(2026, 5, 15, 15, 45))
        assert buys == [10]

    def test_disabled_by_default_uses_normal_flow(self, tmp_path):
        """reset_cadence_enabled defaults False — behavior must be identical
        to the pre-existing long-only flow with no code path changes. No
        portfolio attached, so there is no NAV to size from and the
        allocation constant is used directly: 10,000 / $100 = 100 shares.
        See _deployable_capital()."""
        plugin = _make_plugin(tmp_path)
        plugin.load()
        plugin.allocation_dollars = 10_000.0
        assert plugin.reset_cadence_enabled is False
        plugin._gld_price = 100.0
        plugin.holdings.add_cash(1000.0)
        plugin._holding_gld = False
        buys = []
        plugin._place_moc_buy = lambda shares, reason: buys.append(shares)

        plugin._on_market_close(datetime(2026, 5, 15, 15, 45))

        assert buys == [100]
        assert plugin._reset_cooldown_remaining == 0


# ---------------------------------------------------------------------------
# Reset-cadence overlay — fills apply signed deltas correctly
# ---------------------------------------------------------------------------

class TestResetCadenceFills:
    def _loaded(self, tmp_path):
        plugin = _make_plugin(tmp_path)
        plugin.load()
        # Offline sizing needs an explicit allocation — see _deployable_capital().
        plugin.allocation_dollars = 10_000.0
        return plugin

    def _fill(self, order_id, qty, price):
        return Mock(order_id=order_id, filled_quantity=qty, avg_fill_price=price)

    def test_short_open_from_flat(self, tmp_path):
        plugin = self._loaded(tmp_path)
        plugin._pending_order_actions[1] = "SHORT_OPEN"

        plugin.on_order_fill(self._fill(1, 10, 100.0))

        pos = plugin.holdings.get_position("GLD")
        assert pos is not None and pos.quantity == -10
        assert plugin.holdings.current_cash == pytest.approx(1000.0)   # sale proceeds
        assert plugin._short_gld is True
        assert plugin._holding_gld is False

    def test_short_cover_back_to_flat(self, tmp_path):
        plugin = self._loaded(tmp_path)
        plugin.holdings.add_position("GLD", -10, 100.0)
        plugin.holdings.add_cash(1000.0)   # proceeds from the original short
        plugin._short_gld = True
        plugin._pending_order_actions[2] = "SHORT_COVER"

        plugin.on_order_fill(self._fill(2, 10, 95.0))   # covered cheaper -> profit

        pos = plugin.holdings.get_position("GLD")
        assert pos is None or pos.quantity == 0
        assert plugin.holdings.current_cash == pytest.approx(1000.0 - 10 * 95.0)
        assert plugin._short_gld is False
        assert plugin._holding_gld is False

    def test_short_open_crosses_through_existing_long(self, tmp_path):
        """The combined sell (close long + open short) must land on exactly
        the right signed quantity from a single fill."""
        plugin = self._loaded(tmp_path)
        plugin.holdings.add_position("GLD", 7, 90.0)   # existing long
        plugin._holding_gld = True
        plugin._pending_order_actions[3] = "SHORT_OPEN"

        plugin.on_order_fill(self._fill(3, 17, 100.0))   # 7 (close) + 10 (open short)

        pos = plugin.holdings.get_position("GLD")
        assert pos is not None and pos.quantity == -10
        assert plugin._short_gld is True
        assert plugin._holding_gld is False


# ---------------------------------------------------------------------------
# Reset-cadence overlay — reconciliation and state persistence
# ---------------------------------------------------------------------------

class TestResetCadenceReconciliation:
    def test_reconcile_detects_existing_short(self, tmp_path):
        plugin = _make_plugin(tmp_path)
        plugin.load()
        plugin.holdings.add_position("GLD", -10, 100.0)
        plugin.portfolio = Mock(positions=[])
        plugin.get_bars_cached = Mock(return_value=[])   # skip real history fetch

        plugin.start()

        assert plugin._short_gld is True

    def test_reconcile_clears_short_flag_when_flat(self, tmp_path):
        plugin = _make_plugin(tmp_path)
        plugin.load()
        plugin._short_gld = True   # stale flag, no actual position
        plugin.portfolio = Mock(positions=[])
        plugin.get_bars_cached = Mock(return_value=[])   # skip real history fetch

        plugin.start()

        assert plugin._short_gld is False


class TestResetCadenceStatePersistence:
    def test_state_round_trips_through_stop_start(self, tmp_path):
        plugin = _make_plugin(tmp_path)
        plugin.start()
        plugin.reset_cadence_enabled = True
        plugin.reset_lookback_days = 30
        plugin.reset_cooldown_days = 90
        plugin.reset_threshold = -0.10
        plugin._short_gld = True
        plugin._reset_cooldown_remaining = 42
        plugin._daily_returns.extend([0.01, -0.02, 0.005])
        plugin._prior_nav = 12345.6
        plugin.stop()

        plugin2 = _make_plugin(tmp_path)
        plugin2.start()
        assert plugin2.reset_cadence_enabled is True
        assert plugin2.reset_lookback_days == 30
        assert plugin2.reset_cooldown_days == 90
        assert plugin2.reset_threshold == -0.10
        assert plugin2._short_gld is True
        assert plugin2._reset_cooldown_remaining == 42
        assert list(plugin2._daily_returns) == [0.01, -0.02, 0.005]
        assert plugin2._prior_nav == 12345.6


class TestResetCadenceParameters:
    def test_get_parameters_includes_reset_cadence(self, tmp_path):
        plugin = _make_plugin(tmp_path)
        result = plugin.handle_request("get_parameters", {})
        data = result["data"]
        assert data["reset_cadence_enabled"] is False
        assert data["reset_lookback_days"] == 42
        assert data["reset_cooldown_days"] == 126
        assert data["reset_threshold"] == -0.08

    def test_set_reset_cadence_enabled(self, tmp_path):
        plugin = _make_plugin(tmp_path)
        result = plugin._set_parameter("reset_cadence_enabled", True)
        assert result["success"] is True
        assert plugin.reset_cadence_enabled is True

    def test_set_reset_threshold_rejects_positive(self, tmp_path):
        plugin = _make_plugin(tmp_path)
        result = plugin._set_parameter("reset_threshold", 0.05)
        assert result["success"] is False

    def test_set_reset_lookback_days_resizes_window(self, tmp_path):
        plugin = _make_plugin(tmp_path)
        plugin._daily_returns.extend([0.01] * 42)
        result = plugin._set_parameter("reset_lookback_days", 5)
        assert result["success"] is True
        assert plugin._daily_returns.maxlen == 5
        assert len(plugin._daily_returns) == 5


# ---------------------------------------------------------------------------
# Reset-cadence overlay — shadow backfill from historical bars
# ---------------------------------------------------------------------------

def _make_day_bars(symbol, date_str, open_price, close_price, n_bars=76):
    """76 5-min bars (09:30-15:45 RTH) for one trading day. Only the first
    and last bar's prices are meaningful for the caller's purposes (day open
    and day close); everything in between is linearly interpolated so the
    signal state still receives plausible intermediate values."""
    bars = []
    hour, minute = 9, 30
    for i in range(n_bars):
        frac = i / (n_bars - 1)
        price = open_price + (close_price - open_price) * frac
        bars.append(Mock(date=f"{date_str} {hour:02d}:{minute:02d}:00",
                         open=price, close=price))
        minute += 5
        if minute >= 60:
            minute -= 60
            hour += 1
    return bars


def _make_flat_days(symbol, dates, price):
    """Multiple days, price never moves — keeps UUP/TLT/RINF SMAs exactly
    flat so fast_sma == slow_sma, forcing a deterministic CASH regime
    (uup_gold requires fast < slow, strictly)."""
    bars = []
    for d in dates:
        bars.extend(_make_day_bars(symbol, d, price, price))
    return bars


class TestResetCadenceShadowBackfill:
    DATES = ["20260501", "20260504", "20260505"]   # 3 trading days (Fri, Mon, Tue)

    def _loaded(self, tmp_path):
        plugin = _make_plugin(tmp_path)
        plugin.load()
        plugin.portfolio = Mock()   # truthy, so backfill doesn't early-return
        plugin.reset_cadence_enabled = True
        plugin.reset_lookback_days = 2
        # Offline sizing needs an explicit allocation — see _deployable_capital().
        plugin.allocation_dollars = 10_000.0
        return plugin

    def _stub_bars(self, plugin, gld_day_prices):
        """gld_day_prices: list of (open, close) per day, same length as DATES.
        UUP/TLT/RINF stay perfectly flat throughout -> deterministic CASH regime."""
        gld_bars = []
        for d, (o, c) in zip(self.DATES, gld_day_prices):
            gld_bars.extend(_make_day_bars("GLD", d, o, c))
        flat = _make_flat_days("UUP", self.DATES, 28.0)

        def fake_get_bars_cached(contract, **kwargs):
            symbol = contract.symbol
            if symbol == "GLD":
                return gld_bars
            return flat   # same flat series reused for UUP/TLT/RINF

        plugin.get_bars_cached = fake_get_bars_cached

    def test_isolated_from_live_state(self, tmp_path):
        """The shadow computation must not touch the live instance's own
        signal/regime state at all — only _daily_returns and _prior_nav
        (set by the caller, _maybe_backfill_reset_cadence) may change."""
        plugin = self._loaded(tmp_path)
        self._stub_bars(plugin, [(100.0, 100.0), (101.0, 102.0), (103.0, 104.0)])

        uup_before  = plugin._uup
        tlt_before  = plugin._tlt
        rinf_before = plugin._rinf
        meta_before = plugin._gld_meta_closes
        regime_before = plugin._regime
        prior_close_before = plugin._regime_at_prior_close

        plugin._maybe_backfill_reset_cadence()

        assert plugin._uup is uup_before and len(plugin._uup.closes) == 0
        assert plugin._tlt is tlt_before and len(plugin._tlt.closes) == 0
        assert plugin._rinf is rinf_before and len(plugin._rinf.closes) == 0
        assert plugin._gld_meta_closes is meta_before and len(meta_before) == 0
        assert plugin._regime == regime_before == REGIME_UNKNOWN
        assert plugin._regime_at_prior_close == prior_close_before == REGIME_UNKNOWN

    def test_reconstructs_expected_overnight_returns(self, tmp_path):
        """UUP/TLT/RINF flat -> regime stays CASH throughout -> intraday leg
        is never held, so each day's return is exactly the overnight leg
        (today's open vs yesterday's close), independent of that day's own
        intraday move."""
        plugin = self._loaded(tmp_path)
        # day1: 100 -> 100 (warm-up only, produces no return)
        # day2: open 101 (overnight +1% from day1 close 100), close 102 (ignored, CASH)
        # day3: open 103 (overnight from day2 close 102), close 104 (ignored, CASH)
        self._stub_bars(plugin, [(100.0, 100.0), (101.0, 102.0), (103.0, 104.0)])

        returns, ok = plugin._compute_reset_cadence_backfill(2)

        assert ok is True
        assert len(returns) == 2
        assert returns[0] == pytest.approx(101.0 / 100.0 - 1.0)
        assert returns[1] == pytest.approx(103.0 / 102.0 - 1.0)

    def test_maybe_backfill_seeds_daily_returns_and_prior_nav(self, tmp_path):
        plugin = self._loaded(tmp_path)
        self._stub_bars(plugin, [(100.0, 100.0), (101.0, 102.0), (103.0, 104.0)])
        plugin.holdings.add_cash(5000.0)

        plugin._maybe_backfill_reset_cadence()

        assert len(plugin._daily_returns) == 2
        # Seeded from the REAL current NAV (cash + signed shares * price),
        # not anything derived from the shadow computation.
        assert plugin._prior_nav == pytest.approx(plugin._current_nav())
        assert plugin._prior_nav == pytest.approx(5000.0)

    def test_skips_when_disabled(self, tmp_path):
        plugin = self._loaded(tmp_path)
        plugin.reset_cadence_enabled = False
        called = []
        plugin.get_bars_cached = lambda *a, **k: called.append(1) or []

        plugin._maybe_backfill_reset_cadence()

        assert called == []
        assert len(plugin._daily_returns) == 0

    def test_skips_when_daily_returns_already_present(self, tmp_path):
        """A restart with real (or previously backfilled) history already in
        _daily_returns must not be clobbered by a fresh shadow reconstruction."""
        plugin = self._loaded(tmp_path)
        plugin._daily_returns.append(0.0123)
        called = []
        plugin.get_bars_cached = lambda *a, **k: called.append(1) or []

        plugin._maybe_backfill_reset_cadence()

        assert called == []
        assert list(plugin._daily_returns) == [0.0123]

    def test_no_historical_data_returns_not_ok(self, tmp_path):
        plugin = self._loaded(tmp_path)
        plugin.get_bars_cached = lambda *a, **k: []

        returns, ok = plugin._compute_reset_cadence_backfill(2)

        assert ok is False
        assert returns == []

    def test_fewer_days_available_still_ok(self, tmp_path):
        """Only 1 reconstructable day when 2 were requested (e.g. near a
        data-availability boundary) — partial result, not a failure; the
        live tracker fills in the rest from real trading days."""
        plugin = self._loaded(tmp_path)
        self.DATES = ["20260501", "20260504"]   # only 2 days -> 1 return
        self._stub_bars(plugin, [(100.0, 100.0), (101.0, 102.0)])

        returns, ok = plugin._compute_reset_cadence_backfill(2)

        assert ok is True
        assert len(returns) == 1

    def test_no_portfolio_returns_not_ok(self, tmp_path):
        plugin = _make_plugin(tmp_path)
        plugin.load()
        plugin.portfolio = None

        returns, ok = plugin._compute_reset_cadence_backfill(2)

        assert ok is False
        assert returns == []


# ---------------------------------------------------------------------------
# Reset-cadence overlay — whatIf short-selling capability check
# ---------------------------------------------------------------------------

class TestShortSellingCapabilityCheck:
    def _loaded(self, tmp_path):
        plugin = _make_plugin(tmp_path)
        plugin.load()
        plugin.reset_cadence_enabled = True
        plugin._gld_price = 100.0
        # Offline sizing needs an explicit allocation — see _deployable_capital().
        plugin.allocation_dollars = 10_000.0
        return plugin

    def test_permitted_result_cached(self, tmp_path):
        plugin = self._loaded(tmp_path)
        plugin.portfolio = Mock()
        plugin.portfolio.check_short_selling_permitted.return_value = {
            "permitted": True, "reject_reason": "", "raw": {},
        }

        plugin._maybe_check_short_selling_capability()

        assert plugin._short_selling_permitted is True

    def test_not_permitted_result_cached_and_alerts(self, tmp_path):
        from ib.message_bus import MessageBus

        bus = MessageBus()
        received = []
        bus.subscribe("alerts", received.append, subscriber="test")
        plugin = _make_plugin(tmp_path, message_bus=bus)
        plugin.load()
        plugin.reset_cadence_enabled = True
        plugin._gld_price = 100.0
        plugin.portfolio = Mock()
        plugin.portfolio.check_short_selling_permitted.return_value = {
            "permitted": False,
            "reject_reason": "Short sale not allowed for this account type",
            "raw": {},
        }

        plugin._maybe_check_short_selling_capability()

        assert plugin._short_selling_permitted is False
        kinds = [m.payload["kind"] for m in received]
        assert kinds == ["short_selling_not_permitted"]

    def test_only_checked_once(self, tmp_path):
        plugin = self._loaded(tmp_path)
        plugin._short_selling_permitted = True   # already checked
        plugin.portfolio = Mock()

        plugin._maybe_check_short_selling_capability()

        plugin.portfolio.check_short_selling_permitted.assert_not_called()

    def test_skips_when_disabled(self, tmp_path):
        plugin = self._loaded(tmp_path)
        plugin.reset_cadence_enabled = False
        plugin.portfolio = Mock()

        plugin._maybe_check_short_selling_capability()

        plugin.portfolio.check_short_selling_permitted.assert_not_called()
        assert plugin._short_selling_permitted is None

    def test_sizes_check_off_real_allocation(self, tmp_path):
        """The probe order size should reflect the actual target short size,
        not an arbitrary token quantity — margin availability can depend on
        size."""
        plugin = self._loaded(tmp_path)
        plugin.allocation_dollars = 0.0          # uncapped: size follows NAV
        plugin.holdings.add_cash(10_000.0)       # ...and this is the NAV
        plugin._gld_price = 250.0   # -> 40 target shares
        plugin.portfolio = Mock()
        plugin.portfolio.check_short_selling_permitted.return_value = {
            "permitted": True, "reject_reason": "", "raw": {},
        }

        plugin._maybe_check_short_selling_capability()

        _, kwargs_or_args = plugin.portfolio.check_short_selling_permitted.call_args, None
        args = plugin.portfolio.check_short_selling_permitted.call_args.args
        assert args[1] == 40


# ---------------------------------------------------------------------------
# Reset-cadence overlay — GLL fallback (when shorting isn't permitted)
# ---------------------------------------------------------------------------

class TestResetCadenceGllFallback:
    def _loaded(self, tmp_path):
        plugin = _make_plugin(tmp_path)
        plugin.load()
        plugin.reset_cadence_enabled = True
        plugin._gld_price = 100.0
        plugin._gll_price = 20.0
        plugin.allocation_dollars = 1000.0   # -> 5 GLL shares at half notional
        plugin._short_selling_permitted = False   # confirmed: cannot short
        return plugin

    def test_close_buys_gll_instead_of_shorting(self, tmp_path):
        plugin = self._loaded(tmp_path)
        plugin._reset_cooldown_remaining = 5
        gll_buys = []
        plugin._place_gll_buy = lambda shares, reason: gll_buys.append(shares)
        shorts = []
        plugin._place_moc_short = lambda shares, reason: shorts.append(shares)

        plugin._on_market_close(datetime(2026, 5, 15, 15, 45))

        assert shorts == []
        assert gll_buys == [25]   # 0.5 * 1000 / 20

    def test_close_sells_existing_long_before_hedging(self, tmp_path):
        plugin = self._loaded(tmp_path)
        plugin.holdings.add_position("GLD", 7, 100.0)
        plugin._reset_cooldown_remaining = 5
        sells = []
        plugin._emit_sell = lambda qty, reason: sells.append(qty)
        gll_buys = []
        plugin._place_gll_buy = lambda shares, reason: gll_buys.append(shares)

        plugin._on_market_close(datetime(2026, 5, 15, 15, 45))

        assert sells == [7]
        assert gll_buys == [25]

    def test_open_sells_gll_hedge_and_decrements_cooldown(self, tmp_path):
        plugin = self._loaded(tmp_path)
        plugin.holdings.add_position("GLL", 5, 20.0)
        plugin._holding_gll = True
        plugin._reset_cooldown_remaining = 5
        gll_sells = []
        plugin._place_gll_sell = lambda shares, reason: gll_sells.append(shares)

        plugin._on_market_open(datetime(2026, 5, 15, 9, 30))

        assert gll_sells == [5]
        assert plugin._reset_cooldown_remaining == 4

    def test_open_skips_gll_sell_when_not_holding(self, tmp_path):
        plugin = self._loaded(tmp_path)
        plugin._holding_gll = False
        plugin._short_gld = False
        plugin._reset_cooldown_remaining = 3
        gll_sells = []
        plugin._place_gll_sell = lambda shares, reason: gll_sells.append(shares)

        plugin._on_market_open(datetime(2026, 5, 15, 9, 30))

        assert gll_sells == []
        assert plugin._reset_cooldown_remaining == 2

    def test_gll_open_fill_sets_holding_flag(self, tmp_path):
        plugin = _make_plugin(tmp_path)
        plugin.load()
        plugin.holdings.add_cash(10_000.0)
        plugin._pending_order_actions[10] = "GLL_OPEN"

        plugin.on_order_fill(Mock(order_id=10, filled_quantity=5, avg_fill_price=20.0))

        pos = plugin.holdings.get_position("GLL")
        assert pos is not None and pos.quantity == 5
        assert plugin.holdings.current_cash == pytest.approx(10_000 - 5 * 20.0)
        assert plugin._holding_gll is True

    def test_gll_close_fill_clears_holding_flag(self, tmp_path):
        plugin = _make_plugin(tmp_path)
        plugin.load()
        plugin.holdings.add_position("GLL", 5, 20.0)
        plugin.holdings.add_cash(100.0)
        plugin._holding_gll = True
        plugin._pending_order_actions[11] = "GLL_CLOSE"

        plugin.on_order_fill(Mock(order_id=11, filled_quantity=5, avg_fill_price=21.0))

        pos = plugin.holdings.get_position("GLL")
        assert pos is None or pos.quantity == 0
        assert plugin._holding_gll is False

    def test_gll_subscribed_only_when_reset_cadence_enabled(self, tmp_path):
        plugin = _make_plugin(tmp_path)
        plugin.load()
        plugin.portfolio = Mock()
        subscribed_symbols = []

        def fake_subscribe(contract, on_bar, on_live_bar, **kwargs):
            subscribed_symbols.append(contract.symbol)
            return 1
        plugin.subscribe_live_bars = fake_subscribe

        plugin.reset_cadence_enabled = False
        plugin._start_subscriptions()
        assert "GLL" not in subscribed_symbols

        subscribed_symbols.clear()
        plugin.reset_cadence_enabled = True
        plugin._start_subscriptions()
        assert "GLL" in subscribed_symbols


# ---------------------------------------------------------------------------
# trade_count accounting
# ---------------------------------------------------------------------------

class TestTradeCountOnlyCountsPlacedOrders:
    """The counters incremented at the top of each order method, before
    placement, so anything that stopped an order short still counted it. On
    2026-08-05 a dry_run engine suppressed a live MKT SELL of 26 GLD and
    trade_count still went 19 -> 20."""

    def _plugin_with_portfolio(self, tmp_path, order_id):
        plugin = _make_plugin(tmp_path)
        plugin.portfolio = Mock()
        plugin.portfolio.place_order_custom = Mock(return_value=order_id)
        plugin.register_order = Mock()
        plugin._gld_price = 380.0
        return plugin

    def test_accepted_order_counts(self, tmp_path):
        plugin = self._plugin_with_portfolio(tmp_path, order_id=42)
        plugin._place_moc_buy(26, "test")
        assert plugin._trade_count == 1
        assert plugin._last_trade_time is not None

    def test_suppressed_or_rejected_order_does_not_count(self, tmp_path):
        """place_order_custom returns None in dry_run and on rejection."""
        plugin = self._plugin_with_portfolio(tmp_path, order_id=None)
        plugin._place_moc_buy(26, "test")
        assert plugin._trade_count == 0
        assert plugin._last_trade_time is None

    def test_signal_is_still_published_when_the_order_is_suppressed(self, tmp_path):
        """The decision happened even though the trade did not — the signal
        must still go out, timestamped, or downstream loses the record."""
        plugin = self._plugin_with_portfolio(tmp_path, order_id=None)
        plugin.publish = Mock()

        plugin._place_moc_buy(26, "test")

        plugin.publish.assert_called_once()
        payload = plugin.publish.call_args[0][1]
        assert payload["action"] == "BUY"
        assert payload["timestamp"]  # decision time, not a trade time

    def test_every_order_path_counts_only_on_acceptance(self, tmp_path):
        """All six placement methods shared the same bug; pin all six."""
        calls = [
            ("_place_moc_buy",   (26, "r")),
            ("_emit_sell",       (26, "r")),
            ("_place_moc_short", (26, "r")),
            ("_place_cover_buy", (26, "r")),
            ("_place_gll_buy",   (26, "r")),
            ("_place_gll_sell",  (26, "r")),
        ]
        for name, args in calls:
            rejected = self._plugin_with_portfolio(tmp_path, order_id=None)
            getattr(rejected, name)(*args)
            assert rejected._trade_count == 0, f"{name} counted a rejected order"

            accepted = self._plugin_with_portfolio(tmp_path, order_id=7)
            getattr(accepted, name)(*args)
            assert accepted._trade_count == 1, f"{name} did not count an accepted order"

    def test_no_portfolio_still_counts(self, tmp_path):
        """No portfolio is a simulation, not a refusal — the older behaviour
        other tests rely on (trade_count as a decision-fired proxy)."""
        plugin = _make_plugin(tmp_path)
        assert plugin.portfolio is None
        plugin._gld_price = 380.0
        plugin._place_moc_buy(26, "test")
        assert plugin._trade_count == 1


# ---------------------------------------------------------------------------
# Warm-up — trading sessions, not calendar days
# ---------------------------------------------------------------------------

class TestWarmUpSessions:
    """A Monday pre-market start used to ask for the last 2 calendar days
    (Saturday..Monday), get no RTH bars back and begin with regime unknown."""

    def _plugin_with_history(self, tmp_path, dates):
        plugin = _make_plugin(tmp_path)
        plugin.portfolio = Mock()
        asked = []
        bars = {s: [] for s in ("GLD", "UUP", "TLT", "RINF")}
        for d in dates:
            bars["GLD"].extend(_make_day_bars("GLD", d, 400.0, 401.0))
            for s in ("UUP", "TLT", "RINF"):
                bars[s].extend(_make_day_bars(s, d, 28.0, 28.0))

        def fake(contract, start_dt, end_dt, **kw):
            asked.append((contract.symbol, start_dt, end_dt))
            return bars[contract.symbol]
        plugin.get_bars_cached = fake
        return plugin, asked

    def test_monday_start_finds_thursday_and_friday(self, tmp_path, monkeypatch, caplog):
        import logging
        import plugins.gld_usd_swap.plugin as mod
        plugin, asked = self._plugin_with_history(
            tmp_path, ["20260922", "20260923", "20260924", "20260925"])
        replayed = {}
        real = mod.last_sessions
        monkeypatch.setattr(mod, "last_sessions",
                            lambda b, n, anchor: replayed.update(real(b, n, anchor)) or dict(replayed))
        with caplog.at_level(logging.WARNING):
            plugin._warm_up_from_history()
        # asked far enough back to span a weekend plus holidays
        assert all((e - s).days >= mod.WARMUP_LOOKBACK_DAYS for _, s, e in asked)
        # replayed exactly Thursday and Friday, for every symbol
        for sym in ("GLD", "UUP", "TLT", "RINF"):
            assert {b.date[:8] for b in replayed[sym]} == {"20260924", "20260925"}
            assert len(replayed[sym]) == 2 * 76
        assert "no historical data" not in caplog.text
        assert len(plugin._uup.closes) > 0

    def test_only_the_last_two_sessions_are_replayed(self):
        from plugins.gld_usd_swap.plugin import last_sessions
        days = ["20260921", "20260922", "20260923", "20260924", "20260925"]
        bars = {"GLD": [b for d in days for b in _make_day_bars("GLD", d, 1, 1)],
                "UUP": [b for d in days[1:] for b in _make_day_bars("UUP", d, 1, 1)]}
        out = last_sessions(bars, 2, anchor="GLD")
        kept = {b.date[:8] for b in out["GLD"]}
        assert kept == {"20260924", "20260925"}
        assert {b.date[:8] for b in out["UUP"]} == {"20260924", "20260925"}

    def test_anchor_missing_falls_back_to_all_symbols(self):
        from plugins.gld_usd_swap.plugin import last_sessions
        bars = {"GLD": [], "UUP": _make_day_bars("UUP", "20260924", 1, 1)
                + _make_day_bars("UUP", "20260925", 1, 1)}
        out = last_sessions(bars, 1, anchor="GLD")
        assert {b.date[:8] for b in out["UUP"]} == {"20260925"}


# ---------------------------------------------------------------------------
# One push per completed bar — IB re-delivers every bar many times
# ---------------------------------------------------------------------------

def _bar_at(hhmm, close, day="20261124"):
    return Mock(date=f"{day} {hhmm}:00 US/Eastern", close=close, open=close)


def _times(start="10:00", n=25):
    h, m = map(int, start.split(":"))
    out = []
    for _ in range(n):
        out.append(f"{h:02d}:{m:02d}")
        m += 5
        if m >= 60:
            h, m = h + 1, m - 60
    return out


class TestOneBarPerBar:
    """historicalDataUpdate re-sends the forming bar every few seconds, and
    every resubscription replays the day's bars. Live, each delivery was
    pushed as a bar, so the 5/20-bar SMAs spanned ~25 s / 100 s of quotes:
    UUP's fast and slow SMAs were identical at 35 of 35 closes and the
    regime never left cash. These pin one push per completed bar."""

    def _deliver(self, plugin, symbol, times, closes, updates_per_bar=1, is_live=True):
        for t, c in zip(times, closes):
            for _ in range(updates_per_bar):
                plugin._on_bar(symbol, _bar_at(t, c), is_live=is_live)

    def test_forming_bar_updates_push_once_with_final_close(self, tmp_path):
        plugin = _make_plugin(tmp_path)
        for c in (29.60, 29.61, 29.62):                 # three updates, one bar
            plugin._on_bar("UUP", _bar_at("10:00", c), is_live=True)
        assert len(plugin._uup.closes) == 0             # still forming
        plugin._on_bar("UUP", _bar_at("10:05", 29.63), is_live=True)
        assert list(plugin._uup.closes) == [29.62]      # once, its last close

    def test_repeated_updates_match_one_push_per_bar(self, tmp_path):
        from plugins.gld_usd_swap.plugin import _InstrumentState, _INIT_DERIV_UUP
        plugin = _make_plugin(tmp_path)
        times = _times(n=26)
        closes = [29.70 - 0.004 * i for i in range(26)]
        self._deliver(plugin, "UUP", times, closes, updates_per_bar=30)

        ref = _InstrumentState(_INIT_DERIV_UUP)
        for c in closes[:-1]:                           # last bar still forming
            ref.push(c, plugin.vol_window, plugin.derivative_percentile,
                     plugin.fast_bars, plugin.slow_bars)
        assert list(plugin._uup.closes) == list(ref.closes)
        assert plugin._uup.fast_sma == ref.fast_sma
        assert plugin._uup.slow_sma == ref.slow_sma

    def test_falling_usd_votes_gold_despite_flat_quotes(self, tmp_path):
        """The live failure: USD weakening bar over bar, but each bar's
        updates repeat one midpoint. Per-update pushes tie fast and slow
        (→ cash); per-bar pushes see the trend."""
        plugin = _make_plugin(tmp_path)
        times = _times(n=26)
        self._deliver(plugin, "UUP", times,
                      [29.70 - 0.005 * i for i in range(26)], updates_per_bar=30)
        self._deliver(plugin, "TLT", times,
                      [80.00 + 0.02 * i for i in range(26)], updates_per_bar=30)
        assert plugin._uup.fast_sma < plugin._uup.slow_sma
        plugin._recompute_regime()
        assert plugin._regime == REGIME_GOLD

    def test_backfill_replay_after_reconnect_is_not_recounted(self, tmp_path):
        plugin = _make_plugin(tmp_path)
        times = _times(n=25)
        closes = [29.70 - 0.004 * i for i in range(25)]
        self._deliver(plugin, "UUP", times, closes, updates_per_bar=5)
        before = list(plugin._uup.closes)
        sma = (plugin._uup.fast_sma, plugin._uup.slow_sma)

        # nightly Gateway restart → resubscribe → the whole day replayed
        self._deliver(plugin, "UUP", times, closes, is_live=False)
        assert list(plugin._uup.closes) == before
        assert (plugin._uup.fast_sma, plugin._uup.slow_sma) == sma

    def test_close_decision_sees_signal_bars_completed_by_gld(self, tmp_path):
        """At 15:45:05 GLD's 15:45 bar fires the close decision, usually
        before UUP's 15:45 bar exists. UUP's 15:40 bar is complete by then
        and must already be in the SMA the decision reads."""
        plugin = _make_plugin(tmp_path)
        seen = []
        plugin._handle_session_event = lambda ts: seen.append(
            (ts.strftime("%H:%M"), plugin._uup.closes[-1] if plugin._uup.closes else None))
        plugin._on_bar("UUP", _bar_at("15:35", 29.60), is_live=True)
        plugin._on_bar("UUP", _bar_at("15:40", 29.61), is_live=True)
        plugin._on_bar("UUP", _bar_at("15:40", 29.65), is_live=True)   # final 15:40 close
        plugin._on_bar("GLD", _bar_at("15:45", 325.0), is_live=True)
        assert seen == [("15:45", 29.65)]

    def test_unparseable_bar_updates_price_only(self, tmp_path):
        plugin = _make_plugin(tmp_path)
        plugin._on_bar("UUP", _bar_at("10:00", 29.60), is_live=True)
        plugin._on_bar("UUP", Mock(date="garbage", close=29.99), is_live=True)
        plugin._on_bar("UUP", _bar_at("10:05", 29.61), is_live=True)
        assert list(plugin._uup.closes) == [29.60]
        assert plugin._uup.price == 29.61

    def test_gld_meta_counts_bars_not_updates(self, tmp_path):
        plugin = _make_plugin(tmp_path)
        self._deliver(plugin, "GLD", _times(n=4), [325.0, 325.5, 326.0, 326.5],
                      updates_per_bar=10)
        assert list(plugin._gld_meta_closes) == [325.0, 325.5, 326.0]
        assert plugin._gld_price == 326.5

    def test_warm_up_bars_are_not_recounted_by_subscription_backfill(self, tmp_path):
        plugin = _make_plugin(tmp_path)
        plugin.portfolio = Mock()
        day = {s: _make_day_bars(s, d, p, p + 1) for s, d, p in
               (("GLD", "20260925", 400.0), ("UUP", "20260925", 28.0),
                ("TLT", "20260925", 80.0), ("RINF", "20260925", 32.0))}
        plugin.get_bars_cached = lambda contract, start_dt, end_dt, **kw: day[contract.symbol]
        plugin._warm_up_from_history()
        n = len(plugin._uup.closes)
        assert n == 75                                  # 76 bars, last still forming
        for b in day["UUP"]:                            # subscription replays the day
            plugin._on_bar("UUP", b, is_live=False)
        assert len(plugin._uup.closes) == n


# ---------------------------------------------------------------------------
# Reset-cadence: one full pause cycle, end to end
# ---------------------------------------------------------------------------
#
# The tests above check each step with the order placers stubbed out. These
# drive a whole pause through the path the live engine uses: 09:30 / 15:45
# GLD bars into _on_bar, real order construction, a broker that numbers and
# records every order, fills back through on_order_fill, and the holdings
# ledger in between. Nothing in this path has run against IB — not live
# (overlay disabled) and not on paper (trigger never fired).

_CYCLE_DAYS = ["20261201", "20261202", "20261203", "20261204",
               "20261207", "20261208", "20261209", "20261210"]


def _cycle_plugin(tmp_path, monkeypatch, permitted, backfill=([], False)):
    """A started plugin with the overlay on: 3-day lookback, 3-day pause,
    -8% trigger, $10,000 cash. `permitted` is what the broker's whatIf check
    answers; `backfill` is what the history reconstruction returns."""
    import plugins.gld_usd_swap.plugin as mod
    monkeypatch.setattr(mod, "fetch_market_calendar", lambda *a, **k: None)

    orders = []

    def place(contract, order, decision_price=None):
        oid = 500 + len(orders)
        orders.append({"oid": oid, "symbol": contract.symbol,
                       "action": order.action, "type": order.orderType,
                       "qty": int(order.totalQuantity),
                       "tag": order.orderRef.split(":")[3]})
        return oid

    broker = Mock(positions=[])
    broker.place_order_custom.side_effect = place
    broker.check_short_selling_permitted.side_effect = lambda c, n: {
        "permitted": permitted, "raw": {},
        "reject_reason": None if permitted else "cash account"}
    broker.orders = orders

    plugin = _make_plugin(tmp_path)
    plugin.load()
    if not plugin.load_state():                      # first start: configure
        plugin.reset_cadence_enabled = True
        plugin.reset_lookback_days = 3
        plugin.reset_cooldown_days = 3
        plugin.reset_threshold = -0.08
        plugin.allocation_dollars = 10_000.0
        plugin._daily_returns = deque(maxlen=3)
        plugin.holdings.add_cash(10_000.0)
        plugin.save_holdings()
    plugin.portfolio = broker
    plugin.get_bars_cached = lambda *a, **k: []
    plugin._resync_from_broker = lambda: None
    plugin._compute_reset_cadence_backfill = lambda n: backfill
    plugin.start()
    return plugin, broker


def _session(plugin, broker, day, hhmm, gld, gll=None, fills=True):
    """Deliver one decision bar (GLL's first, as its own feed would) with the
    wall clock 5 s into it, then fill every order it produced at the bar's
    price. Returns those orders."""
    plugin._now_ny = lambda: datetime.strptime(
        f"{day} {hhmm}:05", "%Y%m%d %H:%M:%S").replace(tzinfo=ZoneInfo("America/New_York"))
    if gll is not None:
        plugin._on_bar("GLL", _bar_at(hhmm, gll, day), is_live=True)
    n = len(broker.orders)
    plugin._on_bar("GLD", _bar_at(hhmm, gld, day), is_live=True)
    new = broker.orders[n:]
    if fills:
        for o in new:
            px = gld if o["symbol"] == "GLD" else gll
            plugin.on_order_fill(Mock(order_id=o["oid"], filled_quantity=o["qty"],
                                      avg_fill_price=px))
    return [(o["symbol"], o["action"], o["type"], o["qty"], o["tag"]) for o in new]


def _gld(plugin):
    return plugin._current_gld_shares_signed()


class TestResetCadencePauseCycle:
    """Buy, drawdown, trigger, short through zero, three paused days of
    cover-at-open / re-short-at-close, pause ends, back to buying long."""

    def _run_until_trigger(self, plugin, broker, gll=None, before_trigger=None):
        d = _CYCLE_DAYS
        assert _session(plugin, broker, d[0], "15:45", 100.0, gll) == [
            ("GLD", "BUY", "MOC", 100, "BUY")]
        # Three closes down: -4.0%, -3.1%, -3.2% → trailing -10% < -8%.
        for day, px_open, px_close in ((d[1], 97.0, 96.0), (d[2], 95.0, 93.0)):
            assert _session(plugin, broker, day, "09:30", px_open, gll) == []   # holds
            assert _session(plugin, broker, day, "15:45", px_close, gll) == []  # rolls
        assert _session(plugin, broker, d[3], "09:30", 92.0, gll) == []
        assert plugin._reset_cooldown_remaining == 0
        if before_trigger:
            before_trigger()
        return _session(plugin, broker, d[3], "15:45", 90.0, gll)

    def test_short_cycle(self, tmp_path, monkeypatch):
        plugin, broker = _cycle_plugin(tmp_path, monkeypatch, permitted=True)
        assert plugin._short_selling_permitted is True       # whatIf ran at start
        d = _CYCLE_DAYS

        # Trigger evening: ONE order closes the 100 long and opens a 100 short.
        assert self._run_until_trigger(plugin, broker) == [
            ("GLD", "SELL", "MOC", 200, "SHORT_OPEN")]
        assert plugin._reset_cooldown_remaining == 3
        assert _gld(plugin) == -100 and plugin._short_gld and not plugin._holding_gld
        assert plugin._current_nav() == pytest.approx(9_000.0)

        # Paused days: cover at the open, re-short sized off NAV at the close.
        expect = [
            (d[4], 91.0, 92.0, 100, 96, 2),   # 8,900 / 92 → 96
            (d[5], 93.0, 94.0,  96, 93, 1),   # 8,804 / 94 → 93
        ]
        for day, px_open, px_close, cover, short, left in expect:
            assert _session(plugin, broker, day, "09:30", px_open) == [
                ("GLD", "BUY", "MKT", cover, "SHORT_COVER")]
            assert _gld(plugin) == 0 and not plugin._short_gld
            assert plugin._reset_cooldown_remaining == left
            assert _session(plugin, broker, day, "15:45", px_close) == [
                ("GLD", "SELL", "MOC", short, "SHORT_OPEN")]
            assert _gld(plugin) == -short
            assert len(plugin._daily_returns) == 0           # frozen while paused

        # Last paused open: cover, and the pause is over.
        assert _session(plugin, broker, d[6], "09:30", 95.0) == [
            ("GLD", "BUY", "MKT", 93, "SHORT_COVER")]
        assert plugin._reset_cooldown_remaining == 0
        assert plugin.holdings.current_cash == pytest.approx(8_711.0)

        # First normal close: long again, and the trigger window starts fresh.
        assert _session(plugin, broker, d[6], "15:45", 96.0) == [
            ("GLD", "BUY", "MOC", 90, "BUY")]
        assert _gld(plugin) == 90 and plugin._holding_gld and not plugin._short_gld
        assert len(plugin._daily_returns) == 1
        assert _session(plugin, broker, d[7], "09:30", 97.0) == []
        # Every order in the cycle went through the broker exactly once.
        assert len(broker.orders) == 8

    def test_gll_fallback_cycle(self, tmp_path, monkeypatch):
        """The live account has never been asked whether it can short
        (short_selling_permitted is null there). A refusal must route the
        pause through GLL at half notional, never a GLD short."""
        plugin, broker = _cycle_plugin(tmp_path, monkeypatch, permitted=False)
        assert plugin._short_selling_permitted is False
        d = _CYCLE_DAYS

        # Trigger evening: sell the long, buy GLL for half of NAV (9,000/2/30).
        assert self._run_until_trigger(plugin, broker, gll=30.0) == [
            ("GLD", "SELL", "MKT", 100, "SELL"),
            ("GLL", "BUY", "MOC", 150, "GLL_OPEN")]
        assert _gld(plugin) == 0 and plugin._holding_gll
        for day, left in ((d[4], 2), (d[5], 1), (d[6], 0)):
            assert _session(plugin, broker, day, "09:30", 91.0, gll=30.0) == [
                ("GLL", "SELL", "MKT", 150, "GLL_CLOSE")]
            assert not plugin._holding_gll
            assert plugin._reset_cooldown_remaining == left
            if left:
                assert _session(plugin, broker, day, "15:45", 91.0, gll=30.0) == [
                    ("GLL", "BUY", "MOC", 150, "GLL_OPEN")]
        assert not any(o["symbol"] == "GLD" and o["tag"] == "SHORT_OPEN"
                       for o in broker.orders)
        assert _session(plugin, broker, d[6], "15:45", 90.0, gll=30.0) == [
            ("GLD", "BUY", "MOC", 100, "BUY")]

    @pytest.mark.xfail(strict=True, reason=(
        "BUG: with no GLL price the hedge sizes to 0 shares and the skip is "
        "logged only when gll_price > 0 — the GLD long is sold, the trigger "
        "alert promises a GLL hedge, and nothing says none was placed"))
    def test_gll_hedge_without_a_price_is_not_silent(self, tmp_path, monkeypatch, caplog):
        import logging
        plugin, broker = _cycle_plugin(tmp_path, monkeypatch, permitted=False)
        caplog.set_level(logging.WARNING)
        placed = self._run_until_trigger(plugin, broker, gll=None,      # GLL feed dead
                                         before_trigger=caplog.clear)
        assert placed == [("GLD", "SELL", "MKT", 100, "SELL")]          # long sold anyway
        assert plugin._reset_cooldown_remaining == 3                    # paused, unhedged
        # The trigger alert announces "(1/2 GLL fallback)", so a hedge is
        # promised; nothing then says it was never placed. The skip message
        # exists, but only for a GLL price that sizes to 0 shares.
        assert "hedge skipped" in caplog.text

    def test_gll_hedge_sizes_off_a_stale_price(self, tmp_path, monkeypatch):
        """Documents current behaviour: the hedge is sized from whatever GLL
        price arrived last, however old. Paper saw the GLL feed deliver
        nothing for whole sessions."""
        plugin, broker = _cycle_plugin(tmp_path, monkeypatch, permitted=False)
        plugin._on_bar("GLL", _bar_at("15:40", 60.0, _CYCLE_DAYS[0]), is_live=True)  # last print
        placed = self._run_until_trigger(plugin, broker, gll=None)           # feed dead since
        assert ("GLL", "BUY", "MOC", 75, "GLL_OPEN") in placed               # 4,500 / $60

    @pytest.mark.xfail(strict=True, reason=(
        "BUG: a restart mid-pause finds the trigger window empty (cleared on "
        "trigger, frozen while paused), treats that as a fresh enable and "
        "backfills it from market history — the drawdown that caused the "
        "pause — so the first post-pause close re-triggers another pause"))
    def test_restart_mid_pause_does_not_rearm_the_trigger(self, tmp_path, monkeypatch):
        plugin, broker = _cycle_plugin(tmp_path, monkeypatch, permitted=True)
        self._run_until_trigger(plugin, broker)
        plugin.stop()

        # Engine restart the same night. History for the last 3 days is the drawdown.
        plugin, broker = _cycle_plugin(tmp_path, monkeypatch, permitted=True,
                                       backfill=([-0.05, -0.05, -0.05], True))
        assert plugin._reset_cooldown_remaining == 3 and _gld(plugin) == -100
        d = _CYCLE_DAYS
        for day in (d[4], d[5]):
            _session(plugin, broker, day, "09:30", 91.0)
            _session(plugin, broker, day, "15:45", 91.0)
        _session(plugin, broker, d[6], "09:30", 91.0)
        assert plugin._reset_cooldown_remaining == 0
        # Pause over: this close must buy long, not open a second pause.
        assert _session(plugin, broker, d[6], "15:45", 91.0)[0][4] == "BUY"


# ---------------------------------------------------------------------------
# Trading calendar — the daily refresh must not wait on IB's reader thread
# ---------------------------------------------------------------------------

_NY = ZoneInfo("America/New_York")

# Thanksgiving week 2026: the Friday closes at 13:00.
_BLACK_FRIDAY_HOURS = (
    "20261127:0930-20261127:1300;"
    "20261128:CLOSED;"
    "20261129:CLOSED;"
    "20261130:0930-20261130:1600"
)


def _gld_details(hours=_BLACK_FRIDAY_HOURS):
    from types import SimpleNamespace
    return SimpleNamespace(
        tradingHours=hours, liquidHours=hours, timeZoneId="US/Eastern",
        contract=SimpleNamespace(symbol="GLD", exchange="ARCA",
                                 secType="STK", conId=51529211))


class _ReaderThreadPortfolio:
    """IB's reader thread both calls _on_bar and delivers contractDetailsEnd,
    so a request made inside _on_bar can only be answered after _on_bar
    returns. Replies queue here until the test, playing the reader thread,
    calls deliver()."""

    def __init__(self):
        self.pending = []

    def request_contract_details(self, contract, on_details=None, on_end=None):
        self.pending.append(on_end)
        return 1

    def deliver(self, timeout=2.0):
        import time as _time
        deadline = _time.monotonic() + timeout
        while not self.pending and _time.monotonic() < deadline:
            _time.sleep(0.01)
        while self.pending:
            self.pending.pop(0)([_gld_details()])


def _wait_for(cond, timeout=2.0):
    import time as _time
    deadline = _time.monotonic() + timeout
    while not cond() and _time.monotonic() < deadline:
        _time.sleep(0.01)
    return cond()


class TestCalendarRefresh:
    """Every daily refresh from 2026-09-21 to 11-29 timed out (36 of 36):
    it blocked IB's reader thread waiting for a reply only that thread could
    deliver. On the 11-27 13:00 early close the 12:45 decision never ran and
    the plugin sat flat through the weekend."""

    def _plugin(self, tmp_path, monkeypatch, now, portfolio=None):
        plugin = _make_plugin(tmp_path)
        plugin.portfolio = portfolio if portfolio is not None else Mock()
        plugin._now_ny = lambda: now
        alerts = []
        plugin._alert = lambda kind, msg, **kw: alerts.append((kind, msg))
        return plugin, alerts

    def test_bar_path_refresh_returns_before_ib_answers(self, tmp_path, monkeypatch):
        import time as _time
        from datetime import date
        pf = _ReaderThreadPortfolio()
        plugin, alerts = self._plugin(
            tmp_path, monkeypatch, datetime(2026, 11, 27, 0, 0, 5, tzinfo=_NY), pf)

        t0 = _time.monotonic()
        plugin._on_bar("UUP", _bar_at("09:30", 29.6, day="20261127"), is_live=True)
        assert _time.monotonic() - t0 < 1.0     # did not wait for the reply

        pf.deliver()                            # the reader thread is free again
        assert _wait_for(lambda: plugin._calendar is not None)
        assert plugin._close_decision_hm(date(2026, 11, 27)) == (12, 45)
        assert plugin._is_close_bar(datetime(2026, 11, 27, 12, 45, tzinfo=_NY))
        assert not plugin._is_close_bar(datetime(2026, 11, 27, 15, 45, tzinfo=_NY))
        assert alerts == []

    def test_refresh_runs_once_per_day(self, tmp_path, monkeypatch):
        pf = _ReaderThreadPortfolio()
        plugin, _ = self._plugin(
            tmp_path, monkeypatch, datetime(2026, 11, 27, 9, 30, tzinfo=_NY), pf)
        for hhmm in ("09:30", "09:35", "09:40"):
            plugin._on_bar("UUP", _bar_at(hhmm, 29.6, day="20261127"), is_live=True)
        pf.deliver()
        assert _wait_for(lambda: plugin._calendar is not None)
        assert pf.pending == []

    def test_unavailable_on_an_uncovered_weekday_alerts(self, tmp_path, monkeypatch):
        import plugins.gld_usd_swap.plugin as mod
        monkeypatch.setattr(mod, "fetch_market_calendar", lambda *a, **k: None)
        plugin, alerts = self._plugin(
            tmp_path, monkeypatch, datetime(2026, 11, 27, 0, 0, 5, tzinfo=_NY))
        plugin._refresh_calendar()
        assert [k for k, _ in alerts] == ["calendar_unavailable"]

    def test_unavailable_but_earlier_schedule_covers_today_is_quiet(
            self, tmp_path, monkeypatch):
        from datetime import date
        import plugins.gld_usd_swap.plugin as mod
        from ib.market_calendar import MarketCalendar
        monkeypatch.setattr(mod, "fetch_market_calendar", lambda *a, **k: None)
        plugin, alerts = self._plugin(
            tmp_path, monkeypatch, datetime(2026, 11, 27, 0, 0, 5, tzinfo=_NY))
        plugin._calendar = MarketCalendar.from_contract_details(_gld_details())
        plugin._refresh_calendar()
        assert alerts == []
        assert plugin._close_decision_hm(date(2026, 11, 27)) == (12, 45)

    def test_unavailable_on_a_weekend_does_not_alert(self, tmp_path, monkeypatch):
        import plugins.gld_usd_swap.plugin as mod
        monkeypatch.setattr(mod, "fetch_market_calendar", lambda *a, **k: None)
        plugin, alerts = self._plugin(
            tmp_path, monkeypatch, datetime(2026, 11, 28, 0, 0, 5, tzinfo=_NY))
        plugin._refresh_calendar()
        assert alerts == []


# ---------------------------------------------------------------------------
# RTH bars only — off-hours placeholder bars are not bars
# ---------------------------------------------------------------------------

def _placeholder(day, hhmm, close):
    """IB's off-hours keep-up-to-date bar: flat, volume -1."""
    return Mock(date=f"{day} {hhmm}:00 US/Eastern", close=close, open=close,
                volume=-1)


class TestRthBarsOnly:
    """Live on 2026-11-30 the warm-up replayed only Friday's half day: GLD
    placeholder bars stamped 23:50 ET on Thanksgiving made Thursday look like
    a session, so Wednesday was dropped and the GLD meta SMA never filled."""

    def test_placeholders_do_not_make_a_session(self):
        from plugins.gld_usd_swap.plugin import last_sessions
        gld = (_make_day_bars("GLD", "20261124", 1, 1)
               + _make_day_bars("GLD", "20261125", 1, 1)
               + [_placeholder("20261125", h, 1) for h in ("23:50", "23:55")]
               + [_placeholder("20261126", h, 1) for h in ("23:50", "23:55")]
               + _make_day_bars("GLD", "20261127", 1, 1, n_bars=42))
        uup = (_make_day_bars("UUP", "20261124", 1, 1)
               + _make_day_bars("UUP", "20261125", 1, 1)
               + _make_day_bars("UUP", "20261127", 1, 1, n_bars=42))
        out = last_sessions({"GLD": gld, "UUP": uup}, 2, anchor="GLD")
        assert len(out["GLD"]) == 76 + 42
        assert len(out["UUP"]) == 76 + 42
        assert {b.date[:8] for b in out["UUP"]} == {"20261125", "20261127"}
        assert all(not isinstance(b.volume, int) or b.volume >= 0
                   for b in out["GLD"])

    def test_off_hours_live_bar_neither_pushes_nor_completes(self, tmp_path):
        plugin = _make_plugin(tmp_path)
        for hhmm, c in (("15:50", 29.60), ("15:55", 29.61)):
            plugin._on_bar("UUP", _bar_at(hhmm, c, day="20261125"), is_live=True)
        assert list(plugin._uup.closes) == [29.60]       # 15:55 still forming

        plugin._on_bar("UUP", _placeholder("20261125", "23:50", 29.70), is_live=True)
        plugin._on_bar("GLD", _placeholder("20261125", "23:50", 327.0), is_live=True)
        assert list(plugin._uup.closes) == [29.60]       # nothing completed
        assert len(plugin._gld_meta_closes) == 0         # placeholder not pushed

        plugin._on_bar("UUP", _bar_at("09:30", 29.65, day="20261127"), is_live=True)
        assert list(plugin._uup.closes) == [29.60, 29.61]  # next RTH bar completes it
