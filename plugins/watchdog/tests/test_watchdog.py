"""
Unit tests for plugins/watchdog/plugin.py
"""
import json
import time
from datetime import datetime, timedelta, time as dt_time
from unittest.mock import Mock
from zoneinfo import ZoneInfo

import pytest

from plugins.watchdog.plugin import WatchdogPlugin, _NY


def _make_plugin(tmp_path, **kwargs):
    plugin = WatchdogPlugin(base_path=tmp_path / "watchdog", **kwargs)
    plugin.rth_only = False   # tests must not depend on the wall clock
    # Nor on IB: with a Mock portfolio a calendar fetch would never be
    # answered. TestExchangeCalendar turns it back on explicitly.
    plugin.calendar_symbol = ""
    return plugin


def _alerts(plugin):
    path = plugin.plugin_dir / "alerts.jsonl"
    if not path.exists():
        return []
    return [json.loads(l) for l in path.read_text().strip().splitlines()]


# ---------------------------------------------------------------------------
# Lifecycle
# ---------------------------------------------------------------------------

class TestLifecycle:
    def test_start_launches_monitor_thread(self, tmp_path):
        plugin = _make_plugin(tmp_path)
        assert plugin.start() is True
        assert plugin._monitor_thread is not None
        assert plugin._monitor_thread.is_alive()
        plugin.stop()

    def test_stop_stops_monitor_thread(self, tmp_path):
        plugin = _make_plugin(tmp_path)
        plugin.start()
        assert plugin.stop() is True
        assert plugin._monitor_thread is None

    def test_freeze_stops_resume_restarts(self, tmp_path):
        plugin = _make_plugin(tmp_path)
        plugin.start()
        assert plugin.freeze() is True
        assert plugin._monitor_thread is None
        assert plugin.resume() is True
        assert plugin._monitor_thread.is_alive()
        plugin.stop()

    def test_parameters_persist_across_restart(self, tmp_path):
        plugin = _make_plugin(tmp_path)
        plugin.start()
        plugin.handle_request("set_parameter",
                              {"key": "bar_staleness_seconds", "value": 900})
        plugin.stop()

        plugin2 = _make_plugin(tmp_path)
        plugin2.start()
        assert plugin2.bar_staleness_seconds == 900.0
        plugin2.stop()


# ---------------------------------------------------------------------------
# RTH detection
# ---------------------------------------------------------------------------

class TestInRth:
    def test_weekday_midday_is_rth(self, tmp_path):
        plugin = _make_plugin(tmp_path)
        # Wed 2026-05-13 12:00 New York
        assert plugin._in_rth(datetime(2026, 5, 13, 12, 0, tzinfo=_NY)) is True

    def test_weekday_before_open_is_not_rth(self, tmp_path):
        plugin = _make_plugin(tmp_path)
        assert plugin._in_rth(datetime(2026, 5, 13, 9, 29, tzinfo=_NY)) is False

    def test_weekday_after_close_is_not_rth(self, tmp_path):
        plugin = _make_plugin(tmp_path)
        assert plugin._in_rth(datetime(2026, 5, 13, 16, 0, tzinfo=_NY)) is False

    def test_weekend_is_not_rth(self, tmp_path):
        plugin = _make_plugin(tmp_path)
        # Sat 2026-05-16
        assert plugin._in_rth(datetime(2026, 5, 16, 12, 0, tzinfo=_NY)) is False


# ---------------------------------------------------------------------------
# Feed staleness
# ---------------------------------------------------------------------------

class TestFeedStaleness:
    def _portfolio(self, feeds):
        p = Mock()
        p.connected = True
        p.keep_up_to_date_feeds.return_value = feeds
        p.pending_orders = []
        return p

    def test_stale_feed_raises_alert(self, tmp_path):
        plugin = _make_plugin(tmp_path)
        plugin.portfolio = self._portfolio(
            [{"req_id": 7, "symbol": "GLD", "seconds_since_last_bar": 1000}]
        )
        stale = plugin._check_feed_staleness()
        assert len(stale) == 1
        alerts = _alerts(plugin)
        assert len(alerts) == 1
        assert alerts[0]["payload"]["kind"] == "stale_feed"
        assert alerts[0]["payload"]["symbol"] == "GLD"

    def test_stale_feed_alerts_once(self, tmp_path):
        plugin = _make_plugin(tmp_path)
        plugin.portfolio = self._portfolio(
            [{"req_id": 7, "symbol": "GLD", "seconds_since_last_bar": 1000}]
        )
        plugin._check_feed_staleness()
        plugin._check_feed_staleness()
        assert len(_alerts(plugin)) == 1

    def test_recovered_feed_can_alert_again(self, tmp_path):
        plugin = _make_plugin(tmp_path)
        stale = [{"req_id": 7, "symbol": "GLD", "seconds_since_last_bar": 1000}]
        fresh = [{"req_id": 7, "symbol": "GLD", "seconds_since_last_bar": 5}]
        plugin.portfolio = self._portfolio(stale)
        plugin._check_feed_staleness()
        plugin.portfolio = self._portfolio(fresh)
        plugin._check_feed_staleness()          # recovers, clears dedupe
        plugin.portfolio = self._portfolio(stale)
        plugin._check_feed_staleness()          # goes stale again
        assert len(_alerts(plugin)) == 2

    def test_fresh_feed_no_alert(self, tmp_path):
        plugin = _make_plugin(tmp_path)
        plugin.portfolio = self._portfolio(
            [{"req_id": 7, "symbol": "GLD", "seconds_since_last_bar": 30}]
        )
        assert plugin._check_feed_staleness() == []
        assert _alerts(plugin) == []

    def test_disconnected_portfolio_skipped(self, tmp_path):
        plugin = _make_plugin(tmp_path)
        p = self._portfolio(
            [{"req_id": 7, "symbol": "GLD", "seconds_since_last_bar": 1000}]
        )
        p.connected = False
        plugin.portfolio = p
        assert plugin._check_feed_staleness() == []
        assert _alerts(plugin) == []

    def test_outside_rth_skipped_when_rth_only(self, tmp_path):
        plugin = _make_plugin(tmp_path)
        plugin.rth_only = True
        plugin._in_rth = lambda now=None: False
        plugin.portfolio = self._portfolio(
            [{"req_id": 7, "symbol": "GLD", "seconds_since_last_bar": 9999}]
        )
        assert plugin._check_feed_staleness() == []
        assert _alerts(plugin) == []

    def test_vanished_req_ids_pruned_from_dedupe(self, tmp_path):
        """A resubscription replaces req_ids; stale-alert dedupe entries for
        vanished ids must not linger (they'd block alerts on nothing)."""
        plugin = _make_plugin(tmp_path)
        plugin.portfolio = self._portfolio(
            [{"req_id": 7, "symbol": "GLD", "seconds_since_last_bar": 1000}]
        )
        plugin._check_feed_staleness()
        assert plugin._stale_alerted == {7}
        # feed 7 replaced by feed 30 (fresh)
        plugin.portfolio = self._portfolio(
            [{"req_id": 30, "symbol": "GLD", "seconds_since_last_bar": 5}]
        )
        plugin._check_feed_staleness()
        assert plugin._stale_alerted == set()


# ---------------------------------------------------------------------------
# Stale-feed auto-remediation — detection closes into action
# ---------------------------------------------------------------------------

class TestStaleFeedRemediation:
    def _stale_plugin(self, tmp_path, **kw):
        plugin = _make_plugin(tmp_path, **kw)
        p = Mock()
        p.connected = True
        p.keep_up_to_date_feeds.return_value = [
            {"req_id": 24, "symbol": "UUP", "seconds_since_last_bar": 29156},
            {"req_id": 25, "symbol": "TLT", "seconds_since_last_bar": 29156},
        ]
        p.pending_orders = []
        plugin.portfolio = p
        executive = Mock()
        executive.request_feed_resubscription.return_value = ["gld_usd_swap"]
        plugin.set_executive(executive)
        return plugin, executive

    def test_stale_feeds_trigger_resubscription(self, tmp_path):
        plugin, executive = self._stale_plugin(tmp_path)
        plugin._check_feed_staleness()
        executive.request_feed_resubscription.assert_called_once()
        reason = executive.request_feed_resubscription.call_args[0][0]
        assert "TLT" in reason and "UUP" in reason
        kinds = [a["payload"]["kind"] for a in _alerts(plugin)]
        assert "stale_feed_remediation" in kinds

    def test_cooldown_limits_nudges(self, tmp_path):
        plugin, executive = self._stale_plugin(tmp_path)
        plugin._check_feed_staleness()
        plugin._check_feed_staleness()     # still stale, inside cooldown
        assert executive.request_feed_resubscription.call_count == 1

    def test_nudges_again_after_cooldown(self, tmp_path):
        import time as _time
        plugin, executive = self._stale_plugin(tmp_path)
        plugin._check_feed_staleness()
        plugin._last_remediation = _time.time() - plugin.remediation_cooldown_seconds - 1
        plugin._stale_alerted.clear()      # feeds re-alert after replacement
        plugin._check_feed_staleness()
        assert executive.request_feed_resubscription.call_count == 2

    def test_disabled_flag_respected(self, tmp_path):
        plugin, executive = self._stale_plugin(tmp_path)
        plugin.auto_remediate_stale_feeds = False
        plugin._check_feed_staleness()
        executive.request_feed_resubscription.assert_not_called()

    def test_no_executive_is_safe(self, tmp_path):
        plugin, _ = self._stale_plugin(tmp_path)
        plugin._executive = None
        plugin._check_feed_staleness()     # must not raise
        assert plugin._remediations == 0


# ---------------------------------------------------------------------------
# Stuck orders
# ---------------------------------------------------------------------------

def _order(order_id, minutes_old, symbol="GLD", action="BUY"):
    return Mock(
        order_id=order_id, symbol=symbol, action=action,
        quantity=40.0, order_type="MOC",
        submitted_time=(datetime.now() - timedelta(minutes=minutes_old)).isoformat(),
    )


class TestPreOpenRefresh:
    """Once-per-session refresh ahead of the declared window.

    The incident: on 2026-09-15 the IB Gateway nightly restart at 02:45 ET
    dropped the connection, the engine re-subscribed within 15s, and those
    subscriptions delivered nothing for 405 minutes. rth_only kept the
    staleness check silent until 09:30, so the repair landed in the same
    second as the open decision — and a resubscribe delivers backfill, which
    can never trigger a session decision. Flat that day, so nothing was lost;
    holding GLD, the open sell would have been skipped.
    """

    def _plugin(self, tmp_path, window=(dt_time(9, 15), dt_time(16, 0))):
        plugin = _make_plugin(tmp_path)
        ex = Mock()
        ex.aggregate_trading_windows.return_value = [window]
        ex.request_feed_resubscription.return_value = ["gld_usd_swap"]
        plugin.set_executive(ex)
        return plugin, ex

    def test_fires_in_the_lead_window(self, tmp_path):
        plugin, ex = self._plugin(tmp_path)          # 09:15 start, 15 min lead
        out = plugin._maybe_preopen_refresh(datetime(2026, 9, 15, 9, 5, tzinfo=_NY))
        assert out is not None
        ex.request_feed_resubscription.assert_called_once()

    def test_silent_before_the_lead_window(self, tmp_path):
        plugin, ex = self._plugin(tmp_path)
        assert plugin._maybe_preopen_refresh(
            datetime(2026, 9, 15, 8, 30, tzinfo=_NY)) is None
        ex.request_feed_resubscription.assert_not_called()

    def test_silent_once_the_session_has_opened(self, tmp_path):
        """Past the window start the staleness path owns it; firing here
        would cancel subscriptions that are legitimately mid-session."""
        plugin, ex = self._plugin(tmp_path)
        assert plugin._maybe_preopen_refresh(
            datetime(2026, 9, 15, 10, 0, tzinfo=_NY)) is None
        ex.request_feed_resubscription.assert_not_called()

    def test_fires_only_once_per_session(self, tmp_path):
        plugin, ex = self._plugin(tmp_path)
        t = datetime(2026, 9, 15, 9, 5, tzinfo=_NY)
        assert plugin._maybe_preopen_refresh(t) is not None
        assert plugin._maybe_preopen_refresh(t) is None
        assert plugin._maybe_preopen_refresh(
            t.replace(minute=10)) is None
        assert ex.request_feed_resubscription.call_count == 1

    def test_fires_again_the_next_day(self, tmp_path):
        plugin, ex = self._plugin(tmp_path)
        assert plugin._maybe_preopen_refresh(
            datetime(2026, 9, 15, 9, 5, tzinfo=_NY)) is not None
        assert plugin._maybe_preopen_refresh(
            datetime(2026, 9, 16, 9, 5, tzinfo=_NY)) is not None
        assert ex.request_feed_resubscription.call_count == 2

    def test_not_on_weekends(self, tmp_path):
        plugin, ex = self._plugin(tmp_path)
        assert plugin._maybe_preopen_refresh(
            datetime(2026, 9, 19, 9, 5, tzinfo=_NY)) is None   # Saturday
        ex.request_feed_resubscription.assert_not_called()

    def test_tracks_the_declared_window_not_a_hardcoded_clock(self, tmp_path):
        """A plugin that wants its feeds warm earlier says so in its own
        trading_hours(); the watchdog must not carry a second calendar."""
        plugin, ex = self._plugin(tmp_path, window=(dt_time(8, 0), dt_time(16, 0)))
        assert plugin._maybe_preopen_refresh(
            datetime(2026, 9, 15, 9, 5, tzinfo=_NY)) is None   # session already open
        assert plugin._maybe_preopen_refresh(
            datetime(2026, 9, 15, 7, 50, tzinfo=_NY)) is not None

    def test_falls_back_to_rth_when_nothing_declares(self, tmp_path):
        plugin, ex = self._plugin(tmp_path)
        ex.aggregate_trading_windows.return_value = None       # nobody declared
        assert plugin._maybe_preopen_refresh(
            datetime(2026, 9, 15, 9, 20, tzinfo=_NY)) is not None   # 09:30 - 15

    def test_disabled_does_nothing(self, tmp_path):
        plugin, ex = self._plugin(tmp_path)
        plugin.preopen_refresh_enabled = False
        assert plugin._maybe_preopen_refresh(
            datetime(2026, 9, 15, 9, 5, tzinfo=_NY)) is None
        ex.request_feed_resubscription.assert_not_called()

    def test_no_executive_is_safe(self, tmp_path):
        plugin = _make_plugin(tmp_path)
        plugin._executive = None
        assert plugin._maybe_preopen_refresh(
            datetime(2026, 9, 15, 9, 5, tzinfo=_NY)) is None

    def test_resubscription_failure_is_contained(self, tmp_path):
        plugin, ex = self._plugin(tmp_path)
        ex.request_feed_resubscription.side_effect = RuntimeError("boom")
        assert plugin._maybe_preopen_refresh(
            datetime(2026, 9, 15, 9, 5, tzinfo=_NY)) is None

    def test_lead_minutes_is_configurable(self, tmp_path):
        plugin, ex = self._plugin(tmp_path)
        plugin.preopen_refresh_lead_minutes = 45
        assert plugin._maybe_preopen_refresh(
            datetime(2026, 9, 15, 8, 40, tzinfo=_NY)) is not None

    def test_settings_survive_a_restart(self, tmp_path):
        plugin, _ = self._plugin(tmp_path)
        plugin.start()
        plugin.preopen_refresh_enabled = False
        plugin.preopen_refresh_lead_minutes = 30
        plugin.stop()
        again = _make_plugin(tmp_path)
        again.start()
        assert again.preopen_refresh_enabled is False
        assert again.preopen_refresh_lead_minutes == 30
        again.stop()


class TestStuckOrders:
    def test_old_pending_order_raises_alert(self, tmp_path):
        plugin = _make_plugin(tmp_path)
        plugin.portfolio = Mock(pending_orders=[_order(42, minutes_old=45)])
        stuck = plugin._check_stuck_orders()
        assert [s["order_id"] for s in stuck] == [42]
        alerts = _alerts(plugin)
        assert len(alerts) == 1
        assert alerts[0]["payload"]["kind"] == "stuck_order"

    def test_stuck_order_alerts_once(self, tmp_path):
        plugin = _make_plugin(tmp_path)
        plugin.portfolio = Mock(pending_orders=[_order(42, minutes_old=45)])
        plugin._check_stuck_orders()
        plugin._check_stuck_orders()
        assert len(_alerts(plugin)) == 1

    def test_recent_order_no_alert(self, tmp_path):
        plugin = _make_plugin(tmp_path)
        plugin.portfolio = Mock(pending_orders=[_order(42, minutes_old=5)])
        assert plugin._check_stuck_orders() == []
        assert _alerts(plugin) == []

    def test_resolved_order_dropped_from_dedupe(self, tmp_path):
        plugin = _make_plugin(tmp_path)
        plugin.portfolio = Mock(pending_orders=[_order(42, minutes_old=45)])
        plugin._check_stuck_orders()
        plugin.portfolio = Mock(pending_orders=[])
        plugin._check_stuck_orders()
        assert plugin._stuck_alerted == set()


# ---------------------------------------------------------------------------
# Periodic reconciliation
# ---------------------------------------------------------------------------

class TestPeriodicReconcile:
    def _wired(self, tmp_path, discrepancies):
        plugin = _make_plugin(tmp_path)
        plugin.portfolio = Mock(connected=True)
        executive = Mock()
        executive.reconcile_with_account.return_value = {
            "discrepancies": discrepancies,
            "adjustments": [],
        }
        plugin.set_executive(executive)
        plugin._last_reconcile = 0.0   # due now
        return plugin, executive

    def test_reconcile_runs_when_due(self, tmp_path):
        plugin, executive = self._wired(tmp_path, [])
        assert plugin._maybe_reconcile() is True
        executive.reconcile_with_account.assert_called_once()

    def test_discrepancies_raise_alert(self, tmp_path):
        plugin, _ = self._wired(
            tmp_path, [{"type": "unclaimed_position", "symbol": "GLD"}]
        )
        plugin._maybe_reconcile()
        alerts = _alerts(plugin)
        assert len(alerts) == 1
        assert alerts[0]["payload"]["kind"] == "reconciliation_drift"

    def test_clean_reconcile_no_alert(self, tmp_path):
        plugin, _ = self._wired(tmp_path, [])
        plugin._maybe_reconcile()
        assert _alerts(plugin) == []

    def test_refused_reconcile_defers_and_retries_next_tick(self, tmp_path):
        """A refusal (position snapshot not ready — e.g. the watchdog's pass
        landed in a reconnect window) is neither drift nor failure: no alert,
        and the interval clock is rolled back so the next tick retries instead
        of leaving the ledger unchecked for a full interval."""
        plugin, executive = self._wired(tmp_path, [])
        executive.reconcile_with_account.return_value = {
            "error": "Position snapshot not ready",
            "discrepancies": [], "adjustments": [],
        }
        assert plugin._maybe_reconcile() is False
        assert _alerts(plugin) == []
        assert plugin._last_reconcile == 0.0

    def test_not_due_skipped(self, tmp_path):
        plugin, executive = self._wired(tmp_path, [])
        plugin._last_reconcile = time.time()
        assert plugin._maybe_reconcile() is False
        executive.reconcile_with_account.assert_not_called()

    def test_disconnected_skipped(self, tmp_path):
        plugin, executive = self._wired(tmp_path, [])
        plugin.portfolio.connected = False
        assert plugin._maybe_reconcile() is False
        executive.reconcile_with_account.assert_not_called()


# ---------------------------------------------------------------------------
# Alert sink (message bus consumer)
# ---------------------------------------------------------------------------

def _bus_message(payload, publisher="plugin_executive"):
    m = Mock()
    m.channel = "alerts"
    m.payload = payload
    m.metadata = Mock(source_plugin=publisher, message_type="alert")
    return m


class TestAlertSink:
    def test_alert_written_to_jsonl(self, tmp_path):
        plugin = _make_plugin(tmp_path)
        plugin._on_alert(_bus_message({"kind": "ib_error", "error_code": 201}))
        alerts = _alerts(plugin)
        assert len(alerts) == 1
        assert alerts[0]["publisher"] == "plugin_executive"
        assert alerts[0]["payload"]["kind"] == "ib_error"

    def test_webhook_queued_when_url_set(self, tmp_path):
        plugin = _make_plugin(tmp_path)
        plugin.webhook_url = "https://example.invalid/hook"
        plugin._on_alert(_bus_message({"kind": "stale_feed"}))
        assert plugin._webhook_queue.qsize() == 1

    def test_no_webhook_queue_without_url(self, tmp_path):
        plugin = _make_plugin(tmp_path)
        plugin._on_alert(_bus_message({"kind": "stale_feed"}))
        assert plugin._webhook_queue.qsize() == 0

    def test_webhook_drain_posts_json(self, tmp_path, monkeypatch):
        posted = []
        monkeypatch.setattr(
            "plugins.watchdog.plugin.urllib.request.urlopen",
            lambda req, timeout: posted.append(req),
        )
        plugin = _make_plugin(tmp_path)
        plugin.webhook_url = "https://example.invalid/hook"
        plugin._on_alert(_bus_message({"kind": "stale_feed"}))
        plugin._drain_webhook_queue()
        assert len(posted) == 1
        body = json.loads(posted[0].data)
        assert body["payload"]["kind"] == "stale_feed"

    def test_webhook_failure_dropped_not_retried(self, tmp_path, monkeypatch):
        def _boom(req, timeout):
            raise OSError("connection refused")
        monkeypatch.setattr(
            "plugins.watchdog.plugin.urllib.request.urlopen", _boom
        )
        plugin = _make_plugin(tmp_path)
        plugin.webhook_url = "https://example.invalid/hook"
        plugin._on_alert(_bus_message({"kind": "stale_feed"}))
        plugin._drain_webhook_queue()
        assert plugin._webhook_queue.qsize() == 0
        assert plugin._webhook_errors == 1

    def test_end_to_end_via_real_message_bus(self, tmp_path):
        """An alert published by another component reaches alerts.jsonl."""
        from ib.message_bus import MessageBus

        bus = MessageBus()
        plugin = _make_plugin(tmp_path, message_bus=bus)
        plugin.start()
        try:
            bus.publish(
                channel="alerts",
                payload={"kind": "reconnected", "message": "test"},
                publisher="plugin_executive",
                message_type="alert",
            )
            alerts = _alerts(plugin)
            assert len(alerts) == 1
            assert alerts[0]["payload"]["kind"] == "reconnected"
        finally:
            plugin.stop()


# ---------------------------------------------------------------------------
# Requests / parameters
# ---------------------------------------------------------------------------

class TestRequests:
    def test_get_status(self, tmp_path):
        plugin = _make_plugin(tmp_path)
        plugin.start()
        result = plugin.handle_request("get_status", {})
        assert result["success"] is True
        assert result["data"]["monitor_running"] is True
        plugin.stop()

    def test_get_status_exposes_feed_snapshot(self, tmp_path):
        """Zero feeds and all-feeds-fresh are identical to the staleness
        check; get_status must show what is actually registered."""
        plugin = _make_plugin(tmp_path)
        plugin.portfolio = Mock()
        plugin.portfolio.keep_up_to_date_feeds.return_value = [
            {"req_id": 7, "symbol": "GLD", "seconds_since_last_bar": 12.34},
        ]
        result = plugin.handle_request("get_status", {})
        feeds = result["data"]["live_bar_feeds"]
        assert feeds == [{"symbol": "GLD", "seconds_since_last_bar": 12.3}]

    def test_get_status_empty_feed_snapshot_without_portfolio(self, tmp_path):
        plugin = _make_plugin(tmp_path)
        result = plugin.handle_request("get_status", {})
        assert result["data"]["live_bar_feeds"] == []

    def test_check_now_runs_checks(self, tmp_path):
        plugin = _make_plugin(tmp_path)
        plugin.portfolio = Mock(
            connected=True, pending_orders=[],
        )
        plugin.portfolio.keep_up_to_date_feeds.return_value = []
        result = plugin.handle_request("check_now", {})
        assert result["success"] is True
        assert plugin._checks_run == 1

    def test_get_alerts_tails_file(self, tmp_path):
        plugin = _make_plugin(tmp_path)
        for i in range(5):
            plugin._on_alert(_bus_message({"kind": f"k{i}"}))
        result = plugin.handle_request("get_alerts", {"count": 2})
        assert result["success"] is True
        kinds = [a["payload"]["kind"] for a in result["data"]["alerts"]]
        assert kinds == ["k3", "k4"]

    def test_set_invalid_webhook_url_rejected(self, tmp_path):
        plugin = _make_plugin(tmp_path)
        result = plugin.handle_request(
            "set_parameter", {"key": "webhook_url", "value": "ftp://nope"}
        )
        assert result["success"] is False

    def test_unknown_parameter_rejected(self, tmp_path):
        plugin = _make_plugin(tmp_path)
        result = plugin.handle_request(
            "set_parameter", {"key": "nonexistent", "value": 1}
        )
        assert result["success"] is False

    def test_unknown_request(self, tmp_path):
        plugin = _make_plugin(tmp_path)
        result = plugin.handle_request("nonexistent", {})
        assert result["success"] is False


# ---------------------------------------------------------------------------
# ---------------------------------------------------------------------------

class TestReconnectEscalation:
    def _stale_plugin(self, tmp_path, seconds_since_last_bar=99999, **kw):
        plugin = _make_plugin(tmp_path, **kw)
        plugin.auto_reconnect_on_stale = True
        p = Mock()
        p.connected = True
        p.keep_up_to_date_feeds.return_value = [
            {"req_id": 1, "symbol": "GLD", "seconds_since_last_bar": seconds_since_last_bar},
        ]
        p.pending_orders = []
        plugin.portfolio = p
        plugin._force_reconnect = Mock(wraps=plugin._force_reconnect)
        plugin._executive = Mock()
        plugin._executive.force_reconnect = Mock(return_value=True)
        return plugin

    def test_disabled_by_default(self, tmp_path):
        plugin = _make_plugin(tmp_path)
        assert plugin.auto_reconnect_on_stale is False

    def test_escalates_once_timeout_exceeded(self, tmp_path):
        plugin = self._stale_plugin(tmp_path)
        plugin.reconnect_in_session_timeout_seconds = 1.0
        plugin._in_declared_session = lambda now=None: True
        plugin._in_blackout = lambda now=None: False
        plugin._check_stale_feed_escalation()
        plugin._force_reconnect.assert_not_called()
        plugin._stale_since = time.time() - 2.0
        plugin._check_stale_feed_escalation()
        plugin._force_reconnect.assert_called_once()

    def test_off_hours_uses_looser_timeout(self, tmp_path):
        plugin = self._stale_plugin(tmp_path)
        plugin.reconnect_in_session_timeout_seconds = 5.0
        plugin.reconnect_off_hours_timeout_seconds = 99999.0
        plugin._in_declared_session = lambda now=None: False
        plugin._in_blackout = lambda now=None: False
        plugin._stale_since = time.time() - 10.0
        plugin._check_stale_feed_escalation()
        plugin._force_reconnect.assert_not_called()

    def test_cooldown_blocks_second_reconnect(self, tmp_path):
        plugin = self._stale_plugin(tmp_path)
        plugin.reconnect_in_session_timeout_seconds = 1.0
        plugin.reconnect_cooldown_seconds = 99999.0
        plugin.reconnect_warmup_seconds = 0.0
        plugin._in_declared_session = lambda now=None: True
        plugin._in_blackout = lambda now=None: False
        plugin._last_reconnect = time.time() - 10.0
        plugin._stale_since = time.time() - 5.0
        plugin._check_stale_feed_escalation()
        plugin._force_reconnect.assert_not_called()

    def test_warmup_suppresses_evaluation_and_resets_clock(self, tmp_path):
        plugin = self._stale_plugin(tmp_path)
        plugin.reconnect_warmup_seconds = 99999.0
        plugin._last_reconnect = time.time() - 5.0
        plugin._stale_since = time.time() - 999.0
        plugin._check_stale_feed_escalation()
        plugin._force_reconnect.assert_not_called()
        assert plugin._stale_since is None

    def test_force_reconnect_invokes_executive_and_records_attempt(self, tmp_path):
        plugin = self._stale_plugin(tmp_path)
        before = plugin._reconnects
        plugin._force_reconnect("test reason")

        plugin._executive.force_reconnect.assert_called_once_with("test reason")
        assert plugin._reconnects == before + 1
        assert plugin._stale_since is None
        alerts = _alerts(plugin)
        assert alerts[-1]["payload"]["kind"] == "tws_reconnect_triggered"

    def test_force_reconnect_without_executive_does_not_raise(self, tmp_path):
        plugin = _make_plugin(tmp_path)
        plugin._executive = None
        plugin._force_reconnect("test reason")   # must not raise

    def test_force_reconnect_executive_failure_does_not_raise(self, tmp_path):
        plugin = self._stale_plugin(tmp_path)
        plugin._executive.force_reconnect = Mock(side_effect=RuntimeError("boom"))
        plugin._force_reconnect("test reason")   # must not raise


# ---------------------------------------------------------------------------
# Escalation ladder ordering — reconnect (cheap) must always get first
# ---------------------------------------------------------------------------

class TestEscalationLadderOrdering:
    def _plugin(self, tmp_path, seconds_since_last_bar=99999):
        plugin = _make_plugin(tmp_path)
        p = Mock()
        p.connected = True
        p.keep_up_to_date_feeds.return_value = [
            {"req_id": 1, "symbol": "GLD", "seconds_since_last_bar": seconds_since_last_bar},
        ]
        p.pending_orders = []
        plugin.portfolio = p
        plugin._executive = Mock()
        plugin._executive.force_reconnect = Mock(return_value=True)
        plugin._force_reconnect = Mock(wraps=plugin._force_reconnect)
        plugin._in_declared_session = lambda now=None: True
        plugin._in_blackout = lambda now=None: False
        return plugin

class TestSessionAndBlackoutWindows:
    def _at(self, hour, minute):
        return datetime(2026, 7, 20, hour, minute, tzinfo=_NY)

    def test_default_blackout_covers_0530_et(self, tmp_path):
        plugin = _make_plugin(tmp_path)
        assert plugin._in_blackout(self._at(5, 30)) is True
        assert plugin._in_blackout(self._at(6, 0)) is False

    def test_custom_blackout_window(self, tmp_path):
        plugin = _make_plugin(tmp_path)
        plugin.blackout_windows = [{"start": "12:00", "end": "12:15"}]
        assert plugin._in_blackout(self._at(12, 5)) is True
        assert plugin._in_blackout(self._at(5, 30)) is False   # default replaced, not merged

    def test_falls_back_to_regular_hours_with_no_executive(self, tmp_path):
        plugin = _make_plugin(tmp_path)
        plugin._executive = None
        assert plugin._in_declared_session(self._at(10, 0)) is True
        assert plugin._in_declared_session(self._at(20, 0)) is False

    def test_uses_plugin_aggregated_window_when_available(self, tmp_path):
        from datetime import time as dt_time
        plugin = _make_plugin(tmp_path)
        executive = Mock()
        executive.aggregate_trading_windows.return_value = [
            (dt_time(4, 0), dt_time(9, 30)),   # pre-market only, no regular session
        ]
        plugin.set_executive(executive)
        assert plugin._in_declared_session(self._at(6, 0)) is True
        assert plugin._in_declared_session(self._at(11, 0)) is False

    def test_aggregate_error_falls_back_to_default(self, tmp_path):
        plugin = _make_plugin(tmp_path)
        executive = Mock()
        executive.aggregate_trading_windows.side_effect = RuntimeError("boom")
        plugin.set_executive(executive)
        assert plugin._in_declared_session(self._at(10, 0)) is True


# ---------------------------------------------------------------------------
# Exchange calendar (holidays and early closes)
# ---------------------------------------------------------------------------

# IB liquidHours for a US ETF over Christmas 2026: 12-24 closes at 13:00,
# 12-25 is a holiday, the weekend is closed, and 12-28 is a regular day.
_XMAS_HOURS = (
    "20261223:0930-20261223:1600;20261224:0930-20261224:1300;"
    "20261225:CLOSED;20261226:CLOSED;20261227:CLOSED;"
    "20261228:0930-20261228:1600"
)


def _contract_details(hours=_XMAS_HOURS):
    contract = Mock(symbol="SPY", exchange="SMART", secType="STK", conId=756733)
    return Mock(contract=contract, timeZoneId="US/Eastern",
                tradingHours=hours, liquidHours=hours)


class _CalendarPortfolio:
    """Answers reqContractDetails synchronously, counting requests."""

    connected = True

    def __init__(self, details):
        self.details = details
        self.requests = 0

    def request_contract_details(self, contract, on_end):
        self.requests += 1
        on_end(self.details)

    def keep_up_to_date_feeds(self):
        return []


def _wait_for_fetch(plugin, timeout=5.0):
    deadline = time.time() + timeout
    while plugin._calendar_fetching.is_set() and time.time() < deadline:
        time.sleep(0.01)
    assert not plugin._calendar_fetching.is_set()


def _calendar_plugin(tmp_path, details=None):
    plugin = _make_plugin(tmp_path)
    plugin.calendar_symbol = "SPY"
    plugin.portfolio = _CalendarPortfolio(
        [_contract_details()] if details is None else details)
    plugin._maybe_refresh_calendar(datetime(2026, 12, 24, 8, 0, tzinfo=_NY))
    _wait_for_fetch(plugin)
    return plugin


def _et(y, mo, d, h, mi):
    return datetime(y, mo, d, h, mi, tzinfo=_NY)


class TestExchangeCalendar:
    """Observed live 2026-12-24/25: with a fixed 09:30-16:00 weekday window
    the watchdog alerted stale_feed and resubscribed every 15 min from 13:10
    on the early-close day and all day on Christmas."""

    def test_early_close_is_shut_after_1300(self, tmp_path):
        plugin = _calendar_plugin(tmp_path)
        assert plugin._in_rth(_et(2026, 12, 24, 12, 30)) is True
        assert plugin._in_rth(_et(2026, 12, 24, 13, 10)) is False
        assert plugin._in_rth(_et(2026, 12, 24, 15, 0)) is False

    def test_holiday_is_shut_all_day(self, tmp_path):
        plugin = _calendar_plugin(tmp_path)
        assert plugin._in_rth(_et(2026, 12, 25, 12, 0)) is False

    def test_regular_day_unchanged(self, tmp_path):
        plugin = _calendar_plugin(tmp_path)
        assert plugin._in_rth(_et(2026, 12, 28, 9, 29)) is False
        assert plugin._in_rth(_et(2026, 12, 28, 12, 0)) is True
        assert plugin._in_rth(_et(2026, 12, 28, 16, 0)) is False

    def test_uncovered_date_falls_back_to_weekday_window(self, tmp_path):
        plugin = _calendar_plugin(tmp_path)
        assert plugin._in_rth(_et(2027, 2, 3, 12, 0)) is True      # Wednesday
        assert plugin._in_rth(_et(2027, 2, 6, 12, 0)) is False     # Saturday

    def test_no_preopen_refresh_on_a_holiday(self, tmp_path):
        plugin = _calendar_plugin(tmp_path)
        ex = Mock()
        ex.aggregate_trading_windows.return_value = [(dt_time(9, 15), dt_time(16, 0))]
        ex.request_feed_resubscription.return_value = ["gld_usd_swap"]
        plugin.set_executive(ex)
        assert plugin._maybe_preopen_refresh(_et(2026, 12, 25, 9, 5)) is None
        ex.request_feed_resubscription.assert_not_called()
        assert plugin._maybe_preopen_refresh(_et(2026, 12, 28, 9, 5)) is not None

    def test_holiday_is_not_a_declared_session(self, tmp_path):
        plugin = _calendar_plugin(tmp_path)
        assert plugin._in_declared_session(_et(2026, 12, 25, 12, 0)) is False
        assert plugin._in_declared_session(_et(2026, 12, 28, 12, 0)) is True

    def test_fetched_once_per_day(self, tmp_path):
        plugin = _calendar_plugin(tmp_path)
        assert plugin._calendar_day.isoformat() == "2026-12-24"
        plugin._maybe_refresh_calendar(_et(2026, 12, 24, 14, 0))
        _wait_for_fetch(plugin)
        assert plugin.portfolio.requests == 1

    def test_failed_fetch_falls_back_and_waits_to_retry(self, tmp_path):
        plugin = _calendar_plugin(tmp_path, details=[])
        assert plugin._calendar is None
        assert plugin._in_rth(_et(2026, 12, 25, 12, 0)) is True   # fallback
        plugin._maybe_refresh_calendar(_et(2026, 12, 24, 8, 1))
        _wait_for_fetch(plugin)
        assert plugin.portfolio.requests == 1                     # no hammering

    def test_failed_refetch_keeps_earlier_schedule(self, tmp_path):
        plugin = _calendar_plugin(tmp_path)
        plugin.portfolio.details = []
        plugin._calendar_attempt = 0.0
        plugin._maybe_refresh_calendar(_et(2026, 12, 25, 8, 0))
        _wait_for_fetch(plugin)
        assert plugin.portfolio.requests == 2
        assert plugin._in_rth(_et(2026, 12, 25, 12, 0)) is False

    def test_not_fetched_while_disconnected_or_disabled(self, tmp_path):
        plugin = _make_plugin(tmp_path)
        port = _CalendarPortfolio([_contract_details()])
        port.connected = False
        plugin.portfolio = port
        plugin.calendar_symbol = "SPY"
        plugin._maybe_refresh_calendar(_et(2026, 12, 24, 8, 0))
        port.connected = True
        plugin.calendar_symbol = ""
        plugin._maybe_refresh_calendar(_et(2026, 12, 24, 8, 0))
        assert port.requests == 0

    def test_setting_symbol_drops_loaded_schedule(self, tmp_path):
        plugin = _calendar_plugin(tmp_path)
        out = plugin.handle_request("set_parameter",
                                    {"key": "calendar_symbol", "value": "qqq"})
        assert out["success"]
        assert plugin.calendar_symbol == "QQQ"
        assert plugin._calendar is None and plugin._calendar_day is None

    def test_status_reports_calendar(self, tmp_path):
        plugin = _calendar_plugin(tmp_path)
        cal = plugin.handle_request("get_status", {})["data"]["calendar"]
        assert cal["symbol"] == "SPY"
        assert cal["loaded_for"] == "2026-12-24"
