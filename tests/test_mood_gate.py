"""
Tests for plugins/mood_gate.

The AssetFeed HTTP call is mocked everywhere: no network, no real key.
The mocked reply is 7 daily points ending the day before yesterday, which is
what the API can be expected to have.
"""

import http.client
import io
import json
import urllib.error
import urllib.parse
from datetime import datetime, timedelta, timezone
from decimal import Decimal
from pathlib import Path
from unittest.mock import patch

import pytest

from ib.models import OrderRecord, OrderStatus
from plugins.base import PluginInstrument
from plugins.mood_gate.plugin import MoodGatePlugin, judge

URLOPEN = "plugins.mood_gate.plugin.urllib.request.urlopen"
TODAY = datetime.now(timezone.utc).date()


def _series(values, end=None):
    """Daily points ending *end* (default: the day before yesterday)."""
    end = end or TODAY - timedelta(days=2)
    first = end - timedelta(days=len(values) - 1)
    return [((first + timedelta(days=i)).isoformat(), v) for i, v in enumerate(values)]


def _reply(values, end=None, identifier="AAPL"):
    body = {
        "success": True,
        "data": {
            "asset": {"class": "stock", "identifier": identifier, "name": "Test company"},
            "kind": "index",
            "days": 7,
            "series": [{"date": d, "value": v} for d, v in _series(values, end)],
        },
    }
    return io.BytesIO(json.dumps(body).encode())


def _answer(values, end=None):
    def reply(request, **kwargs):
        query = urllib.parse.parse_qs(urllib.parse.urlsplit(request.full_url).query)
        return _reply(values, end, query["identifier"][0])

    return patch(URLOPEN, side_effect=reply)


@pytest.fixture(autouse=True)
def _key(monkeypatch):
    monkeypatch.setenv("ASSETFEED_API_KEY", "test-key")


def _plugin(tmp_path: Path, *symbols, sec_type="STK") -> MoodGatePlugin:
    plugin = MoodGatePlugin(base_path=tmp_path)
    assert plugin.load()
    for symbol in symbols or ("AAPL",):
        plugin.add_instrument(PluginInstrument(symbol=symbol, name=symbol, sec_type=sec_type))
    assert plugin.start()
    return plugin


def _order(order_id, action="BUY", status=OrderStatus.FILLED, quantity=1.0):
    return OrderRecord(
        order_id=order_id,
        symbol="AAPL",
        action=action,
        quantity=quantity,
        status=status,
        filled_quantity=quantity if status == OrderStatus.FILLED else 0.0,
        avg_fill_price=100.0,
    )


# ---------------------------------------------------------------------------
# The rule
# ---------------------------------------------------------------------------

@pytest.mark.parametrize("values, allowed", [
    ([55, 58, 52, 57, 54, 56, 53], True),    # ordinary week
    ([55, 58, 52, 57, 54, 56, 36], False),   # sharp turn into bearish
    ([55, 58, 52, 57, 54, 56, 41], True),    # sharp drop but not bearish
    ([38, 39, 37, 40, 38, 39, 36], True),    # bearish all week, no turn
    ([22, 24, 21, 23, 22, 24, 20], False),   # very bearish
    ([60, 60, 36], True),                    # too few earlier days to call a turn
    ([60, 60, 18], False),                   # very bearish needs no history
])
def test_judge(values, allowed):
    assert judge(_series(values), TODAY).allowed is allowed


def test_null_days_are_not_zeros():
    reading = judge(_series([55, None, 52, None, 54, 56, None]), TODAY)
    assert reading.allowed
    assert reading.value == 56
    assert reading.day == _series([0] * 7)[5][0]
    assert reading.usual == pytest.approx((55 + 52 + 54) / 3)


def test_all_null_is_no_reading():
    reading = judge(_series([None] * 7), TODAY)
    assert not reading.allowed
    assert reading.value is None


def test_old_reading_is_no_reading():
    reading = judge(_series([60, 60, 60], end=TODAY - timedelta(days=5)), TODAY)
    assert not reading.allowed
    assert reading.value is None


@pytest.mark.parametrize("shift", range(7))
def test_weekend_tone_gives_no_false_block_on_any_weekday(shift):
    end = TODAY - timedelta(days=2)
    week = []
    for offset in range(6 + shift, shift - 1, -1):
        day = end - timedelta(days=offset)
        week.append((day.isoformat(), 62 if day.weekday() >= 5 else 55))
    assert judge(week, day + timedelta(days=2)).allowed


# ---------------------------------------------------------------------------
# Signals
# ---------------------------------------------------------------------------

def test_buys_missing_shares_when_tone_is_ordinary(tmp_path):
    plugin = _plugin(tmp_path)
    with _answer([55, 58, 52, 57, 54, 56, 53]):
        signals = plugin.calculate_signals()
    assert [(s.symbol, s.action, s.quantity) for s in signals] == [("AAPL", "BUY", Decimal(1))]


def test_no_buy_when_tone_turns_sharply_negative(tmp_path):
    plugin = _plugin(tmp_path)
    with _answer([55, 58, 52, 57, 54, 56, 30]):
        assert plugin.calculate_signals() == []


def test_asks_for_seven_days_of_the_index_with_the_key_in_a_header(tmp_path):
    plugin = _plugin(tmp_path, "SPY", "AAPL")
    with _answer([55] * 7) as urlopen:
        plugin.calculate_signals()
    requests = [call.args[0] for call in urlopen.call_args_list]
    assert [r.full_url for r in requests] == [
        "https://api.assetfeed.com/api/v2/get_chart_data?class=etf&identifier=SPY&kind=index&days=7",
        "https://api.assetfeed.com/api/v2/get_chart_data?class=stock&identifier=AAPL&kind=index&days=7",
    ]
    assert requests[0].get_header("Authorization") == "Bearer test-key"
    assert urlopen.call_args.kwargs["timeout"] > 0


def test_no_key_means_no_request_and_no_buy(tmp_path, monkeypatch):
    monkeypatch.delenv("ASSETFEED_API_KEY")
    plugin = _plugin(tmp_path)
    with patch(URLOPEN) as urlopen:
        assert plugin.calculate_signals() == []
    urlopen.assert_not_called()


@pytest.mark.parametrize("failure", [
    urllib.error.HTTPError("url", 429, "Too Many Requests", None, None),
    urllib.error.URLError("unreachable"),
    TimeoutError(),
    http.client.IncompleteRead(b""),
])
def test_failed_request_means_no_buy(tmp_path, failure):
    plugin = _plugin(tmp_path)
    with patch(URLOPEN, side_effect=failure):
        assert plugin.calculate_signals() == []


@pytest.mark.parametrize("body", [b"<html>", b"{}", b'{"data": {"series": null}}', b"[]"])
def test_unexpected_reply_means_no_buy(tmp_path, body):
    plugin = _plugin(tmp_path)
    with patch(URLOPEN, side_effect=lambda *a, **k: io.BytesIO(body)):
        assert plugin.calculate_signals() == []


def test_one_request_per_symbol_per_day(tmp_path):
    plugin = _plugin(tmp_path)
    with _answer([55, 58, 52, 57, 54, 56, 30]) as urlopen:
        plugin.calculate_signals()
        plugin.calculate_signals()
    assert urlopen.call_count == 1


def test_one_buy_signal_per_symbol_per_day_even_after_restart(tmp_path):
    with _answer([55] * 7):
        assert len(_plugin(tmp_path).calculate_signals()) == 1
        restarted = _plugin(tmp_path)
        assert restarted.calculate_signals() == []


def test_nothing_is_asked_or_bought_once_the_shares_are_held(tmp_path):
    plugin = _plugin(tmp_path)
    plugin.on_order_fill(_order(1))
    with patch(URLOPEN) as urlopen:
        assert plugin.calculate_signals() == []
    urlopen.assert_not_called()


def test_fills_are_saved_to_holdings(tmp_path):
    plugin = _plugin(tmp_path)
    plugin.on_order_fill(_order(1, quantity=3))
    plugin.on_order_fill(_order(2, action="SELL", quantity=1))
    assert _plugin(tmp_path).get_effective_position("AAPL")[0] == 2


def test_repeated_fill_callback_is_booked_once(tmp_path):
    plugin = _plugin(tmp_path)
    plugin.on_order_fill(_order(1, quantity=3))
    plugin.on_order_fill(_order(1, quantity=3))
    assert plugin.get_effective_position("AAPL")[0] == 3


def test_no_second_buy_while_an_order_is_open(tmp_path):
    plugin = _plugin(tmp_path)
    plugin.on_order_status(_order(7, status=OrderStatus.SUBMITTED))
    with _answer([55] * 7):
        assert plugin.calculate_signals() == []
        plugin.on_order_status(_order(7, status=OrderStatus.CANCELLED))
        assert len(plugin.calculate_signals()) == 1


def test_non_stock_instruments_are_skipped(tmp_path):
    plugin = _plugin(tmp_path, "EUR", sec_type="CASH")
    with patch(URLOPEN) as urlopen:
        assert plugin.calculate_signals() == []
    urlopen.assert_not_called()


def test_mood_request_reports_the_reading(tmp_path):
    plugin = _plugin(tmp_path)
    with _answer([55, 58, 52, 57, 54, 56, 30]):
        response = plugin.handle_request("mood", {})
    row = response["data"]["AAPL"]
    assert response["success"]
    assert row["buys_allowed"] is False
    assert row["value"] == 30
    assert row["day"] == _series([0] * 7)[-1][0]
    assert "30" in row["reason"]


def test_unknown_request(tmp_path):
    assert not _plugin(tmp_path).handle_request("nope", {})["success"]


def test_shipped_plugin_loads_with_its_instrument_list():
    plugin = MoodGatePlugin()
    plugin._load_instruments()
    assert [i.symbol for i in plugin.instruments] == ["AAPL"]


@pytest.mark.parametrize("values", [
    [50, 50, 50, 50, 50, 50, float("nan")],
    [50, 50, 50, 50, 50, 50, float("inf")],
    [50, 50, 50, 50, 50, 50, 1000],
    [50, 50, 50, 50, 50, 50, True],
    [50, 50, 50, 50, 50, 50, "70"],
    [10**400, 10**400, 10**400, 10**400, 10**400, 10**400, 30],
])
def test_value_that_is_not_on_the_scale_holds_the_buy(tmp_path, values):
    plugin = _plugin(tmp_path)

    with _answer(values):
        assert plugin.calculate_signals() == []
        assert plugin.reading(plugin.enabled_instruments[0]).reason == "request failed"


def _refusal(status, body):
    return urllib.error.HTTPError("url", status, "refused", None, io.BytesIO(body))


def _error_body(code, message):
    return json.dumps({"success": False, "error": {"code": code, "message": message}}).encode()


@pytest.mark.parametrize("status, body, shown", [
    (401, _error_body("invalid_api_key", "Invalid or revoked API key."), "Invalid or revoked API key."),
    (429, _error_body("credits_exhausted", "You've used all your credits for this period."), "used all your credits"),
    (429, _error_body("rate_limited", "Hourly request limit reached."), "Hourly request limit reached."),
    (403, _error_body("tier_restricted", "Your plan includes up to 7 days of history."), "up to 7 days"),
    (401, b"", "the API key was not accepted"),
    (429, b"<html>", "no requests left"),
    (503, b"[]", "the request was not served"),
])
def test_a_refusal_is_explained_to_the_user(tmp_path, status, body, shown):
    plugin = _plugin(tmp_path)
    with patch(URLOPEN, side_effect=_refusal(status, body)):
        row = plugin.handle_request("mood", {})["data"]["AAPL"]
    assert row["buys_allowed"] is False
    assert f"HTTP {status}" in row["reason"]
    assert shown in row["reason"]
    assert "test-key" not in row["reason"]


def test_a_longer_window_is_asked_for_when_set(tmp_path, monkeypatch):
    monkeypatch.setattr(MoodGatePlugin, "DAYS", 30)
    plugin = _plugin(tmp_path)
    with _answer([55] * 30) as urlopen:
        plugin.calculate_signals()
    assert urlopen.call_args.args[0].full_url.endswith("&days=30")


def test_a_reply_about_another_company_means_no_buy(tmp_path):
    plugin = _plugin(tmp_path, "SNOW")
    with patch(URLOPEN, side_effect=lambda *a, **k: _reply([55] * 7, identifier="SNOWX")):
        assert plugin.calculate_signals() == []
