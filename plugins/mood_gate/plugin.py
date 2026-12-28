"""
plugins/mood_gate/plugin.py

Keeps TARGET_SHARES of every stock or ETF in instruments.json, and holds the
BUY signal back while the public tone about that symbol is sharply negative.

The tone is the AssetFeed Sentiment Index: one value a day, from 0 (very
bearish) to 100 (very bullish), built from how people write about the symbol.
It is not a price and not a trading signal; here it can only stop a buy, never
start a sell.

Usage:
    export ASSETFEED_API_KEY=...        # before starting the engine
    plugin load plugins.mood_gate
    plugin start mood_gate
    plugin request mood_gate mood       # what it reads now
    plugin trigger mood_gate            # produce signals
"""

import http.client
import json
import logging
import os
import urllib.error
import urllib.parse
import urllib.request
from dataclasses import asdict, dataclass
from datetime import date, datetime, timedelta, timezone
from decimal import Decimal
from pathlib import Path
from typing import Dict, List, Optional, Sequence, Tuple

from plugins.base import PluginBase, PluginInstrument, TradeSignal

logger = logging.getLogger(__name__)

API_URL = "https://api.assetfeed.com/api/v2/get_chart_data"
KEY_ENV = "ASSETFEED_API_KEY"


@dataclass(frozen=True)
class MoodReading:
    """What the gate decided for one symbol, and why."""

    allowed: bool
    reason: str
    value: Optional[float] = None   # latest published value
    day: Optional[str] = None       # the day that value belongs to
    usual: Optional[float] = None   # average of the earlier published days


def judge(
    series: Sequence[Tuple[str, Optional[float]]],
    today: date,
    very_bearish: float = 20,
    bearish: float = 40,
    sharp_drop: float = 15,
    max_age_days: int = 4,
) -> MoodReading:
    """
    Decide whether new buys are allowed from daily (date, value) points.

    A None value is a day with too few posts to tell: it is skipped, never
    counted as zero. Buys are held when the latest value is very bearish, when
    it is bearish and well below the earlier days, and when there is no recent
    value at all.
    """
    points = sorted((day, value) for day, value in series if value is not None)
    if not points or (today - date.fromisoformat(points[-1][0])).days > max_age_days:
        return MoodReading(False, "no recent reading")

    day, value = points[-1]
    earlier = [v for _, v in points[:-1]]
    usual = sum(earlier) / len(earlier) if earlier else None

    if value <= very_bearish:
        return MoodReading(False, f"very bearish: {value} on {day}", value, day, usual)
    if value <= bearish and len(earlier) >= 3 and usual - value >= sharp_drop:
        return MoodReading(
            False,
            f"sharp turn: {value} on {day}, earlier days averaged {usual:.0f}",
            value, day, usual,
        )
    return MoodReading(True, f"{value} on {day}", value, day, usual)


def _explain(error: urllib.error.HTTPError) -> str:
    """The server's own explanation of a refusal when it sends one."""
    try:
        return str(json.load(error)["error"]["message"])
    except (OSError, ValueError, KeyError, TypeError, AttributeError):
        pass
    if error.code == 401:
        return "the API key was not accepted"
    if error.code == 429:
        return "this key has no requests left for now"
    return "the request was not served"


class MoodGatePlugin(PluginBase):
    """Tops instruments up to TARGET_SHARES unless the tone turned sharply negative."""

    VERSION = "1.0.0"
    INSTRUMENT_COMPLIANCE = True

    TARGET_SHARES = 1
    # Days of history to ask for: 3, 7, 14, 30, 90, 180 or 365, if the key allows it.
    DAYS = 7
    # IB reports ETFs as STK; the API wants to know which is which.
    ETFS = frozenset({"DIA", "GLD", "IWM", "QQQ", "SPY", "TLT", "VNQ"})
    RETRY_AFTER = timedelta(hours=1)
    TIMEOUT_SECONDS = 10

    def __init__(
        self,
        base_path: Optional[Path] = None,
        portfolio=None,
        shared_holdings=None,
        message_bus=None,
    ):
        super().__init__(
            "mood_gate", base_path, portfolio, shared_holdings, message_bus,
        )
        self._readings: Dict[str, Tuple[datetime, MoodReading]] = {}
        self._signalled: Dict[str, str] = {}
        self._open_orders: Dict[int, str] = {}
        self._booked_orders: set = set()

    @property
    def description(self) -> str:
        return (
            f"Keeps {self.TARGET_SHARES} share(s) of each listed stock or ETF, "
            "holding buys while the public tone is sharply negative."
        )

    # -------------------------------------------------------------------------
    # Lifecycle
    # -------------------------------------------------------------------------

    def start(self) -> bool:
        self._signalled = dict(self.load_state().get("signalled", {}))
        if not os.environ.get(KEY_ENV):
            logger.warning(f"[{self.name}] {KEY_ENV} is not set: no buys will be signalled")
        return True

    def stop(self) -> bool:
        return True

    def freeze(self) -> bool:
        return True

    def resume(self) -> bool:
        return True

    # -------------------------------------------------------------------------
    # The reading
    # -------------------------------------------------------------------------

    def _fetch(self, instrument: PluginInstrument) -> List[Tuple[str, Optional[float]]]:
        query = urllib.parse.urlencode({
            "class": "etf" if instrument.symbol in self.ETFS else "stock",
            "identifier": instrument.symbol,
            "kind": "index",
            "days": self.DAYS,
        })
        request = urllib.request.Request(
            f"{API_URL}?{query}",
            headers={
                "Authorization": f"Bearer {os.environ[KEY_ENV]}",
                "User-Agent": "tws-headless-mood-gate",
            },
        )
        with urllib.request.urlopen(request, timeout=self.TIMEOUT_SECONDS) as response:
            body = json.load(response)
        # With no exact ticker the API searches by name and may answer about
        # another company.
        answered = str(body["data"]["asset"]["identifier"])
        if answered.upper() != instrument.symbol.upper():
            raise ValueError(f"the reply is about {answered!r:.40}")
        series = [(point["date"], point["value"]) for point in body["data"]["series"]]
        for _, value in series:
            # also rejects NaN and infinity, which the JSON parser lets through
            if value is not None and not (type(value) in (int, float) and 0 <= value <= 100):
                raise ValueError(f"unexpected index value: {value!r:.40}")
        return series

    def reading(self, instrument: PluginInstrument) -> MoodReading:
        """Today's reading for one instrument, fetched at most once a day."""
        now = datetime.now(timezone.utc)
        cached = self._readings.get(instrument.symbol)
        if cached:
            fetched_at, result = cached
            fresh = (
                now - fetched_at < self.RETRY_AFTER if result.value is None
                else fetched_at.date() == now.date()
            )
            if fresh:
                return result

        if not os.environ.get(KEY_ENV):
            return MoodReading(False, f"{KEY_ENV} is not set")

        try:
            result = judge(self._fetch(instrument), now.date())
        except urllib.error.HTTPError as error:
            refusal = f"request refused: HTTP {error.code}, {_explain(error)}"
            logger.warning(f"[{self.name}] No reading for {instrument.symbol}: {refusal}")
            result = MoodReading(False, refusal)
        except (OSError, http.client.HTTPException, ValueError, KeyError, TypeError) as error:
            logger.warning(f"[{self.name}] No reading for {instrument.symbol}: {error}")
            result = MoodReading(False, "request failed")

        self._readings[instrument.symbol] = (now, result)
        return result

    # -------------------------------------------------------------------------
    # Signals and fills
    # -------------------------------------------------------------------------

    def calculate_signals(self) -> List[TradeSignal]:
        today = datetime.now(timezone.utc).date().isoformat()
        signals = []

        for instrument in self.enabled_instruments:
            symbol = instrument.symbol
            if instrument.sec_type != "STK":
                continue
            held = self.get_effective_position(symbol)[0]
            missing = int(self.TARGET_SHARES - held)
            if (
                missing <= 0
                or symbol in self._open_orders.values()
                or self._signalled.get(symbol) == today
            ):
                continue

            mood = self.reading(instrument)
            if not mood.allowed:
                logger.info(f"[{self.name}] Holding the buy of {symbol}: {mood.reason}")
                continue

            signals.append(TradeSignal(
                symbol=symbol,
                action="BUY",
                quantity=Decimal(missing),
                reason=f"Below target; tone {mood.reason}",
            ))
            self._signalled[symbol] = today

        if signals:
            self.save_state({"signalled": self._signalled})
        return signals

    def on_order_status(self, order_record) -> None:
        if order_record.is_complete:
            self._open_orders.pop(order_record.order_id, None)
        else:
            self._open_orders[order_record.order_id] = order_record.symbol

    def on_order_fill(self, order_record) -> None:
        # IB can report the same fill more than once.
        if self._holdings is None or order_record.order_id in self._booked_orders:
            return
        self._booked_orders.add(order_record.order_id)

        quantity = float(order_record.filled_quantity or 0)
        if order_record.action == "BUY":
            self._holdings.add_position(
                order_record.symbol, quantity, float(order_record.avg_fill_price or 0),
            )
        else:
            self._holdings.remove_position(order_record.symbol, quantity)
        self.save_holdings()

    # -------------------------------------------------------------------------
    # Requests
    # -------------------------------------------------------------------------

    def handle_request(self, request_type: str, payload: Dict) -> Dict:
        if request_type == "mood":
            rows = {}
            for instrument in self.enabled_instruments:
                if instrument.sec_type != "STK":
                    continue
                row = asdict(self.reading(instrument))
                row["buys_allowed"] = row.pop("allowed")
                rows[instrument.symbol] = row
            return {"success": True, "data": rows}
        return {"success": False, "message": f"Unknown request: {request_type}"}

    def cli_help(self) -> str:
        return (
            "mood_gate commands:\n"
            "  plugin request mood_gate mood    latest reading and whether buys are held\n"
            "  plugin trigger mood_gate         signal the missing shares"
        )
