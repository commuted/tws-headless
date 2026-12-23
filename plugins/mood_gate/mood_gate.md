# mood_gate

Keeps `TARGET_SHARES` (1 by default) of every stock or ETF listed in
`instruments.json`, and holds the BUY back while the public tone about that
symbol is sharply negative.

The tone is the [AssetFeed Sentiment Index](https://assetfeed.com/market-data/api?utm_source=github&utm_medium=pr&utm_campaign=integrations&utm_content=tws-headless):
one value a day from 0 (very bearish) to 100 (very bullish), based on how people
write about the symbol. It is not a price and not a trading signal. The plugin
never sells; the tone can only delay a buy.

## Run

```bash
export ASSETFEED_API_KEY=...          # set before starting the engine
./ibctl.py plugin load  plugins.mood_gate
./ibctl.py plugin start mood_gate
./ibctl.py plugin request mood_gate mood
./ibctl.py plugin trigger mood_gate
```

Start with the engine in `dry_run` mode. The shipped `instruments.json` lists
AAPL only; edit it to choose your own symbols.

## When buys are held

The plugin asks for the last 7 days and looks at the newest day that has a value.
That day can be the day before yesterday. If your key allows more history, set
`MoodGatePlugin.DAYS` to 14, 30, 90, 180 or 365; the average in the table then
covers that longer window.

| Situation | Buy |
|---|---|
| Newest value is 20 or lower | held |
| Newest value is 40 or lower and 15 or more points under the average of the earlier days (at least 3 of them) | held |
| No key, request failed, or no value in the last 4 days | held |
| Anything else | allowed |

A `null` day means too few posts to tell. It is skipped, not read as zero.

When the API refuses a request (a wrong key, no requests left, more days than
the key allows), `plugin request mood_gate mood` and the log show the status and
the server's explanation.

The thresholds are the defaults of `judge()` in `plugin.py`.

## Limits

- Stocks and ETFs only (`sec_type` `STK`). IB reports ETFs as `STK`, so add the
  ones you use to `MoodGatePlugin.ETFS`.
- At most one BUY signal per symbol per UTC day, and none while an order for the
  symbol is open. In `dry_run` nothing fills, so the signal returns the next day.
- One request per symbol per day; a failed one is retried after an hour.
