# Strategy Evolution Log

This file records important AGA strategy issues, fixes, research insights, and operational changes. Future instances should read this together with `STRATEGY.md` before modifying the bot.

## 2026-05-07 - May 7 Paper Trades Marked Contaminated

### Status

May 7 paper trades generated before the payout-guard fix are contaminated and should not be used to evaluate the strategy.

The contaminated paper orders were archived before cleanup here:

```text
data/contaminated_may7_strategy_v6_archive.json
```

Archive summary:

- Archived paper orders: 2,384
- Affected May 7 events with orders: 22
- Events with negative if-wins PnL on every owned bucket: 10

All-negative basket examples from the archive:

| Event | Net cost | Best if-wins PnL | Worst if-wins PnL |
|---|---:|---:|---:|
| highest-temperature-in-amsterdam-on-may-7-2026 | 117.83 | -7.68 | -52.28 |
| highest-temperature-in-beijing-on-may-7-2026 | 120.95 | -8.45 | -52.78 |
| highest-temperature-in-cape-town-on-may-7-2026 | 111.59 | -2.29 | -46.04 |
| highest-temperature-in-chongqing-on-may-7-2026 | 121.97 | -9.48 | -56.43 |
| highest-temperature-in-london-on-may-7-2026 | 104.94 | -2.38 | -39.39 |
| highest-temperature-in-los-angeles-on-may-7-2026 | 101.91 | -5.94 | -82.14 |
| highest-temperature-in-milan-on-may-7-2026 | 109.78 | -4.97 | -44.23 |
| highest-temperature-in-shanghai-on-may-7-2026 | 131.76 | -19.36 | -66.21 |
| highest-temperature-in-tokyo-on-may-7-2026 | 106.78 | -4.71 | -41.23 |
| lowest-temperature-in-nyc-on-may-7-2026 | 171.13 | -59.97 | -105.74 |

### Root Cause

The whale-style upgrade correctly moved AGA away from tail-only sniping, but the first target-payout ladder version was too permissive.

Three problems combined:

1. Core interval ladders could be accepted even when the selected Yes asks summed above 1.00. With equal-share target-payout sizing, an ask sum above 1.00 creates a mathematically negative payout ladder.
2. The bot accumulated new core intervals over repeated cycles but only had pruning logic for tails, not stale core exposure.
3. Nowcast-adjusted bucket probabilities could sum above 1.00 because each bucket was adjusted independently and the vector was not normalized after nowcast blending.

### Required Fixes

The next strategy version must:

- Normalize nowcast-adjusted probabilities when the bucket vector sums above 1.00.
- Reject core interval ladders when selected asks exceed the configured one-share payout guard.
- Prevent no-hole filler buckets from pushing the selected ladder above the payout guard.
- Run a post-order payoff guard before recording paper buys.
- Reject new buys when the resulting owned payoff vector would be negative across every owned bucket.
- Treat May 7 pre-fix paper data as contaminated and exclude it from strategy evaluation.

### Operational Cleanup

After this archive was written, active May 7 paper-trading rows were cleared from:

- `paper_orders`
- `bucket_scores`
- `metric_events`

Forecast snapshots, METAR observations, calibration state, and market snapshots were intentionally preserved because they are data inputs, not contaminated paper-trade decisions.

### Fix Implemented

The upgraded version adds three payout-safety guards:

- Nowcast-adjusted probabilities are normalized when the bucket vector sums above 1.00.
- Core interval ladders are rejected when selected asks exceed `core_interval_max_ask_sum`, currently defaulted to `0.98`.
- Before paper buys are recorded, the proposed post-trade payoff vector is simulated. If every owned bucket would have negative if-wins PnL, all new buy orders from that pass are rejected with `payoff guard rejected all-negative owned basket`.

Verification after the cleanup and patch:

- Unit/integration tests: 50 passed.
- Ruff: passed.
- Mypy: passed.
- Clean May 7 verification pass: 21 events with orders, 0 all-negative baskets.

## 2026-05-07 - Order Book Freshness Guard

### Status

The post-payout-fix May 7 rows were not protected by an explicit order-book freshness guard. They were archived and cleared from active paper state.

Archive:

```text
data/may7_prefreshness_guard_archive.json
```

SQLite backup before cleanup:

```text
data/codex_aga_allcities_v6_before_freshness_cleanup_20260507_101356.sqlite
```

### Finding

Paper orders were not hallucinated in the sense of inventing prices from nowhere. Recent paper order prices generally matched previously stored websocket market snapshots.

However, not every paper buy was made immediately after that token's book changed. The strategy used the latest cached snapshot in memory, and some matching snapshots were several minutes old. That means the prior paper rows were not strong enough evidence for real fillability at the displayed price.

Examples observed before the guard:

- London high 15C: source snapshot age about 0.1s, acceptable.
- Miami high 88-89F: some snapshots were about 17s to 190s old.
- Milan high 23C: one snapshot match was over 1000s old.

### Fix Implemented

Added:

```text
max_order_book_age_seconds = 30.0
```

Any bucket whose cached order book snapshot is older than this limit is rejected before scoring can create a paper buy. The rejection reason is logged as:

```text
order book stale X.Xs above 30.0s
```

Verification:

- Unit/integration tests: 51 passed.
- Ruff: passed.
- Mypy: passed.

### Interpretation Rule

From this point forward, paper orders should be treated as freshness-guarded, but still paper fills. They prove the strategy observed a recent CLOB ask, not that a real authenticated order would have received queue priority or filled in production.

## 2026-05-07 - Token-Aware Websocket Hot Path

### Finding

The 30 second freshness guard prevented stale paper buys, but the daemon still recomputed all configured city/day events after a market websocket update. That created unnecessary latency and wasted CPU because a one-token book update for Amsterdam did not need to rescore London, Miami, Tokyo, and every other event first.

### Fix Implemented

The realtime Polymarket client now records which token IDs changed for every websocket update sequence. The daemon builds a token-to-event index at startup and, after a websocket wakeup, rescans only the affected event or events.

The debounce window was reduced:

```text
market_update_debounce_seconds = 0.25
```

Paper orders now store audit fields:

```text
market_snapshot_at
market_update_sequence
```

### Interpretation Rule

Paper orders after this change are still simulated fills. They should be interpreted as: the strategy saw a websocket-backed order book snapshot for that bucket, the snapshot was fresh enough to pass the 30 second guard, and the paper order records which market update sequence it used.

### Cleanup Note

An initial cleanup query used the ISO date string `2026-05-07`, but active Polymarket event IDs use the slug form `may-7-2026`. After catching that mismatch, all active May 7 paper rows matching `may-7-2026` were backed up, archived, and cleared.

Archive:

```text
data/may7_prefastpath_cleanup_archive_20260507_145713.json
```

SQLite backup:

```text
data/codex_aga_allcities_v6_before_fastpath_cleanup_20260507_145713.sqlite
```

## 2026-05-07 - May 8 Market Rollover

### Change

Active Gamma/Polymarket weather markets were discovered into:

```text
config/events.discovered.toml
```

The live config was backed up, then 22 May 8 reviewed events were appended for the focus city set and configured low-temperature markets.

Backup:

```text
config/events.before_may8_append.toml
```

Added May 8 events:

- Highest temperature: Tokyo, London, Shanghai, Singapore, Wellington, Taipei, Madrid, Beijing, Miami, NYC, Los Angeles, Chongqing, Seattle, Milan, Amsterdam, Atlanta, Cape Town.
- Lowest temperature: Tokyo, Shanghai, London, NYC, Miami.

Hong Kong was not present in the active discovery result.

### Daemon Reload Upgrade

The daemon now receives the config path from the CLI and checks the config file every `15` seconds. If the file changes and validates, it rebuilds API clients and the CLOB websocket subscription so newly appended token IDs are watched without needing a manual restart.

Current reload setting:

```text
config_reload_seconds = 15.0
```

Operational note: runtime paths and the metrics HTTP server are still treated as startup settings. This hot reload is intended for adding/removing event entries and token IDs.

## 2026-05-08 - Official Settlement Resolver Fix

### Issue

The dashboard incorrectly marked Atlanta May 7 as resolved to `76-77F` because it used the bot's METAR-derived high of `77.0F`.

Polymarket officially resolved the market to `72-73F`. Gamma showed that bucket's YES outcome price as `1` and every other bucket's YES outcome price as `0`.

### Root Cause

The dashboard resolver trusted reconstructed weather observations before official Polymarket market outcomes. METAR/Xweather/METAR-derived highs are useful for nowcasting and research, but they are not authoritative once a market is resolved.

### Fix

Added an official settlement sync path:

- Fetches Gamma event-by-slug metadata.
- Parses closed bucket markets using `outcomePrices`.
- Stores official winners in `official_settlements`.
- Dashboard now prefers official Polymarket settlement rows over reconstructed METAR highs/lows.

Atlanta May 7 is now stored as:

```text
winner_bucket_label = 72-73F
source = gamma_outcome_prices
```

The corrected dashboard result is:

```text
realized_pnl = -4.05
realized_roi = -100%
```

### Prevention

The daemon syncs official settlements for configured same-day/past events. Database indexes were added for dashboard stability as the local dataset grows.
