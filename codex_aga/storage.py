from __future__ import annotations

import json
import sqlite3
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

from .models import (
    CalibrationState,
    EventRunSummary,
    ForecastSnapshot,
    MetarObservation,
    OrderBookSnapshot,
    PaperOrder,
    PaperPosition,
)
from .scoring import BucketScore
from .settlement import OfficialSettlement


def _dt(value: datetime | None) -> str | None:
    return value.isoformat() if value is not None else None


def _parse_dt(value: str | None) -> datetime | None:
    if value is None:
        return None
    return datetime.fromisoformat(value)


class Storage:
    def __init__(self, path: Path) -> None:
        self.path = path
        self.path.parent.mkdir(parents=True, exist_ok=True)
        self.conn = sqlite3.connect(self.path)
        self.conn.row_factory = sqlite3.Row
        self.initialize()

    def close(self) -> None:
        self.conn.close()

    def initialize(self) -> None:
        self.conn.executescript(
            """
            CREATE TABLE IF NOT EXISTS forecast_snapshots (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                event_id TEXT NOT NULL,
                as_of TEXT NOT NULL,
                target_date TEXT NOT NULL,
                ensemble_values_json TEXT NOT NULL,
                ensemble_mean REAL NOT NULL,
                ensemble_variance REAL NOT NULL
            );
            CREATE TABLE IF NOT EXISTS metar_observations (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                station_icao TEXT NOT NULL,
                observed_at TEXT NOT NULL,
                temperature REAL NOT NULL,
                raw_text TEXT NOT NULL
            );
            CREATE TABLE IF NOT EXISTS calibration_state (
                event_id TEXT PRIMARY KEY,
                a REAL NOT NULL,
                b REAL NOT NULL,
                c REAL NOT NULL,
                d REAL NOT NULL,
                residual_bias REAL NOT NULL,
                residual_variance REAL NOT NULL,
                sample_count INTEGER NOT NULL,
                updated_at TEXT
            );
            CREATE TABLE IF NOT EXISTS market_snapshots (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                token_id TEXT NOT NULL,
                captured_at TEXT NOT NULL,
                best_bid REAL,
                best_ask REAL,
                last_trade_price REAL
            );
            CREATE TABLE IF NOT EXISTS paper_orders (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                event_id TEXT NOT NULL,
                token_id TEXT NOT NULL,
                bucket_label TEXT NOT NULL,
                price REAL NOT NULL,
                size REAL NOT NULL,
                notional REAL NOT NULL,
                model_probability REAL NOT NULL,
                implied_edge REAL NOT NULL,
                z_score REAL NOT NULL,
                created_at TEXT NOT NULL,
                expected_value REAL NOT NULL DEFAULT 0.0,
                confidence_score REAL NOT NULL DEFAULT 0.0,
                confidence_adjusted_edge REAL NOT NULL DEFAULT 0.0,
                role TEXT NOT NULL DEFAULT 'legacy_tail',
                diagnostic_labels_json TEXT NOT NULL DEFAULT '[]',
                simulated_fill INTEGER NOT NULL DEFAULT 1,
                side TEXT NOT NULL DEFAULT 'BUY',
                market_snapshot_at TEXT,
                market_update_sequence INTEGER
            );
            CREATE TABLE IF NOT EXISTS bucket_scores (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                event_id TEXT NOT NULL,
                token_id TEXT NOT NULL,
                bucket_label TEXT NOT NULL,
                captured_at TEXT NOT NULL,
                raw_probability REAL NOT NULL,
                model_probability REAL NOT NULL,
                nowcast_probability REAL,
                ask_price REAL,
                bid_price REAL,
                edge REAL NOT NULL,
                expected_value REAL NOT NULL,
                implied_odds_edge REAL NOT NULL,
                confidence_score REAL NOT NULL,
                confidence_adjusted_edge REAL NOT NULL,
                z_score REAL NOT NULL,
                role TEXT NOT NULL,
                diagnostic_labels_json TEXT NOT NULL,
                rejected_reason TEXT
            );
            CREATE TABLE IF NOT EXISTS metric_events (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                event_id TEXT NOT NULL,
                captured_at TEXT NOT NULL,
                payload_json TEXT NOT NULL
            );
            CREATE TABLE IF NOT EXISTS official_settlements (
                event_id TEXT PRIMARY KEY,
                checked_at TEXT NOT NULL,
                resolved INTEGER NOT NULL,
                winner_token_id TEXT,
                winner_bucket_label TEXT,
                source TEXT NOT NULL,
                raw_json TEXT NOT NULL
            );
            CREATE INDEX IF NOT EXISTS idx_paper_orders_event_id
                ON paper_orders(event_id);
            CREATE INDEX IF NOT EXISTS idx_metric_events_event_id_id
                ON metric_events(event_id, id);
            CREATE INDEX IF NOT EXISTS idx_metar_observations_station_time
                ON metar_observations(station_icao, observed_at);
            """
        )
        self._ensure_paper_order_columns()
        self.conn.commit()

    def _ensure_paper_order_columns(self) -> None:
        existing = {
            row["name"]
            for row in self.conn.execute("PRAGMA table_info(paper_orders)").fetchall()
        }
        additions = {
            "expected_value": "REAL NOT NULL DEFAULT 0.0",
            "confidence_score": "REAL NOT NULL DEFAULT 0.0",
            "confidence_adjusted_edge": "REAL NOT NULL DEFAULT 0.0",
            "role": "TEXT NOT NULL DEFAULT 'legacy_tail'",
            "diagnostic_labels_json": "TEXT NOT NULL DEFAULT '[]'",
            "simulated_fill": "INTEGER NOT NULL DEFAULT 1",
            "side": "TEXT NOT NULL DEFAULT 'BUY'",
            "market_snapshot_at": "TEXT",
            "market_update_sequence": "INTEGER",
        }
        for column, ddl in additions.items():
            if column not in existing:
                self.conn.execute(f"ALTER TABLE paper_orders ADD COLUMN {column} {ddl}")

    def record_forecast(self, snapshot: ForecastSnapshot) -> None:
        self.conn.execute(
            """
            INSERT INTO forecast_snapshots
            (event_id, as_of, target_date, ensemble_values_json, ensemble_mean, ensemble_variance)
            VALUES (?, ?, ?, ?, ?, ?)
            """,
            (
                snapshot.event_id,
                _dt(snapshot.as_of),
                snapshot.target_date,
                json.dumps(snapshot.ensemble_values),
                snapshot.ensemble_mean,
                snapshot.ensemble_variance,
            ),
        )
        self.conn.commit()

    def latest_forecast(self, event_id: str) -> ForecastSnapshot | None:
        row = self.conn.execute(
            """
            SELECT *
            FROM forecast_snapshots
            WHERE event_id = ?
            ORDER BY id DESC
            LIMIT 1
            """,
            (event_id,),
        ).fetchone()
        if row is None:
            return None
        raw_values = json.loads(str(row["ensemble_values_json"]))
        values = tuple(float(value) for value in raw_values)
        return ForecastSnapshot(
            event_id=str(row["event_id"]),
            as_of=_parse_dt(row["as_of"]) or datetime.now(UTC),
            target_date=str(row["target_date"]),
            ensemble_values=values,
            ensemble_mean=float(row["ensemble_mean"]),
            ensemble_variance=float(row["ensemble_variance"]),
        )

    def record_metar(self, observation: MetarObservation | None) -> None:
        if observation is None:
            return
        self.conn.execute(
            """
            INSERT INTO metar_observations
            (station_icao, observed_at, temperature, raw_text)
            VALUES (?, ?, ?, ?)
            """,
            (
                observation.station_icao,
                _dt(observation.observed_at),
                observation.temperature,
                observation.raw_text,
            ),
        )
        self.conn.commit()

    def current_observed_high(self, station_icao: str, target_date: str) -> float | None:
        row = self.conn.execute(
            """
            SELECT MAX(temperature) AS current_high
            FROM metar_observations
            WHERE station_icao = ? AND substr(observed_at, 1, 10) = ?
            """,
            (station_icao.upper(), target_date),
        ).fetchone()
        if row is None or row["current_high"] is None:
            return None
        return float(row["current_high"])

    def current_observed_low(self, station_icao: str, target_date: str) -> float | None:
        row = self.conn.execute(
            """
            SELECT MIN(temperature) AS current_low
            FROM metar_observations
            WHERE station_icao = ? AND substr(observed_at, 1, 10) = ?
            """,
            (station_icao.upper(), target_date),
        ).fetchone()
        if row is None or row["current_low"] is None:
            return None
        return float(row["current_low"])

    def get_calibration(self, event_id: str) -> CalibrationState:
        row = self.conn.execute(
            "SELECT * FROM calibration_state WHERE event_id = ?",
            (event_id,),
        ).fetchone()
        if row is None:
            return CalibrationState(event_id=event_id)
        return CalibrationState(
            event_id=row["event_id"],
            a=float(row["a"]),
            b=float(row["b"]),
            c=float(row["c"]),
            d=float(row["d"]),
            residual_bias=float(row["residual_bias"]),
            residual_variance=float(row["residual_variance"]),
            sample_count=int(row["sample_count"]),
            updated_at=_parse_dt(row["updated_at"]),
        )

    def save_calibration(self, state: CalibrationState) -> None:
        self.conn.execute(
            """
            INSERT INTO calibration_state
            (event_id, a, b, c, d, residual_bias, residual_variance, sample_count, updated_at)
            VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
            ON CONFLICT(event_id) DO UPDATE SET
                a=excluded.a,
                b=excluded.b,
                c=excluded.c,
                d=excluded.d,
                residual_bias=excluded.residual_bias,
                residual_variance=excluded.residual_variance,
                sample_count=excluded.sample_count,
                updated_at=excluded.updated_at
            """,
            (
                state.event_id,
                state.a,
                state.b,
                state.c,
                state.d,
                state.residual_bias,
                state.residual_variance,
                state.sample_count,
                _dt(state.updated_at),
            ),
        )
        self.conn.commit()

    def record_market_snapshot(self, snapshot: OrderBookSnapshot) -> None:
        self.conn.execute(
            """
            INSERT INTO market_snapshots
            (token_id, captured_at, best_bid, best_ask, last_trade_price)
            VALUES (?, ?, ?, ?, ?)
            """,
            (
                snapshot.token_id,
                _dt(snapshot.captured_at),
                snapshot.best_bid,
                snapshot.best_ask,
                snapshot.last_trade_price,
            ),
        )
        self.conn.commit()

    def event_exposure(self, event_id: str) -> float:
        row = self.conn.execute(
            "SELECT COALESCE(SUM(notional), 0.0) AS exposure FROM paper_orders WHERE event_id = ?",
            (event_id,),
        ).fetchone()
        return float(row["exposure"])

    def record_paper_orders(self, orders: list[PaperOrder]) -> None:
        if not orders:
            return
        self.conn.executemany(
            """
            INSERT INTO paper_orders
            (event_id, token_id, bucket_label, price, size, notional,
             model_probability, implied_edge, z_score, created_at, expected_value,
             confidence_score, confidence_adjusted_edge, role, diagnostic_labels_json,
             simulated_fill, side, market_snapshot_at, market_update_sequence)
            VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            """,
            [
                (
                    order.event_id,
                    order.token_id,
                    order.bucket_label,
                    order.price,
                    order.size,
                    order.notional,
                    order.model_probability,
                    order.implied_edge,
                    order.z_score,
                    _dt(order.created_at),
                    order.expected_value,
                    order.confidence_score,
                    order.confidence_adjusted_edge,
                    order.role,
                    json.dumps(order.diagnostic_labels),
                    int(order.simulated_fill),
                    order.side,
                    _dt(order.market_snapshot_at),
                    order.market_update_sequence,
                )
                for order in orders
            ],
        )
        self.conn.commit()

    def event_positions(self, event_id: str) -> dict[str, PaperPosition]:
        rows = self.conn.execute(
            """
            SELECT event_id, token_id, bucket_label,
                   SUM(CASE WHEN side = 'SELL' THEN -size ELSE size END) AS net_size,
                   SUM(notional) AS net_cost,
                   MAX(role) AS last_role
            FROM paper_orders
            WHERE event_id = ?
            GROUP BY event_id, token_id, bucket_label
            HAVING ABS(net_size) > 1e-9
            """,
            (event_id,),
        ).fetchall()
        positions: dict[str, PaperPosition] = {}
        for row in rows:
            net_size = float(row["net_size"])
            net_cost = float(row["net_cost"])
            positions[str(row["token_id"])] = PaperPosition(
                event_id=str(row["event_id"]),
                token_id=str(row["token_id"]),
                bucket_label=str(row["bucket_label"]),
                net_size=net_size,
                net_cost=net_cost,
                avg_entry_price=(net_cost / net_size if net_size > 0 else None),
                last_role=str(row["last_role"]) if row["last_role"] is not None else None,
            )
        return positions

    def record_bucket_scores(self, scores: list[BucketScore]) -> None:
        if not scores:
            return
        self.conn.executemany(
            """
            INSERT INTO bucket_scores
            (event_id, token_id, bucket_label, captured_at, raw_probability,
             model_probability, nowcast_probability, ask_price, bid_price, edge,
             expected_value, implied_odds_edge, confidence_score,
             confidence_adjusted_edge, z_score, role, diagnostic_labels_json,
             rejected_reason)
            VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            """,
            [
                (
                    score.event_id,
                    score.bucket.token_id,
                    score.bucket.label,
                    _dt(score.captured_at),
                    score.raw_probability,
                    score.model_probability,
                    score.nowcast_probability,
                    score.ask_price,
                    score.bid_price,
                    score.edge,
                    score.expected_value,
                    score.implied_odds_edge,
                    score.confidence_score,
                    score.confidence_adjusted_edge,
                    score.z_score,
                    score.role,
                    json.dumps(score.diagnostic_labels),
                    score.rejected_reason,
                )
                for score in scores
            ],
        )
        self.conn.commit()

    def record_metric(self, event_id: str, payload: dict[str, Any]) -> None:
        self.conn.execute(
            """
            INSERT INTO metric_events (event_id, captured_at, payload_json)
            VALUES (?, ?, ?)
            """,
            (event_id, _dt(datetime.now(UTC)), json.dumps(payload, sort_keys=True)),
        )
        self.conn.commit()

    def record_official_settlement(self, settlement: OfficialSettlement) -> None:
        self.conn.execute(
            """
            INSERT INTO official_settlements
            (event_id, checked_at, resolved, winner_token_id, winner_bucket_label, source, raw_json)
            VALUES (?, ?, ?, ?, ?, ?, ?)
            ON CONFLICT(event_id) DO UPDATE SET
                checked_at = excluded.checked_at,
                resolved = excluded.resolved,
                winner_token_id = excluded.winner_token_id,
                winner_bucket_label = excluded.winner_bucket_label,
                source = excluded.source,
                raw_json = excluded.raw_json
            """,
            (
                settlement.event_id,
                _dt(settlement.checked_at),
                int(settlement.resolved),
                settlement.winner_token_id,
                settlement.winner_bucket_label,
                settlement.source,
                settlement.raw_json,
            ),
        )
        self.conn.commit()

    def official_settlement(self, event_id: str) -> dict[str, Any] | None:
        row = self.conn.execute(
            "SELECT * FROM official_settlements WHERE event_id = ?",
            (event_id,),
        ).fetchone()
        return dict(row) if row is not None else None

    def report(self) -> dict[str, Any]:
        orders = self.conn.execute(
            """
            SELECT event_id, COUNT(*) AS order_count, COALESCE(SUM(notional), 0.0) AS outlay,
                   MAX(implied_edge) AS max_edge,
                   GROUP_CONCAT(DISTINCT role) AS roles
                   , SUM(CASE WHEN side = 'SELL' THEN 1 ELSE 0 END) AS sell_count
            FROM paper_orders
            GROUP BY event_id
            ORDER BY event_id
            """
        ).fetchall()
        scores = self.conn.execute(
            """
            SELECT event_id, COUNT(*) AS score_count,
                   SUM(CASE WHEN rejected_reason IS NULL THEN 1 ELSE 0 END) AS buy_candidate_count,
                   MAX(confidence_adjusted_edge) AS max_confidence_adjusted_edge
            FROM bucket_scores
            GROUP BY event_id
            ORDER BY event_id
            """
        ).fetchall()
        metrics = self.conn.execute(
            """
            SELECT event_id, captured_at, payload_json
            FROM metric_events
            ORDER BY id DESC
            LIMIT 10
            """
        ).fetchall()
        return {
            "orders": [dict(row) for row in orders],
            "bucket_scores": [dict(row) for row in scores],
            "recent_metrics": [
                {
                    "event_id": row["event_id"],
                    "captured_at": row["captured_at"],
                    "payload": json.loads(row["payload_json"]),
                }
                for row in metrics
            ],
        }


def summary_to_metric(summary: EventRunSummary, skipped_reasons: list[str]) -> dict[str, Any]:
    return {
        "event_id": summary.event_id,
        "selected_buckets": summary.selected_count,
        "skipped_buckets": summary.skipped_count,
        "skipped_reasons": skipped_reasons,
        "grid_capital_outlay": summary.grid_capital_outlay,
        "crps": summary.crps,
        "max_implied_edge": summary.max_implied_edge,
        "forecast_mu": summary.forecast_mu,
        "forecast_sigma": summary.forecast_sigma,
        "scored_bucket_count": summary.scored_bucket_count,
        "candidate_count": summary.candidate_count,
        "central_buy_count": summary.central_buy_count,
        "adjacent_hedge_count": summary.adjacent_hedge_count,
        "tail_overlay_count": summary.tail_overlay_count,
    }
