from __future__ import annotations

import json
from dataclasses import dataclass
from datetime import UTC, datetime
from typing import Any

from .config import EventConfig


@dataclass(frozen=True)
class OfficialSettlement:
    event_id: str
    checked_at: datetime
    resolved: bool
    winner_token_id: str | None
    winner_bucket_label: str | None
    source: str
    raw_json: str


def official_settlement_from_gamma(
    event: EventConfig,
    payload: object,
) -> OfficialSettlement | None:
    if not isinstance(payload, dict):
        return None
    markets = payload.get("markets")
    if not isinstance(markets, list):
        return None

    token_labels = {bucket.token_id: bucket.label for bucket in event.buckets}
    event_closed = payload.get("closed") is True
    for market in markets:
        if not isinstance(market, dict):
            continue
        token_ids = _decode_json_list(market.get("clobTokenIds") or market.get("clob_token_ids"))
        outcomes = _decode_json_list(market.get("outcomes"))
        prices = _decode_json_list(market.get("outcomePrices") or market.get("outcome_prices"))
        yes_index = _yes_index(outcomes)
        if yes_index >= len(token_ids) or yes_index >= len(prices):
            continue
        yes_price = _float_or_none(prices[yes_index])
        if yes_price is None or yes_price < 0.999:
            continue
        winner_token_id = str(token_ids[yes_index])
        return OfficialSettlement(
            event_id=event.event_id,
            checked_at=datetime.now(UTC),
            resolved=True,
            winner_token_id=winner_token_id,
            winner_bucket_label=token_labels.get(winner_token_id) or _bucket_label(market),
            source="gamma_outcome_prices",
            raw_json=_compact_market_json(market),
        )

    if not event_closed:
        return None
    return OfficialSettlement(
        event_id=event.event_id,
        checked_at=datetime.now(UTC),
        resolved=False,
        winner_token_id=None,
        winner_bucket_label=None,
        source="gamma_closed_without_winner",
        raw_json=_compact_event_json(payload),
    )


def _decode_json_list(value: Any) -> list[Any]:
    if isinstance(value, list):
        return value
    if isinstance(value, str):
        try:
            decoded = json.loads(value)
        except json.JSONDecodeError:
            return []
        return decoded if isinstance(decoded, list) else []
    return []


def _yes_index(outcomes: list[Any]) -> int:
    for index, outcome in enumerate(outcomes):
        if str(outcome).lower() == "yes":
            return index
    return 0


def _float_or_none(value: Any) -> float | None:
    try:
        return float(value)
    except (TypeError, ValueError):
        return None


def _bucket_label(market: dict[str, Any]) -> str | None:
    raw = market.get("groupItemTitle") or market.get("group_item_title") or market.get("question")
    return str(raw) if raw is not None else None


def _compact_market_json(market: dict[str, Any]) -> str:
    keys = (
        "id",
        "slug",
        "question",
        "groupItemTitle",
        "outcomes",
        "outcomePrices",
        "clobTokenIds",
        "conditionId",
        "resolutionSource",
        "closed",
    )
    return json.dumps({key: market.get(key) for key in keys if key in market}, sort_keys=True)


def _compact_event_json(payload: dict[str, Any]) -> str:
    keys = ("id", "slug", "title", "closed", "active")
    return json.dumps({key: payload.get(key) for key in keys if key in payload}, sort_keys=True)
