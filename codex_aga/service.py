from __future__ import annotations

import asyncio
import os
import time
from contextlib import asynccontextmanager
from datetime import UTC, datetime
from pathlib import Path
from typing import AsyncIterator, Protocol

import aiohttp

from .config import AppConfig, EventConfig, config_mode, load_config
from .emos import crps_against_observation, fit_gaussian, update_calibration
from .forecast_adjustment import apply_configured_biases
from .fixtures import FixturePolymarketClient, FixtureWeatherClient
from .http import AioHttpJsonFetcher
from .metrics import JsonlMetricsLogger
from .models import EventRunSummary, ForecastSnapshot, MetarObservation, OrderBookSnapshot, PaperOrder
from .nowcast import build_nowcast_state
from .polymarket import PolymarketPublicClient
from .portfolio import build_probability_weighted_orders
from .realtime import CachedForecastClient, CachedMetarClient, RealtimePolymarketMarketClient
from .scoring import ADJACENT_HEDGE, CENTRAL_BUY, CHEAP_TAIL_OVERLAY, score_temperature_buckets
from .server import MetricsHttpServer
from .settlement import official_settlement_from_gamma
from .shared_weather import publish_shared_forecast
from .storage import Storage, summary_to_metric
from .weather import AviationWeatherClient, OpenMeteoClient, XWeatherClient


class ForecastProvider(Protocol):
    async def fetch_forecast(self, event: EventConfig) -> ForecastSnapshot:
        ...


class MetarProvider(Protocol):
    async def fetch_latest_metar(self, event: EventConfig) -> MetarObservation | None:
        ...


class MarketProvider(Protocol):
    async def search(self, query: str, *, limit: int = 10) -> object | None:
        ...

    async def simplified_markets(self, slug: str) -> object | None:
        ...

    async def order_book(self, token_id: str) -> OrderBookSnapshot:
        ...


@asynccontextmanager
async def build_clients(
    config: AppConfig,
) -> AsyncIterator[tuple[ForecastProvider, MetarProvider, MarketProvider]]:
    if config.runtime.offline_fixture:
        fixture_weather = FixtureWeatherClient()
        yield fixture_weather, fixture_weather, FixturePolymarketClient()
        return

    async with aiohttp.ClientSession() as session:
        fetcher = AioHttpJsonFetcher(session)
        raw_forecast_client = _build_forecast_provider(fetcher)
        forecast_client = CachedForecastClient(
            raw_forecast_client,
            ttl_seconds=config.runtime.forecast_refresh_seconds,
        )
        metar_client = CachedMetarClient(
            AviationWeatherClient(fetcher),
            ttl_seconds=config.runtime.metar_refresh_seconds,
        )
        rest_market_client = PolymarketPublicClient(fetcher)
        if config.runtime.market_data_mode == "websocket":
            token_ids = [
                bucket.token_id
                for event in config.events
                for bucket in event.buckets
            ]
            websocket_market_client = RealtimePolymarketMarketClient(
                session=session,
                rest_client=rest_market_client,
                token_ids=token_ids,
                websocket_url=config.runtime.clob_websocket_url,
                ping_seconds=config.runtime.clob_websocket_ping_seconds,
                reconnect_seconds=config.runtime.clob_websocket_reconnect_seconds,
            )
            await websocket_market_client.start()
            await websocket_market_client.wait_until_ready(
                config.runtime.clob_websocket_warmup_seconds
            )
            try:
                yield forecast_client, metar_client, websocket_market_client
            finally:
                await websocket_market_client.stop()
            return

        yield forecast_client, metar_client, rest_market_client


def _build_forecast_provider(fetcher: AioHttpJsonFetcher) -> ForecastProvider:
    client_id = os.environ.get("XWEATHER_CLIENT_ID")
    client_secret = os.environ.get("XWEATHER_CLIENT_SECRET")
    if client_id and client_secret:
        return XWeatherClient(
            fetcher,
            client_id=client_id,
            client_secret=client_secret,
        )
    return OpenMeteoClient(fetcher)


async def discover(config: AppConfig) -> list[dict[str, object]]:
    async with build_clients(config) as (_, _, market_client):
        results: list[dict[str, object]] = []
        for event in config.events:
            payload = await market_client.search(event.polymarket_slug, limit=10)
            results.append(
                {
                    "event_id": event.event_id,
                    "mode": config_mode(config),
                    "query": event.polymarket_slug,
                    "result": payload,
                    "requires_manual_review": True,
                }
            )
        return results


async def poll_once(config: AppConfig) -> list[EventRunSummary]:
    storage = Storage(config.runtime.db_path)
    metrics = JsonlMetricsLogger(config.runtime.metrics_path)
    try:
        async with build_clients(config) as (forecast_client, metar_client, market_client):
            return await _poll_configured_events(
                config=config,
                forecast_client=forecast_client,
                metar_client=metar_client,
                market_client=market_client,
                storage=storage,
                metrics=metrics,
            )
    finally:
        storage.close()


async def _poll_configured_events(
    *,
    config: AppConfig,
    forecast_client: ForecastProvider,
    metar_client: MetarProvider,
    market_client: MarketProvider,
    storage: Storage,
    metrics: JsonlMetricsLogger,
    continue_on_error: bool = False,
    events: list[EventConfig] | None = None,
) -> list[EventRunSummary]:
    summaries: list[EventRunSummary] = []
    for event in config.events if events is None else events:
        if _should_skip_past_event(config, event):
            continue
        try:
            summary = await poll_event(
                event=event,
                config=config,
                forecast_client=forecast_client,
                metar_client=metar_client,
                market_client=market_client,
                storage=storage,
                metrics=metrics,
            )
        except Exception as exc:
            if not continue_on_error:
                raise
            payload = {
                "event_id": event.event_id,
                "mode": "paper",
                "market_data_mode": "websocket" if _has_market_updates(market_client) else "rest",
                "market_update_sequence": _market_sequence(market_client),
                "error": f"{type(exc).__name__}: {exc}",
            }
            storage.record_metric(event.event_id, payload)
            metrics.emit(payload)
            continue
        summaries.append(summary)
    return summaries


def _should_skip_past_event(config: AppConfig, event: EventConfig) -> bool:
    if config.runtime.offline_fixture:
        return False
    return event.settlement_date < datetime.now(UTC).date()


async def poll_event(
    *,
    event: EventConfig,
    config: AppConfig | None = None,
    forecast_client: ForecastProvider,
    metar_client: MetarProvider,
    market_client: MarketProvider,
    storage: Storage,
    metrics: JsonlMetricsLogger,
) -> EventRunSummary:
    if not event.reviewed:
        raise ValueError(f"{event.event_id} is not reviewed; refusing to generate paper orders")

    observations = await _fetch_metar_observations(metar_client, event)
    for metar_observation in observations:
        storage.record_metar(metar_observation)
    current_high = storage.current_observed_high(
        event.station_icao,
        event.settlement_date.isoformat(),
    )
    current_low = storage.current_observed_low(
        event.station_icao,
        event.settlement_date.isoformat(),
    )
    observation = observations[0] if observations else None
    observed_target_temperature = _observed_target_temperature(
        event=event,
        current_high=current_high,
        current_low=current_low,
        latest_observation=observation,
    )

    forecast_snapshot, forecast_source, forecast_error = await _fetch_forecast_with_fallback(
        event=event,
        forecast_client=forecast_client,
        storage=storage,
        current_high=current_high,
        current_low=current_low,
        latest_observation=observation,
    )
    if forecast_source != "metar_nowcast_fallback":
        storage.record_forecast(forecast_snapshot)

    calibration = storage.get_calibration(event.event_id)
    forecast = apply_configured_biases(fit_gaussian(forecast_snapshot, calibration), event)
    crps = None
    if observed_target_temperature is not None:
        crps = crps_against_observation(forecast, observed_target_temperature)
        if forecast_source in {"open_meteo", "stale_open_meteo", "xweather", "stale_xweather"}:
            storage.save_calibration(
                update_calibration(
                    calibration,
                    forecast_mu=forecast.mu,
                    observed_temperature=observed_target_temperature,
                )
            )
    nowcast_state = build_nowcast_state(
        event,
        current_high=current_high,
        current_low=current_low,
        observed_at=observation.observed_at if observation is not None else None,
        now=datetime.now(UTC),
    )

    order_books: dict[str, OrderBookSnapshot] = {}
    for bucket in event.buckets:
        snapshot = await market_client.order_book(bucket.token_id)
        storage.record_market_snapshot(snapshot)
        order_books[bucket.token_id] = snapshot

    scores = score_temperature_buckets(
        event=event,
        forecast=forecast,
        nowcast_state=nowcast_state,
        order_books=order_books,
        now=datetime.now(UTC),
        market_update_sequence=_market_sequence(market_client),
    )
    storage.record_bucket_scores(scores)
    exposure = storage.event_exposure(event.event_id)
    positions = storage.event_positions(event.event_id)
    allow_new_buys, new_buy_block_reason = _new_buy_permission(
        forecast_source=forecast_source,
        nowcast_state=nowcast_state,
    )
    ladder = build_probability_weighted_orders(
        scores,
        event=event,
        existing_event_exposure=exposure,
        existing_positions=positions,
        now=datetime.now(UTC),
        allow_new_buys=allow_new_buys,
        new_buy_block_reason=new_buy_block_reason,
    )
    orders = ladder.orders
    storage.record_paper_orders(orders)

    max_edge = max((score.edge for score in scores if score.should_buy), default=None)
    summary = EventRunSummary(
        event_id=event.event_id,
        selected_count=len(orders),
        skipped_count=len(ladder.rejected_reasons),
        grid_capital_outlay=sum(order.notional for order in orders if order.side == "BUY"),
        crps=crps,
        max_implied_edge=max_edge,
        forecast_mu=forecast.mu,
        forecast_sigma=forecast.sigma,
        scored_bucket_count=len(scores),
        candidate_count=len(ladder.selected_scores),
        central_buy_count=_count_orders_with_label(orders, CENTRAL_BUY),
        adjacent_hedge_count=_count_orders_with_label(orders, ADJACENT_HEDGE),
        tail_overlay_count=_count_orders_with_label(orders, CHEAP_TAIL_OVERLAY),
    )
    metric_payload = summary_to_metric(summary, ladder.rejected_reasons)
    metric_payload["forecast_source"] = forecast_source
    metric_payload["forecast_error"] = forecast_error
    metric_payload["new_buys_allowed"] = allow_new_buys
    metric_payload["new_buy_block_reason"] = new_buy_block_reason
    metric_payload["current_observed_high"] = current_high
    metric_payload["current_observed_low"] = current_low
    metric_payload["nowcast_remaining_hours"] = nowcast_state.remaining_hours
    metric_payload["selected_bucket_details"] = [
        {
            "bucket": order.bucket_label,
            "role": order.role,
            "labels": list(order.diagnostic_labels),
            "price": order.price,
            "size": order.size,
            "notional": order.notional,
            "side": order.side,
            "model_probability": order.model_probability,
            "expected_value": order.expected_value,
            "confidence_score": order.confidence_score,
            "confidence_adjusted_edge": order.confidence_adjusted_edge,
            "market_snapshot_at": (
                order.market_snapshot_at.isoformat()
                if order.market_snapshot_at is not None
                else None
            ),
            "market_update_sequence": order.market_update_sequence,
        }
        for order in orders
    ]
    metric_payload["selected_price_band_notional"] = _price_band_notional(orders)
    metric_payload["payoff_vector"] = ladder.payoff_vector
    metric_payload["rejected_bucket_details"] = [
        {
            "bucket": score.bucket.label,
            "reason": score.rejected_reason,
            "model_probability": score.model_probability,
            "ask_price": score.ask_price,
            "edge": score.edge,
            "labels": list(score.diagnostic_labels),
        }
        for score in scores
        if score.rejected_reason is not None
    ]
    metric_payload["mode"] = "paper"
    metric_payload["market_data_mode"] = "websocket" if _has_market_updates(market_client) else "rest"
    metric_payload["market_update_sequence"] = _market_sequence(market_client)
    storage.record_metric(event.event_id, metric_payload)
    metrics.emit(metric_payload)
    if config is not None:
        publish_shared_forecast(
            config=config,
            event=event,
            snapshot=forecast_snapshot,
            forecast=forecast,
            forecast_source=forecast_source,
            forecast_error=forecast_error,
            current_high=current_high,
            current_low=current_low,
            nowcast_remaining_hours=nowcast_state.remaining_hours,
            new_buys_allowed=allow_new_buys,
            new_buy_block_reason=new_buy_block_reason,
        )
    return summary


def _count_orders_with_label(orders: list[PaperOrder], label: str) -> int:
    return sum(1 for order in orders if label in order.diagnostic_labels)


def _price_band_notional(orders: list[PaperOrder]) -> dict[str, float]:
    bands = {
        "<2c": 0.0,
        "2-10c": 0.0,
        "10-25c": 0.0,
        "25-50c": 0.0,
        "50-75c": 0.0,
        "75c+": 0.0,
    }
    for order in orders:
        if order.side != "BUY":
            continue
        if order.price < 0.02:
            band = "<2c"
        elif order.price < 0.10:
            band = "2-10c"
        elif order.price < 0.25:
            band = "10-25c"
        elif order.price < 0.50:
            band = "25-50c"
        elif order.price < 0.75:
            band = "50-75c"
        else:
            band = "75c+"
        bands[band] += order.notional
    return bands


def _new_buy_permission(
    *,
    forecast_source: str,
    nowcast_state: object,
) -> tuple[bool, str | None]:
    if forecast_source != "metar_nowcast_fallback":
        return True, None
    same_day = bool(getattr(nowcast_state, "same_day", False))
    is_active = bool(getattr(nowcast_state, "is_active", False))
    if same_day and is_active:
        return True, None
    return False, "real forecast unavailable; METAR-only fallback blocked for non-active same-day markets"


async def _fetch_forecast_with_fallback(
    *,
    event: EventConfig,
    forecast_client: ForecastProvider,
    storage: Storage,
    current_high: float | None,
    current_low: float | None,
    latest_observation: MetarObservation | None,
) -> tuple[ForecastSnapshot, str, str | None]:
    try:
        forecast_source = str(getattr(forecast_client, "source_name", "forecast"))
        snapshot = await forecast_client.fetch_forecast(event)
        snapshot = _condition_forecast_on_observation(
            snapshot,
            event=event,
            current_high=current_high,
            current_low=current_low,
        )
        return snapshot, forecast_source, None
    except Exception as exc:
        forecast_error = f"{type(exc).__name__}: {exc}"

    stale = storage.latest_forecast(event.event_id)
    if stale is not None:
        forecast_source = str(getattr(forecast_client, "source_name", "forecast"))
        return stale, f"stale_{forecast_source}", forecast_error

    fallback = _metar_nowcast_forecast_snapshot(
        event=event,
        current_high=current_high,
        current_low=current_low,
        latest_observation=latest_observation,
    )
    if fallback is None:
        raise RuntimeError(
            "forecast unavailable, no stale forecast, and no METAR observation "
            f"for nowcast fallback: {forecast_error}"
        )
    return fallback, "metar_nowcast_fallback", forecast_error


def _condition_forecast_on_observation(
    snapshot: ForecastSnapshot,
    *,
    event: EventConfig,
    current_high: float | None,
    current_low: float | None,
) -> ForecastSnapshot:
    if event.target_metric == "temperature_max" and current_high is not None:
        values = tuple(max(value, current_high) for value in snapshot.ensemble_values)
    elif event.target_metric == "temperature_min" and current_low is not None:
        values = tuple(min(value, current_low) for value in snapshot.ensemble_values)
    else:
        return snapshot
    if values == snapshot.ensemble_values:
        return snapshot
    mean = sum(values) / len(values)
    variance = sum((value - mean) ** 2 for value in values) / len(values)
    return ForecastSnapshot(
        event_id=snapshot.event_id,
        as_of=snapshot.as_of,
        target_date=snapshot.target_date,
        ensemble_values=values,
        ensemble_mean=mean,
        ensemble_variance=variance,
    )


def _metar_nowcast_forecast_snapshot(
    *,
    event: EventConfig,
    current_high: float | None,
    current_low: float | None,
    latest_observation: MetarObservation | None,
) -> ForecastSnapshot | None:
    latest_temperature = latest_observation.temperature if latest_observation is not None else None
    if event.target_metric == "temperature_max":
        target = current_high if current_high is not None else latest_temperature
    elif event.target_metric == "temperature_min":
        target = current_low if current_low is not None else latest_temperature
    else:
        target = latest_temperature
    if target is None:
        return None

    spread = max(2.0 * event.bucket_size, 4.0 if event.unit == "fahrenheit" else 2.0)
    values = (target - spread, target, target + spread)
    mean = sum(values) / len(values)
    variance = sum((value - mean) ** 2 for value in values) / len(values)
    return ForecastSnapshot(
        event_id=event.event_id,
        as_of=datetime.now(UTC),
        target_date=event.settlement_date.isoformat(),
        ensemble_values=values,
        ensemble_mean=mean,
        ensemble_variance=variance,
    )


async def run_daemon(
    config: AppConfig,
    *,
    interval_seconds: int | None = None,
    config_path: Path | None = None,
) -> None:
    active_config = config
    interval = interval_seconds or active_config.runtime.poll_interval_seconds
    config_mtime = _config_mtime(config_path)
    server = MetricsHttpServer(
        db_path=active_config.runtime.db_path,
        host=active_config.runtime.metrics_host,
        port=active_config.runtime.metrics_port,
    )
    await server.start()
    storage = Storage(active_config.runtime.db_path)
    metrics = JsonlMetricsLogger(active_config.runtime.metrics_path)
    try:
        while True:
            rebuild_requested = False
            async with build_clients(active_config) as (
                forecast_client,
                metar_client,
                market_client,
            ):
                token_event_index = _token_event_index(active_config)
                market_sequence = _market_sequence(market_client)
                await _sync_official_settlements(active_config, market_client, storage, metrics)
                await _poll_configured_events(
                    config=active_config,
                    forecast_client=forecast_client,
                    metar_client=metar_client,
                    market_client=market_client,
                    storage=storage,
                    metrics=metrics,
                    continue_on_error=True,
                )
                market_sequence = _market_sequence(market_client)
                next_full_poll_at = time.monotonic() + float(interval)
                while True:
                    reloaded_config, config_mtime = _load_config_if_changed(
                        config_path,
                        config_mtime,
                    )
                    if reloaded_config is not None:
                        active_config = reloaded_config
                        interval = interval_seconds or active_config.runtime.poll_interval_seconds
                        payload = {
                            "event_id": "daemon",
                            "mode": "paper",
                            "message": "config reloaded; rebuilding clients and websocket token subscription",
                            "configured_event_count": len(active_config.events),
                            "market_data_mode": active_config.runtime.market_data_mode,
                        }
                        storage.record_metric("daemon", payload)
                        metrics.emit(payload)
                        rebuild_requested = True
                        break

                    timeout_s = _next_daemon_wait_seconds(
                        active_config=active_config,
                        next_full_poll_at=next_full_poll_at,
                    )
                    next_sequence = await _wait_for_market_update(
                        market_client,
                        after_sequence=market_sequence,
                        timeout_s=timeout_s,
                    )
                    if next_sequence > market_sequence:
                        await asyncio.sleep(active_config.runtime.market_update_debounce_seconds)
                        updated_events = _events_for_market_update(
                            config=active_config,
                            token_event_index=token_event_index,
                            market_client=market_client,
                            after_sequence=market_sequence,
                        )
                        if updated_events is None:
                            updated_events = active_config.events
                        if updated_events:
                            await _poll_configured_events(
                                config=active_config,
                                forecast_client=forecast_client,
                                metar_client=metar_client,
                                market_client=market_client,
                                storage=storage,
                                metrics=metrics,
                                continue_on_error=True,
                                events=updated_events,
                            )
                    elif time.monotonic() >= next_full_poll_at:
                        await _sync_official_settlements(
                            active_config,
                            market_client,
                            storage,
                            metrics,
                        )
                        await _poll_configured_events(
                            config=active_config,
                            forecast_client=forecast_client,
                            metar_client=metar_client,
                            market_client=market_client,
                            storage=storage,
                            metrics=metrics,
                            continue_on_error=True,
                        )
                        next_full_poll_at = time.monotonic() + float(interval)
                    market_sequence = _market_sequence(market_client)
            if not rebuild_requested:
                break
    finally:
        storage.close()
        await server.stop()


def _has_market_updates(market_client: MarketProvider) -> bool:
    return callable(getattr(market_client, "wait_for_update", None))


def _market_sequence(market_client: MarketProvider) -> int:
    value = getattr(market_client, "update_sequence", 0)
    return int(value) if isinstance(value, int) else 0


def _token_event_index(config: AppConfig) -> dict[str, list[EventConfig]]:
    index: dict[str, list[EventConfig]] = {}
    for event in config.events:
        for bucket in event.buckets:
            index.setdefault(bucket.token_id, []).append(event)
    return index


def _events_for_market_update(
    *,
    config: AppConfig,
    token_event_index: dict[str, list[EventConfig]],
    market_client: MarketProvider,
    after_sequence: int,
) -> list[EventConfig] | None:
    token_getter = getattr(market_client, "updated_token_ids_since", None)
    if not callable(token_getter):
        return None
    updated_tokens = set(token_getter(after_sequence))
    event_ids: set[str] = set()
    for token_id in updated_tokens:
        for event in token_event_index.get(token_id, []):
            event_ids.add(event.event_id)
    return [event for event in config.events if event.event_id in event_ids]


def _next_daemon_wait_seconds(*, active_config: AppConfig, next_full_poll_at: float) -> float:
    until_full_poll = max(0.1, next_full_poll_at - time.monotonic())
    return min(active_config.runtime.config_reload_seconds, until_full_poll)


def _config_mtime(config_path: Path | None) -> float | None:
    if config_path is None:
        return None
    try:
        return config_path.stat().st_mtime
    except OSError:
        return None


def _load_config_if_changed(
    config_path: Path | None,
    previous_mtime: float | None,
) -> tuple[AppConfig | None, float | None]:
    if config_path is None:
        return None, previous_mtime
    current_mtime = _config_mtime(config_path)
    if current_mtime is None:
        return None, previous_mtime
    if previous_mtime is not None and current_mtime <= previous_mtime:
        return None, previous_mtime
    try:
        return load_config(config_path), current_mtime
    except Exception:
        return None, previous_mtime


async def _wait_for_market_update(
    market_client: MarketProvider,
    *,
    after_sequence: int,
    timeout_s: float,
) -> int:
    waiter = getattr(market_client, "wait_for_update", None)
    if not callable(waiter):
        await asyncio.sleep(timeout_s)
        return after_sequence
    value = await waiter(after_sequence=after_sequence, timeout_s=timeout_s)
    return int(value)


async def _fetch_metar_observations(
    metar_client: MetarProvider,
    event: EventConfig,
) -> list[MetarObservation]:
    recent_fetcher = getattr(metar_client, "fetch_recent_metars", None)
    if callable(recent_fetcher):
        observations = await recent_fetcher(event)
        return list(observations)
    observation = await metar_client.fetch_latest_metar(event)
    return [observation] if observation is not None else []


async def _sync_official_settlements(
    config: AppConfig,
    market_client: MarketProvider,
    storage: Storage,
    metrics: JsonlMetricsLogger,
) -> None:
    event_fetcher = getattr(market_client, "event_by_slug", None)
    if not callable(event_fetcher):
        return
    checked = 0
    resolved = 0
    for event in config.events:
        if event.settlement_date > datetime.now(UTC).date():
            continue
        existing = storage.official_settlement(event.event_id)
        if existing is not None and int(existing.get("resolved") or 0) == 1:
            continue
        try:
            payload = await event_fetcher(event.polymarket_slug)
            settlement = official_settlement_from_gamma(event, payload)
        except Exception:
            continue
        if settlement is None:
            continue
        checked += 1
        if settlement.resolved:
            resolved += 1
        storage.record_official_settlement(settlement)
    if checked:
        payload = {
            "event_id": "daemon",
            "mode": "paper",
            "message": "official settlements synced",
            "checked_count": checked,
            "resolved_count": resolved,
        }
        storage.record_metric("daemon", payload)
        metrics.emit(payload)


def _observed_target_temperature(
    *,
    event: EventConfig,
    current_high: float | None,
    current_low: float | None,
    latest_observation: MetarObservation | None,
) -> float | None:
    if event.target_metric == "temperature_max":
        return current_high
    if event.target_metric == "temperature_min":
        return current_low
    return None if latest_observation is None else latest_observation.temperature
