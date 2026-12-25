"""Multi-venue prediction markets engine & cross-venue arbitrage matcher.

Supports:
- Kalshi v2 API (https://api.elections.kalshi.com/trade-api/v2)
- Polymarket Gamma API (https://gamma-api.polymarket.com, gzip-enabled; never calls geoblocked CLOB/Data endpoints)
- Manifold Markets v0 API (https://api.manifold.markets/v0)

Designed for 256MB-memory Apify Actor containers with pure-Python async HTTP (`httpx`).
"""

from __future__ import annotations

import argparse
import asyncio
import gc
import json
import logging
import math
import re
import resource
import sys
import time
import unicodedata
from datetime import datetime, timezone
from typing import Any

import httpx

logger = logging.getLogger(__name__)

# Official public API endpoints (Polymarket Gamma only; never geoblocked CLOB/data endpoints).
KALSHI_BASE_URL = "https://api.elections.kalshi.com/trade-api/v2"
POLYMARKET_GAMMA_URL = "https://gamma-api.polymarket.com"
MANIFOLD_BASE_URL = "https://api.manifold.markets/v0"

SUPPORTED_VENUES = ("kalshi", "polymarket", "manifold")

DEFAULT_HEADERS = {
    "User-Agent": "prediction-markets-arb-api/1.0 (+https://apify.com)",
    "Accept": "application/json",
    "Accept-Encoding": "gzip",
}

# High-liquidity flagship Kalshi series that overlap heavily with Polymarket and Manifold.
KALSHI_FLAGSHIP_SERIES: tuple[str, ...] = (
    "KXPRESPERSON",
    "KXPRESNOMD",
    "KXPRESNOMR",
    "KXFEDDECISION",
    "KXFED",
    "KXBTCMAXY",
    "KXBTCY",
    "KXCPI",
    "KXGDP",
    "KXRECSSNBER",
    "KXOAIAGI",
    "KXSB",
)

# Keyword -> Kalshi series hints for fast, low-memory query discovery.
KALSHI_QUERY_SERIES_HINTS: dict[str, tuple[str, ...]] = {
    "bitcoin": ("KXBTCMAXY", "KXBTCY", "KXBTC", "KXBTCD"),
    "btc": ("KXBTCMAXY", "KXBTCY", "KXBTC", "KXBTCD"),
    "ethereum": ("KXETH", "KXETHD"),
    "eth": ("KXETH", "KXETHD"),
    "crypto": ("KXBTCMAXY", "KXBTCY", "KXETH"),
    "fed": ("KXFEDDECISION", "KXFED"),
    "fomc": ("KXFEDDECISION", "KXFED"),
    "rate": ("KXFEDDECISION", "KXFED"),
    "interest": ("KXFEDDECISION", "KXFED"),
    "trump": ("KXPRESPERSON", "KXPRESNOMR"),
    "president": ("KXPRESPERSON", "KXPRESNOMD", "KXPRESNOMR"),
    "election": ("KXPRESPERSON", "KXPRESNOMD", "KXPRESNOMR"),
    "nominee": ("KXPRESNOMD", "KXPRESNOMR"),
    "democrat": ("KXPRESNOMD", "KXPRESPERSON"),
    "republican": ("KXPRESNOMR", "KXPRESPERSON"),
    "newsom": ("KXPRESPERSON", "KXPRESNOMD"),
    "vance": ("KXPRESPERSON", "KXPRESNOMR"),
    "recession": ("KXRECSSNBER", "KXGDP"),
    "gdp": ("KXGDP", "KXRECSSNBER"),
    "cpi": ("KXCPI",),
    "inflation": ("KXCPI",),
    "openai": ("KXOAIAGI",),
    "agi": ("KXOAIAGI",),
    "super bowl": ("KXSB",),
    "nfl": ("KXSB",),
}

# ---------------------------------------------------------------------------
# Generic parsing helpers
# ---------------------------------------------------------------------------


def _utc_now_iso() -> str:
    return datetime.now(timezone.utc).replace(microsecond=0).isoformat().replace("+00:00", "Z")


def _safe_float(value: Any, default: float = 0.0) -> float:
    if value is None or value == "":
        return default
    try:
        num = float(value)
        if math.isnan(num) or math.isinf(num):
            return default
        return num
    except (TypeError, ValueError):
        return default


def _safe_optional_float(value: Any) -> float | None:
    if value is None or value == "":
        return None
    try:
        num = float(value)
        if math.isnan(num) or math.isinf(num):
            return None
        return num
    except (TypeError, ValueError):
        return None


def _clamp_prob(value: float | None) -> float | None:
    if value is None:
        return None
    return round(min(1.0, max(0.0, value)), 4)


def _epoch_ms_to_iso(value: Any) -> str | None:
    """Safely convert epoch milliseconds (Manifold) to ISO-8601 UTC string."""
    if value is None or value == "":
        return None
    try:
        ms = float(value)
        if math.isnan(ms) or math.isinf(ms) or ms <= 0:
            return None
        seconds = ms / 1000.0
        # Guard against far-future sentinel timestamps (year > 9999).
        if seconds > 253402300799:
            seconds = 253402300799
        return datetime.fromtimestamp(seconds, tz=timezone.utc).replace(microsecond=0).isoformat().replace("+00:00", "Z")
    except (TypeError, ValueError, OSError, OverflowError):
        return None


def _parse_json_list(raw: Any) -> list[Any]:
    if raw is None:
        return []
    if isinstance(raw, list):
        return raw
    if isinstance(raw, str):
        text = raw.strip()
        if not text:
            return []
        try:
            parsed = json.loads(text)
            return parsed if isinstance(parsed, list) else []
        except json.JSONDecodeError:
            return []
    return []


async def _get_json(
    client: httpx.AsyncClient,
    url: str,
    params: dict[str, Any] | None = None,
    retries: int = 2,
) -> Any:
    """HTTP GET JSON with polite retry on 429 / transient 5xx errors."""
    last_exc: Exception | None = None
    for attempt in range(retries + 1):
        try:
            response = await client.get(url, params=params)
            if response.status_code == 429 or response.status_code >= 500:
                if attempt < retries:
                    await asyncio.sleep(0.5 * (2**attempt))
                    continue
            response.raise_for_status()
            return response.json()
        except (httpx.HTTPError, json.JSONDecodeError) as exc:
            last_exc = exc
            if attempt < retries:
                await asyncio.sleep(0.4 * (2**attempt))
                continue
            raise
    if last_exc:
        raise last_exc
    return None


# ---------------------------------------------------------------------------
# Kalshi v2 parser & fetcher
# ---------------------------------------------------------------------------

_GENERIC_KALSHI_SUBTITLES = frozenset(
    {"yes", "no", "starts", "above", "below", "over", "under", "true", "false"}
)
_YEAR_RE = re.compile(r"\b(20\d{2})\b")


def parse_kalshi_price(dollars_val: Any = None, cents_val: Any = None) -> float | None:
    """Normalize a Kalshi v2 price to a 0.0..1.0 probability/dollar float.

    Kalshi v2 currently returns fixed-point dollar strings (e.g. `yes_bid_dollars: "0.1000"`),
    while older payloads return integer cents (`yes_bid: 10` for $0.10, `1` for $0.01, `100` for $1.00).
    This helper handles both formats without ever being off by 100x.
    """
    if dollars_val is not None and str(dollars_val).strip() != "":
        parsed = _safe_optional_float(dollars_val)
        if parsed is not None:
            return _clamp_prob(parsed)

    if cents_val is None or str(cents_val).strip() == "":
        return None

    if isinstance(cents_val, bool):
        return None

    if isinstance(cents_val, int):
        return _clamp_prob(cents_val / 100.0)

    parsed = _safe_optional_float(cents_val)
    if parsed is None:
        return None

    if parsed == 0.0:
        return 0.0
    if parsed > 1.0:
        return _clamp_prob(parsed / 100.0)
    # Integer-formatted string "1" in a legacy cents field means 1 cent ($0.01).
    if isinstance(cents_val, str) and "." not in cents_val.strip() and parsed == 1.0:
        return 0.01
    return _clamp_prob(parsed)


def _build_kalshi_title(
    market: dict[str, Any],
    event_title: str | None = None,
    event_market_count: int = 1,
) -> str:
    raw_title = (market.get("title") or event_title or market.get("ticker") or "").strip()
    yes_sub = (market.get("yes_sub_title") or "").strip()
    ev_title = (event_title or "").strip()

    if yes_sub and yes_sub.lower() not in _GENERIC_KALSHI_SUBTITLES:
        # Check whether the candidate/outcome label is missing from raw_title.
        sub_norm = re.sub(r"[^a-z0-9]+", " ", yes_sub.lower()).strip()
        title_norm = re.sub(r"[^a-z0-9]+", " ", raw_title.lower()).strip()
        sub_missing = bool(sub_norm) and sub_norm not in title_norm
        looks_generic = event_market_count > 1 or raw_title.lower().startswith(
            ("who ", "which ", "what ", "when ")
        )
        if sub_missing and looks_generic:
            # Prefer event_title when it carries a specific year missing from market title
            # (e.g. "2028 U.S. Presidential Election winner?" vs "Who will win the next presidential election?").
            ev_years = set(_YEAR_RE.findall(ev_title))
            title_years = set(_YEAR_RE.findall(raw_title))
            base = ev_title if (ev_title and ev_years and not title_years) else raw_title
            return f"{base} — {yes_sub}"

    return raw_title


def parse_kalshi_market(
    market: dict[str, Any],
    event: dict[str, Any] | None = None,
    fetched_at: str | None = None,
) -> dict[str, Any] | None:
    """Normalize a single Kalshi v2 market dict (nested under event or direct)."""
    ticker = (market.get("ticker") or "").strip()
    if not ticker:
        return None

    status = (market.get("status") or "").lower()
    if status in {"closed", "settled", "finalized", "determined"}:
        return None
    # Skip provisional multivariate combo parlays unless explicitly targeted.
    if market.get("is_provisional") is True or market.get("mve_collection_ticker"):
        return None

    event = event or {}
    event_ticker = (market.get("event_ticker") or event.get("event_ticker") or "").strip() or None
    series_ticker = (event.get("series_ticker") or "").strip() or (
        event_ticker.split("-")[0] if event_ticker else ticker.split("-")[0]
    )
    event_markets = event.get("markets")
    event_market_count = len(event_markets) if isinstance(event_markets, list) else 1

    yes_bid = parse_kalshi_price(market.get("yes_bid_dollars"), market.get("yes_bid"))
    yes_ask = parse_kalshi_price(market.get("yes_ask_dollars"), market.get("yes_ask"))
    last_price = parse_kalshi_price(market.get("last_price_dollars"), market.get("last_price"))

    # Derive best estimate of YES probability.
    yes_prob: float | None = None
    if yes_bid is not None and yes_ask is not None and yes_ask >= yes_bid:
        raw_spread = yes_ask - yes_bid
        if raw_spread < 0.99:
            yes_prob = _clamp_prob((yes_bid + yes_ask) / 2.0)
        elif last_price is not None and 0.0 < last_price < 1.0:
            yes_prob = last_price
        else:
            yes_prob = _clamp_prob((yes_bid + yes_ask) / 2.0)
    elif last_price is not None:
        yes_prob = last_price
    elif yes_bid is not None:
        yes_prob = yes_bid
    elif yes_ask is not None:
        yes_prob = yes_ask

    no_prob = _clamp_prob(1.0 - yes_prob) if yes_prob is not None else None
    spread = (
        round(max(0.0, yes_ask - yes_bid), 4)
        if (yes_bid is not None and yes_ask is not None)
        else None
    )

    volume_24h = round(
        _safe_float(
            market.get("volume_24h_fp")
            if market.get("volume_24h_fp") is not None
            else market.get("volume_24h")
        ),
        2,
    )
    volume_total = round(
        _safe_float(
            market.get("volume_fp")
            if market.get("volume_fp") is not None
            else market.get("volume")
        ),
        2,
    )

    if market.get("liquidity_dollars") is not None:
        liquidity = round(_safe_float(market.get("liquidity_dollars")), 2)
    elif market.get("liquidity") is not None:
        raw_liq = _safe_float(market.get("liquidity"))
        liquidity = round(raw_liq / 100.0 if isinstance(market.get("liquidity"), int) else raw_liq, 2)
    else:
        # Kalshi v2 fixed-point responses expose open_interest_fp rather than liquidity_dollars.
        liquidity = round(
            _safe_float(
                market.get("open_interest_fp")
                if market.get("open_interest_fp") is not None
                else market.get("open_interest")
            ),
            2,
        )

    title = _build_kalshi_title(
        market,
        event_title=event.get("title"),
        event_market_count=event_market_count,
    )
    url = f"https://kalshi.com/markets/{series_ticker.lower()}"
    if event_ticker:
        url = f"https://kalshi.com/markets/{series_ticker.lower()}/{event_ticker.lower()}"

    return {
        "record_type": "market",
        "venue": "kalshi",
        "market_id": ticker,
        "event_id": event_ticker,
        "title": title,
        "yes_prob": yes_prob,
        "no_prob": no_prob,
        "yes_bid": yes_bid,
        "yes_ask": yes_ask,
        "spread": spread,
        "volume_24h": volume_24h,
        "volume_total": volume_total,
        "liquidity": liquidity,
        "close_time": market.get("close_time") or market.get("expected_expiration_time"),
        "category": event.get("category") or market.get("category"),
        "url": url,
        "fee_schedule": None,
        "fetched_at": fetched_at or _utc_now_iso(),
    }


def _parse_orderbook_side(levels: Any, is_dollars: bool) -> list[dict[str, float]]:
    parsed: list[dict[str, float]] = []
    if not isinstance(levels, list):
        return parsed
    for item in levels:
        if not isinstance(item, (list, tuple)) or len(item) < 2:
            continue
        price = (
            parse_kalshi_price(dollars_val=item[0])
            if is_dollars
            else parse_kalshi_price(cents_val=item[0])
        )
        size = _safe_optional_float(item[1])
        if price is None or size is None or size <= 0:
            continue
        parsed.append({"price": price, "size": round(size, 4)})
    # Sort descending by price so index 0 is always the best (highest) bid.
    parsed.sort(key=lambda lvl: lvl["price"], reverse=True)
    return parsed


def parse_kalshi_orderbook(
    ticker: str,
    payload: dict[str, Any],
    market_meta: dict[str, Any] | None = None,
    depth: int = 10,
    fetched_at: str | None = None,
) -> dict[str, Any]:
    """Parse Kalshi `/markets/{ticker}/orderbook` into top bids/asks, implied mid, and vig.

    In Kalshi's binary orderbook, only bids are listed (`yes_dollars` and `no_dollars`).
    A NO bid at price `p` is economically equivalent to a YES ask at `1.0 - p`.
    """
    ob_fp = payload.get("orderbook_fp")
    ob_legacy = payload.get("orderbook")

    if isinstance(ob_fp, dict):
        yes_bids_all = _parse_orderbook_side(ob_fp.get("yes_dollars"), is_dollars=True)
        no_bids_all = _parse_orderbook_side(ob_fp.get("no_dollars"), is_dollars=True)
    elif isinstance(ob_legacy, dict):
        # Support either dollar keys or legacy integer cent keys inside `orderbook`.
        if "yes_dollars" in ob_legacy or "no_dollars" in ob_legacy:
            yes_bids_all = _parse_orderbook_side(ob_legacy.get("yes_dollars"), is_dollars=True)
            no_bids_all = _parse_orderbook_side(ob_legacy.get("no_dollars"), is_dollars=True)
        else:
            yes_bids_all = _parse_orderbook_side(ob_legacy.get("yes"), is_dollars=False)
            no_bids_all = _parse_orderbook_side(ob_legacy.get("no"), is_dollars=False)
    else:
        yes_bids_all = []
        no_bids_all = []

    # Derive YES asks from NO bids (sorted ascending by YES ask price: lowest ask first).
    yes_asks_all = sorted(
        (
            {"price": round(max(0.0, min(1.0, 1.0 - lvl["price"])), 4), "size": lvl["size"]}
            for lvl in no_bids_all
        ),
        key=lambda lvl: lvl["price"],
    )

    best_yes_bid = yes_bids_all[0]["price"] if yes_bids_all else None
    best_yes_ask = yes_asks_all[0]["price"] if yes_asks_all else None
    best_no_bid = no_bids_all[0]["price"] if no_bids_all else None
    best_no_ask = round(1.0 - best_yes_bid, 4) if best_yes_bid is not None else None

    if best_yes_bid is not None and best_yes_ask is not None:
        implied_mid = round((best_yes_bid + best_yes_ask) / 2.0, 4)
        spread = round(max(0.0, best_yes_ask - best_yes_bid), 4)
        # Binary vig / overround = (yes_ask + no_ask - 1) == (yes_ask - yes_bid).
        vig_pct = round(spread * 100.0, 2)
    else:
        implied_mid = best_yes_bid if best_yes_bid is not None else best_yes_ask
        spread = None
        vig_pct = None

    meta = market_meta or {}
    series_ticker = ticker.split("-")[0]
    event_ticker = meta.get("event_id") or meta.get("event_ticker")
    default_url = (
        f"https://kalshi.com/markets/{series_ticker.lower()}/{event_ticker.lower()}"
        if event_ticker
        else f"https://kalshi.com/markets/{series_ticker.lower()}"
    )

    return {
        "record_type": "orderbook",
        "venue": "kalshi",
        "market_id": ticker,
        "title": meta.get("title") or ticker,
        "yes_prob": implied_mid,
        "yes_bid": best_yes_bid,
        "yes_ask": best_yes_ask,
        "no_bid": best_no_bid,
        "no_ask": best_no_ask,
        "implied_mid": implied_mid,
        "spread": spread,
        "vig_pct": vig_pct,
        "yes_bid_depth": round(sum(lvl["size"] for lvl in yes_bids_all), 2),
        "yes_ask_depth": round(sum(lvl["size"] for lvl in yes_asks_all), 2),
        "yes_bids": yes_bids_all[:depth],
        "yes_asks": yes_asks_all[:depth],
        "no_bids": no_bids_all[:depth],
        "volume_24h": meta.get("volume_24h", 0.0),
        "liquidity": meta.get("liquidity", 0.0),
        "close_time": meta.get("close_time"),
        "url": meta.get("url") or default_url,
        "fetched_at": fetched_at or _utc_now_iso(),
    }


def _select_kalshi_series(query: str) -> list[str]:
    q = query.strip().lower()
    if not q:
        return list(KALSHI_FLAGSHIP_SERIES)
    selected: list[str] = []
    for kw, series_list in KALSHI_QUERY_SERIES_HINTS.items():
        if kw in q:
            for s in series_list:
                if s not in selected:
                    selected.append(s)
    return selected


def _matches_query(record: dict[str, Any], query: str, extra_text: str = "") -> bool:
    q = query.strip().lower()
    if not q:
        return True
    haystack = " ".join(
        str(part)
        for part in (
            record.get("title") or "",
            record.get("market_id") or "",
            record.get("event_id") or "",
            record.get("category") or "",
            extra_text,
        )
    ).lower()
    terms = [t for t in re.split(r"\s+", q) if t]
    return all(term in haystack for term in terms)


async def fetch_kalshi_markets(
    client: httpx.AsyncClient,
    query: str = "",
    limit: int = 50,
    min_volume_24h: float = 0.0,
) -> list[dict[str, Any]]:
    """Fetch normalized open markets from Kalshi v2 events & flagship series."""
    fetched_at = _utc_now_iso()
    sem = asyncio.Semaphore(2)
    seen: dict[str, dict[str, Any]] = {}

    async def _fetch_events_page(params: dict[str, Any]) -> tuple[list[dict[str, Any]], str | None]:
        async with sem:
            data = await _get_json(client, f"{KALSHI_BASE_URL}/events", params=params, retries=3)
            # Polite pacing keeps public Kalshi v2 well below unauthenticated burst limits.
            await asyncio.sleep(0.12)
        if not isinstance(data, dict):
            return [], None
        return data.get("events") or [], data.get("cursor")

    series_to_fetch = _select_kalshi_series(query)
    tasks = [
        _fetch_events_page(
            {
                "status": "open",
                "with_nested_markets": "true",
                "series_ticker": series_ticker,
                "limit": 10,
            }
        )
        for series_ticker in series_to_fetch
    ]
    # Always include page 1 of general open events with nested markets.
    tasks.append(
        _fetch_events_page(
            {
                "status": "open",
                "with_nested_markets": "true",
                "limit": 200,
            }
        )
    )

    results = await asyncio.gather(*tasks, return_exceptions=True)

    general_cursor: str | None = None
    for idx, res in enumerate(results):
        if isinstance(res, Exception):
            logger.warning("Kalshi events request failed: %s", res)
            continue
        events, cursor = res
        if idx == len(tasks) - 1:
            general_cursor = cursor
        for event in events:
            ev_title = event.get("title") or ""
            for mkt in event.get("markets") or []:
                parsed = parse_kalshi_market(mkt, event=event, fetched_at=fetched_at)
                if not parsed:
                    continue
                if parsed["volume_24h"] < min_volume_24h:
                    continue
                if not _matches_query(parsed, query, extra_text=ev_title):
                    continue
                seen[parsed["market_id"]] = parsed

    del results
    gc.collect()

    # If we still have fewer markets than requested (common on niche queries), fetch one more page.
    if general_cursor and len(seen) < limit:
        try:
            events2, _ = await _fetch_events_page(
                {
                    "status": "open",
                    "with_nested_markets": "true",
                    "limit": 200,
                    "cursor": general_cursor,
                }
            )
            for event in events2:
                ev_title = event.get("title") or ""
                for mkt in event.get("markets") or []:
                    parsed = parse_kalshi_market(mkt, event=event, fetched_at=fetched_at)
                    if not parsed:
                        continue
                    if parsed["volume_24h"] < min_volume_24h:
                        continue
                    if not _matches_query(parsed, query, extra_text=ev_title):
                        continue
                    seen[parsed["market_id"]] = parsed
            del events2
            gc.collect()
        except Exception as exc:
            logger.warning("Kalshi second page fetch failed: %s", exc)

    markets = sorted(
        seen.values(),
        key=lambda m: (m["volume_24h"], m["liquidity"]),
        reverse=True,
    )
    return markets[:limit]


async def fetch_kalshi_orderbooks(
    client: httpx.AsyncClient,
    tickers: list[str] | None = None,
    query: str = "",
    limit: int = 10,
    depth: int = 10,
) -> list[dict[str, Any]]:
    """Fetch live Kalshi orderbooks for explicit tickers or auto-discovered active markets."""
    fetched_at = _utc_now_iso()
    meta_by_ticker: dict[str, dict[str, Any]] = {}
    target_tickers = [t.strip().upper() for t in (tickers or []) if t and t.strip()]

    if not target_tickers:
        discovered = await fetch_kalshi_markets(
            client,
            query=query,
            limit=max(1, min(limit, 25)),
            min_volume_24h=0.0,
        )
        for m in discovered:
            target_tickers.append(m["market_id"])
            meta_by_ticker[m["market_id"]] = m
    else:
        target_tickers = target_tickers[:limit]

    sem = asyncio.Semaphore(4)

    async def _fetch_one(ticker: str) -> dict[str, Any] | None:
        async with sem:
            try:
                ob_payload = await _get_json(client, f"{KALSHI_BASE_URL}/markets/{ticker}/orderbook")
                meta = meta_by_ticker.get(ticker)
                if meta is None:
                    try:
                        mkt_resp = await _get_json(client, f"{KALSHI_BASE_URL}/markets/{ticker}")
                        mkt_obj = mkt_resp.get("market") if isinstance(mkt_resp, dict) else None
                        if isinstance(mkt_obj, dict):
                            meta = parse_kalshi_market(mkt_obj, fetched_at=fetched_at)
                    except Exception:
                        meta = None
                return parse_kalshi_orderbook(
                    ticker=ticker,
                    payload=ob_payload if isinstance(ob_payload, dict) else {},
                    market_meta=meta,
                    depth=depth,
                    fetched_at=fetched_at,
                )
            except Exception as exc:
                logger.warning("Failed to fetch Kalshi orderbook for %s: %s", ticker, exc)
                return None

    rows = await asyncio.gather(*(_fetch_one(t) for t in target_tickers))
    return [row for row in rows if row is not None]


# ---------------------------------------------------------------------------
# Polymarket Gamma parser & fetcher (NEVER calls clob/data-api endpoints!)
# ---------------------------------------------------------------------------


def parse_polymarket_market(
    market: dict[str, Any],
    event: dict[str, Any] | None = None,
    fetched_at: str | None = None,
) -> dict[str, Any] | None:
    """Normalize a Polymarket Gamma market object."""
    if market.get("closed") is True or market.get("active") is False or market.get("archived") is True:
        return None

    market_id = str(market.get("id") or "").strip()
    if not market_id:
        return None

    event = event or {}
    if not event and isinstance(market.get("events"), list) and market["events"]:
        first_ev = market["events"][0]
        if isinstance(first_ev, dict):
            event = first_ev

    event_slug = (event.get("slug") or "").strip() or None
    event_title = (event.get("title") or "").strip()
    market_slug = (market.get("slug") or "").strip()

    question = (market.get("question") or "").strip()
    group_item = (market.get("groupItemTitle") or "").strip()
    if not question:
        question = f"{event_title} — {group_item}" if (event_title and group_item) else (event_title or market_slug)

    outcomes = [str(o).strip() for o in _parse_json_list(market.get("outcomes"))]
    raw_prices = _parse_json_list(market.get("outcomePrices"))
    prices = [_safe_optional_float(p) for p in raw_prices]

    yes_prob: float | None = None
    no_prob: float | None = None
    yes_outcome: str | None = None

    if outcomes and prices and len(outcomes) == len(prices):
        lower_outcomes = [o.lower() for o in outcomes]
        if "yes" in lower_outcomes:
            yes_idx = lower_outcomes.index("yes")
            yes_prob = _clamp_prob(prices[yes_idx])
            yes_outcome = outcomes[yes_idx]
            if "no" in lower_outcomes:
                no_prob = _clamp_prob(prices[lower_outcomes.index("no")])
            elif yes_prob is not None:
                no_prob = _clamp_prob(1.0 - yes_prob)
        else:
            yes_prob = _clamp_prob(prices[0])
            yes_outcome = outcomes[0]
            if len(prices) > 1 and prices[1] is not None:
                no_prob = _clamp_prob(prices[1])
            elif yes_prob is not None:
                no_prob = _clamp_prob(1.0 - yes_prob)
    elif prices and prices[0] is not None:
        yes_prob = _clamp_prob(prices[0])
        no_prob = _clamp_prob(prices[1]) if len(prices) > 1 and prices[1] is not None else _clamp_prob(1.0 - yes_prob)

    yes_bid = _clamp_prob(_safe_optional_float(market.get("bestBid")))
    yes_ask = _clamp_prob(_safe_optional_float(market.get("bestAsk")))
    raw_spread = _safe_optional_float(market.get("spread"))
    if raw_spread is not None:
        spread = round(max(0.0, raw_spread), 4)
    elif yes_bid is not None and yes_ask is not None:
        spread = round(max(0.0, yes_ask - yes_bid), 4)
    else:
        spread = None

    # Fallback when outcomePrices is omitted on an active Gamma market.
    if yes_prob is None:
        if yes_bid is not None and yes_ask is not None and (yes_ask - yes_bid) < 0.99:
            yes_prob = _clamp_prob((yes_bid + yes_ask) / 2.0)
        else:
            last_trade = _clamp_prob(_safe_optional_float(market.get("lastTradePrice")))
            if last_trade is not None and 0.0 < last_trade < 1.0:
                yes_prob = last_trade
        if yes_prob is not None and no_prob is None:
            no_prob = _clamp_prob(1.0 - yes_prob)

    volume_24h = round(
        _safe_float(market.get("volume24hr") if market.get("volume24hr") is not None else market.get("volume24hrClob")),
        2,
    )
    volume_total = round(
        _safe_float(market.get("volumeNum") if market.get("volumeNum") is not None else market.get("volume")),
        2,
    )
    liquidity = round(
        _safe_float(
            market.get("liquidityClob")
            if market.get("liquidityClob") is not None
            else (market.get("liquidityNum") if market.get("liquidityNum") is not None else market.get("liquidity"))
        ),
        2,
    )

    # Filter out empty placeholder markets that have neither price nor trading activity.
    if yes_prob is None and volume_24h == 0.0 and liquidity == 0.0:
        return None

    url = (
        f"https://polymarket.com/event/{event_slug}"
        if event_slug
        else f"https://polymarket.com/market/{market_slug or market_id}"
    )

    fee_schedule = market.get("feeSchedule") if isinstance(market.get("feeSchedule"), dict) else None
    category = None
    if isinstance(event.get("tags"), list) and event["tags"]:
        first_tag = event["tags"][0]
        if isinstance(first_tag, dict):
            category = first_tag.get("label") or first_tag.get("slug")
        elif isinstance(first_tag, str):
            category = first_tag

    record: dict[str, Any] = {
        "record_type": "market",
        "venue": "polymarket",
        "market_id": market_id,
        "event_id": event_slug or str(event.get("id") or "") or None,
        "title": question,
        "yes_prob": yes_prob,
        "no_prob": no_prob,
        "yes_bid": yes_bid,
        "yes_ask": yes_ask,
        "spread": spread,
        "volume_24h": volume_24h,
        "volume_total": volume_total,
        "liquidity": liquidity,
        "close_time": market.get("endDate") or event.get("endDate"),
        "category": category,
        "url": url,
        "fee_schedule": fee_schedule,
        "fetched_at": fetched_at or _utc_now_iso(),
    }
    if yes_outcome and yes_outcome.lower() != "yes":
        record["yes_outcome"] = yes_outcome
    return record


async def fetch_polymarket_markets(
    client: httpx.AsyncClient,
    query: str = "",
    limit: int = 50,
    min_volume_24h: float = 0.0,
) -> list[dict[str, Any]]:
    """Fetch normalized active markets directly from Polymarket Gamma API (gzip-enabled)."""
    fetched_at = _utc_now_iso()
    seen: dict[str, dict[str, Any]] = {}

    def _ingest_events(events: Any) -> None:
        if not isinstance(events, list):
            return
        for event in events:
            if not isinstance(event, dict):
                continue
            ev_title = event.get("title") or ""
            for mkt in event.get("markets") or []:
                if not isinstance(mkt, dict):
                    continue
                parsed = parse_polymarket_market(mkt, event=event, fetched_at=fetched_at)
                if not parsed:
                    continue
                if parsed["volume_24h"] < min_volume_24h:
                    continue
                if not _matches_query(parsed, query, extra_text=ev_title):
                    continue
                existing = seen.get(parsed["market_id"])
                if existing is None or parsed["volume_24h"] > existing["volume_24h"]:
                    seen[parsed["market_id"]] = parsed

    # Use Gamma `/public-search` when a keyword query is provided to catch markets beyond top volume.
    if query.strip():
        try:
            search_data = await _get_json(
                client,
                f"{POLYMARKET_GAMMA_URL}/public-search",
                params={
                    "q": query.strip(),
                    "limit_per_type": min(max(limit, 25), 50),
                },
            )
            if isinstance(search_data, dict):
                _ingest_events(search_data.get("events"))
            del search_data
        except Exception as exc:
            logger.warning("Polymarket Gamma public-search failed: %s", exc)

    # Fetch active top-volume events from Gamma `/events` with gzip compression in 25-event pages.
    # Paginating in 25-event chunks (up to 100 events) keeps peak RSS under ~80MB inside 256MB containers.
    target_events = 100 if (not query.strip() or len(seen) < limit) else 50
    page_size = 25
    for offset in range(0, target_events, page_size):
        try:
            raw_events = await _get_json(
                client,
                f"{POLYMARKET_GAMMA_URL}/events",
                params={
                    "active": "true",
                    "closed": "false",
                    "order": "volume24hr",
                    "ascending": "false",
                    "limit": page_size,
                    "offset": offset,
                },
            )
            count_in_page = len(raw_events) if isinstance(raw_events, list) else 0
            _ingest_events(raw_events)
            del raw_events
            gc.collect()
            if count_in_page < page_size:
                break
        except Exception as exc:
            logger.warning("Polymarket Gamma /events offset=%d fetch failed: %s", offset, exc)
            break

    markets = sorted(
        seen.values(),
        key=lambda m: (m["volume_24h"], m["liquidity"]),
        reverse=True,
    )
    return markets[:limit]


# ---------------------------------------------------------------------------
# Manifold Markets v0 parser & fetcher
# ---------------------------------------------------------------------------


def parse_manifold_market(
    market: dict[str, Any],
    fetched_at: str | None = None,
) -> dict[str, Any] | None:
    """Normalize a Manifold Markets v0 binary market dict."""
    if market.get("isResolved") is True:
        return None
    outcome_type = (market.get("outcomeType") or "").upper()
    if outcome_type and outcome_type != "BINARY":
        return None

    yes_prob = _clamp_prob(_safe_optional_float(market.get("probability")))
    if yes_prob is None:
        return None

    market_id = str(market.get("id") or "").strip()
    if not market_id:
        return None

    title = (market.get("question") or "").strip()
    if not title:
        return None

    creator = (market.get("creatorUsername") or "market").strip()
    slug = (market.get("slug") or market_id).strip()
    url = (market.get("url") or f"https://manifold.markets/{creator}/{slug}").strip()

    return {
        "record_type": "market",
        "venue": "manifold",
        "market_id": market_id,
        "event_id": slug,
        "title": title,
        "yes_prob": yes_prob,
        "no_prob": _clamp_prob(1.0 - yes_prob),
        "yes_bid": None,
        "yes_ask": None,
        "spread": None,
        "volume_24h": round(_safe_float(market.get("volume24Hours")), 2),
        "volume_total": round(_safe_float(market.get("volume")), 2),
        "liquidity": round(_safe_float(market.get("totalLiquidity")), 2),
        "close_time": _epoch_ms_to_iso(market.get("closeTime")),
        "category": None,
        "url": url,
        "fee_schedule": None,
        "fetched_at": fetched_at or _utc_now_iso(),
    }


async def fetch_manifold_markets(
    client: httpx.AsyncClient,
    query: str = "",
    limit: int = 50,
    min_volume_24h: float = 0.0,
) -> list[dict[str, Any]]:
    """Fetch normalized open binary markets from Manifold Markets v0 API."""
    fetched_at = _utc_now_iso()
    seen: dict[str, dict[str, Any]] = {}
    fetch_limit = min(max(limit * 2, 50), 500)

    sorts = ("liquidity",) if query.strip() else ("24-hour-vol", "liquidity")

    async def _search(sort_by: str) -> Any:
        return await _get_json(
            client,
            f"{MANIFOLD_BASE_URL}/search-markets",
            params={
                "term": query.strip(),
                "filter": "open",
                "contractType": "BINARY",
                "sort": sort_by,
                "limit": fetch_limit,
            },
        )

    responses = await asyncio.gather(*(_search(s) for s in sorts), return_exceptions=True)

    any_ok = False
    for resp in responses:
        if isinstance(resp, Exception):
            logger.warning("Manifold search-markets failed: %s", resp)
            continue
        if isinstance(resp, list):
            any_ok = True
            for raw in resp:
                if not isinstance(raw, dict):
                    continue
                parsed = parse_manifold_market(raw, fetched_at=fetched_at)
                if not parsed:
                    continue
                if parsed["volume_24h"] < min_volume_24h:
                    continue
                if not _matches_query(parsed, query):
                    continue
                seen[parsed["market_id"]] = parsed

    # Fallback to `/markets` if `/search-markets` failed completely.
    if not any_ok:
        try:
            fallback = await _get_json(
                client,
                f"{MANIFOLD_BASE_URL}/markets",
                params={"limit": min(fetch_limit, 200)},
            )
            if isinstance(fallback, list):
                for raw in fallback:
                    if not isinstance(raw, dict):
                        continue
                    parsed = parse_manifold_market(raw, fetched_at=fetched_at)
                    if not parsed:
                        continue
                    if parsed["volume_24h"] < min_volume_24h:
                        continue
                    if not _matches_query(parsed, query):
                        continue
                    seen[parsed["market_id"]] = parsed
        except Exception as exc:
            logger.warning("Manifold /markets fallback failed: %s", exc)

    markets = sorted(
        seen.values(),
        key=lambda m: (m["volume_24h"], m["liquidity"]),
        reverse=True,
    )
    return markets[:limit]


# ---------------------------------------------------------------------------
# Cross-Venue Arbitrage / Divergence Matcher
# ---------------------------------------------------------------------------

_STOP_WORDS = frozenset(
    {
        "a",
        "an",
        "and",
        "any",
        "are",
        "as",
        "at",
        "be",
        "before",
        "by",
        "can",
        "could",
        "did",
        "do",
        "does",
        "during",
        "end",
        "enter",
        "ever",
        "for",
        "from",
        "get",
        "has",
        "have",
        "how",
        "if",
        "in",
        "into",
        "is",
        "it",
        "its",
        "least",
        "market",
        "may",
        "more",
        "most",
        "next",
        "no",
        "of",
        "on",
        "or",
        "resolve",
        "resolves",
        "s",
        "should",
        "than",
        "that",
        "the",
        "their",
        "there",
        "this",
        "to",
        "was",
        "were",
        "what",
        "when",
        "where",
        "which",
        "who",
        "will",
        "with",
        "would",
        "year",
        "yes",
        "et",
        "est",
        "edt",
        "utc",
        "pm",
        "am",
        "price",
        "level",
        "time",
        "meeting",
        "their",
        "his",
        "her",
        "our",
    }
)

_MONTH_MAP = {
    "january": "jan",
    "jan": "jan",
    "february": "feb",
    "feb": "feb",
    "march": "mar",
    "mar": "mar",
    "april": "apr",
    "apr": "apr",
    "may": "may",
    "june": "jun",
    "jun": "jun",
    "july": "jul",
    "jul": "jul",
    "august": "aug",
    "aug": "aug",
    "september": "sep",
    "sept": "sep",
    "sep": "sep",
    "october": "oct",
    "oct": "oct",
    "november": "nov",
    "nov": "nov",
    "december": "dec",
    "dec": "dec",
}

_SYNONYMS = {
    "btc": "bitcoin",
    "eth": "ethereum",
    "sol": "solana",
    "fomc": "fed",
    "presidential": "president",
    "elections": "election",
    "winner": "win",
    "wins": "win",
    "winning": "win",
    "dem": "democratic",
    "democrat": "democratic",
    "democrats": "democratic",
    "rep": "republican",
    "republicans": "republican",
    "gop": "republican",
    "nomination": "nominee",
    "nominated": "nominee",
    "rates": "rate",
    "cuts": "cut",
    "cutting": "cut",
    "decrease": "cut",
    "decreases": "cut",
    "decreasing": "cut",
    "hikes": "hike",
    "hiking": "hike",
    "increase": "hike",
    "increases": "hike",
    "increasing": "hike",
    "raise": "hike",
    "raises": "hike",
    "raising": "hike",
    "lower": "cut",
    "lowering": "cut",
    "holds": "hold",
    "maintains": "hold",
    "maintain": "hold",
    "unchanged": "hold",
    "pause": "hold",
    "out": "leave_office",
    "resign": "leave_office",
    "resigns": "leave_office",
    "impeached": "leave_office",
    "impeach": "leave_office",
    "removed": "leave_office",
    "leave": "leave_office",
    "leaves": "leave_office",
    "dies": "die",
    "died": "die",
    "dead": "die",
    "death": "die",
    "pardons": "pardon",
    "pardoned": "pardon",
    "invades": "invade",
    "invasion": "invade",
    "strikes": "strike",
    "recessions": "recession",
    "solved": "resolve",
    "resolved": "resolve",
    "achieves": "achieve",
    "achieve": "achieve",
    "visits": "visit",
    "reach": "above",
    "reaches": "above",
    "hits": "above",
    "hit": "above",
    "exceed": "above",
    "exceeds": "above",
    "over": "above",
    "under": "below",
    "drop": "below",
    "drops": "below",
    "dip": "below",
    "dips": "below",
    "fall": "below",
    "falls": "below",
}

# Generic capitalized words that are event framing, not distinctive people/tickers/entities.
_GENERIC_ENTITY_WORDS = frozenset(
    {
        "will",
        "who",
        "what",
        "when",
        "where",
        "which",
        "how",
        "the",
        "us",
        "u.s",
        "u.s.a",
        "u",
        "s",
        "united",
        "states",
        "american",
        "america",
        "president",
        "presidential",
        "election",
        "nominee",
        "democratic",
        "republican",
        "party",
        "federal",
        "reserve",
        "fed",
        "rate",
        "rates",
        "cut",
        "hike",
        "hold",
        "recession",
        "gdp",
        "cpi",
        "inflation",
        "price",
        "above",
        "below",
        "yes",
        "no",
        "et",
        "est",
        "edt",
        "utc",
        "pm",
        "am",
        "eoy",
        "q1",
        "q2",
        "q3",
        "q4",
        "jan",
        "january",
        "feb",
        "february",
        "mar",
        "march",
        "apr",
        "april",
        "may",
        "jun",
        "june",
        "jul",
        "july",
        "aug",
        "august",
        "sep",
        "sept",
        "september",
        "oct",
        "october",
        "nov",
        "november",
        "dec",
        "december",
        "pro",
        "champion",
        "championship",
        "boxing",
        "vs",
        "world",
        "new",
        "next",
        "at",
        "all",
        "before",
        "after",
        "by",
        "in",
        "on",
        "to",
        "of",
        "for",
        "is",
        "are",
        "be",
        "or",
        "and",
        "a",
        "an",
        "if",
    }
)

_OPPOSING_PAIRS: tuple[tuple[frozenset[str], frozenset[str]], ...] = (
    (frozenset({"cut"}), frozenset({"hike", "hold"})),
    (frozenset({"hike"}), frozenset({"hold"})),
    (frozenset({"democratic"}), frozenset({"republican"})),
    (frozenset({"above"}), frozenset({"below"})),
    (frozenset({"win"}), frozenset({"lose"})),
)

# High-salience framing tokens that must appear symmetrically on both sides of a match.
# Prevents matching e.g. "Republican nominee" vs "Presidential election winner",
# "Trump out as president" vs "Trump be president", "US invade Iran" vs "US and Iran at war",
# or "US confirm aliens" vs "US recession".
_REQUIRED_SYMMETRIC_TOKENS = frozenset(
    {
        "nominee",
        "election",
        "leave_office",
        "die",
        "pardon",
        "invade",
        "strike",
        "war",
        "recession",
        "aliens",
        "ban",
        "unban",
    }
)

# Country / framing words too broad to serve as the sole overlapping topic token.
_NON_TOPIC_SHARED_TOKENS = frozenset({"us", "world", "new", "win", "above", "below", "rate"})

_MONTH_NUM_TO_ABBR = {
    1: "jan",
    2: "feb",
    3: "mar",
    4: "apr",
    5: "may",
    6: "jun",
    7: "jul",
    8: "aug",
    9: "sep",
    10: "oct",
    11: "nov",
    12: "dec",
}

_SLASH_DATE_RE = re.compile(r"\b(\d{1,2})/(\d{1,2})/(20\d{2})\b")
_DOTTED_INITIALS_RE = re.compile(r"\b([A-Za-z])\.([A-Za-z])\.(?!\w)")
_CLOCK_TIME_RE = re.compile(r"\b\d{1,2}:\d{2}(?:\s*[ap]m)?\b", re.IGNORECASE)
_MONTH_DAY_RE = re.compile(
    r"\b(jan(?:uary)?|feb(?:ruary)?|mar(?:ch)?|apr(?:il)?|may|jun(?:e)?|jul(?:y)?|"
    r"aug(?:ust)?|sep(?:t|tember)?|oct(?:ober)?|nov(?:ember)?|dec(?:ember)?)\.?\s+\d{1,2}(?:st|nd|rd|th)?\b",
    re.IGNORECASE,
)
_NUMBER_RE = re.compile(
    r"\$?\s*(\d{1,3}(?:,\d{3})+(?:\.\d+)?|\d+(?:\.\d+)?)(?:\s*(bps|%)|([kmb])\b)?",
    re.IGNORECASE,
)


def _canonicalize_threshold(raw_num: str, suffix: str | None) -> tuple[str, float] | None:
    try:
        val = float(raw_num.replace(",", ""))
    except ValueError:
        return None
    suf = (suffix or "").lower()
    if suf == "k":
        val *= 1_000.0
        unit = "num"
    elif suf == "m":
        val *= 1_000_000.0
        unit = "num"
    elif suf == "b":
        val *= 1_000_000_000.0
        unit = "num"
    elif suf == "bps":
        unit = "bps"
    elif suf == "%":
        unit = "pct"
    else:
        unit = "num"

    # Snap Kalshi "$99,999.99" / "$109,999.99" strikes within 0.2% of a clean $1,000 multiple.
    if unit == "num" and val >= 1_000:
        nearest_k = round(val / 1_000.0) * 1_000.0
        if nearest_k > 0 and abs(val - nearest_k) / nearest_k <= 0.002:
            val = nearest_k
    return (unit, val)


def _strip_accents(text: str) -> str:
    return "".join(
        ch for ch in unicodedata.normalize("NFKD", text) if not unicodedata.combining(ch)
    )


def _replace_slash_date(match: re.Match[str]) -> str:
    month_num = int(match.group(1))
    year = match.group(3)
    month_abbr = _MONTH_NUM_TO_ABBR.get(month_num, "")
    return f" {month_abbr} {year} " if month_abbr else f" {year} "


def extract_title_features(title: str) -> dict[str, Any]:
    """Extract normalized tokens, years, months, numeric thresholds, and distinctive entities."""
    original = _strip_accents(title or "")
    # Collapse dotted initials (e.g. "J.D. Vance" -> "JD Vance", "U.S." -> "US").
    normalized_case = _DOTTED_INITIALS_RE.sub(r"\1\2", original)
    # Replace multi-word canonical phrases first.
    pre = re.sub(r"\bfederal\s+reserve\b", "fed", normalized_case, flags=re.IGNORECASE)
    pre = re.sub(r"\bunited\s+states\b", "us", pre, flags=re.IGNORECASE)
    pre = re.sub(r"\bu\.s\.a?\.?\b", "us", pre, flags=re.IGNORECASE)
    pre = re.sub(r"\bno\s+change\b", "hold", pre, flags=re.IGNORECASE)
    pre = re.sub(r"\binterest\s+rates?\b", "rate", pre, flags=re.IGNORECASE)
    pre = re.sub(r"\bend\s+of\s+year\b|\beoy\b", "dec", pre, flags=re.IGNORECASE)
    pre = _SLASH_DATE_RE.sub(_replace_slash_date, pre)

    # Extract distinctive proper-noun entities from original capitalization before lowercasing.
    entities: set[str] = set()
    for match in re.finditer(r"\b[A-Z][a-zA-Z0-9\-\.]{1,}\b", normalized_case):
        word = match.group(0).strip(".")
        low = word.lower()
        low = _SYNONYMS.get(low, low)
        if low in _GENERIC_ENTITY_WORDS or low in _STOP_WORDS or low.isdigit():
            continue
        if len(low) >= 2:
            entities.add(low)

    # Remove clock times (e.g., 11:59 PM) and strip day-of-month while keeping the month word.
    cleaned = _CLOCK_TIME_RE.sub(" ", pre)
    cleaned = _MONTH_DAY_RE.sub(lambda m: f" {m.group(1)} ", cleaned)

    years: set[int] = set()
    thresholds: list[tuple[str, float]] = []

    for m in _NUMBER_RE.finditer(cleaned):
        raw_num = m.group(1)
        suffix = m.group(2) or m.group(3)
        if not suffix and raw_num.isdigit() and len(raw_num) == 4:
            yr = int(raw_num)
            if 2020 <= yr <= 2099:
                years.add(yr)
                continue
        canon = _canonicalize_threshold(raw_num, suffix)
        if canon is not None:
            thresholds.append(canon)

    # Strip raw numbers so we represent them canonically.
    text_no_nums = _NUMBER_RE.sub(" ", cleaned).lower()
    raw_words = re.findall(r"[a-z0-9]+", text_no_nums)

    tokens: set[str] = set()
    months: set[str] = set()
    for word in raw_words:
        if word in _MONTH_MAP:
            month_norm = _MONTH_MAP[word]
            months.add(month_norm)
            tokens.add(f"month:{month_norm}")
            continue
        word = _SYNONYMS.get(word, word)
        if word in _STOP_WORDS or len(word) < 2:
            continue
        tokens.add(word)

    for yr in years:
        tokens.add(f"year:{yr}")
    for unit, val in thresholds:
        val_str = str(int(val)) if val == int(val) else f"{val:.2f}"
        tokens.add(f"{unit}:{val_str}")

    return {
        "tokens": tokens,
        "years": years,
        "months": months,
        "thresholds": thresholds,
        "entities": entities,
    }


def _thresholds_compatible(
    th_a: list[tuple[str, float]],
    th_b: list[tuple[str, float]],
) -> bool:
    """Reject pairs whose explicit numeric strikes conflict (allowing 1% tolerance for strike conventions)."""
    if not th_a or not th_b:
        return True
    for unit_a, val_a in th_a:
        for unit_b, val_b in th_b:
            if unit_a != unit_b:
                continue
            denom = max(abs(val_a), abs(val_b), 1.0)
            if abs(val_a - val_b) / denom <= 0.01:
                return True
    return False


def _has_opposing_polarity(tokens_a: set[str], tokens_b: set[str]) -> bool:
    for left, right in _OPPOSING_PAIRS:
        a_left, a_right = bool(tokens_a & left), bool(tokens_a & right)
        b_left, b_right = bool(tokens_b & left), bool(tokens_b & right)
        if (a_left and not a_right and b_right and not b_left) or (
            a_right and not a_left and b_left and not b_right
        ):
            return True
    return False


def score_market_pair(title_a: str, title_b: str) -> float:
    """Compute cross-venue semantic match score in [0.0, 1.0] with false-positive guards."""
    fa = extract_title_features(title_a)
    fb = extract_title_features(title_b)

    tok_a: set[str] = fa["tokens"]
    tok_b: set[str] = fb["tokens"]
    if not tok_a or not tok_b:
        return 0.0

    # Guard 1: Disjoint explicit years (e.g., 2026 vs 2027).
    if fa["years"] and fb["years"] and not (fa["years"] & fb["years"]):
        return 0.0

    # Guard 2: Disjoint explicit months (e.g., Jan vs Mar Fed meeting).
    if fa["months"] and fb["months"] and not (fa["months"] & fb["months"]):
        return 0.0

    # Guard 3: Conflicting numeric thresholds (e.g., $100,000 vs $150,000 or 25bps vs 50bps).
    if not _thresholds_compatible(fa["thresholds"], fb["thresholds"]):
        return 0.0

    # Guard 4: Opposing polarity (e.g., Cut vs Hike, Democratic vs Republican, Above vs Below).
    if _has_opposing_polarity(tok_a, tok_b):
        return 0.0

    # Guard 5: Distinctive proper-noun entities must align (both symmetric and asymmetric).
    # Rejects e.g. "Gavin Newsom" vs "JD Vance" AND "2028 Election — Ivanka Trump" vs "party that wins 2028 election".
    ent_a: set[str] = fa["entities"]
    ent_b: set[str] = fb["entities"]
    if ent_a and ent_b and not (ent_a & ent_b):
        return 0.0
    if ent_a and not ent_b and not (ent_a & tok_b):
        return 0.0
    if ent_b and not ent_a and not (ent_b & tok_a):
        return 0.0

    # Guard 6: Symmetric framing check (e.g., "nominee" vs "election", "out/leave_office" vs stay).
    sym_a = tok_a & _REQUIRED_SYMMETRIC_TOKENS
    sym_b = tok_b & _REQUIRED_SYMMETRIC_TOKENS
    if sym_a != sym_b:
        return 0.0

    shared = tok_a & tok_b
    if len(shared) < 2:
        return 0.0
    # Require at least one substantive domain/entity token (not just "us" + "year:2027").
    substantive_shared = [
        t
        for t in shared
        if not t.startswith(("year:", "month:", "num:", "pct:", "bps:"))
        and t not in _NON_TOPIC_SHARED_TOKENS
    ]
    if not substantive_shared:
        return 0.0

    union = tok_a | tok_b
    jaccard = len(shared) / len(union)
    if jaccard < 0.40:
        return 0.0
    overlap_coeff = len(shared) / min(len(tok_a), len(tok_b))

    if ent_a and ent_b:
        entity_jaccard = len(ent_a & ent_b) / len(ent_a | ent_b)
        score = 0.55 * jaccard + 0.15 * overlap_coeff + 0.30 * entity_jaccard
    else:
        score = 0.75 * jaccard + 0.25 * overlap_coeff

    return round(min(1.0, score), 4)


def find_cross_venue_matches(
    markets: list[dict[str, Any]],
    min_arb_spread_pct: float = 3.0,
    min_match_score: float = 0.52,
) -> list[dict[str, Any]]:
    """Match equivalent binary markets across distinct venues and surface probability divergences.

    Returns matches sorted by `prob_diff_pct` descending (tie-broken by `match_score` descending).
    """
    fetched_at = _utc_now_iso()

    # Keep only valid priced binary markets (skip non-Yes/No multi-team outcomes whose YES side is ambiguous).
    eligible: list[dict[str, Any]] = []
    for m in markets:
        if m.get("yes_prob") is None:
            continue
        if m.get("yes_outcome"):
            continue
        eligible.append(m)

    # Pre-extract features once for O(N) feature cost + inverted token index for speed.
    features = [extract_title_features(m["title"]) for m in eligible]
    token_index: dict[str, list[int]] = {}
    for idx, feat in enumerate(features):
        for tok in feat["tokens"]:
            if tok.startswith(("year:", "month:")):
                continue
            token_index.setdefault(tok, []).append(idx)

    # Collect best match per (market_a_key, venue_b) to prevent noisy duplicate spam.
    best_by_pair: dict[tuple[str, str], dict[str, Any]] = {}
    evaluated_pairs: set[tuple[int, int]] = set()

    for idx_a, m_a in enumerate(eligible):
        candidate_indices: set[int] = set()
        for tok in features[idx_a]["tokens"]:
            if tok.startswith(("year:", "month:")):
                continue
            for idx_b in token_index.get(tok, ()):
                if idx_b > idx_a:
                    candidate_indices.add(idx_b)

        for idx_b in candidate_indices:
            pair_key = (idx_a, idx_b)
            if pair_key in evaluated_pairs:
                continue
            evaluated_pairs.add(pair_key)

            m_b = eligible[idx_b]
            if m_a["venue"] == m_b["venue"]:
                continue

            score = score_market_pair(m_a["title"], m_b["title"])
            if score < min_match_score:
                continue

            prob_a = float(m_a["yes_prob"])
            prob_b = float(m_b["yes_prob"])
            prob_diff_pct = round(abs(prob_a - prob_b) * 100.0, 2)
            if prob_diff_pct < min_arb_spread_pct:
                continue

            # Put Kalshi first when present (or alphabetical venue order) for deterministic output.
            venue_rank = {"kalshi": 0, "polymarket": 1, "manifold": 2}
            if venue_rank.get(m_a["venue"], 9) <= venue_rank.get(m_b["venue"], 9):
                left, right = m_a, m_b
            else:
                left, right = m_b, m_a

            p_left = float(left["yes_prob"])
            p_right = float(right["yes_prob"])
            edge_side = (
                f"buy_yes_{left['venue']}_sell_yes_{right['venue']}"
                if p_left < p_right
                else f"buy_yes_{right['venue']}_sell_yes_{left['venue']}"
            )

            match_record = {
                "record_type": "arbitrage",
                "title_a": left["title"],
                "venue_a": left["venue"],
                "market_id_a": left["market_id"],
                "prob_a": round(p_left, 4),
                "volume_24h_a": left.get("volume_24h", 0.0),
                "title_b": right["title"],
                "venue_b": right["venue"],
                "market_id_b": right["market_id"],
                "prob_b": round(p_right, 4),
                "volume_24h_b": right.get("volume_24h", 0.0),
                "prob_diff_pct": prob_diff_pct,
                "match_score": score,
                "implied_edge_side": edge_side,
                "url_a": left["url"],
                "url_b": right["url"],
                "fetched_at": fetched_at,
            }

            dedup_key = (f"{left['venue']}:{left['market_id']}", right["venue"])
            prev = best_by_pair.get(dedup_key)
            if prev is None or (match_record["match_score"], match_record["prob_diff_pct"]) > (
                prev["match_score"],
                prev["prob_diff_pct"],
            ):
                best_by_pair[dedup_key] = match_record

    matches = list(best_by_pair.values())
    matches.sort(key=lambda r: (r["prob_diff_pct"], r["match_score"]), reverse=True)
    return matches


# ---------------------------------------------------------------------------
# Unified async orchestrator
# ---------------------------------------------------------------------------


async def run_engine(
    mode: str = "markets",
    venues: list[str] | None = None,
    query: str = "",
    limit_per_venue: int = 50,
    min_volume_24h: float = 0.0,
    min_arb_spread_pct: float = 3.0,
    kalshi_tickers: list[str] | None = None,
    timeout: float = 25.0,
) -> dict[str, Any]:
    """Execute one of the 3 Actor modes (`markets`, `arbitrage`, `orderbook`) concurrently."""
    t0 = time.monotonic()
    norm_mode = (mode or "markets").strip().lower()
    if norm_mode not in {"markets", "arbitrage", "orderbook"}:
        raise ValueError(f"Unsupported mode: {mode!r}. Expected 'markets', 'arbitrage', or 'orderbook'.")

    selected_venues = [
        v.strip().lower()
        for v in (venues if venues else list(SUPPORTED_VENUES))
        if v and v.strip().lower() in SUPPORTED_VENUES
    ]
    if not selected_venues:
        selected_venues = list(SUPPORTED_VENUES)

    limit = max(1, min(int(limit_per_venue), 500))
    min_vol = max(0.0, float(min_volume_24h or 0.0))

    async with httpx.AsyncClient(
        headers=DEFAULT_HEADERS,
        timeout=httpx.Timeout(timeout),
        follow_redirects=True,
    ) as client:
        if norm_mode == "orderbook":
            records = await fetch_kalshi_orderbooks(
                client=client,
                tickers=kalshi_tickers,
                query=query,
                limit=limit,
            )
            return {
                "mode": norm_mode,
                "records": records,
                "venue_counts": {"kalshi": len(records)},
                "elapsed_sec": round(time.monotonic() - t0, 2),
            }

        # For `markets` and `arbitrage`, fetch all requested venues concurrently.
        # In arbitrage mode, fetch a slightly broader pool per venue (at least 100) for better overlap.
        fetch_limit = max(limit, 100) if norm_mode == "arbitrage" else limit

        venue_tasks: dict[str, Any] = {}
        if "kalshi" in selected_venues:
            venue_tasks["kalshi"] = fetch_kalshi_markets(
                client, query=query, limit=fetch_limit, min_volume_24h=min_vol
            )
        if "polymarket" in selected_venues:
            venue_tasks["polymarket"] = fetch_polymarket_markets(
                client, query=query, limit=fetch_limit, min_volume_24h=min_vol
            )
        if "manifold" in selected_venues:
            venue_tasks["manifold"] = fetch_manifold_markets(
                client, query=query, limit=fetch_limit, min_volume_24h=min_vol
            )

        venue_names = list(venue_tasks.keys())
        raw_results = await asyncio.gather(*venue_tasks.values(), return_exceptions=True)

        all_markets: list[dict[str, Any]] = []
        venue_counts: dict[str, int] = {}
        for v_name, res in zip(venue_names, raw_results):
            if isinstance(res, Exception):
                logger.warning("Venue %s fetch failed: %s", v_name, res)
                venue_counts[v_name] = 0
            else:
                venue_counts[v_name] = len(res)
                all_markets.extend(res)

        if norm_mode == "arbitrage":
            matches = find_cross_venue_matches(
                all_markets,
                min_arb_spread_pct=float(min_arb_spread_pct),
            )
            return {
                "mode": norm_mode,
                "records": matches,
                "venue_counts": venue_counts,
                "scanned_markets": len(all_markets),
                "elapsed_sec": round(time.monotonic() - t0, 2),
            }

        all_markets.sort(key=lambda m: (m["volume_24h"], m["liquidity"]), reverse=True)
        return {
            "mode": norm_mode,
            "records": all_markets,
            "venue_counts": venue_counts,
            "elapsed_sec": round(time.monotonic() - t0, 2),
        }


# ---------------------------------------------------------------------------
# CLI smoke runner: `python3 -m src.venues`
# ---------------------------------------------------------------------------


def _get_peak_rss_mb() -> float:
    """Read true process peak RSS (VmHWM on Linux; fallback to ru_maxrss)."""
    try:
        with open("/proc/self/status", encoding="utf-8") as fh:
            for line in fh:
                if line.startswith("VmHWM:"):
                    kb = int(line.split(":", 1)[1].strip().split()[0])
                    return round(kb / 1024.0, 1)
    except OSError:
        pass
    return round(resource.getrusage(resource.RUSAGE_SELF).ru_maxrss / 1024.0, 1)


def _cli() -> int:
    parser = argparse.ArgumentParser(
        description="CLI runner for Kalshi + Polymarket + Manifold Unified Prediction Markets & Arbitrage API"
    )
    parser.add_argument("--mode", choices=("markets", "arbitrage", "orderbook"), default="markets")
    parser.add_argument("--venues", default="kalshi,polymarket,manifold", help="Comma-separated venues")
    parser.add_argument("--query", default="", help="Optional keyword filter")
    parser.add_argument("--limit", type=int, default=20, help="Limit per venue")
    parser.add_argument("--min-volume", type=float, default=0.0, help="Minimum 24h volume")
    parser.add_argument("--min-arb-spread", type=float, default=3.0, help="Minimum arb spread (%)")
    parser.add_argument("--tickers", default="", help="Comma-separated Kalshi tickers for orderbook mode")
    parser.add_argument("--json", action="store_true", help="Output full JSON payload")
    args = parser.parse_args()

    logging.basicConfig(level=logging.WARNING, format="%(levelname)s: %(message)s")

    venues = [v.strip() for v in args.venues.split(",") if v.strip()]
    tickers = [t.strip() for t in args.tickers.split(",") if t.strip()]

    result = asyncio.run(
        run_engine(
            mode=args.mode,
            venues=venues,
            query=args.query,
            limit_per_venue=args.limit,
            min_volume_24h=args.min_volume,
            min_arb_spread_pct=args.min_arb_spread,
            kalshi_tickers=tickers,
        )
    )

    peak_mb = _get_peak_rss_mb()
    result["peak_rss_mb"] = peak_mb

    if args.json:
        print(json.dumps(result, indent=2))
        return 0

    print(
        f"[mode={result['mode']}] records={len(result['records'])} "
        f"venues={result['venue_counts']} elapsed={result['elapsed_sec']}s peak_rss={peak_mb}MB"
    )
    for idx, rec in enumerate(result["records"][:5], start=1):
        if result["mode"] == "arbitrage":
            print(
                f"  {idx}. [{rec['prob_diff_pct']:5.2f}% | score={rec['match_score']:.2f}] "
                f"{rec['venue_a']}({rec['prob_a']:.3f}): {rec['title_a'][:48]}  <->  "
                f"{rec['venue_b']}({rec['prob_b']:.3f}): {rec['title_b'][:48]}"
            )
        elif result["mode"] == "orderbook":
            print(
                f"  {idx}. {rec['market_id']} | mid={rec['implied_mid']} bid={rec['yes_bid']} "
                f"ask={rec['yes_ask']} vig={rec['vig_pct']}% | depth={rec['yes_bid_depth']}/{rec['yes_ask_depth']} "
                f"| {rec['title'][:50]}"
            )
        else:
            print(
                f"  {idx}. [{rec['venue']:10s}] p={rec['yes_prob']} bid/ask={rec['yes_bid']}/{rec['yes_ask']} "
                f"vol24={rec['volume_24h']:,.1f} liq={rec['liquidity']:,.1f} | {rec['title'][:55]}"
            )
    return 0


if __name__ == "__main__":
    sys.exit(_cli())
