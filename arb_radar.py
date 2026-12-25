#!/usr/bin/env python3
"""Arb-Radar — Kalshi v2, Polymarket Gamma & Manifold Prediction Markets, Arbitrage & Kalshi L2 Depth.

Provides:
  1. Pure-HTTP CLI across 3 modes (`markets`, `arbitrage`, `orderbook`):
       arb-radar --mode markets --query bitcoin --max-items 10 --json
       arb-radar --mode arbitrage --query bitcoin --min-spread 2.0 --max-items 10 --json
       arb-radar --mode orderbook --tickers KXFEDDECISION-27JAN-H26 --max-items 5
  2. Local MCP 2025-03-26 NDJSON stdio server (`arb-radar --stdio` / `arb-radar-mcp`)
     exposing the exact same 3 TDQS 4.6+ tools as `https://r7ai.xyz/arb/api/mcp` with
     identical `annotations`, `inputSchema`, `outputSchema`, and `structuredContent`:
       - `scan_prediction_markets`
       - `find_cross_venue_arbitrage`
       - `get_kalshi_orderbook_depth`
"""

from __future__ import annotations

import argparse
import asyncio
from datetime import datetime, timedelta, timezone
import json
import math
import re
import sys
import threading
import time
from typing import Any, Callable

import venues as pm_venues

MCP_PROTOCOL_VERSION = "2025-03-26"
MCP_SERVER_NAME = "arb-radar"
MCP_SERVER_VERSION = "1.0.0"
MCP_MAX_BATCH_SIZE = 20

PUBLIC_BASE_URL = "https://r7ai.xyz/arb"
GITHUB_REPO_URL = "https://github.com/R7lab/arb-radar"
REMOTE_MCP_URL = "https://r7ai.xyz/arb/api/mcp"
X402_REST_URL = "https://r7ai.xyz/mcp/v1/prediction-markets"
APIFY_ACTOR_URL = "https://apify.com/r7lab/prediction-markets-arb-api"

DEFAULT_SNAPSHOT_TTL_S = 180.0
DEFAULT_LIMIT_PER_VENUE = 120
DEFAULT_MIN_ARB_SPREAD_PCT = 2.0

MCP_SUPPORTED_VENUES = ("kalshi", "polymarket", "manifold")
MCP_SUPPORTED_VENUES_SET = frozenset(MCP_SUPPORTED_VENUES)
MCP_MARKET_SORT_OPTIONS = frozenset(
    {"volume_desc", "yes_prob_desc", "yes_prob_asc", "spread_asc"}
)
KALSHI_TICKER_RE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._-]{1,79}$")

VENUE_LABELS = {
    "kalshi": "Kalshi",
    "polymarket": "Polymarket",
    "manifold": "Manifold",
}

_MCP_META_OUTPUT_SCHEMA: dict[str, Any] = {
    "type": "object",
    "properties": {
        "server": {"type": "string"},
        "tool": {"type": "string"},
        "elapsed_ms": {"type": "integer"},
        "web_ui": {"type": "string"},
        "github": {"type": "string"},
        "remaining_calls_this_hour": {"type": "integer"},
        "transport": {"type": "string"},
    },
    "required": ["server", "tool", "elapsed_ms"],
}

MCP_TOOL_DEFINITIONS: list[dict[str, Any]] = [
    {
        "name": "scan_prediction_markets",
        "description": (
            "Query and rank active prediction markets across Kalshi v2, Polymarket Gamma, and "
            "Manifold Markets from R7Lab's warm in-memory 360-market snapshot (auto-refreshed every "
            "180 seconds) in under 5ms with zero outbound network latency. Use this tool to browse "
            "normalized binary YES/NO probabilities, bid/ask spreads, 24h trading volume, liquidity, "
            "and direct market URLs by keyword, venue subset, or liquidity floor (use "
            "find_cross_venue_arbitrage to discover matched cross-venue pairs with YES probability "
            "divergences, or get_kalshi_orderbook_depth to fetch live Kalshi v2 L2 orderbook bid/ask "
            "depth, mid-price, and spread in basis points for specific tickers). All parameters are "
            "optional and combine with logical AND: `query` (max 120 chars; multi-word "
            "case-insensitive substring match across title, market_id/ticker, event_id, category, "
            "and venue), `venues` (array of 1-3 unique venue slugs from ['kalshi', 'polymarket', "
            "'manifold'], default all 3), `min_volume_usd` (number >= 0, default 0 for no floor), "
            "`sort_by` ('volume_desc' default, 'yes_prob_desc', 'yes_prob_asc', or 'spread_asc' "
            "which places tightest non-null orderbook spreads first and AMM/null-spread markets "
            "last), and `max_items` (integer 1-30, default 10). Returns JSON `{tool, data: "
            "{updated_at, total_matched, returned_count, snapshot_total_markets, filters, summary: "
            "{matched_venue_counts, matched_total_volume_24h_usd, snapshot_venue_counts, "
            "snapshot_total_volume_24h_usd}, markets[{venue, market_id, event_id, title, yes_prob, "
            "no_prob, yes_bid, yes_ask, spread, spread_bps, volume_24h, volume_total, liquidity, "
            "close_time, category, url, fetched_at}]}, _meta}`; zero-match queries return "
            "`total_matched: 0` and `markets: []`, while unknown keys, empty/invalid venues, negative "
            "volumes, or invalid enums return `isError: true` (`invalid_arguments`) and cold-boot "
            "warming returns `isError: true` (`warming_up`). Local read-only memory query with zero "
            "state mutation, no API key required, 30 tool calls/hour per IP, <5ms typical latency."
        ),
        "annotations": {
            "title": "Scan Normalized Prediction Markets (Kalshi, Polymarket, Manifold)",
            "readOnlyHint": True,
            "destructiveHint": False,
            "idempotentHint": True,
            "openWorldHint": False,
        },
        "inputSchema": {
            "type": "object",
            "properties": {
                "query": {
                    "type": "string",
                    "description": (
                        "Optional multi-word case-insensitive keyword filter across market title, "
                        "ticker/market_id, event_id, category, and venue (max 120 chars, e.g. "
                        "'bitcoin', 'fed rate', '2028', 'KXFED')."
                    ),
                    "maxLength": 120,
                },
                "venues": {
                    "type": "array",
                    "items": {
                        "type": "string",
                        "enum": ["kalshi", "polymarket", "manifold"],
                    },
                    "minItems": 1,
                    "maxItems": 3,
                    "uniqueItems": True,
                    "description": (
                        "Optional subset of venues to include from ['kalshi', 'polymarket', "
                        "'manifold']. Omit to scan all 3 venues."
                    ),
                },
                "min_volume_usd": {
                    "type": "number",
                    "minimum": 0,
                    "description": (
                        "Minimum 24-hour market volume in USD (number >= 0, default 0 for no floor)."
                    ),
                    "default": 0,
                },
                "sort_by": {
                    "type": "string",
                    "enum": ["volume_desc", "yes_prob_desc", "yes_prob_asc", "spread_asc"],
                    "description": (
                        "Sort order: 'volume_desc' (highest 24h volume first, default), "
                        "'yes_prob_desc' (highest YES probability first), 'yes_prob_asc' (lowest "
                        "YES probability first), or 'spread_asc' (tightest bid/ask spread first)."
                    ),
                    "default": "volume_desc",
                },
                "max_items": {
                    "type": "integer",
                    "minimum": 1,
                    "maximum": 30,
                    "description": "Maximum number of market records to return (integer 1..30, default 10).",
                    "default": 10,
                },
            },
            "additionalProperties": False,
        },
        "outputSchema": {
            "type": "object",
            "properties": {
                "tool": {"type": "string"},
                "data": {
                    "type": "object",
                    "properties": {
                        "updated_at": {"type": ["string", "null"]},
                        "total_matched": {"type": "integer"},
                        "returned_count": {"type": "integer"},
                        "snapshot_total_markets": {"type": "integer"},
                        "filters": {"type": "object"},
                        "summary": {"type": "object"},
                        "markets": {
                            "type": "array",
                            "items": {"type": "object"},
                        },
                    },
                    "required": [
                        "updated_at",
                        "total_matched",
                        "returned_count",
                        "summary",
                        "markets",
                    ],
                },
                "_meta": _MCP_META_OUTPUT_SCHEMA,
            },
            "required": ["tool", "data", "_meta"],
        },
    },
    {
        "name": "find_cross_venue_arbitrage",
        "description": (
            "Discover semantically matched cross-venue prediction market pairs where YES "
            "probability diverges across Kalshi v2, Polymarket Gamma, and Manifold Markets from "
            "R7Lab's hot in-memory cross-venue divergence index (auto-refreshed every 180 seconds) "
            "in under 5ms with zero outbound network latency. Use this tool to surface actionable "
            "cross-exchange probability spreads sorted by divergence descending, with explicit "
            "buy-YES/sell-YES venue prices, combined 24h volume, and semantic match similarity score "
            "(use scan_prediction_markets to search or rank single-venue markets by volume, "
            "probability, or bid/ask spread, or get_kalshi_orderbook_depth to inspect live Kalshi "
            "v2 L2 orderbook liquidity and spread bps before sizing a Kalshi leg). All parameters "
            "are optional and combine with logical AND: `query` (max 120 chars; multi-word "
            "case-insensitive filter across both legs' titles, tickers, and venues), "
            "`min_spread_pct` (number 0.5..50.0, default 2.0 percentage points; thresholds below the "
            "2.0% precomputed index dynamically rescan the in-memory 360-market snapshot), `venues` "
            "(optional array of 1-3 unique venue slugs from ['kalshi', 'polymarket', 'manifold']; "
            "passing 1 venue returns all cross-venue pairs with at least one leg on that venue, "
            "while passing 2-3 venues restricts BOTH legs to that venue subset; omit for all 3), "
            "and `max_items` (integer 1-30, default 10). Returns JSON `{tool, data: {updated_at, "
            "total_matched, returned_count, filters, summary: {matched_max_spread_pct, "
            "matched_avg_spread_pct, matched_combined_volume_24h_usd, snapshot_total_markets, "
            "snapshot_arbitrage_count, snapshot_max_spread_pct}, opportunities[{title_a, venue_a, "
            "market_id_a, prob_a, volume_24h_a, url_a, title_b, venue_b, market_id_b, prob_b, "
            "volume_24h_b, url_b, prob_diff_pct, match_score, implied_edge_side, implied_edge_label, "
            "buy_yes_venue, buy_yes_price, sell_yes_venue, sell_yes_price, combined_volume_24h, "
            "fetched_at}]}, _meta}`; zero-match filters return `total_matched: 0` and "
            "`opportunities: []`, while unknown keys, out-of-range spreads, or invalid venues return "
            "`isError: true` (`invalid_arguments`) and cold-boot warming returns `isError: true` "
            "(`warming_up`). Local read-only memory query with zero state mutation, no API key "
            "required, 30 tool calls/hour per IP, <5ms typical latency."
        ),
        "annotations": {
            "title": "Find Cross-Venue Prediction Market Arbitrage Spreads",
            "readOnlyHint": True,
            "destructiveHint": False,
            "idempotentHint": True,
            "openWorldHint": False,
        },
        "inputSchema": {
            "type": "object",
            "properties": {
                "query": {
                    "type": "string",
                    "description": (
                        "Optional multi-word case-insensitive keyword filter across both legs' "
                        "titles, market IDs, and venues (max 120 chars, e.g. 'fed', 'bitcoin', '2028')."
                    ),
                    "maxLength": 120,
                },
                "min_spread_pct": {
                    "type": "number",
                    "minimum": 0.5,
                    "maximum": 50.0,
                    "description": (
                        "Minimum cross-venue YES probability divergence in percentage points "
                        "(number 0.5..50.0, default 2.0)."
                    ),
                    "default": 2.0,
                },
                "venues": {
                    "type": "array",
                    "items": {
                        "type": "string",
                        "enum": ["kalshi", "polymarket", "manifold"],
                    },
                    "minItems": 1,
                    "maxItems": 3,
                    "uniqueItems": True,
                    "description": (
                        "Optional venue filter from ['kalshi', 'polymarket', 'manifold']. Pass 1 "
                        "venue to match any pair touching that venue, or 2-3 venues to require "
                        "both legs inside that subset."
                    ),
                },
                "max_items": {
                    "type": "integer",
                    "minimum": 1,
                    "maximum": 30,
                    "description": (
                        "Maximum number of cross-venue arbitrage pairs to return (integer 1..30, default 10)."
                    ),
                    "default": 10,
                },
            },
            "additionalProperties": False,
        },
        "outputSchema": {
            "type": "object",
            "properties": {
                "tool": {"type": "string"},
                "data": {
                    "type": "object",
                    "properties": {
                        "updated_at": {"type": ["string", "null"]},
                        "total_matched": {"type": "integer"},
                        "returned_count": {"type": "integer"},
                        "filters": {"type": "object"},
                        "summary": {"type": "object"},
                        "opportunities": {
                            "type": "array",
                            "items": {"type": "object"},
                        },
                    },
                    "required": [
                        "updated_at",
                        "total_matched",
                        "returned_count",
                        "summary",
                        "opportunities",
                    ],
                },
                "_meta": _MCP_META_OUTPUT_SCHEMA,
            },
            "required": ["tool", "data", "_meta"],
        },
    },
    {
        "name": "get_kalshi_orderbook_depth",
        "description": (
            "Fetch live Kalshi v2 L2 binary orderbook depth directly from Kalshi's public REST API "
            "(`/markets/{ticker}/orderbook`), computing top YES and NO bid/ask price levels, "
            "cumulative depth, implied mid-price, spread in dollars and basis points (`spread_bps`), "
            "and implied binary vig percentage. Use this tool for live execution-depth checks, "
            "slippage estimation, and real-time bid/ask verification on Kalshi contracts (use "
            "scan_prediction_markets to discover valid Kalshi `market_id` tickers or compare across "
            "Polymarket and Manifold in <5ms, or find_cross_venue_arbitrage to identify cross-venue "
            "probability divergences before inspecting orderbook liquidity). Both parameters are "
            "optional: `tickers` (array of 1-10 Kalshi market tickers matching "
            "^[A-Za-z0-9][A-Za-z0-9._-]{1,79}$, case-insensitive and normalized to uppercase, e.g. "
            "['KXFEDDECISION-27JAN-H26', 'KXBTC-26DEC-100K']; if omitted, automatically selects the "
            "top liquid Kalshi tickers from the live in-memory snapshot, falling back to live Kalshi "
            "discovery during cold boot), and `max_items` (integer 1-10, default 5; controls how many "
            "auto-selected tickers to fetch when `tickers` is omitted, or caps `tickers` when "
            "explicitly passed alongside `tickers`). Returns JSON `{tool, data: {fetched_at, "
            "selection_mode, requested_tickers[], missing_tickers[], returned_count, elapsed_sec, "
            "summary: {orderbooks_returned, avg_spread_bps, tightest_spread_bps, total_yes_bid_depth, "
            "total_yes_ask_depth}, orderbooks[{ticker, market_id, venue, title, mid_price, "
            "implied_mid, yes_prob, yes_bid, yes_ask, no_bid, no_ask, spread, spread_bps, vig_pct, "
            "yes_bid_depth, yes_ask_depth, no_bid_depth, no_ask_depth, yes_bids[{price, size}], "
            "yes_asks[{price, size}], no_bids[{price, size}], no_asks[{price, size}], volume_24h, "
            "liquidity, close_time, url, fetched_at}]}, _meta}`; malformed tickers, empty arrays, "
            "unknown keys, or out-of-range `max_items` return `isError: true` (`invalid_arguments`), "
            "explicit tickers that all return 404/empty return `isError: true` (`not_found` with "
            "`sample_tickers[]`), and live upstream timeouts/failures return `isError: true` "
            "(`tool_execution_error`). Read-only live HTTP fetch with zero state mutation, no API "
            "key required, 30 tool calls/hour per IP, ~0.4-2.5s typical live latency."
        ),
        "annotations": {
            "title": "Get Live Kalshi v2 L2 Orderbook Depth & Spread Bps",
            "readOnlyHint": True,
            "destructiveHint": False,
            "idempotentHint": True,
            "openWorldHint": True,
        },
        "inputSchema": {
            "type": "object",
            "properties": {
                "tickers": {
                    "type": "array",
                    "items": {
                        "type": "string",
                        "minLength": 2,
                        "maxLength": 80,
                    },
                    "minItems": 1,
                    "maxItems": 10,
                    "description": (
                        "Optional list of 1-10 Kalshi market tickers (e.g. "
                        "['KXFEDDECISION-27JAN-H26', 'KXPRESNOMD-28-MWIL']). Omit to auto-select "
                        "the top liquid Kalshi tickers from the live snapshot."
                    ),
                },
                "max_items": {
                    "type": "integer",
                    "minimum": 1,
                    "maximum": 10,
                    "description": (
                        "Maximum number of Kalshi L2 orderbooks to return (integer 1..10, default 5)."
                    ),
                    "default": 5,
                },
            },
            "additionalProperties": False,
        },
        "outputSchema": {
            "type": "object",
            "properties": {
                "tool": {"type": "string"},
                "data": {
                    "type": "object",
                    "properties": {
                        "fetched_at": {"type": ["string", "null"]},
                        "selection_mode": {"type": "string"},
                        "requested_tickers": {
                            "type": "array",
                            "items": {"type": "string"},
                        },
                        "missing_tickers": {
                            "type": "array",
                            "items": {"type": "string"},
                        },
                        "returned_count": {"type": "integer"},
                        "elapsed_sec": {"type": "number"},
                        "summary": {"type": "object"},
                        "orderbooks": {
                            "type": "array",
                            "items": {"type": "object"},
                        },
                    },
                    "required": [
                        "fetched_at",
                        "selection_mode",
                        "requested_tickers",
                        "missing_tickers",
                        "returned_count",
                        "summary",
                        "orderbooks",
                    ],
                },
                "_meta": _MCP_META_OUTPUT_SCHEMA,
            },
            "required": ["tool", "data", "_meta"],
        },
    },
]
MCP_TOOL_NAMES = frozenset(t["name"] for t in MCP_TOOL_DEFINITIONS)


class SnapshotWarmingError(RuntimeError):
    """Raised when the initial prediction-markets snapshot has not finished warming up yet."""


class OrderbookNotFoundError(LookupError):
    """Raised when none of the explicitly requested Kalshi tickers return an orderbook."""

    def __init__(
        self,
        message: str,
        *,
        requested_tickers: list[str],
        sample_tickers: list[str] | None = None,
    ) -> None:
        super().__init__(message)
        self.requested_tickers = list(requested_tickers)
        self.sample_tickers = list(sample_tickers or [])


# ---------------------------------------------------------------------------
# Snapshot assembly & formatting helpers (exact parity with arb_server)
# ---------------------------------------------------------------------------


def utc_iso(dt: datetime | None = None) -> str:
    cur = dt or datetime.now(timezone.utc)
    return cur.strftime("%Y-%m-%dT%H:%M:%SZ")


def _format_edge_label(rec: dict[str, Any]) -> str:
    va = str(rec.get("venue_a") or "")
    vb = str(rec.get("venue_b") or "")
    pa = float(rec.get("prob_a") or 0.0)
    pb = float(rec.get("prob_b") or 0.0)
    la = VENUE_LABELS.get(va, va.title())
    lb = VENUE_LABELS.get(vb, vb.title())
    if pa <= pb:
        return f"Buy YES {la} / Sell YES {lb}"
    return f"Buy YES {lb} / Sell YES {la}"


def build_snapshot_from_markets(
    markets: list[dict[str, Any]],
    venue_counts: dict[str, int] | None = None,
    elapsed_sec: float = 0.0,
    min_arb_spread_pct: float = DEFAULT_MIN_ARB_SPREAD_PCT,
    refresh_interval_sec: float = DEFAULT_SNAPSHOT_TTL_S,
    refreshed_dt: datetime | None = None,
    arbitrage_records: list[dict[str, Any]] | None = None,
) -> dict[str, Any]:
    """Build the normalized snapshot dict from fetched multi-venue markets."""
    now_dt = refreshed_dt or datetime.now(timezone.utc)
    next_dt = now_dt + timedelta(seconds=refresh_interval_sec)

    sorted_markets = sorted(
        (dict(m) for m in markets),
        key=lambda m: (float(m.get("volume_24h") or 0.0), float(m.get("liquidity") or 0.0)),
        reverse=True,
    )

    counts: dict[str, int] = {v: 0 for v in MCP_SUPPORTED_VENUES}
    vol_by_venue: dict[str, float] = {v: 0.0 for v in MCP_SUPPORTED_VENUES}
    for m in sorted_markets:
        venue = str(m.get("venue") or "").lower()
        if venue:
            counts[venue] = counts.get(venue, 0) + 1
            vol_by_venue[venue] = round(
                vol_by_venue.get(venue, 0.0) + float(m.get("volume_24h") or 0.0), 2
            )
    if venue_counts:
        for k, v in venue_counts.items():
            counts[str(k).lower()] = int(v)

    total_vol = round(sum(vol_by_venue.values()), 2)

    raw_arbs = (
        arbitrage_records
        if arbitrage_records is not None
        else pm_venues.find_cross_venue_matches(
            sorted_markets,
            min_arb_spread_pct=float(min_arb_spread_pct),
        )
    )
    enriched_arbs: list[dict[str, Any]] = []
    for rec in raw_arbs:
        item = dict(rec)
        vol_a = float(item.get("volume_24h_a") or 0.0)
        vol_b = float(item.get("volume_24h_b") or 0.0)
        item["combined_volume_24h"] = round(vol_a + vol_b, 2)
        item["implied_edge_label"] = _format_edge_label(item)
        enriched_arbs.append(item)

    enriched_arbs.sort(
        key=lambda r: (float(r.get("prob_diff_pct") or 0.0), float(r.get("match_score") or 0.0)),
        reverse=True,
    )

    arb_3pct = sum(1 for r in enriched_arbs if float(r.get("prob_diff_pct") or 0.0) >= 3.0)
    max_spread = round(
        max((float(r.get("prob_diff_pct") or 0.0) for r in enriched_arbs), default=0.0),
        2,
    )

    return {
        "status": "ready",
        "warming_up": False,
        "refreshed_at": utc_iso(now_dt),
        "next_refresh_at": utc_iso(next_dt),
        "refresh_interval_sec": int(refresh_interval_sec),
        "elapsed_sec": round(float(elapsed_sec), 2),
        "error": None,
        "summary": {
            "total_markets": len(sorted_markets),
            "venue_counts": counts,
            "venue_volume_24h": vol_by_venue,
            "total_volume_24h": total_vol,
            "arbitrage_count": len(enriched_arbs),
            "arbitrage_count_3pct": arb_3pct,
            "max_spread_pct": max_spread,
            "min_arb_spread_pct": float(min_arb_spread_pct),
        },
        "arbitrage": enriched_arbs,
        "markets": sorted_markets,
    }


def _mcp_jsonrpc_result(req_id: Any, result: dict[str, Any]) -> dict[str, Any]:
    return {"jsonrpc": "2.0", "id": req_id, "result": result}


def _mcp_jsonrpc_error(
    req_id: Any, code: int, message: str, data: Any = None
) -> dict[str, Any]:
    err: dict[str, Any] = {"code": code, "message": message}
    if data is not None:
        err["data"] = data
    return {"jsonrpc": "2.0", "id": req_id, "error": err}


def _mcp_reject_unknown_keys(arguments: dict[str, Any], allowed: frozenset[str]) -> None:
    unknown = sorted(k for k in arguments.keys() if k not in allowed)
    if unknown:
        raise ValueError(f"Unsupported argument(s): {', '.join(unknown)}.")


def _mcp_parse_opt_str(raw: Any, *, max_len: int, field: str) -> str:
    if raw is None:
        return ""
    if not isinstance(raw, str):
        raise ValueError(f"`{field}` must be a string.")
    if any(ord(ch) < 32 or ord(ch) == 127 for ch in raw):
        raise ValueError(f"`{field}` contains invalid control characters.")
    cleaned = raw.strip()
    if len(cleaned) > max_len:
        raise ValueError(f"`{field}` must be at most {max_len} characters.")
    return cleaned


def _mcp_parse_nonneg_float(raw: Any, *, default: float, field: str) -> float:
    if raw is None:
        return default
    if isinstance(raw, bool) or not isinstance(raw, (int, float)):
        raise ValueError(f"`{field}` must be a non-negative number.")
    val = float(raw)
    if not math.isfinite(val) or val < 0.0:
        raise ValueError(f"`{field}` must be a finite number >= 0.")
    return val


def _mcp_parse_bounded_float(
    raw: Any,
    *,
    default: float,
    minimum: float,
    maximum: float,
    field: str,
) -> float:
    if raw is None:
        return default
    if isinstance(raw, bool) or not isinstance(raw, (int, float)):
        raise ValueError(f"`{field}` must be a number between {minimum} and {maximum}.")
    val = float(raw)
    if not math.isfinite(val) or val < minimum or val > maximum:
        raise ValueError(f"`{field}` must be between {minimum} and {maximum}.")
    return val


def _mcp_parse_int(raw: Any, *, default: int, minimum: int, maximum: int, field: str) -> int:
    if raw is None:
        return default
    if isinstance(raw, bool) or not isinstance(raw, int):
        raise ValueError(f"`{field}` must be an integer between {minimum} and {maximum}.")
    if raw < minimum or raw > maximum:
        raise ValueError(f"`{field}` must be between {minimum} and {maximum}.")
    return raw


def _mcp_parse_enum(raw: Any, *, default: str, allowed: frozenset[str], field: str) -> str:
    if raw is None:
        return default
    if not isinstance(raw, str):
        raise ValueError(f"`{field}` must be one of: {', '.join(sorted(allowed))}.")
    cleaned = raw.strip()
    if cleaned not in allowed:
        raise ValueError(
            f"Invalid `{field}` {raw!r}. Expected one of: {', '.join(sorted(allowed))}."
        )
    return cleaned


def _mcp_parse_venues(raw: Any, *, field: str = "venues") -> list[str]:
    if raw is None:
        return list(MCP_SUPPORTED_VENUES)
    if not isinstance(raw, list) or len(raw) == 0:
        raise ValueError(
            f"`{field}` must be a non-empty array of venues from {list(MCP_SUPPORTED_VENUES)}."
        )
    if len(raw) > len(MCP_SUPPORTED_VENUES):
        raise ValueError(
            f"`{field}` must contain at most {len(MCP_SUPPORTED_VENUES)} unique venues."
        )
    parsed: list[str] = []
    seen: set[str] = set()
    for item in raw:
        if not isinstance(item, str):
            raise ValueError(
                f"Each entry in `{field}` must be a string in {list(MCP_SUPPORTED_VENUES)}."
            )
        norm = item.strip().lower()
        if norm not in MCP_SUPPORTED_VENUES_SET:
            raise ValueError(
                f"Unsupported venue {item!r} in `{field}`. Expected subset of {list(MCP_SUPPORTED_VENUES)}."
            )
        if norm in seen:
            raise ValueError(f"Duplicate venue {norm!r} in `{field}`.")
        seen.add(norm)
        parsed.append(norm)
    return parsed


def _mcp_parse_tickers(raw: Any, *, field: str = "tickers") -> list[str] | None:
    if raw is None:
        return None
    if not isinstance(raw, list) or len(raw) == 0:
        raise ValueError(f"`{field}` must be a non-empty array of 1 to 10 Kalshi tickers.")
    if len(raw) > 10:
        raise ValueError(f"`{field}` must contain at most 10 Kalshi tickers.")
    parsed: list[str] = []
    seen: set[str] = set()
    for item in raw:
        if not isinstance(item, str):
            raise ValueError(f"Each entry in `{field}` must be a Kalshi ticker string.")
        if any(ord(ch) < 32 or ord(ch) == 127 for ch in item):
            raise ValueError(f"`{field}` contains invalid control characters.")
        norm = item.strip().upper()
        if not KALSHI_TICKER_RE.fullmatch(norm):
            raise ValueError(
                f"Invalid Kalshi ticker {item!r}. Expected 2-80 alphanumeric/._- characters."
            )
        if norm not in seen:
            seen.add(norm)
            parsed.append(norm)
    return parsed


def _format_market_for_mcp(rec: dict[str, Any]) -> dict[str, Any]:
    raw_spread = rec.get("spread")
    spread_val = float(raw_spread) if raw_spread is not None else None
    spread_bps = round(spread_val * 10000.0, 1) if spread_val is not None else None
    return {
        "venue": rec.get("venue"),
        "market_id": rec.get("market_id"),
        "event_id": rec.get("event_id"),
        "title": rec.get("title"),
        "yes_prob": rec.get("yes_prob"),
        "no_prob": rec.get("no_prob"),
        "yes_bid": rec.get("yes_bid"),
        "yes_ask": rec.get("yes_ask"),
        "spread": spread_val,
        "spread_bps": spread_bps,
        "volume_24h": float(rec.get("volume_24h") or 0.0),
        "volume_total": float(rec.get("volume_total") or 0.0),
        "liquidity": float(rec.get("liquidity") or 0.0),
        "close_time": rec.get("close_time"),
        "category": rec.get("category"),
        "url": rec.get("url"),
        "fetched_at": rec.get("fetched_at"),
    }


def _format_arb_for_mcp(rec: dict[str, Any]) -> dict[str, Any]:
    va = str(rec.get("venue_a") or "")
    vb = str(rec.get("venue_b") or "")
    pa = float(rec.get("prob_a") or 0.0)
    pb = float(rec.get("prob_b") or 0.0)
    vol_a = float(rec.get("volume_24h_a") or 0.0)
    vol_b = float(rec.get("volume_24h_b") or 0.0)
    combined_vol = (
        float(rec["combined_volume_24h"])
        if rec.get("combined_volume_24h") is not None
        else round(vol_a + vol_b, 2)
    )
    if pa <= pb:
        buy_venue, buy_price, sell_venue, sell_price = va, pa, vb, pb
    else:
        buy_venue, buy_price, sell_venue, sell_price = vb, pb, va, pa
    return {
        "title_a": rec.get("title_a"),
        "venue_a": va,
        "market_id_a": rec.get("market_id_a"),
        "prob_a": round(pa, 4),
        "volume_24h_a": round(vol_a, 2),
        "url_a": rec.get("url_a"),
        "title_b": rec.get("title_b"),
        "venue_b": vb,
        "market_id_b": rec.get("market_id_b"),
        "prob_b": round(pb, 4),
        "volume_24h_b": round(vol_b, 2),
        "url_b": rec.get("url_b"),
        "prob_diff_pct": round(float(rec.get("prob_diff_pct") or 0.0), 2),
        "match_score": round(float(rec.get("match_score") or 0.0), 4),
        "implied_edge_side": rec.get("implied_edge_side"),
        "implied_edge_label": rec.get("implied_edge_label") or _format_edge_label(rec),
        "buy_yes_venue": buy_venue,
        "buy_yes_price": round(buy_price, 4),
        "sell_yes_venue": sell_venue,
        "sell_yes_price": round(sell_price, 4),
        "combined_volume_24h": round(combined_vol, 2),
        "fetched_at": rec.get("fetched_at"),
    }


def _execute_scan_prediction_markets(
    snap: dict[str, Any],
    *,
    query: str,
    venues: list[str],
    min_volume_usd: float,
    sort_by: str,
    max_items: int,
) -> dict[str, Any]:
    raw_markets = snap.get("markets") or []
    if snap.get("warming_up") and not raw_markets:
        raise SnapshotWarmingError(
            "ARB-Radar prediction-markets snapshot is warming up; please retry in a few seconds."
        )

    venue_set = set(venues)
    terms = [t for t in re.split(r"\s+", query.strip().lower()) if t]

    matched: list[dict[str, Any]] = []
    for rec in raw_markets:
        if not isinstance(rec, dict):
            continue
        v = str(rec.get("venue") or "").lower()
        if v not in venue_set:
            continue
        if float(rec.get("volume_24h") or 0.0) < min_volume_usd:
            continue
        if terms:
            haystack = " ".join(
                str(rec.get(k) or "")
                for k in ("title", "market_id", "event_id", "category", "venue")
            ).lower()
            if not all(t in haystack for t in terms):
                continue
        matched.append(rec)

    if sort_by == "yes_prob_desc":
        matched.sort(
            key=lambda r: (
                r.get("yes_prob") is not None,
                float(r["yes_prob"]) if r.get("yes_prob") is not None else -1.0,
                float(r.get("volume_24h") or 0.0),
            ),
            reverse=True,
        )
    elif sort_by == "yes_prob_asc":
        matched.sort(
            key=lambda r: (
                0 if r.get("yes_prob") is not None else 1,
                float(r["yes_prob"]) if r.get("yes_prob") is not None else 2.0,
                -float(r.get("volume_24h") or 0.0),
            )
        )
    elif sort_by == "spread_asc":
        matched.sort(
            key=lambda r: (
                0 if r.get("spread") is not None else 1,
                float(r["spread"]) if r.get("spread") is not None else 1e9,
                -float(r.get("volume_24h") or 0.0),
            )
        )
    else:  # volume_desc
        matched.sort(
            key=lambda r: (
                float(r.get("volume_24h") or 0.0),
                float(r.get("liquidity") or 0.0),
            ),
            reverse=True,
        )

    matched_venue_counts: dict[str, int] = {v: 0 for v in venues}
    matched_vol = 0.0
    for rec in matched:
        v = str(rec.get("venue") or "").lower()
        if v in matched_venue_counts:
            matched_venue_counts[v] += 1
        matched_vol += float(rec.get("volume_24h") or 0.0)

    snap_sum = snap.get("summary") or {}
    selected = [_format_market_for_mcp(r) for r in matched[:max_items]]

    return {
        "updated_at": snap.get("refreshed_at"),
        "total_matched": len(matched),
        "returned_count": len(selected),
        "snapshot_total_markets": len(raw_markets),
        "filters": {
            "query": query,
            "venues": venues,
            "min_volume_usd": min_volume_usd,
            "sort_by": sort_by,
            "max_items": max_items,
        },
        "summary": {
            "matched_venue_counts": matched_venue_counts,
            "matched_total_volume_24h_usd": round(matched_vol, 2),
            "snapshot_venue_counts": dict(snap_sum.get("venue_counts") or {}),
            "snapshot_total_volume_24h_usd": float(snap_sum.get("total_volume_24h") or 0.0),
        },
        "markets": selected,
    }


def _execute_find_cross_venue_arbitrage(
    snap: dict[str, Any],
    *,
    query: str,
    min_spread_pct: float,
    venues: list[str],
    max_items: int,
) -> dict[str, Any]:
    raw_markets = snap.get("markets") or []
    raw_arbs = snap.get("arbitrage") or []
    if snap.get("warming_up") and not raw_markets and not raw_arbs:
        raise SnapshotWarmingError(
            "ARB-Radar cross-venue arbitrage index is warming up; please retry in a few seconds."
        )

    snap_sum = snap.get("summary") or {}
    snap_min_spread = float(snap_sum.get("min_arb_spread_pct") or DEFAULT_MIN_ARB_SPREAD_PCT)
    if min_spread_pct < snap_min_spread - 1e-9 and raw_markets:
        pool = pm_venues.find_cross_venue_matches(
            raw_markets,
            min_arb_spread_pct=float(min_spread_pct),
        )
    else:
        pool = raw_arbs

    venue_set = set(venues)
    single_venue = len(venue_set) == 1
    terms = [t for t in re.split(r"\s+", query.strip().lower()) if t]

    matched: list[dict[str, Any]] = []
    for rec in pool:
        if not isinstance(rec, dict):
            continue
        if float(rec.get("prob_diff_pct") or 0.0) < min_spread_pct - 1e-9:
            continue
        va = str(rec.get("venue_a") or "").lower()
        vb = str(rec.get("venue_b") or "").lower()
        if single_venue:
            if va not in venue_set and vb not in venue_set:
                continue
        else:
            if va not in venue_set or vb not in venue_set:
                continue
        if terms:
            haystack = " ".join(
                str(rec.get(k) or "")
                for k in ("title_a", "title_b", "market_id_a", "market_id_b", "venue_a", "venue_b")
            ).lower()
            if not all(t in haystack for t in terms):
                continue
        matched.append(rec)

    matched.sort(
        key=lambda r: (
            float(r.get("prob_diff_pct") or 0.0),
            float(r.get("match_score") or 0.0),
        ),
        reverse=True,
    )

    formatted = [_format_arb_for_mcp(r) for r in matched]
    spreads = [float(r["prob_diff_pct"]) for r in formatted]
    combined_vols = [float(r["combined_volume_24h"]) for r in formatted]
    selected = formatted[:max_items]

    return {
        "updated_at": snap.get("refreshed_at"),
        "total_matched": len(formatted),
        "returned_count": len(selected),
        "filters": {
            "query": query,
            "min_spread_pct": min_spread_pct,
            "venues": venues,
            "max_items": max_items,
        },
        "summary": {
            "matched_max_spread_pct": round(max(spreads), 2) if spreads else 0.0,
            "matched_avg_spread_pct": round(sum(spreads) / len(spreads), 2) if spreads else None,
            "matched_combined_volume_24h_usd": round(sum(combined_vols), 2),
            "snapshot_total_markets": int(snap_sum.get("total_markets") or len(raw_markets)),
            "snapshot_arbitrage_count": int(snap_sum.get("arbitrage_count") or len(raw_arbs)),
            "snapshot_max_spread_pct": float(snap_sum.get("max_spread_pct") or 0.0),
        },
        "opportunities": selected,
    }


def _format_orderbook_for_mcp(
    rec: dict[str, Any],
    snap_meta: dict[str, Any] | None = None,
) -> dict[str, Any]:
    meta = snap_meta or {}
    ticker = str(rec.get("market_id") or "").strip()
    yes_bids = [
        {"price": float(lvl["price"]), "size": float(lvl["size"])}
        for lvl in (rec.get("yes_bids") or [])
        if isinstance(lvl, dict) and lvl.get("price") is not None and lvl.get("size") is not None
    ]
    yes_asks = [
        {"price": float(lvl["price"]), "size": float(lvl["size"])}
        for lvl in (rec.get("yes_asks") or [])
        if isinstance(lvl, dict) and lvl.get("price") is not None and lvl.get("size") is not None
    ]
    no_bids = [
        {"price": float(lvl["price"]), "size": float(lvl["size"])}
        for lvl in (rec.get("no_bids") or [])
        if isinstance(lvl, dict) and lvl.get("price") is not None and lvl.get("size") is not None
    ]
    no_asks = sorted(
        (
            {
                "price": round(max(0.0, min(1.0, 1.0 - float(lvl["price"]))), 4),
                "size": float(lvl["size"]),
            }
            for lvl in yes_bids
        ),
        key=lambda lvl: lvl["price"],
    )

    spread_raw = rec.get("spread")
    spread_val = float(spread_raw) if spread_raw is not None else None
    spread_bps = round(spread_val * 10000.0, 1) if spread_val is not None else None
    implied_mid = rec.get("implied_mid")
    mid_price = float(implied_mid) if implied_mid is not None else None
    yes_bid_depth = float(rec.get("yes_bid_depth") or 0.0)
    yes_ask_depth = float(rec.get("yes_ask_depth") or 0.0)

    title = rec.get("title")
    if not title or title == ticker:
        title = meta.get("title") or ticker

    vol_24h = float(rec.get("volume_24h") or 0.0)
    if vol_24h <= 0.0 and meta.get("volume_24h"):
        vol_24h = float(meta["volume_24h"])

    liq = float(rec.get("liquidity") or 0.0)
    if liq <= 0.0 and meta.get("liquidity"):
        liq = float(meta["liquidity"])

    return {
        "ticker": ticker,
        "market_id": ticker,
        "venue": "kalshi",
        "title": title,
        "mid_price": mid_price,
        "implied_mid": mid_price,
        "yes_prob": rec.get("yes_prob"),
        "yes_bid": rec.get("yes_bid"),
        "yes_ask": rec.get("yes_ask"),
        "no_bid": rec.get("no_bid"),
        "no_ask": rec.get("no_ask"),
        "spread": spread_val,
        "spread_bps": spread_bps,
        "vig_pct": rec.get("vig_pct"),
        "yes_bid_depth": round(yes_bid_depth, 2),
        "yes_ask_depth": round(yes_ask_depth, 2),
        "no_bid_depth": round(yes_ask_depth, 2),
        "no_ask_depth": round(yes_bid_depth, 2),
        "yes_bids": yes_bids,
        "yes_asks": yes_asks,
        "no_bids": no_bids,
        "no_asks": no_asks,
        "volume_24h": round(vol_24h, 2),
        "liquidity": round(liq, 2),
        "close_time": rec.get("close_time") or meta.get("close_time"),
        "url": rec.get("url") or meta.get("url"),
        "fetched_at": rec.get("fetched_at") or utc_iso(),
    }


def _execute_get_kalshi_orderbook_depth(
    snap: dict[str, Any],
    orderbook_fetcher: Callable[[list[str] | None, int], dict[str, Any]],
    *,
    tickers: list[str] | None,
    max_items: int,
    max_items_explicit: bool,
) -> dict[str, Any]:
    kalshi_markets = [
        m
        for m in (snap.get("markets") or [])
        if isinstance(m, dict)
        and str(m.get("venue") or "").lower() == "kalshi"
        and str(m.get("market_id") or "").strip()
    ]
    kalshi_markets.sort(
        key=lambda m: (
            float(m.get("volume_24h") or 0.0),
            float(m.get("liquidity") or 0.0),
        ),
        reverse=True,
    )
    snap_by_ticker = {str(m["market_id"]).strip().upper(): m for m in kalshi_markets}
    sample_tickers = [str(m["market_id"]).strip().upper() for m in kalshi_markets[:5]]

    if tickers is not None:
        effective_limit = min(len(tickers), max_items) if max_items_explicit else len(tickers)
        target_tickers: list[str] | None = tickers[:effective_limit]
        selection_mode = "explicit_tickers"
    elif kalshi_markets:
        effective_limit = max_items
        target_tickers = [
            str(m["market_id"]).strip().upper() for m in kalshi_markets[:effective_limit]
        ]
        selection_mode = "auto_top_liquid_snapshot"
    else:
        effective_limit = max_items
        target_tickers = None
        selection_mode = "auto_live_discovery"

    raw_res = orderbook_fetcher(target_tickers, effective_limit)
    if not isinstance(raw_res, dict):
        raise RuntimeError("Kalshi orderbook engine returned malformed response.")
    raw_records = raw_res.get("records") or []
    elapsed_sec = round(float(raw_res.get("elapsed_sec") or 0.0), 2)

    orderbooks: list[dict[str, Any]] = []
    found_tickers: set[str] = set()
    for rec in raw_records:
        if not isinstance(rec, dict):
            continue
        tk = str(rec.get("market_id") or "").strip().upper()
        if not tk:
            continue
        found_tickers.add(tk)
        orderbooks.append(_format_orderbook_for_mcp(rec, snap_meta=snap_by_ticker.get(tk)))
        if len(orderbooks) >= effective_limit:
            break

    requested_list = list(target_tickers or [ob["ticker"] for ob in orderbooks])
    missing_tickers = [t for t in requested_list if t not in found_tickers]

    if selection_mode == "explicit_tickers" and not orderbooks:
        msg = f"No live Kalshi orderbook found for ticker(s): {', '.join(requested_list)}."
        if sample_tickers:
            msg += f" Active high-volume Kalshi tickers include: {', '.join(sample_tickers)}."
        raise OrderbookNotFoundError(
            msg,
            requested_tickers=requested_list,
            sample_tickers=sample_tickers,
        )

    spread_bps_vals = [
        float(ob["spread_bps"]) for ob in orderbooks if ob.get("spread_bps") is not None
    ]
    fetched_at = orderbooks[0]["fetched_at"] if orderbooks else utc_iso()

    return {
        "fetched_at": fetched_at,
        "selection_mode": selection_mode,
        "requested_tickers": requested_list,
        "missing_tickers": missing_tickers,
        "returned_count": len(orderbooks),
        "elapsed_sec": elapsed_sec,
        "summary": {
            "orderbooks_returned": len(orderbooks),
            "avg_spread_bps": round(sum(spread_bps_vals) / len(spread_bps_vals), 1)
            if spread_bps_vals
            else None,
            "tightest_spread_bps": round(min(spread_bps_vals), 1)
            if spread_bps_vals
            else None,
            "total_yes_bid_depth": round(sum(float(ob["yes_bid_depth"]) for ob in orderbooks), 2),
            "total_yes_ask_depth": round(sum(float(ob["yes_ask_depth"]) for ob in orderbooks), 2),
        },
        "orderbooks": orderbooks,
    }


# ---------------------------------------------------------------------------
# Pure-HTTP live multi-venue fetchers
# ---------------------------------------------------------------------------


def default_snapshot_loader(
    *,
    limit_per_venue: int = DEFAULT_LIMIT_PER_VENUE,
    min_arb_spread_pct: float = DEFAULT_MIN_ARB_SPREAD_PCT,
    refresh_interval_sec: float = DEFAULT_SNAPSHOT_TTL_S,
) -> dict[str, Any]:
    result = asyncio.run(
        pm_venues.run_engine(
            mode="markets",
            venues=list(MCP_SUPPORTED_VENUES),
            query="",
            limit_per_venue=limit_per_venue,
            min_volume_24h=0.0,
            min_arb_spread_pct=min_arb_spread_pct,
        )
    )
    return build_snapshot_from_markets(
        markets=result.get("records") or [],
        venue_counts=result.get("venue_counts") or {},
        elapsed_sec=float(result.get("elapsed_sec") or 0.0),
        min_arb_spread_pct=min_arb_spread_pct,
        refresh_interval_sec=refresh_interval_sec,
    )


def default_orderbook_fetcher(
    tickers: list[str] | None,
    max_items: int,
    *,
    query: str = "",
) -> dict[str, Any]:
    return asyncio.run(
        pm_venues.run_engine(
            mode="orderbook",
            venues=["kalshi"],
            query=query,
            limit_per_venue=max(1, min(int(max_items), 10)),
            kalshi_tickers=tickers,
            timeout=15.0,
        )
    )


# ---------------------------------------------------------------------------
# Runtime driving both the CLI and MCP 2025-03-26 stdio server
# ---------------------------------------------------------------------------


class ArbRadarRuntime:
    """Core runtime driving both the CLI and the MCP 2025-03-26 stdio server."""

    def __init__(
        self,
        *,
        snapshot_loader: Callable[[], dict[str, Any]] | None = None,
        orderbook_fetcher: Callable[[list[str] | None, int], dict[str, Any]] | None = None,
        cache_ttl_sec: float = DEFAULT_SNAPSHOT_TTL_S,
        use_cache: bool = True,
        transport: str = "stdio",
    ) -> None:
        self._custom_loader = snapshot_loader is not None
        self._snapshot_loader = snapshot_loader or default_snapshot_loader
        self._orderbook_fetcher = orderbook_fetcher or default_orderbook_fetcher
        self._cache_ttl = max(1.0, float(cache_ttl_sec))
        self._use_cache = bool(use_cache)
        self.transport = transport

        self._lock = threading.Lock()
        self._snapshot: dict[str, Any] | None = None
        self._loaded_at: float = 0.0

    def get_snapshot(self, *, force_refresh: bool = False) -> dict[str, Any]:
        now = time.monotonic()
        with self._lock:
            if (
                self._use_cache
                and not force_refresh
                and self._snapshot is not None
                and (now - self._loaded_at) < self._cache_ttl
            ):
                return self._snapshot

        snap = self._snapshot_loader()
        if not isinstance(snap, dict):
            raise RuntimeError("Snapshot loader returned non-dict payload.")

        with self._lock:
            self._snapshot = snap
            self._loaded_at = time.monotonic()
        return snap

    def _get_orderbook_snapshot(self) -> dict[str, Any]:
        """Use warm cache (or custom mock loader) without blocking live orderbooks on full 3-venue scan."""
        if self._custom_loader:
            return self.get_snapshot()
        with self._lock:
            if (
                self._use_cache
                and self._snapshot is not None
                and (time.monotonic() - self._loaded_at) < self._cache_ttl
            ):
                return self._snapshot
        return {"status": "ready", "warming_up": False, "markets": [], "arbitrage": [], "summary": {}}

    def scan_prediction_markets(
        self,
        *,
        query: Any = None,
        venues: Any = None,
        min_volume_usd: Any = None,
        sort_by: Any = None,
        max_items: Any = None,
        max_limit_cap: int = 30,
    ) -> dict[str, Any]:
        clean_q = _mcp_parse_opt_str(query, max_len=120, field="query")
        clean_venues = _mcp_parse_venues(venues, field="venues")
        clean_min_vol = _mcp_parse_nonneg_float(
            min_volume_usd, default=0.0, field="min_volume_usd"
        )
        clean_sort = _mcp_parse_enum(
            sort_by,
            default="volume_desc",
            allowed=MCP_MARKET_SORT_OPTIONS,
            field="sort_by",
        )
        clean_max = _mcp_parse_int(
            max_items,
            default=10,
            minimum=1,
            maximum=max_limit_cap,
            field="max_items",
        )
        snap = self.get_snapshot()
        return _execute_scan_prediction_markets(
            snap,
            query=clean_q,
            venues=clean_venues,
            min_volume_usd=clean_min_vol,
            sort_by=clean_sort,
            max_items=clean_max,
        )

    def find_cross_venue_arbitrage(
        self,
        *,
        query: Any = None,
        min_spread_pct: Any = None,
        venues: Any = None,
        max_items: Any = None,
        max_limit_cap: int = 30,
    ) -> dict[str, Any]:
        clean_q = _mcp_parse_opt_str(query, max_len=120, field="query")
        clean_min_spread = _mcp_parse_bounded_float(
            min_spread_pct,
            default=2.0,
            minimum=0.5,
            maximum=50.0,
            field="min_spread_pct",
        )
        clean_venues = _mcp_parse_venues(venues, field="venues")
        clean_max = _mcp_parse_int(
            max_items,
            default=10,
            minimum=1,
            maximum=max_limit_cap,
            field="max_items",
        )
        snap = self.get_snapshot()
        return _execute_find_cross_venue_arbitrage(
            snap,
            query=clean_q,
            min_spread_pct=clean_min_spread,
            venues=clean_venues,
            max_items=clean_max,
        )

    def get_kalshi_orderbook_depth(
        self,
        *,
        tickers: Any = None,
        max_items: Any = None,
        max_items_explicit: bool = False,
    ) -> dict[str, Any]:
        clean_tickers = _mcp_parse_tickers(tickers, field="tickers")
        clean_max = _mcp_parse_int(
            max_items,
            default=5,
            minimum=1,
            maximum=10,
            field="max_items",
        )
        snap = self._get_orderbook_snapshot()
        return _execute_get_kalshi_orderbook_depth(
            snap,
            self._orderbook_fetcher,
            tickers=clean_tickers,
            max_items=clean_max,
            max_items_explicit=max_items_explicit,
        )

    def exec_mcp_tool(self, tool_name: str, arguments: dict[str, Any]) -> dict[str, Any]:
        if tool_name == "scan_prediction_markets":
            _mcp_reject_unknown_keys(
                arguments,
                frozenset({"query", "venues", "min_volume_usd", "sort_by", "max_items"}),
            )
            return self.scan_prediction_markets(
                query=arguments.get("query"),
                venues=arguments.get("venues"),
                min_volume_usd=arguments.get("min_volume_usd"),
                sort_by=arguments.get("sort_by"),
                max_items=arguments.get("max_items"),
                max_limit_cap=30,
            )

        if tool_name == "find_cross_venue_arbitrage":
            _mcp_reject_unknown_keys(
                arguments,
                frozenset({"query", "min_spread_pct", "venues", "max_items"}),
            )
            return self.find_cross_venue_arbitrage(
                query=arguments.get("query"),
                min_spread_pct=arguments.get("min_spread_pct"),
                venues=arguments.get("venues"),
                max_items=arguments.get("max_items"),
                max_limit_cap=30,
            )

        if tool_name == "get_kalshi_orderbook_depth":
            _mcp_reject_unknown_keys(
                arguments,
                frozenset({"tickers", "max_items"}),
            )
            max_items_explicit = "max_items" in arguments and arguments.get("max_items") is not None
            return self.get_kalshi_orderbook_depth(
                tickers=arguments.get("tickers"),
                max_items=arguments.get("max_items"),
                max_items_explicit=max_items_explicit,
            )

        raise KeyError(f"Unknown tool: {tool_name}")

    def handle_mcp_rpc_message(self, msg: Any) -> dict[str, Any] | None:
        """Process one JSON-RPC 2.0 MCP 2025-03-26 message. Returns None for notifications."""
        if not isinstance(msg, dict):
            return _mcp_jsonrpc_error(None, -32600, "Invalid Request: expected JSON object.")

        req_id = msg.get("id")
        has_id = "id" in msg and req_id is not None
        if msg.get("jsonrpc") != "2.0" or not isinstance(msg.get("method"), str):
            return _mcp_jsonrpc_error(
                req_id if has_id else None,
                -32600,
                "Invalid Request: missing jsonrpc='2.0' or method.",
            )

        method = msg["method"].strip()
        params = msg.get("params")
        if params is None:
            params = {}
        if not isinstance(params, dict):
            return _mcp_jsonrpc_error(
                req_id if has_id else None,
                -32602,
                "Invalid params: expected JSON object.",
            )

        if method == "notifications/initialized" or (
            method.startswith("notifications/") and not has_id
        ):
            return None

        if method == "initialize":
            instructions = (
                "ARB-Radar Local Stdio MCP Server by R7Lab: multi-venue prediction markets odds "
                "scanner across Kalshi v2, Polymarket Gamma, and Manifold Markets, cross-venue "
                "YES probability arbitrage detector, and live Kalshi v2 L2 orderbook depth "
                "inspector. Tools: scan_prediction_markets, find_cross_venue_arbitrage, "
                "get_kalshi_orderbook_depth. "
                f"Web Terminal: {PUBLIC_BASE_URL} | Remote MCP: {REMOTE_MCP_URL} | "
                f"Paid x402 API: {X402_REST_URL} ($0.01) | Bulk Apify PPE: {APIFY_ACTOR_URL} ($0.75/1K)"
            )
            return _mcp_jsonrpc_result(
                req_id,
                {
                    "protocolVersion": MCP_PROTOCOL_VERSION,
                    "capabilities": {"tools": {"listChanged": False}},
                    "serverInfo": {
                        "name": MCP_SERVER_NAME,
                        "version": MCP_SERVER_VERSION,
                    },
                    "instructions": instructions,
                },
            )

        if method == "ping":
            return _mcp_jsonrpc_result(req_id, {})

        if method == "tools/list":
            return _mcp_jsonrpc_result(req_id, {"tools": MCP_TOOL_DEFINITIONS})

        if method == "tools/call":
            tool_name = params.get("name")
            arguments = params.get("arguments")
            if not isinstance(tool_name, str) or not tool_name.strip():
                return _mcp_jsonrpc_error(
                    req_id, -32602, "Invalid params: `name` must be a non-empty string."
                )
            tool_name = tool_name.strip()
            if tool_name not in MCP_TOOL_NAMES:
                return _mcp_jsonrpc_error(req_id, -32602, f"Unknown tool: {tool_name!r}")
            if arguments is None:
                arguments = {}
            if not isinstance(arguments, dict):
                return _mcp_jsonrpc_error(
                    req_id, -32602, "Invalid params: `arguments` must be a JSON object."
                )

            t0 = time.monotonic()
            try:
                data = self.exec_mcp_tool(tool_name, arguments)
            except ValueError as exc:
                err_payload = {
                    "error": "invalid_arguments",
                    "tool": tool_name,
                    "message": str(exc),
                }
                return _mcp_jsonrpc_result(
                    req_id,
                    {
                        "content": [
                            {
                                "type": "text",
                                "text": json.dumps(err_payload, ensure_ascii=False, indent=2),
                            }
                        ],
                        "isError": True,
                    },
                )
            except OrderbookNotFoundError as exc:
                err_payload = {
                    "error": "not_found",
                    "tool": tool_name,
                    "requested_tickers": exc.requested_tickers,
                    "message": str(exc),
                    "sample_tickers": exc.sample_tickers,
                }
                return _mcp_jsonrpc_result(
                    req_id,
                    {
                        "content": [
                            {
                                "type": "text",
                                "text": json.dumps(err_payload, ensure_ascii=False, indent=2),
                            }
                        ],
                        "isError": True,
                    },
                )
            except SnapshotWarmingError as exc:
                err_payload = {
                    "error": "warming_up",
                    "tool": tool_name,
                    "message": str(exc),
                }
                return _mcp_jsonrpc_result(
                    req_id,
                    {
                        "content": [
                            {
                                "type": "text",
                                "text": json.dumps(err_payload, ensure_ascii=False, indent=2),
                            }
                        ],
                        "isError": True,
                    },
                )
            except Exception as exc:  # noqa: BLE001
                err_payload = {
                    "error": "tool_execution_error",
                    "tool": tool_name,
                    "message": f"{type(exc).__name__}: {exc}",
                }
                return _mcp_jsonrpc_result(
                    req_id,
                    {
                        "content": [
                            {
                                "type": "text",
                                "text": json.dumps(err_payload, ensure_ascii=False, indent=2),
                            }
                        ],
                        "isError": True,
                    },
                )

            elapsed_ms = int(round((time.monotonic() - t0) * 1000))
            meta_footer = {
                "server": f"{MCP_SERVER_NAME}/{MCP_SERVER_VERSION}",
                "tool": tool_name,
                "elapsed_ms": elapsed_ms,
                "web_ui": PUBLIC_BASE_URL,
                "github": GITHUB_REPO_URL,
                "transport": self.transport,
            }
            envelope = {
                "tool": tool_name,
                "data": data,
                "_meta": meta_footer,
            }
            return _mcp_jsonrpc_result(
                req_id,
                {
                    "content": [
                        {
                            "type": "text",
                            "text": json.dumps(envelope, ensure_ascii=False, indent=2),
                        }
                    ],
                    "structuredContent": envelope,
                    "isError": False,
                    "_meta": meta_footer,
                },
            )

        return _mcp_jsonrpc_error(
            req_id if has_id else None, -32601, f"Method not found: {method}"
        )


def run_stdio_mcp(
    stdin: Any = None,
    stdout: Any = None,
    *,
    snapshot_loader: Callable[[], dict[str, Any]] | None = None,
    orderbook_fetcher: Callable[[list[str] | None, int], dict[str, Any]] | None = None,
    use_cache: bool = True,
) -> int:
    """Run Arb-Radar as an MCP 2025-03-26 NDJSON stdio server."""
    in_stream = sys.stdin if stdin is None else stdin
    out_stream = sys.stdout if stdout is None else stdout

    runtime = ArbRadarRuntime(
        snapshot_loader=snapshot_loader,
        orderbook_fetcher=orderbook_fetcher,
        use_cache=use_cache,
        transport="stdio",
    )

    def _emit(obj: Any) -> None:
        out_stream.write(json.dumps(obj, ensure_ascii=False, separators=(",", ":")) + "\n")
        out_stream.flush()

    try:
        for raw_line in in_stream:
            if isinstance(raw_line, bytes):
                line = raw_line.decode("utf-8", errors="replace").strip()
            else:
                line = str(raw_line).strip()
            if not line:
                continue

            try:
                payload = json.loads(line)
            except json.JSONDecodeError as exc:
                _emit(_mcp_jsonrpc_error(None, -32700, f"Parse error: {exc}"))
                continue

            if isinstance(payload, list):
                if not payload:
                    _emit(_mcp_jsonrpc_error(None, -32600, "Invalid Request: empty batch."))
                    continue
                if len(payload) > MCP_MAX_BATCH_SIZE:
                    _emit(
                        _mcp_jsonrpc_error(
                            None,
                            -32600,
                            f"Invalid Request: batch exceeds {MCP_MAX_BATCH_SIZE} messages.",
                        )
                    )
                    continue
                responses: list[dict[str, Any]] = []
                for item in payload:
                    resp_obj = runtime.handle_mcp_rpc_message(item)
                    if resp_obj is not None:
                        responses.append(resp_obj)
                if responses:
                    _emit(responses)
                continue

            resp_obj = runtime.handle_mcp_rpc_message(payload)
            if resp_obj is not None:
                _emit(resp_obj)
    except (BrokenPipeError, KeyboardInterrupt):
        return 0
    return 0


# ---------------------------------------------------------------------------
# Human-readable CLI table rendering
# ---------------------------------------------------------------------------


def _fmt_usd(val: float | None) -> str:
    if val is None or not math.isfinite(val):
        return "—"
    if val <= 0:
        return "$0"
    if val >= 1_000_000.0:
        return f"${val / 1_000_000.0:.2f}M"
    if val >= 1_000.0:
        return f"${round(val):,}"
    return f"${val:.0f}"


def _fmt_prob(val: float | None) -> str:
    if val is None or not math.isfinite(val):
        return "—"
    return f"{val * 100.0:.1f}%"


def _fmt_bps(val: float | None) -> str:
    if val is None or not math.isfinite(val):
        return "—"
    return f"{val:.0f} bps"


def _md_cell(val: Any, max_len: int = 56) -> str:
    text = "" if val is None else str(val).strip()
    if len(text) > max_len:
        text = text[: max_len - 1].rstrip() + "…"
    return text.replace("|", "\\|").replace("\n", " ") or "—"


def render_cli_table(mode: str, data: dict[str, Any]) -> str:
    if mode == "arbitrage":
        summ = data.get("summary") or {}
        lines = [
            f"Arb-Radar (arbitrage) | Matched: {data['total_matched']} | "
            f"Returned: {data['returned_count']} | Max Spread: {summ.get('matched_max_spread_pct', 0.0):.2f}% | "
            f"Combined 24h Vol: {_fmt_usd(summ.get('matched_combined_volume_24h_usd'))}",
        ]
        opps = data.get("opportunities") or []
        if not opps:
            lines.append("No cross-venue arbitrage divergences matched the current filters.")
            return "\n".join(lines)
        lines.append("| Spread | Action | Leg A | Leg B | 24h Vol | Match |")
        lines.append("|---:|---|---|---|---:|---:|")
        for o in opps:
            leg_a = f"[{o['venue_a']}] {_fmt_prob(o.get('prob_a'))} {_md_cell(o.get('title_a'), 36)}"
            leg_b = f"[{o['venue_b']}] {_fmt_prob(o.get('prob_b'))} {_md_cell(o.get('title_b'), 36)}"
            lines.append(
                f"| {o['prob_diff_pct']:.2f}% | {_md_cell(o.get('implied_edge_label'), 34)} | "
                f"{leg_a} | {leg_b} | {_fmt_usd(o.get('combined_volume_24h'))} | {o['match_score']:.2f} |"
            )
        return "\n".join(lines)

    if mode == "orderbook":
        summ = data.get("summary") or {}
        lines = [
            f"Arb-Radar (orderbook) | Returned: {data['returned_count']} | "
            f"Mode: {data['selection_mode']} | Avg Spread: {_fmt_bps(summ.get('avg_spread_bps'))} | "
            f"YES Depth (Bid/Ask): {summ.get('total_yes_bid_depth', 0.0):,.0f} / {summ.get('total_yes_ask_depth', 0.0):,.0f}",
        ]
        obs = data.get("orderbooks") or []
        if not obs:
            lines.append("No Kalshi orderbooks returned.")
            return "\n".join(lines)
        lines.append("| Ticker | Mid | YES Bid / Ask | Spread | Bid / Ask Depth | Market |")
        lines.append("|---|---:|---|---:|---:|---|")
        for ob in obs:
            bid_ask = f"{_fmt_prob(ob.get('yes_bid'))} / {_fmt_prob(ob.get('yes_ask'))}"
            depth = f"{ob.get('yes_bid_depth', 0.0):,.0f} / {ob.get('yes_ask_depth', 0.0):,.0f}"
            lines.append(
                f"| {_md_cell(ob.get('ticker'), 28)} | {_fmt_prob(ob.get('mid_price'))} | "
                f"{bid_ask} | {_fmt_bps(ob.get('spread_bps'))} | {depth} | {_md_cell(ob.get('title'), 40)} |"
            )
        return "\n".join(lines)

    # markets
    summ = data.get("summary") or {}
    lines = [
        f"Arb-Radar (markets) | Matched: {data['total_matched']} | "
        f"Returned: {data['returned_count']} | Combined 24h Vol: {_fmt_usd(summ.get('matched_total_volume_24h_usd'))}",
    ]
    mkts = data.get("markets") or []
    if not mkts:
        lines.append("No active prediction markets matched the current filters.")
        return "\n".join(lines)
    lines.append("| Venue | YES | Bid / Ask | Spread | 24h Vol | Liquidity | Market |")
    lines.append("|---|---:|---|---:|---:|---:|---|")
    for m in mkts:
        if m.get("yes_bid") is not None or m.get("yes_ask") is not None:
            bid_ask = f"{_fmt_prob(m.get('yes_bid'))} / {_fmt_prob(m.get('yes_ask'))}"
        else:
            bid_ask = "AMM"
        lines.append(
            f"| {VENUE_LABELS.get(str(m.get('venue') or ''), str(m.get('venue') or ''))} | "
            f"{_fmt_prob(m.get('yes_prob'))} | {bid_ask} | {_fmt_bps(m.get('spread_bps'))} | "
            f"{_fmt_usd(m.get('volume_24h'))} | {_fmt_usd(m.get('liquidity'))} | {_md_cell(m.get('title'), 46)} |"
        )
    return "\n".join(lines)


def _build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="arb-radar",
        description=(
            "Kalshi v2, Polymarket Gamma & Manifold prediction markets quotes, cross-venue "
            "arbitrage spreads & Kalshi L2 orderbooks — CLI & Zero-Key MCP 2025-03-26 Server."
        ),
    )
    parser.add_argument(
        "--stdio",
        action="store_true",
        help="Run as an MCP 2025-03-26 NDJSON stdio server.",
    )
    parser.add_argument(
        "--mode",
        choices=["markets", "arbitrage", "orderbook"],
        default="markets",
        help="CLI mode: markets (default), arbitrage (cross-venue spreads), or orderbook (Kalshi L2 depth).",
    )
    parser.add_argument(
        "--query",
        default="",
        help="Multi-word keyword filter across market title, ticker, event ID, category, and venue.",
    )
    parser.add_argument(
        "--venues",
        default="",
        help="Comma-separated venue subset from kalshi,polymarket,manifold (default: all 3).",
    )
    parser.add_argument(
        "--min-volume",
        "--min-volume-usd",
        dest="min_volume_usd",
        type=float,
        default=0.0,
        help="Minimum 24-hour market volume in USD for --mode markets (default: 0).",
    )
    parser.add_argument(
        "--sort-by",
        default="volume_desc",
        help="Sort order for --mode markets: volume_desc, yes_prob_desc, yes_prob_asc, spread_asc.",
    )
    parser.add_argument(
        "--min-spread",
        "--min-spread-pct",
        dest="min_spread_pct",
        type=float,
        default=2.0,
        help="Minimum YES probability spread in percentage points for --mode arbitrage (0.5..50.0, default: 2.0).",
    )
    parser.add_argument(
        "--tickers",
        default="",
        help="Comma-separated Kalshi tickers for --mode orderbook (omit to auto-discover top active markets).",
    )
    parser.add_argument(
        "--max-items",
        type=int,
        default=None,
        help="Maximum items to return (default: 10 for markets/arbitrage, 5 for orderbook).",
    )
    parser.add_argument(
        "--no-cache",
        action="store_true",
        help="Bypass in-memory snapshot cache.",
    )
    parser.add_argument(
        "--json",
        dest="json_output",
        action="store_true",
        help="Emit structured JSON output instead of a formatted Markdown table.",
    )
    parser.add_argument(
        "--compact",
        action="store_true",
        help="Emit compact single-line JSON (implies --json).",
    )
    return parser


def _parse_csv_arg(raw: str) -> list[str] | None:
    if not raw or not raw.strip():
        return None
    return [part.strip() for part in raw.split(",") if part.strip()]


def _make_cli_snapshot_loader(
    *,
    mode: str,
    query: str,
    venues: list[str] | None,
    min_volume_usd: float,
    min_spread_pct: float,
    max_items: int,
) -> Callable[[], dict[str, Any]]:
    fetch_venues = list(venues) if venues else list(MCP_SUPPORTED_VENUES)
    if mode == "arbitrage" and len(fetch_venues) < 2:
        fetch_venues = list(MCP_SUPPORTED_VENUES)
    limit_per_venue = max(max_items * 2, 100) if mode == "arbitrage" else max(max_items * 2, 50)

    def _loader() -> dict[str, Any]:
        res = asyncio.run(
            pm_venues.run_engine(
                mode="markets",
                venues=fetch_venues,
                query=query,
                limit_per_venue=min(limit_per_venue, 150),
                min_volume_24h=min_volume_usd if mode == "markets" else 0.0,
                min_arb_spread_pct=min_spread_pct,
            )
        )
        return build_snapshot_from_markets(
            markets=res.get("records") or [],
            venue_counts=res.get("venue_counts") or {},
            elapsed_sec=float(res.get("elapsed_sec") or 0.0),
            min_arb_spread_pct=min_spread_pct,
        )

    return _loader


def main(
    argv: list[str] | None = None,
    *,
    snapshot_loader: Callable[[], dict[str, Any]] | None = None,
    orderbook_fetcher: Callable[[list[str] | None, int], dict[str, Any]] | None = None,
    stdout: Any = None,
    stderr: Any = None,
) -> int:
    raw_argv = list(sys.argv[1:] if argv is None else argv)
    parser = _build_parser()
    args = parser.parse_args(raw_argv)
    out = sys.stdout if stdout is None else stdout
    err = sys.stderr if stderr is None else stderr

    if args.stdio:
        return run_stdio_mcp(
            snapshot_loader=snapshot_loader,
            orderbook_fetcher=orderbook_fetcher,
            use_cache=not args.no_cache,
        )

    venues_arg = _parse_csv_arg(args.venues)
    tickers_arg = _parse_csv_arg(args.tickers)
    max_items_explicit = args.max_items is not None
    default_max = 5 if args.mode == "orderbook" else 10
    effective_max = args.max_items if args.max_items is not None else default_max

    if snapshot_loader is not None:
        effective_loader = snapshot_loader
    else:
        effective_loader = _make_cli_snapshot_loader(
            mode=args.mode,
            query=args.query,
            venues=venues_arg,
            min_volume_usd=max(0.0, float(args.min_volume_usd)),
            min_spread_pct=max(0.5, min(50.0, float(args.min_spread_pct))),
            max_items=max(1, effective_max),
        )

    if orderbook_fetcher is not None:
        effective_ob_fetcher = orderbook_fetcher
    else:
        effective_ob_fetcher = lambda tks, lim: default_orderbook_fetcher(
            tks, lim, query=args.query
        )

    runtime = ArbRadarRuntime(
        snapshot_loader=effective_loader,
        orderbook_fetcher=effective_ob_fetcher,
        use_cache=not args.no_cache,
        transport="cli",
    )
    if snapshot_loader is None:
        runtime._custom_loader = False

    try:
        if args.mode == "orderbook":
            data = runtime.get_kalshi_orderbook_depth(
                tickers=tickers_arg,
                max_items=effective_max,
                max_items_explicit=max_items_explicit,
            )
        elif args.mode == "arbitrage":
            data = runtime.find_cross_venue_arbitrage(
                query=args.query,
                min_spread_pct=args.min_spread_pct,
                venues=venues_arg,
                max_items=effective_max,
                max_limit_cap=100,
            )
        else:
            data = runtime.scan_prediction_markets(
                query=args.query,
                venues=venues_arg,
                min_volume_usd=args.min_volume_usd,
                sort_by=args.sort_by,
                max_items=effective_max,
                max_limit_cap=100,
            )
    except (ValueError, OrderbookNotFoundError, SnapshotWarmingError) as exc:
        err.write(f"Error: {exc}\n")
        return 2
    except Exception as exc:  # noqa: BLE001
        err.write(f"Error: {type(exc).__name__}: {exc}\n")
        return 1

    if args.json_output or args.compact:
        indent = None if args.compact else 2
        out.write(json.dumps(data, indent=indent, ensure_ascii=False) + "\n")
    else:
        out.write(render_cli_table(args.mode, data) + "\n")
    return 0


def main_stdio(argv: list[str] | None = None) -> int:
    """Entrypoint for `arb-radar-mcp` console script."""
    raw_args = list(sys.argv[1:] if argv is None else argv)
    if "--stdio" not in raw_args:
        raw_args = ["--stdio", *raw_args]
    return main(raw_args)


if __name__ == "__main__":
    sys.exit(main())
