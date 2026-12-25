"""Deterministic offline unit tests for Arb-Radar engine, CLI, and MCP 2025-03-26 stdio server."""

from __future__ import annotations

from datetime import datetime, timezone
import io
import json
from typing import Any
import unittest

import arb_radar
import venues


SAMPLE_MARKETS: list[dict[str, Any]] = [
    {
        "record_type": "market",
        "venue": "kalshi",
        "market_id": "KXBTCMAXY-26-150K",
        "event_id": "KXBTCMAXY-26",
        "title": "Will Bitcoin reach $150,000 in 2026?",
        "yes_prob": 0.42,
        "no_prob": 0.58,
        "yes_bid": 0.41,
        "yes_ask": 0.43,
        "spread": 0.02,
        "volume_24h": 420000.0,
        "volume_total": 4200000.0,
        "liquidity": 185000.0,
        "close_time": "2026-12-31T23:59:00Z",
        "category": "Crypto",
        "url": "https://kalshi.com/markets/kxbtcmaxy/kxbtcmaxy-26",
        "fee_schedule": None,
        "fetched_at": "2026-12-25T20:00:00Z",
    },
    {
        "record_type": "market",
        "venue": "polymarket",
        "market_id": "poly-btc-150k-2026",
        "event_id": "bitcoin-150k-2026",
        "title": "Will Bitcoin hit $150k in 2026?",
        "yes_prob": 0.49,
        "no_prob": 0.51,
        "yes_bid": 0.485,
        "yes_ask": 0.495,
        "spread": 0.01,
        "volume_24h": 1850000.0,
        "volume_total": 14000000.0,
        "liquidity": 920000.0,
        "close_time": "2026-12-31T23:59:00Z",
        "category": "Crypto",
        "url": "https://polymarket.com/event/bitcoin-150k-2026",
        "fee_schedule": None,
        "fetched_at": "2026-12-25T20:00:00Z",
    },
    {
        "record_type": "market",
        "venue": "manifold",
        "market_id": "mf-btc-150k-2026",
        "event_id": "will-bitcoin-reach-150k-in-2026",
        "title": "Will BTC exceed $150,000 in 2026?",
        "yes_prob": 0.54,
        "no_prob": 0.46,
        "yes_bid": None,
        "yes_ask": None,
        "spread": None,
        "volume_24h": 18500.0,
        "volume_total": 115000.0,
        "liquidity": 24000.0,
        "close_time": "2026-12-31T23:59:00Z",
        "category": None,
        "url": "https://manifold.markets/quant/will-bitcoin-reach-150k-in-2026",
        "fee_schedule": None,
        "fetched_at": "2026-12-25T20:00:00Z",
    },
    {
        "record_type": "market",
        "venue": "kalshi",
        "market_id": "KXFEDDECISION-27JAN-H26",
        "event_id": "KXFEDDECISION-27JAN",
        "title": "Will the Federal Reserve cut interest rates in January 2027?",
        "yes_prob": 0.31,
        "no_prob": 0.69,
        "yes_bid": 0.30,
        "yes_ask": 0.32,
        "spread": 0.02,
        "volume_24h": 650000.0,
        "volume_total": 3100000.0,
        "liquidity": 310000.0,
        "close_time": "2027-01-28T19:00:00Z",
        "category": "Economics",
        "url": "https://kalshi.com/markets/kxfeddecision/kxfeddecision-27jan",
        "fee_schedule": None,
        "fetched_at": "2026-12-25T20:00:00Z",
    },
    {
        "record_type": "market",
        "venue": "polymarket",
        "market_id": "poly-fed-jan-2027-cut",
        "event_id": "fed-rate-cut-jan-2027",
        "title": "Will the Fed cut rates in Jan 2027?",
        "yes_prob": 0.325,
        "no_prob": 0.675,
        "yes_bid": 0.32,
        "yes_ask": 0.33,
        "spread": 0.01,
        "volume_24h": 920000.0,
        "volume_total": 5100000.0,
        "liquidity": 540000.0,
        "close_time": "2027-01-28T19:00:00Z",
        "category": "Economics",
        "url": "https://polymarket.com/event/fed-rate-cut-jan-2027",
        "fee_schedule": None,
        "fetched_at": "2026-12-25T20:00:00Z",
    },
    {
        "record_type": "market",
        "venue": "kalshi",
        "market_id": "KXPRESPERSON-28-VANCE",
        "event_id": "KXPRESPERSON-28",
        "title": "2028 U.S. Presidential Election winner? — JD Vance",
        "yes_prob": 0.28,
        "no_prob": 0.72,
        "yes_bid": 0.27,
        "yes_ask": 0.29,
        "spread": 0.02,
        "volume_24h": 210000.0,
        "volume_total": 2900000.0,
        "liquidity": 190000.0,
        "close_time": "2028-11-08T05:00:00Z",
        "category": "Politics",
        "url": "https://kalshi.com/markets/kxpresperson/kxpresperson-28",
        "fee_schedule": None,
        "fetched_at": "2026-12-25T20:00:00Z",
    },
]

SAMPLE_ORDERBOOKS_BY_TICKER: dict[str, dict[str, Any]] = {
    "KXFEDDECISION-27JAN-H26": venues.parse_kalshi_orderbook(
        "KXFEDDECISION-27JAN-H26",
        {
            "orderbook_fp": {
                "yes_dollars": [["0.3000", "2500"], ["0.2900", "4000"]],
                "no_dollars": [["0.6800", "3200"], ["0.6700", "5100"]],
            }
        },
        market_meta=SAMPLE_MARKETS[3],
        fetched_at="2026-12-25T20:05:00Z",
    ),
    "KXBTCMAXY-26-150K": venues.parse_kalshi_orderbook(
        "KXBTCMAXY-26-150K",
        {
            "orderbook_fp": {
                "yes_dollars": [["0.4150", "1800"], ["0.4100", "3000"]],
                "no_dollars": [["0.5750", "2200"], ["0.5700", "2800"]],
            }
        },
        market_meta=SAMPLE_MARKETS[0],
        fetched_at="2026-12-25T20:05:00Z",
    ),
}


def _make_mock_snapshot() -> dict[str, Any]:
    return arb_radar.build_snapshot_from_markets(
        markets=SAMPLE_MARKETS,
        elapsed_sec=0.35,
        min_arb_spread_pct=2.0,
        refreshed_dt=datetime(2026, 12, 25, 20, 0, 0, tzinfo=timezone.utc),
    )


def _make_warming_snapshot() -> dict[str, Any]:
    return {
        "status": "warming_up",
        "warming_up": True,
        "refreshed_at": None,
        "summary": {},
        "arbitrage": [],
        "markets": [],
    }


def _mock_orderbook_fetcher(tickers: list[str] | None, max_items: int) -> dict[str, Any]:
    if tickers is None:
        chosen = list(SAMPLE_ORDERBOOKS_BY_TICKER.values())[:max_items]
    else:
        chosen = [
            SAMPLE_ORDERBOOKS_BY_TICKER[t]
            for t in tickers
            if t in SAMPLE_ORDERBOOKS_BY_TICKER
        ][:max_items]
    return {
        "mode": "orderbook",
        "records": chosen,
        "venue_counts": {"kalshi": len(chosen)},
        "elapsed_sec": 0.12,
    }


class TestVenuesParsersAndMatcher(unittest.TestCase):
    def test_kalshi_polymarket_manifold_parsers(self) -> None:
        self.assertEqual(venues.parse_kalshi_price(dollars_val="0.4250"), 0.425)
        self.assertEqual(venues.parse_kalshi_price(cents_val=42), 0.42)
        self.assertEqual(venues.parse_kalshi_price(cents_val="1"), 0.01)

        k_mkt = venues.parse_kalshi_market(
            {
                "ticker": "KXBTC-26-100K",
                "event_ticker": "KXBTC-26",
                "title": "Bitcoin above $100,000 in 2026?",
                "status": "open",
                "yes_bid_dollars": "0.6100",
                "yes_ask_dollars": "0.6300",
                "volume_24h_fp": "12345.5",
                "open_interest_fp": "50000",
            },
            event={"series_ticker": "KXBTC", "category": "Crypto"},
            fetched_at="2026-12-25T20:00:00Z",
        )
        assert k_mkt is not None
        self.assertEqual(k_mkt["venue"], "kalshi")
        self.assertEqual(k_mkt["yes_prob"], 0.62)
        self.assertEqual(k_mkt["spread"], 0.02)

        p_mkt = venues.parse_polymarket_market(
            {
                "id": "999",
                "question": "Will Bitcoin reach $100k in 2026?",
                "outcomes": '["Yes", "No"]',
                "outcomePrices": '["0.68", "0.32"]',
                "bestBid": "0.675",
                "bestAsk": "0.685",
                "volume24hr": 80000,
                "liquidityClob": 120000,
            },
            event={"slug": "btc-100k-2026", "tags": [{"label": "Crypto"}]},
            fetched_at="2026-12-25T20:00:00Z",
        )
        assert p_mkt is not None
        self.assertEqual(p_mkt["venue"], "polymarket")
        self.assertEqual(p_mkt["yes_prob"], 0.68)
        self.assertEqual(p_mkt["spread"], 0.01)

        m_mkt = venues.parse_manifold_market(
            {
                "id": "mf1",
                "question": "Will Bitcoin exceed $100,000 in 2026?",
                "outcomeType": "BINARY",
                "probability": 0.71,
                "volume24Hours": 5000,
                "totalLiquidity": 12000,
                "closeTime": 1798761599000,
                "creatorUsername": "alice",
                "slug": "btc-100k",
            },
            fetched_at="2026-12-25T20:00:00Z",
        )
        assert m_mkt is not None
        self.assertEqual(m_mkt["venue"], "manifold")
        self.assertEqual(m_mkt["yes_prob"], 0.71)

    def test_cross_venue_matcher_false_positive_guards(self) -> None:
        self.assertGreaterEqual(
            venues.score_market_pair(
                "Will Bitcoin reach $150,000 in 2026?",
                "Will BTC hit $150k in 2026?",
            ),
            0.52,
        )
        # Disjoint years
        self.assertEqual(
            venues.score_market_pair(
                "Will Bitcoin reach $150,000 in 2026?",
                "Will Bitcoin reach $150,000 in 2027?",
            ),
            0.0,
        )
        # Conflicting thresholds
        self.assertEqual(
            venues.score_market_pair(
                "Will Bitcoin reach $100,000 in 2026?",
                "Will Bitcoin reach $150,000 in 2026?",
            ),
            0.0,
        )
        # Opposing polarity
        self.assertEqual(
            venues.score_market_pair(
                "Will the Fed cut rates in January 2027?",
                "Will the Fed hike rates in January 2027?",
            ),
            0.0,
        )
        # Distinct candidates
        self.assertEqual(
            venues.score_market_pair(
                "2028 Presidential Election winner? — Gavin Newsom",
                "2028 Presidential Election winner? — JD Vance",
            ),
            0.0,
        )


class TestMcpStdioAndTools(unittest.TestCase):
    def setUp(self) -> None:
        self.runtime = arb_radar.ArbRadarRuntime(
            snapshot_loader=_make_mock_snapshot,
            orderbook_fetcher=_mock_orderbook_fetcher,
            transport="stdio",
        )

    def test_mcp_initialize_ping_and_tools_list(self) -> None:
        init_resp = self.runtime.handle_mcp_rpc_message(
            {"jsonrpc": "2.0", "id": 1, "method": "initialize", "params": {}}
        )
        assert init_resp is not None
        self.assertEqual(init_resp["result"]["protocolVersion"], "2025-03-26")
        self.assertEqual(init_resp["result"]["serverInfo"]["name"], "arb-radar")
        self.assertEqual(init_resp["result"]["serverInfo"]["version"], "1.0.0")

        notif = self.runtime.handle_mcp_rpc_message(
            {"jsonrpc": "2.0", "method": "notifications/initialized"}
        )
        self.assertIsNone(notif)

        ping = self.runtime.handle_mcp_rpc_message(
            {"jsonrpc": "2.0", "id": 2, "method": "ping"}
        )
        assert ping is not None
        self.assertEqual(ping["result"], {})

        tools_resp = self.runtime.handle_mcp_rpc_message(
            {"jsonrpc": "2.0", "id": 3, "method": "tools/list"}
        )
        assert tools_resp is not None
        tools = tools_resp["result"]["tools"]
        self.assertEqual(
            [t["name"] for t in tools],
            [
                "scan_prediction_markets",
                "find_cross_venue_arbitrage",
                "get_kalshi_orderbook_depth",
            ],
        )
        for tool in tools:
            self.assertIn("annotations", tool)
            self.assertTrue(tool["annotations"]["readOnlyHint"])
            self.assertFalse(tool["annotations"]["destructiveHint"])
            self.assertTrue(tool["annotations"]["idempotentHint"])
            self.assertIn("inputSchema", tool)
            self.assertIn("outputSchema", tool)
            self.assertFalse(tool["inputSchema"]["additionalProperties"])
        self.assertFalse(tools[0]["annotations"]["openWorldHint"])
        self.assertFalse(tools[1]["annotations"]["openWorldHint"])
        self.assertTrue(tools[2]["annotations"]["openWorldHint"])

    def test_scan_prediction_markets_filters_and_sorting(self) -> None:
        resp = self.runtime.handle_mcp_rpc_message(
            {
                "jsonrpc": "2.0",
                "id": 10,
                "method": "tools/call",
                "params": {
                    "name": "scan_prediction_markets",
                    "arguments": {
                        "query": "bitcoin",
                        "venues": ["kalshi", "polymarket"],
                        "min_volume_usd": 100000,
                        "sort_by": "spread_asc",
                        "max_items": 10,
                    },
                },
            }
        )
        assert resp is not None
        result = resp["result"]
        self.assertFalse(result["isError"])
        sc = result["structuredContent"]
        self.assertEqual(sc["tool"], "scan_prediction_markets")
        self.assertEqual(sc["_meta"]["transport"], "stdio")
        data = sc["data"]
        self.assertEqual(data["total_matched"], 2)
        self.assertEqual(data["returned_count"], 2)
        # Polymarket has 0.01 spread (100 bps) < Kalshi 0.02 (200 bps)
        self.assertEqual([m["venue"] for m in data["markets"]], ["polymarket", "kalshi"])
        self.assertEqual(data["markets"][0]["spread_bps"], 100.0)
        self.assertEqual(data["markets"][1]["spread_bps"], 200.0)

        # yes_prob_desc across all venues (Manifold 0.54 should be first)
        resp_prob = self.runtime.handle_mcp_rpc_message(
            {
                "jsonrpc": "2.0",
                "id": 11,
                "method": "tools/call",
                "params": {
                    "name": "scan_prediction_markets",
                    "arguments": {"sort_by": "yes_prob_desc", "max_items": 3},
                },
            }
        )
        assert resp_prob is not None
        top = resp_prob["result"]["structuredContent"]["data"]["markets"]
        self.assertEqual(top[0]["market_id"], "mf-btc-150k-2026")
        self.assertEqual(top[0]["yes_prob"], 0.54)

        # Zero-match query
        resp_zero = self.runtime.handle_mcp_rpc_message(
            {
                "jsonrpc": "2.0",
                "id": 12,
                "method": "tools/call",
                "params": {
                    "name": "scan_prediction_markets",
                    "arguments": {"query": "nonexistent_topic_xyz"},
                },
            }
        )
        assert resp_zero is not None
        self.assertFalse(resp_zero["result"]["isError"])
        zdata = resp_zero["result"]["structuredContent"]["data"]
        self.assertEqual(zdata["total_matched"], 0)
        self.assertEqual(zdata["markets"], [])

    def test_find_cross_venue_arbitrage_and_dynamic_rescan(self) -> None:
        # Default min_spread_pct=2.0 matches Bitcoin pairs (12% Kalshi-Manifold, 7% Kalshi-Poly, 5% Poly-Manifold)
        resp = self.runtime.handle_mcp_rpc_message(
            {
                "jsonrpc": "2.0",
                "id": 20,
                "method": "tools/call",
                "params": {
                    "name": "find_cross_venue_arbitrage",
                    "arguments": {"query": "150", "min_spread_pct": 2.0, "max_items": 10},
                },
            }
        )
        assert resp is not None
        self.assertFalse(resp["result"]["isError"])
        data = resp["result"]["structuredContent"]["data"]
        self.assertGreaterEqual(data["total_matched"], 2)
        top = data["opportunities"][0]
        self.assertEqual(top["prob_diff_pct"], 12.0)
        self.assertEqual(top["buy_yes_venue"], "kalshi")
        self.assertEqual(top["buy_yes_price"], 0.42)
        self.assertEqual(top["sell_yes_venue"], "manifold")
        self.assertEqual(top["sell_yes_price"], 0.54)
        self.assertEqual(top["implied_edge_label"], "Buy YES Kalshi / Sell YES Manifold")

        # Dynamic rescan below 2.0% picks up the 1.5% Fed Jan 2027 Kalshi/Polymarket pair
        resp_low = self.runtime.handle_mcp_rpc_message(
            {
                "jsonrpc": "2.0",
                "id": 21,
                "method": "tools/call",
                "params": {
                    "name": "find_cross_venue_arbitrage",
                    "arguments": {
                        "query": "fed",
                        "min_spread_pct": 1.0,
                        "venues": ["kalshi", "polymarket"],
                    },
                },
            }
        )
        assert resp_low is not None
        low_data = resp_low["result"]["structuredContent"]["data"]
        self.assertEqual(low_data["total_matched"], 1)
        self.assertEqual(low_data["opportunities"][0]["prob_diff_pct"], 1.5)

        # Single-venue filter returns any pair touching manifold
        resp_one = self.runtime.handle_mcp_rpc_message(
            {
                "jsonrpc": "2.0",
                "id": 22,
                "method": "tools/call",
                "params": {
                    "name": "find_cross_venue_arbitrage",
                    "arguments": {"venues": ["manifold"], "min_spread_pct": 2.0},
                },
            }
        )
        assert resp_one is not None
        one_opps = resp_one["result"]["structuredContent"]["data"]["opportunities"]
        self.assertGreaterEqual(len(one_opps), 1)
        for o in one_opps:
            self.assertTrue(o["venue_a"] == "manifold" or o["venue_b"] == "manifold")

    def test_get_kalshi_orderbook_depth_explicit_auto_and_not_found(self) -> None:
        # Explicit tickers (case-insensitive + one missing ticker)
        resp = self.runtime.handle_mcp_rpc_message(
            {
                "jsonrpc": "2.0",
                "id": 30,
                "method": "tools/call",
                "params": {
                    "name": "get_kalshi_orderbook_depth",
                    "arguments": {
                        "tickers": ["kxfeddecision-27jan-h26", "KXDOESNOTEXIST-99"],
                    },
                },
            }
        )
        assert resp is not None
        self.assertFalse(resp["result"]["isError"])
        data = resp["result"]["structuredContent"]["data"]
        self.assertEqual(data["selection_mode"], "explicit_tickers")
        self.assertEqual(
            data["requested_tickers"],
            ["KXFEDDECISION-27JAN-H26", "KXDOESNOTEXIST-99"],
        )
        self.assertEqual(data["missing_tickers"], ["KXDOESNOTEXIST-99"])
        self.assertEqual(data["returned_count"], 1)
        ob = data["orderbooks"][0]
        self.assertEqual(ob["ticker"], "KXFEDDECISION-27JAN-H26")
        self.assertEqual(ob["yes_bid"], 0.3)
        self.assertEqual(ob["yes_ask"], 0.32)
        self.assertEqual(ob["spread_bps"], 200.0)
        self.assertEqual(ob["no_asks"][0]["price"], 0.7)
        self.assertEqual(ob["yes_bid_depth"], 6500.0)

        # Auto-selected top liquid Kalshi tickers from snapshot
        resp_auto = self.runtime.handle_mcp_rpc_message(
            {
                "jsonrpc": "2.0",
                "id": 31,
                "method": "tools/call",
                "params": {
                    "name": "get_kalshi_orderbook_depth",
                    "arguments": {"max_items": 2},
                },
            }
        )
        assert resp_auto is not None
        adata = resp_auto["result"]["structuredContent"]["data"]
        self.assertEqual(adata["selection_mode"], "auto_top_liquid_snapshot")
        self.assertEqual(adata["returned_count"], 2)
        self.assertEqual(adata["summary"]["tightest_spread_bps"], 100.0)

        # Explicit all-missing -> not_found with sample_tickers
        resp_nf = self.runtime.handle_mcp_rpc_message(
            {
                "jsonrpc": "2.0",
                "id": 32,
                "method": "tools/call",
                "params": {
                    "name": "get_kalshi_orderbook_depth",
                    "arguments": {"tickers": ["KXMISSING-ONLY"]},
                },
            }
        )
        assert resp_nf is not None
        self.assertTrue(resp_nf["result"]["isError"])
        nf_payload = json.loads(resp_nf["result"]["content"][0]["text"])
        self.assertEqual(nf_payload["error"], "not_found")
        self.assertEqual(nf_payload["requested_tickers"], ["KXMISSING-ONLY"])
        self.assertIn("KXFEDDECISION-27JAN-H26", nf_payload["sample_tickers"])

    def test_mcp_invalid_arguments_and_warming_up_errors(self) -> None:
        invalid_cases = [
            ("scan_prediction_markets", {"unknown_key": 1}),
            ("scan_prediction_markets", {"venues": []}),
            ("scan_prediction_markets", {"venues": ["kalshi", "kalshi"]}),
            ("scan_prediction_markets", {"venues": ["predictit"]}),
            ("scan_prediction_markets", {"min_volume_usd": -10}),
            ("scan_prediction_markets", {"sort_by": "invalid"}),
            ("scan_prediction_markets", {"max_items": 50}),
            ("find_cross_venue_arbitrage", {"min_spread_pct": 0.1}),
            ("find_cross_venue_arbitrage", {"min_spread_pct": 80.0}),
            ("find_cross_venue_arbitrage", {"venues": ["unknown"]}),
            ("find_cross_venue_arbitrage", {"extra": True}),
            ("get_kalshi_orderbook_depth", {"tickers": []}),
            ("get_kalshi_orderbook_depth", {"tickers": ["BAD TICKER!"]}),
            ("get_kalshi_orderbook_depth", {"max_items": 20}),
            ("get_kalshi_orderbook_depth", {"foo": "bar"}),
        ]
        for idx, (tool_name, args) in enumerate(invalid_cases, start=40):
            resp = self.runtime.handle_mcp_rpc_message(
                {
                    "jsonrpc": "2.0",
                    "id": idx,
                    "method": "tools/call",
                    "params": {"name": tool_name, "arguments": args},
                }
            )
            assert resp is not None
            self.assertTrue(resp["result"]["isError"], f"Expected isError for {tool_name} {args}")
            payload = json.loads(resp["result"]["content"][0]["text"])
            self.assertEqual(payload["error"], "invalid_arguments")

        # Cold-boot warming snapshot error
        warming_rt = arb_radar.ArbRadarRuntime(snapshot_loader=_make_warming_snapshot)
        w_resp = warming_rt.handle_mcp_rpc_message(
            {
                "jsonrpc": "2.0",
                "id": 99,
                "method": "tools/call",
                "params": {"name": "scan_prediction_markets", "arguments": {}},
            }
        )
        assert w_resp is not None
        self.assertTrue(w_resp["result"]["isError"])
        self.assertEqual(
            json.loads(w_resp["result"]["content"][0]["text"])["error"],
            "warming_up",
        )

    def test_stdio_ndjson_loop_batch_and_parse_error(self) -> None:
        lines = [
            json.dumps({"jsonrpc": "2.0", "id": 1, "method": "initialize", "params": {}}),
            json.dumps({"jsonrpc": "2.0", "method": "notifications/initialized"}),
            json.dumps(
                [
                    {"jsonrpc": "2.0", "id": 2, "method": "ping"},
                    {"jsonrpc": "2.0", "id": 3, "method": "tools/list"},
                ]
            ),
            "{broken json",
        ]
        stdin_buf = io.StringIO("\n".join(lines) + "\n")
        stdout_buf = io.StringIO()
        rc = arb_radar.run_stdio_mcp(
            stdin=stdin_buf,
            stdout=stdout_buf,
            snapshot_loader=_make_mock_snapshot,
            orderbook_fetcher=_mock_orderbook_fetcher,
        )
        self.assertEqual(rc, 0)
        out_lines = [json.loads(ln) for ln in stdout_buf.getvalue().splitlines() if ln.strip()]
        self.assertEqual(len(out_lines), 3)
        self.assertEqual(out_lines[0]["id"], 1)
        self.assertIsInstance(out_lines[1], list)
        self.assertEqual(len(out_lines[1]), 2)
        self.assertEqual(out_lines[2]["error"]["code"], -32700)

    def test_cli_markets_arbitrage_orderbook_json_and_tables(self) -> None:
        err = io.StringIO()

        # Markets JSON (matches Kalshi, Polymarket, and Manifold via event_id)
        out_m = io.StringIO()
        rc_m = arb_radar.main(
            ["--mode", "markets", "--query", "bitcoin", "--max-items", "10", "--json"],
            snapshot_loader=_make_mock_snapshot,
            orderbook_fetcher=_mock_orderbook_fetcher,
            stdout=out_m,
            stderr=err,
        )
        self.assertEqual(rc_m, 0)
        m_json = json.loads(out_m.getvalue())
        self.assertEqual(m_json["total_matched"], 3)

        # Markets Markdown table
        out_mt = io.StringIO()
        rc_mt = arb_radar.main(
            ["--mode", "markets", "--venues", "kalshi,polymarket", "--max-items", "5"],
            snapshot_loader=_make_mock_snapshot,
            orderbook_fetcher=_mock_orderbook_fetcher,
            stdout=out_mt,
            stderr=err,
        )
        self.assertEqual(rc_mt, 0)
        self.assertIn("Arb-Radar (markets)", out_mt.getvalue())
        self.assertIn("| Polymarket |", out_mt.getvalue())

        # Arbitrage JSON + Markdown table
        out_aj = io.StringIO()
        rc_aj = arb_radar.main(
            [
                "--mode",
                "arbitrage",
                "--query",
                "150",
                "--min-spread",
                "2.0",
                "--max-items",
                "10",
                "--json",
            ],
            snapshot_loader=_make_mock_snapshot,
            orderbook_fetcher=_mock_orderbook_fetcher,
            stdout=out_aj,
            stderr=err,
        )
        self.assertEqual(rc_aj, 0)
        a_json = json.loads(out_aj.getvalue())
        self.assertGreaterEqual(a_json["total_matched"], 2)
        self.assertEqual(a_json["opportunities"][0]["prob_diff_pct"], 12.0)

        out_at = io.StringIO()
        rc_at = arb_radar.main(
            ["--mode", "arbitrage", "--min-spread", "2.0", "--max-items", "10"],
            snapshot_loader=_make_mock_snapshot,
            orderbook_fetcher=_mock_orderbook_fetcher,
            stdout=out_at,
            stderr=err,
        )
        self.assertEqual(rc_at, 0)
        self.assertIn("Arb-Radar (arbitrage)", out_at.getvalue())
        self.assertIn("Buy YES Kalshi / Sell YES Manifold", out_at.getvalue())

        # Orderbook Markdown table
        out_ob = io.StringIO()
        rc_ob = arb_radar.main(
            ["--mode", "orderbook", "--tickers", "KXFEDDECISION-27JAN-H26", "--max-items", "5"],
            snapshot_loader=_make_mock_snapshot,
            orderbook_fetcher=_mock_orderbook_fetcher,
            stdout=out_ob,
            stderr=err,
        )
        self.assertEqual(rc_ob, 0)
        self.assertIn("Arb-Radar (orderbook)", out_ob.getvalue())
        self.assertIn("KXFEDDECISION-27JAN-H26", out_ob.getvalue())
        self.assertIn("200 bps", out_ob.getvalue())

        # Invalid min-spread -> exit code 2
        out_bad = io.StringIO()
        err_bad = io.StringIO()
        rc_bad = arb_radar.main(
            ["--mode", "arbitrage", "--min-spread", "99"],
            snapshot_loader=_make_mock_snapshot,
            orderbook_fetcher=_mock_orderbook_fetcher,
            stdout=out_bad,
            stderr=err_bad,
        )
        self.assertEqual(rc_bad, 2)
        self.assertIn("Error:", err_bad.getvalue())


if __name__ == "__main__":
    unittest.main()
