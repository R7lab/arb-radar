# Arb-Radar

[![MIT License](https://img.shields.io/badge/license-MIT-blue.svg)](LICENSE)
[![Live Arb Terminal](https://img.shields.io/badge/live-r7ai.xyz%2Farb-22d3ee)](https://r7ai.xyz/arb)
[![MCP 2025-03-26](https://img.shields.io/badge/MCP-2025--03--26-0ea5e9)](https://r7ai.xyz/arb/api/mcp)
[![GHCR Multi-Arch](https://img.shields.io/badge/GHCR-amd64%20%7C%20arm64-334155)](https://github.com/R7lab/arb-radar/pkgs/container/arb-radar)
[![Glama MCP Server](https://glama.ai/mcp/servers/R7lab/arb-radar/badges/score.svg)](https://glama.ai/mcp/servers/R7lab/arb-radar)
[![Indexed on TensorBlock MCP Index](https://mcp-index.tensorblock.co/v1/servers/github-r7lab-arb-radar-03af127a/badge.svg)](https://www.tensorblock.co/mcp/servers/github-r7lab-arb-radar-03af127a)


**Kalshi v2, Polymarket Gamma & Manifold Prediction Markets Quotes, Cross-Venue Arbitrage Spreads & Live Kalshi L2 Orderbooks — pure Python (`httpx`), zero API keys, CLI & MCP 2025-03-26 Server.**

- **Live Arb Terminal**: [https://r7ai.xyz/arb](https://r7ai.xyz/arb) *(real-time 360-market odds monitor & cross-venue YES probability divergence radar)*
- **Remote Streamable-HTTP MCP**: `https://r7ai.xyz/arb/api/mcp` *(Official MCP Registry: `io.github.R7lab/arb-radar`)*
- **Docker Stdio MCP**: `docker run -i --rm ghcr.io/r7lab/arb-radar:latest`
- **Pay-Per-Call x402 v2 REST (`$0.01` Base/Polygon USDC)**: `POST https://r7ai.xyz/mcp/v1/prediction-markets` ([x402scan listing](https://www.x402scan.com/server/b9a9f5ab-7e7d-495c-84e3-fb55700a2902))
- **LIVE Apify Store Actor (PPE, `$0.75/1K` records)**: [apify.com/r7lab/prediction-markets-arb-api](https://apify.com/r7lab/prediction-markets-arb-api)

---

## Pure-HTTP Multi-Venue Engine

Arb-Radar runs with **zero external API keys**, `<90 MB` RAM footprint, and pure async HTTP (`venues.py`):

| Venue / Capability | Upstream Public API | Highlights |
|---|---|---|
| **Kalshi v2** | `api.elections.kalshi.com/trade-api/v2` | Flagship events + open markets (`yes_bid_dollars`, `yes_ask_dollars`, 24h volume, open interest) + live `/markets/{ticker}/orderbook` L2 bids/asks & spread bps |
| **Polymarket Gamma** | `gamma-api.polymarket.com` (gzip, zero geoblocked CLOB calls) | Active binary markets, YES/NO probabilities, best bid/ask spreads, 24h volume, CLOB liquidity & public search |
| **Manifold Markets v0** | `api.manifold.markets/v0` | Open binary markets by 24h volume & liquidity, AMM probabilities & keyword search |
| **Cross-Venue Arbitrage Matcher** | In-memory semantic matcher (`score_market_pair`) | False-positive guards on disjoint years/months, conflicting numeric strikes, opposing polarity (`cut` vs `hike`), distinct proper-noun entities & framing symmetry |

---

## Connect via MCP (Claude Code / Claude Desktop / Cursor)

Arb-Radar implements **MCP `2025-03-26`** with full `annotations`, `inputSchema`, `outputSchema`, and `structuredContent` across both **Remote Streamable-HTTP** and **Local Multi-Arch Docker / Python Stdio** transports.

### Option A — Remote Zero-Key MCP (`https://r7ai.xyz/arb/api/mcp`)

```bash
claude mcp add --transport http arb-radar https://r7ai.xyz/arb/api/mcp
```

Or add to Claude Desktop / Cursor config:

```json
{
  "mcpServers": {
    "arb-radar": {
      "url": "https://r7ai.xyz/arb/api/mcp",
      "transport": "streamable-http"
    }
  }
}
```

### Option B — Local Multi-Arch Docker Stdio (`ghcr.io/r7lab/arb-radar:latest`)

Runs as non-root (`10001:10001`) on `linux/amd64` and `linux/arm64` with zero API keys:

```bash
docker run -i --rm ghcr.io/r7lab/arb-radar:latest
```

Claude Desktop / Cursor MCP config:

```json
{
  "mcpServers": {
    "arb-radar-local": {
      "command": "docker",
      "args": ["run", "-i", "--rm", "ghcr.io/r7lab/arb-radar:latest"]
    }
  }
}
```

### Try Online on Glama

View the ARB-Radar MCP server listing on [Glama (`R7lab/arb-radar`)](https://glama.ai/mcp/servers/R7lab/arb-radar) to:
- Browse all 3 MCP tools, schemas, and the live quality score badge.
- Test the server online before installing using [Glama MCP Inspector](https://glama.ai/mcp/inspector).

### MCP Tools

1. **`scan_prediction_markets`** — Query and rank normalized binary prediction markets across `kalshi`, `polymarket`, and `manifold` by `query`, `venues`, `min_volume_usd`, `sort_by` (`volume_desc`, `yes_prob_desc`, `yes_prob_asc`, `spread_asc`), and `max_items` (`1..30`).
2. **`find_cross_venue_arbitrage`** — Discover semantically matched cross-venue pairs with YES probability divergences (`min_spread_pct` `0.5..50.0`), filtered by `query`, `venues` (1 venue to match any leg, or 2–3 venues to restrict both legs), and `max_items` (`1..30`), with explicit `buy_yes_venue` / `sell_yes_venue` prices, combined 24h volume, and match score.
3. **`get_kalshi_orderbook_depth`** — Fetch live Kalshi v2 L2 binary orderbooks (`tickers` or auto-selected top liquid contracts, `max_items` `1..10`) returning top YES/NO bid & ask levels, cumulative depth, implied mid-price, `spread_bps`, and binary `vig_pct`.

---

## CLI Usage

```bash
pip install -r requirements.txt
# Or install console entrypoints (`arb-radar` and `arb-radar-mcp`):
pip install .

# 1. Scan normalized prediction markets across Kalshi, Polymarket & Manifold
python3 arb_radar.py --mode markets --query bitcoin --max-items 10 --json
python3 arb_radar.py --mode markets --venues kalshi,polymarket --sort-by spread_asc --max-items 10

# 2. Find cross-venue YES probability arbitrage spreads (>= 2.0%)
python3 arb_radar.py --mode arbitrage --query bitcoin --min-spread 2.0 --max-items 10 --json
python3 arb_radar.py --mode arbitrage --min-spread 3.0 --max-items 15

# 3. Inspect live Kalshi v2 L2 orderbook depth & spread bps
python3 arb_radar.py --mode orderbook --max-items 5
python3 arb_radar.py --mode orderbook --tickers KXFEDDECISION-27JAN-H26 --json

# 4. Run local MCP 2025-03-26 NDJSON stdio server
python3 arb_radar.py --stdio
```

---

## Bulk & Pay-Per-Call APIs

- **LIVE Apify Store Actor (Pay-Per-Event, `$0.75/1K` records)**: [https://apify.com/r7lab/prediction-markets-arb-api](https://apify.com/r7lab/prediction-markets-arb-api)
- **x402 v2 Micropayment REST (`$0.01` Base/Polygon USDC, zero signup)**: `POST https://r7ai.xyz/mcp/v1/prediction-markets` ([x402scan listing](https://www.x402scan.com/server/b9a9f5ab-7e7d-495c-84e3-fb55700a2902))
- **Live Web Arbitrage Terminal**: [https://r7ai.xyz/arb](https://r7ai.xyz/arb)

---

## Tests

```bash
python3 -m unittest discover -s tests -v
```

## License

MIT — © 2026 R7Lab

## Standalone Market Intel Pro Suite ($9 · Zero API Keys)

Need standalone Python 3 scripts bundling **Kalshi × Polymarket × Manifold Spread Scanner + Korea Kimchi/Perp Basis + B2B Lead Export** with zero API keys?

- **[B2B Lead Export, Outreach and Market Intel Pro ($9 one-time)](https://agensi.io/skills/b2b-lead-export-outreach-and-market-intel-pro)** — standalone pure Python 3 CLI bundle on Agensi
- [Browse all 8 R7Lab Agent Skills (6 free + 2 Pro)](https://agensi.io/creators/r7lab)
