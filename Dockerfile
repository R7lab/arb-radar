FROM python:3.12-slim

LABEL io.modelcontextprotocol.server.name="io.github.R7lab/arb-radar" \
      org.opencontainers.image.title="Arb-Radar MCP Server" \
      org.opencontainers.image.description="Kalshi v2, Polymarket Gamma & Manifold prediction markets quotes, cross-venue arbitrage spreads & Kalshi L2 orderbooks MCP server" \
      org.opencontainers.image.url="https://r7ai.xyz/arb" \
      org.opencontainers.image.source="https://github.com/R7lab/arb-radar" \
      org.opencontainers.image.licenses="MIT"

WORKDIR /app

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1

COPY requirements.txt /app/
RUN pip install --no-cache-dir -r requirements.txt

COPY LICENSE venues.py arb_radar.py /app/

RUN useradd --system --no-create-home --uid 10001 appuser && \
    chown -R 10001:10001 /app

USER 10001:10001

ENTRYPOINT ["python3", "arb_radar.py", "--stdio"]
CMD []
