# Massive Price Ladder

A standalone, ultra-low-latency browser-based static price ladder inspired by Trading Technologies' **MD Trader®** UX, built to display live market data from **Massive's WebSocket API** uniformly across asset classes (**Futures, Equities, Options, Crypto, and Forex**).

## Key Capabilities

- **Cross-Asset Static Price Ladder**: Identical workflow across CME/CBOT/NYMEX/COMEX futures (`ESH7`, `NQH7`, `ZNH7` in 32nds, `CLG7`, `GCG7`), US equities (`NVDA`, `SPY`, `AAPL`, `TSLA`), options, crypto (`BTC-USD`), and forex (`EUR-USD`), with up to 4 side-by-side ladders.
- **Ultra-Low-Latency Rendering Pipeline**:
  - Dedicated **Web Worker** (`src/workers/feedWorker.ts`) parses WebSocket frames, normalizes Massive asset-class schemas, maintains integer-tick order book state, and packs visible rows into a flat `Float64Array` transferred zero-copy to the main thread.
  - Pure **HiDPI HTML5 Canvas 2D renderer** (`src/engine/LadderCanvasRenderer.ts`) paints all depth bars, VAP/LTQ histograms, pulling/stacking deltas, flash decay, and laser lines directly on vsync with zero DOM nodes per row and zero React re-renders on hot ticks.
- **Trading Technologies MD Trader UX**:
  - Static price column with wheel/drag scrolling, `Space` instant recentering, and optional auto-center.
  - Configurable **Pulling & Stacking Deltas (`Δ BID` / `Δ ASK`)**, **Inside Trade Prints (`TRD B` / `TRD A`)**, **Volume-at-Price (VAP) + LTQ + POC**, session **H / L / V (VWAP) / O** markers, interactive **Laser Lines** (click Price or `M`), tick aggregation (`1×`–`25×`), and collapsible **Time & Sales**.
- **Massive API Integration**:
  - Connects to `wss://socket.massive.com/<cluster>` (Real-Time) or `wss://delayed.massive.com/<cluster>` (Delayed) directly or through the included Node.js WebSocket relay (`/ws/massive`).
  - Because Massive publishes Level 1 NBBO/BBO quotes + tick-by-tick trades (rather than full Level 2 resting depth), the ladder supports an optional fading **Touched Trail** alongside active touch BBO, live venue codes, VAP, and inside prints—while also supporting full multi-level L2 depth natively for simulation or custom WebSocket relays.

## Quickstart

```bash
# Install dependencies (bun or npm)
bun install

# Run unit tests
bun run test

# Build production bundle
bun run build

# Start standalone server (defaults to PORT=8080)
# Optionally set MASSIVE_API_KEY in your environment for server-side relay auth
MASSIVE_API_KEY=your_key npm start
```
