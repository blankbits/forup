# Price Ladder Viewer

A standalone, ultra-low-latency, data-provider-agnostic browser-based static price ladder inspired by Trading Technologies' **MD Trader®** UX. Designed to work uniformly across asset classes (**Equities, Futures, Options, Crypto, Forex, Bonds, Indices**, and future custom asset types) and pluggable market data sources (**live provider adapters, custom WebSocket feeds, local L1/L2 simulators, and future historical replay feeds**).

## Key Capabilities

- **Provider-Agnostic Architecture**:
  - Core order book state, frame packing, and rendering operate strictly on normalized quote/trade/depth events (`src/types/market.ts`).
  - Provider-specific wire protocol logic lives behind isolated adapters under `src/engine/providers/` (currently `src/engine/providers/massive.ts` for Massive real-time/delayed streams via `/ws/feed?provider=massive`).
  - Also supports arbitrary custom L1/L2 JSON WebSocket endpoints and built-in L1/L2 simulators.
- **Cross-Asset Static Price Ladder**:
  - Identical workflow across equities (`SPY`, `NVDA`, `AAPL`), futures (`ESH7`, `NQH7`, `ZNH7` in 32nds, `CLG7`, `GCG7`), options, crypto (`BTC-USD`, `DOGE-USD`, `SHIB-USD`), forex (`EUR-USD`), bonds (`US10Y`), and indices (`I:SPX`), with arbitrary side-by-side ladders and drag-and-drop reordering.
  - Dynamically measures price label widths and applies column text bounds so long symbols, prices, and venue codes fit cleanly across desktop and mobile viewports.
- **Ultra-Low-Latency Rendering Pipeline**:
  - Dedicated **Web Worker** (`src/workers/feedWorker.ts`) parses incoming frames, maintains integer-tick order book state, and packs visible rows into a flat `Float64Array` transferred zero-copy to the main thread.
  - Pure **HiDPI HTML5 Canvas 2D renderer** (`src/engine/LadderCanvasRenderer.ts`) paints depth bars, inside trade prints, VAP/LTQ histograms, and session markers directly on vsync with zero DOM nodes per row.
- **Compact, Responsive Desktop & Mobile UX**:
  - Permanently compact `18px` rows with configurable **Inside Trade Prints (`Trd`)**, **Volume-at-Price (`VAP`)**, **Touched BBO Trail (`Trail`)**, tick aggregation (`1×`–`25×`), session **H / L / V (VWAP) / O** markers, and bottom-docked **Time & Sales (`Tape`)** on both desktop and mobile.
  - Touch-friendly pointer gestures (1-finger drag with inertia, double-tap or 2-finger tap recenter) and mobile symbol tab pills (`≤ 768px`).

## Quickstart

```bash
# Install dependencies (bun or npm)
bun install

# Run unit tests
bun run test

# Build production bundle
bun run build

# Start standalone server (defaults to PORT=8080)
# Optionally configure a provider key for server-side /ws/feed relay auth
MASSIVE_API_KEY=your_key npm start
```
