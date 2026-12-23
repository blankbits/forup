import React, { useState } from 'react';
import type { FeedSourceMode, MassiveConnectionConfig } from '../types/market';

interface ConnectionModalProps {
  config: MassiveConnectionConfig;
  serverHasKey: boolean;
  onApply: (next: MassiveConnectionConfig) => void;
  onClose: () => void;
}

export const ConnectionModal: React.FC<ConnectionModalProps> = ({
  config,
  serverHasKey,
  onApply,
  onClose,
}) => {
  const [draft, setDraft] = useState<MassiveConnectionConfig>(config);

  const isMassive =
    draft.mode === 'massive-realtime' || draft.mode === 'massive-delayed';

  return (
    <div className="modal-backdrop" onMouseDown={onClose}>
      <div className="modal-card" onMouseDown={(e) => e.stopPropagation()}>
        <div className="modal-header">
          <div className="modal-title">Market Data Connection — Massive API</div>
          <button type="button" className="btn btn-ghost btn-xs" onClick={onClose}>
            ✕
          </button>
        </div>

        <div className="modal-body">
          <div className="field-group">
            <label className="field-label" htmlFor="feed-mode-select">
              Feed Source
            </label>
            <select
              id="feed-mode-select"
              className="field-select"
              value={draft.mode}
              onChange={(e) =>
                setDraft({ ...draft, mode: e.target.value as FeedSourceMode })
              }
            >
              <option value="sim-l2">Simulator — Full L2 Depth Book (Multi-Asset)</option>
              <option value="sim-l1">Simulator — Massive L1 NBBO + Trade Tape</option>
              <option value="massive-realtime">
                Massive WebSocket — Real-Time (wss://socket.massive.com)
              </option>
              <option value="massive-delayed">
                Massive WebSocket — Delayed (wss://delayed.massive.com)
              </option>
              <option value="custom-ws">Custom WebSocket Endpoint (L1 / L2 JSON)</option>
            </select>
          </div>

          {isMassive && (
            <>
              <div className="field-group">
                <label className="field-label" htmlFor="route-select">
                  Connection Transport
                </label>
                <select
                  id="route-select"
                  className="field-select"
                  value={draft.route}
                  onChange={(e) =>
                    setDraft({
                      ...draft,
                      route: e.target.value as 'relay' | 'direct',
                    })
                  }
                >
                  <option value="relay">
                    Local Server Relay (/ws/massive) — Recommended
                  </option>
                  <option value="direct">Direct Browser WebSocket</option>
                </select>
              </div>

              <div className="field-group">
                <label className="field-label" htmlFor="massive-key-input">
                  Massive API Key{' '}
                  {serverHasKey && draft.route === 'relay'
                    ? '(Optional — server environment key detected)'
                    : '(Required for live/delayed streams)'}
                </label>
                <input
                  id="massive-key-input"
                  className="field-input"
                  type="password"
                  autoComplete="off"
                  placeholder={
                    serverHasKey && draft.route === 'relay'
                      ? 'Leave blank to use server MASSIVE_API_KEY'
                      : 'Enter Massive API key…'
                  }
                  value={draft.apiKey}
                  onChange={(e) => setDraft({ ...draft, apiKey: e.target.value })}
                />
              </div>

              <div className="field-group">
                <label className="field-label" htmlFor="futures-exchange-select">
                  Futures Exchange Cluster (Business Plans Only)
                </label>
                <select
                  id="futures-exchange-select"
                  className="field-select"
                  value={draft.futuresExchange}
                  onChange={(e) =>
                    setDraft({
                      ...draft,
                      futuresExchange: e.target.value as MassiveConnectionConfig['futuresExchange'],
                    })
                  }
                >
                  <option value="">Default (Individual / Consolidated Futures)</option>
                  <option value="cme">CME</option>
                  <option value="cbot">CBOT</option>
                  <option value="comex">COMEX</option>
                  <option value="nymex">NYMEX</option>
                </select>
              </div>

              <div className="info-callout">
                <strong>Massive Data Coverage Note:</strong> Massive streams real-time{' '}
                <strong>Level 1 NBBO/BBO quotes</strong> (<code>Q</code>, <code>XQ</code>,{' '}
                <code>C</code>) and <strong>tick-by-tick trades</strong> (<code>T</code>,{' '}
                <code>XT</code>) across Stocks, Futures, Options, Crypto, and Forex — not full
                Level 2 depth. On live Massive feeds, this ladder renders live BBO size &amp;
                exchange codes at exact ticks, optional fading <strong>Touched Trail</strong>{' '}
                liquidity footprints, real-time <strong>VAP/LTQ</strong> histograms, and{' '}
                <strong>Inside Bid/Ask Prints</strong>. Multi-level L2 depth frames are also
                supported natively via Custom WS.
              </div>
            </>
          )}

          {draft.mode === 'custom-ws' && (
            <>
              <div className="field-group">
                <label className="field-label" htmlFor="custom-ws-url">
                  WebSocket URL
                </label>
                <input
                  id="custom-ws-url"
                  className="field-input"
                  type="text"
                  placeholder="wss://your-feed.example.com/ws"
                  value={draft.customWsUrl}
                  onChange={(e) => setDraft({ ...draft, customWsUrl: e.target.value })}
                />
              </div>
              <div className="field-group">
                <label className="field-label" htmlFor="custom-ws-key">
                  Optional Auth Key
                </label>
                <input
                  id="custom-ws-key"
                  className="field-input"
                  type="password"
                  placeholder="Leave blank if no auth handshake"
                  value={draft.apiKey}
                  onChange={(e) => setDraft({ ...draft, apiKey: e.target.value })}
                />
              </div>
            </>
          )}
        </div>

        <div className="modal-footer">
          <button type="button" className="btn" onClick={onClose}>
            Cancel
          </button>
          <button
            type="button"
            className="btn btn-primary"
            onClick={() => {
              onApply(draft);
              onClose();
            }}
          >
            Apply &amp; Connect
          </button>
        </div>
      </div>
    </div>
  );
};
