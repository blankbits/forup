import React, { useEffect, useRef, useState } from 'react';
import type { FeedConnectionConfig, FeedSourceMode } from '../types/market';

interface ConnectionModalProps {
  config: FeedConnectionConfig;
  serverHasKey: boolean;
  onApply: (next: FeedConnectionConfig) => void;
  onClose: () => void;
}

export const ConnectionModal: React.FC<ConnectionModalProps> = ({
  config,
  serverHasKey,
  onApply,
  onClose,
}) => {
  const [draft, setDraft] = useState<FeedConnectionConfig>(config);
  const [urlError, setUrlError] = useState<string | null>(null);
  const closeBtnRef = useRef<HTMLButtonElement | null>(null);

  useEffect(() => {
    const prevFocused = document.activeElement as HTMLElement | null;
    closeBtnRef.current?.focus();
    return () => prevFocused?.focus();
  }, []);

  useEffect(() => {
    const onKeyDown = (e: KeyboardEvent) => {
      if (e.key === 'Escape') {
        e.preventDefault();
        e.stopPropagation();
        onClose();
      }
    };
    window.addEventListener('keydown', onKeyDown, true);
    return () => window.removeEventListener('keydown', onKeyDown, true);
  }, [onClose]);

  const isMassive =
    draft.mode === 'massive-realtime' || draft.mode === 'massive-delayed';

  return (
    <div className="modal-backdrop" onMouseDown={onClose}>
      <div
        className="modal-card"
        onMouseDown={(e) => e.stopPropagation()}
        role="dialog"
        aria-modal="true"
        aria-labelledby="data-sources-modal-title"
      >
        <div className="modal-header">
          <div className="modal-title" id="data-sources-modal-title">
            Data Sources
          </div>
          <button
            ref={closeBtnRef}
            type="button"
            className="btn btn-ghost btn-xs"
            onClick={onClose}
            aria-label="Close data sources"
          >
            ✕
          </button>
        </div>

        <div className="modal-body">
          <div className="field-group">
            <label className="field-label" htmlFor="feed-mode-select">
              Data Source
            </label>
            <select
              id="feed-mode-select"
              className="field-select"
              value={draft.mode}
              onChange={(e) =>
                setDraft({ ...draft, mode: e.target.value as FeedSourceMode })
              }
            >
              <option value="massive-realtime">Massive — Real-Time</option>
              <option value="massive-delayed">Massive — Delayed</option>
              <option value="custom-ws">Custom WebSocket</option>
            </select>
          </div>

          {isMassive && (
            <div className="field-group">
              <label className="field-label" htmlFor="futures-exchange-select">
                Futures Exchange
              </label>
              <select
                id="futures-exchange-select"
                className="field-select"
                value={draft.futuresExchange}
                onChange={(e) =>
                  setDraft({
                    ...draft,
                    futuresExchange: e.target.value as FeedConnectionConfig['futuresExchange'],
                  })
                }
              >
                <option value="">Default / All</option>
                <option value="cme">CME</option>
                <option value="cbot">CBOT</option>
                <option value="comex">COMEX</option>
                <option value="nymex">NYMEX</option>
              </select>
            </div>
          )}

          {isMassive &&
            (serverHasKey ? (
              <div className="info-callout">
                Uses the server-configured Massive key via the local relay. Streams Level 1 NBBO
                quotes (scaled to shares for US equities) and trades.
              </div>
            ) : (
              <div className="info-callout info-callout-warn">
                No Massive API key is configured on the server. Set{' '}
                <code>MASSIVE_API_KEY</code> on the server to enable Massive streams.
              </div>
            ))}

          {draft.mode === 'custom-ws' && (
            <div className="field-group">
              <label className="field-label" htmlFor="custom-ws-url">
                WebSocket URL
              </label>
              <input
                id="custom-ws-url"
                className="field-input"
                type="text"
                placeholder="wss://example.com/ws"
                value={draft.customWsUrl}
                onChange={(e) => {
                  setDraft({ ...draft, customWsUrl: e.target.value });
                  if (urlError) setUrlError(null);
                }}
              />
              {urlError && (
                <div className="info-callout info-callout-warn" role="alert">
                  {urlError}
                </div>
              )}
            </div>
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
              if (draft.mode === 'custom-ws') {
                const trimmed = draft.customWsUrl.trim();
                if (!trimmed.startsWith('ws://') && !trimmed.startsWith('wss://')) {
                  setUrlError('WebSocket URL must start with ws:// or wss://');
                  return;
                }
                onApply({ ...draft, customWsUrl: trimmed, route: 'relay', apiKey: '' });
                onClose();
                return;
              }
              onApply({ ...draft, route: 'relay', apiKey: '' });
              onClose();
            }}
          >
            Apply
          </button>
        </div>
      </div>
    </div>
  );
};
