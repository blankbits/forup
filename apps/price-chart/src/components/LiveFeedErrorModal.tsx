import React, { useEffect } from 'react';
import { DEFAULT_TIME_ZONE, isValidTimeZone } from '../engine/chartMath';

export interface LiveFeedError {
  kind: 'lost' | 'connect_failed';
  title: string;
  message: string;
  detail: string;
  symbol: string;
  occurredAt: number;
}

interface LiveFeedErrorModalProps {
  error: LiveFeedError;
  timeZone: string;
  onReconnect: () => void;
  onSwitchHistorical: () => void;
  onDismiss: () => void;
}

function formatErrorTime(epochMs: number, timeZone: string): string {
  const safeTz = isValidTimeZone(timeZone) ? timeZone : DEFAULT_TIME_ZONE;
  try {
    const parts = new Intl.DateTimeFormat('en-US', {
      timeZone: safeTz,
      hourCycle: 'h23',
      hour: '2-digit',
      minute: '2-digit',
      second: '2-digit',
      timeZoneName: 'short',
    }).formatToParts(new Date(epochMs));
    let hour = '00';
    let minute = '00';
    let second = '00';
    let tz = '';
    for (const part of parts) {
      if (part.type === 'hour') hour = part.value === '24' ? '00' : part.value;
      else if (part.type === 'minute') minute = part.value;
      else if (part.type === 'second') second = part.value;
      else if (part.type === 'timeZoneName') tz = part.value;
    }
    return tz ? `${hour}:${minute}:${second} ${tz}` : `${hour}:${minute}:${second}`;
  } catch {
    return new Date(epochMs).toISOString().slice(11, 19) + ' UTC';
  }
}

export const LiveFeedErrorModal: React.FC<LiveFeedErrorModalProps> = ({
  error,
  timeZone,
  onReconnect,
  onSwitchHistorical,
  onDismiss,
}) => {
  useEffect(() => {
    const onKeyDown = (e: KeyboardEvent) => {
      if (e.key === 'Escape') {
        e.stopPropagation();
        onDismiss();
      }
    };
    window.addEventListener('keydown', onKeyDown, true);
    return () => window.removeEventListener('keydown', onKeyDown, true);
  }, [onDismiss]);

  return (
    <div className="modal-backdrop" onMouseDown={onDismiss}>
      <div
        className="modal-card feed-error-modal-card"
        onMouseDown={(e) => e.stopPropagation()}
        role="alertdialog"
        aria-modal="true"
        aria-labelledby="feed-error-modal-title"
        aria-describedby="feed-error-modal-desc"
      >
        <div className="modal-header">
          <div className="feed-error-header-left">
            <span className="feed-error-icon" aria-hidden="true">
              <svg
                width="13"
                height="13"
                viewBox="0 0 24 24"
                fill="none"
                stroke="currentColor"
                strokeWidth="2.4"
                strokeLinecap="round"
                strokeLinejoin="round"
              >
                <path d="M12 9v4" />
                <path d="M12 17h.01" />
                <path d="M10.29 3.86 1.82 18a2 2 0 0 0 1.71 3h16.94a2 2 0 0 0 1.71-3L13.71 3.86a2 2 0 0 0-3.42 0Z" />
              </svg>
            </span>
            <div className="modal-title" id="feed-error-modal-title">
              {error.title}
            </div>
          </div>
          <button
            type="button"
            className="btn btn-ghost btn-xs"
            onClick={onDismiss}
            aria-label="Close live feed error dialog"
          >
            ✕
          </button>
        </div>

        <div className="modal-body">
          <p id="feed-error-modal-desc" className="feed-error-msg">
            {error.message}
          </p>

          <div className="feed-error-meta">
            <div className="feed-error-meta-row">
              <span className="feed-error-meta-key">SYMBOL</span>
              <span className="feed-error-meta-val">{error.symbol}</span>
            </div>
            <div className="feed-error-meta-row">
              <span className="feed-error-meta-key">DETAIL</span>
              <span className="feed-error-meta-val">{error.detail}</span>
            </div>
            <div className="feed-error-meta-row">
              <span className="feed-error-meta-key">TIME</span>
              <span className="feed-error-meta-val">
                {formatErrorTime(error.occurredAt, timeZone)}
              </span>
            </div>
          </div>
        </div>

        <div className="modal-footer feed-error-footer">
          <button type="button" className="btn btn-ghost" onClick={onDismiss}>
            Dismiss
          </button>
          <button type="button" className="btn" onClick={onSwitchHistorical}>
            Switch to Historical
          </button>
          <button type="button" className="btn btn-primary" onClick={onReconnect}>
            Reconnect
          </button>
        </div>
      </div>
    </div>
  );
};
