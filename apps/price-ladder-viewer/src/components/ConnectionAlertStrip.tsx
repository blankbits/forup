import React from 'react';
import { formatAlertTime, type ConnectionAlert } from 'forup-node-lake/browser';

interface ConnectionAlertStripProps {
  alert: ConnectionAlert | null;
  timeZone: string;
  retrying?: boolean;
  onRetry?: () => void;
  onDismiss: () => void;
}

export const ConnectionAlertStrip: React.FC<ConnectionAlertStripProps> = ({
  alert,
  timeZone,
  retrying = false,
  onRetry,
  onDismiss,
}) => {
  if (!alert) return null;

  return (
    <div
      className={`forup-alert-strip forup-alert-strip--${alert.severity}`}
      role="alert"
      aria-live="polite"
    >
      <div className="forup-alert-strip__left">
        <span className="forup-alert-strip__source">{alert.source}</span>
        <span className="forup-alert-strip__divider" aria-hidden="true" />
        <span className="forup-alert-strip__message" title={alert.message}>
          {alert.message}
        </span>
      </div>

      <div className="forup-alert-strip__right">
        <span className="forup-alert-strip__time">
          {formatAlertTime(alert.occurredAt, timeZone)}
        </span>
        {onRetry && (
          <button
            type="button"
            className={`forup-alert-strip__retry ${
              retrying ? 'forup-alert-strip__retry--spinning' : ''
            }`}
            onClick={onRetry}
            disabled={retrying}
          >
            <span className="forup-alert-strip__retry-icon" aria-hidden="true">
              ↻
            </span>
            <span>{retrying ? 'Retrying…' : 'Retry'}</span>
          </button>
        )}
        <button
          type="button"
          className="forup-alert-strip__dismiss"
          onClick={onDismiss}
          aria-label="Dismiss alert"
        >
          ✕
        </button>
      </div>
    </div>
  );
};
