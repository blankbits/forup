import React, { useEffect, useRef } from 'react';

interface HelpModalProps {
  onClose: () => void;
}

const HELP_ITEMS = [
  {
    badge: 'Mode',
    title: 'Live vs. Historical',
    description:
      'Live reads exclusively from the Massive API (REST aggregates plus live WebSocket updates during open sessions). Historical reads exclusively from GCS Silver Parquet anchored to the As of date.',
  },
  {
    badge: 'Period',
    title: 'Time Period Presets (td = Trading Days)',
    description:
      'Presets cover Today (Live mode only), 1td, 5td, 20td, 60td (default), 1 Year, and Custom. Today queries the current US Eastern date (empty on weekends, holidays, or before market open); use 1td for the most recent completed session.',
  },
  {
    badge: 'Bar',
    title: 'Bar Size (Auto-Snap & Manual Override)',
    description:
      'Choose 1m, 5m, 15m, 30m, 1h, 1D, or 1W bars. Changing the time period automatically snaps Bar Size to a visually balanced default, and you can override it via the dropdown. Options exceeding the mode range cap are disabled.',
  },
  {
    badge: 'H/L/POC',
    title: 'High, Low & Point of Control Lines',
    description:
      'Optional dashed horizontal lines and right-axis pills marking the highest (#38bdf8 cyan) and lowest (#fb923c orange) traded prices plus the gray Point of Control (#94a3b8) price level with the highest traded volume in the visible window.',
  },
  {
    badge: 'VAP',
    title: 'Volume-at-Price Profile (Optional)',
    description:
      'Off by default. Displays solid gray horizontal bars along the right edge of the price pane showing cumulative volume traded at each price bucket over the visible window. Aligns directly with the POC line.',
  },
  {
    badge: 'Adj',
    title: 'Split-Adjusted Prices & Volume',
    description:
      'Removes artificial price cliffs across stock splits. On by default. Live mode requests Massive adjusted=true aggregates; Historical mode applies point-in-time split factors relative to the charted window end.',
  },
  {
    badge: 'Ext',
    title: 'Extended Hours (Intraday Only)',
    description:
      'Available on intraday bar sizes (1m–1h). Off by default for clean Regular Trading Hours (09:30–16:00 ET). Enable Ext to include pre-market (04:00–09:30 ET) and after-hours (16:00–20:00 ET) bars.',
  },
  {
    badge: 'Nav',
    title: 'Chart Navigation & Readout',
    description:
      'Hover anywhere for exact bar OHLCV and volume in the summary ribbon. Scroll wheel zooms around the cursor; click-drag pans horizontally; double-click or press Esc to reset zoom.',
  },
];

export const HelpModal: React.FC<HelpModalProps> = ({ onClose }) => {
  const closeBtnRef = useRef<HTMLButtonElement | null>(null);

  useEffect(() => {
    const prevFocused = document.activeElement as HTMLElement | null;
    closeBtnRef.current?.focus();
    return () => prevFocused?.focus();
  }, []);

  useEffect(() => {
    const onKeyDown = (e: KeyboardEvent) => {
      if (e.key === 'Escape') {
        e.stopPropagation();
        onClose();
      }
    };
    window.addEventListener('keydown', onKeyDown, true);
    return () => window.removeEventListener('keydown', onKeyDown, true);
  }, [onClose]);

  return (
    <div className="modal-backdrop" onMouseDown={onClose}>
      <div
        className="modal-card help-modal-card"
        onMouseDown={(e) => e.stopPropagation()}
        role="dialog"
        aria-modal="true"
        aria-labelledby="help-modal-title"
      >
        <div className="modal-header">
          <div className="modal-title" id="help-modal-title">
            Price Chart Controls &amp; Shortcuts
          </div>
          <button
            ref={closeBtnRef}
            type="button"
            className="btn btn-ghost btn-xs"
            onClick={onClose}
            aria-label="Close help"
          >
            ✕
          </button>
        </div>

        <div className="modal-body">
          <div className="help-list">
            {HELP_ITEMS.map((item) => (
              <div key={item.badge} className="help-row">
                <span className="help-badge">{item.badge}</span>
                <div className="help-content">
                  <div className="help-item-title">{item.title}</div>
                  <p className="help-item-desc">{item.description}</p>
                </div>
              </div>
            ))}
          </div>
        </div>

        <div className="modal-footer">
          <button type="button" className="btn btn-primary" onClick={onClose}>
            Got it
          </button>
        </div>
      </div>
    </div>
  );
};
