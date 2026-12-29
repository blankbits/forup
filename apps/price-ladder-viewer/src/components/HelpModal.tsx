import React, { useEffect, useRef } from 'react';

interface HelpModalProps {
  onClose: () => void;
}

const COLUMN_DEFS = [
  {
    badge: 'VAP',
    title: 'VAP — Session Volume-at-Price',
    description:
      'Exact tick-level cumulative volume traded at each price level for the current session, drawn as horizontally stacked green (aggressive buy) and red (aggressive sell) ratio bars. Buy/sell classification uses Lee-Ready quote + midpoint against live NBBO on streaming updates and causal 1-second NBBO snapshots in Historical mode (nanosecond trades paired against 1s-bucketed quotes can lag inside a fast second); Live session backfill uses the sequential tick rule.',
  },
  {
    badge: 'Tape',
    title: 'Time & Sales',
    description:
      'Collapsible bottom panel retaining the 100 most recent prints with TIME, PRICE, QTY, VAP (running total volume traded at that price), aggressor color (green buy / red sell / neutral white), VENUE code (e.g. XNAS, ARCA, NYSE, TRF), and COND execution flag. Drag the top handle to resize (double-click to reset). Shown by default; click Reset to restore layout defaults.',
  },
  {
    badge: 'COND',
    title: 'Trade Execution Condition Flags',
    description:
      'Blank = regular lit round-lot / electronic trade. ISO (cyan) = intermarket sweep hitting NBBO. BLK / QCT / CRS (amber, tinted row) = institutional block, contingent, or cross trade. PRP / AVG / DER / VAR / LATE / SETT (dimmed gray) = off-NBBO, delayed, benchmark, or non-standard settlement print. EXT (violet) = extended hours (Form T). OPEN / CLS / REOP (indigo) = auction print. ODD / DRK (muted) = odd lot or off-exchange TRF print. Also ready for futures tags (EFRP, TAS, IMP, SPRD, FLR). Hover any tag for full SIP/exchange details.',
  },
  {
    badge: 'M',
    title: 'Markers Column & Navigation',
    description:
      'H = Session High, L = Session Low, O = Session Open (shown when full-session data is available). Hovering displays the tick offset from the inside midpoint. Double-click or middle-click the canvas, double-tap or 2-finger tap on touch screens, or press Space to recenter. Scroll with a 1-finger drag, vertical drag, or mouse wheel.',
  },
  {
    badge: 'Mode',
    title: 'Live vs. Historical Playback',
    description:
      'Switch between Live market feeds and Historical replay using the top-bar mode picker. In Historical mode (US Equities only), start date/time, Play/Pause, and .1X to 10X speed controls appear in the top bar and drive all side-by-side ladders in sync. Ladders without data for the selected time are grayed out with the reason shown.',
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
        e.preventDefault();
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
            Price Ladder Columns &amp; Shortcuts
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
            {COLUMN_DEFS.map((item) => (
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
