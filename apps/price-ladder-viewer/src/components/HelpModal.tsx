import React from 'react';

interface HelpModalProps {
  onClose: () => void;
}

const COLUMN_DEFS = [
  {
    badge: 'Trd',
    title: 'TRD B / TRD A — Inside Trade Prints',
    description:
      'Recent executed trade volume at each price level split by aggressor side: TRD B shows prints hitting the bid, and TRD A shows prints lifting the ask.',
  },
  {
    badge: 'VAP',
    title: 'VAP / LTQ — Volume-at-Price & Last Traded Quantity',
    description:
      'Horizontal volume profile histogram per price row. Green bars show buy-aggressor volume, red bars show sell-aggressor volume, and the pill badge shows the Last Traded Quantity (LTQ).',
  },
  {
    badge: 'Trail',
    title: 'Touched BBO Trail',
    description:
      'Fading memory of recently visited best bid/offer sizes as the inside market shifts. Especially helpful on Level 1 NBBO feeds to visualize recent liquidity footprints.',
  },
  {
    badge: 'Tape',
    title: 'Time & Sales',
    description:
      'Collapsible bottom panel retaining the 100 most recent prints with TIME, PRICE, QTY, VAP (running total volume traded at that price), aggressor color (green buy / red sell), and VENUE code (e.g. XNAS, ARCA, NYSE, TRF). Drag the top handle to resize (double-click to reset). Shown by default; click Reset to restore defaults.',
  },
  {
    badge: 'M',
    title: 'Markers Column & Navigation',
    description:
      'H = Session High, L = Session Low, VW = Session VWAP, O = Session Open (shown when full-session data is available). Hovering displays the tick offset from the inside midpoint. Double-click or middle-click the canvas, double-tap or 2-finger tap on touch screens, or press Space to recenter. Scroll with a 1-finger drag, vertical drag, or mouse wheel.',
  },
  {
    badge: 'Mode',
    title: 'Live vs. Historical Playback',
    description:
      'Switch between Live market feeds and Historical replay using the top-bar mode picker. In Historical mode, start date/time, Play/Pause, and .1X to 10X speed controls appear directly to the right of the mode picker and drive all side-by-side ladders in sync. Ladders without data for the selected time are grayed out.',
  },
];

export const HelpModal: React.FC<HelpModalProps> = ({ onClose }) => {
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
