import React, { useEffect, useRef, useState } from 'react';
import {
  DEFAULT_TIME_ZONE,
  isValidTimeZone,
  TIME_ZONE_OPTIONS,
} from '../engine/priceUtils';

interface TopBarClockProps {
  timeZone: string;
  onChangeTimeZone: (tz: string) => void;
}

const clockFormatters = new Map<string, Intl.DateTimeFormat>();
const tzAbbrFormatters = new Map<string, Intl.DateTimeFormat>();
const titleFormatters = new Map<string, Intl.DateTimeFormat>();

function getClockFormatter(timeZone: string): Intl.DateTimeFormat {
  let fmt = clockFormatters.get(timeZone);
  if (!fmt) {
    fmt = new Intl.DateTimeFormat('en-US', {
      timeZone,
      hourCycle: 'h23',
      hour: '2-digit',
      minute: '2-digit',
      second: '2-digit',
      timeZoneName: 'short',
    });
    clockFormatters.set(timeZone, fmt);
  }
  return fmt;
}

function getTzAbbrFormatter(timeZone: string): Intl.DateTimeFormat {
  let fmt = tzAbbrFormatters.get(timeZone);
  if (!fmt) {
    fmt = new Intl.DateTimeFormat('en-US', {
      timeZone,
      timeZoneName: 'short',
    });
    tzAbbrFormatters.set(timeZone, fmt);
  }
  return fmt;
}

function getTitleFormatter(timeZone: string): Intl.DateTimeFormat {
  let fmt = titleFormatters.get(timeZone);
  if (!fmt) {
    fmt = new Intl.DateTimeFormat(undefined, {
      timeZone,
      weekday: 'short',
      year: 'numeric',
      month: 'short',
      day: 'numeric',
      hour: '2-digit',
      minute: '2-digit',
      second: '2-digit',
      timeZoneName: 'short',
    });
    titleFormatters.set(timeZone, fmt);
  }
  return fmt;
}

function formatClockInZone(date: Date, timeZone: string): string {
  const parts = getClockFormatter(timeZone).formatToParts(date);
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
  const timeStr = `${hour}:${minute}:${second}`;
  return tz ? `${timeStr} ${tz}` : timeStr;
}

function getTzAbbr(date: Date, timeZone: string): string {
  try {
    const parts = getTzAbbrFormatter(timeZone).formatToParts(date);
    return parts.find((p) => p.type === 'timeZoneName')?.value ?? '';
  } catch {
    return '';
  }
}

const MENU_WIDTH = 184;

/**
 * Isolated single clock & time zone dropdown so ticking updates never re-render App or ladders.
 */
export const TopBarClock: React.FC<TopBarClockProps> = ({
  timeZone,
  onChangeTimeZone,
}) => {
  const safeTz = isValidTimeZone(timeZone) ? timeZone : DEFAULT_TIME_ZONE;
  const [now, setNow] = useState<Date>(() => new Date());
  const [open, setOpen] = useState(false);
  const [menuPos, setMenuPos] = useState<{ top: number; left: number }>({ top: 44, left: 12 });
  const btnRef = useRef<HTMLButtonElement | null>(null);
  const menuRef = useRef<HTMLDivElement | null>(null);

  useEffect(() => {
    const timer = window.setInterval(() => {
      setNow(new Date());
    }, 500);
    return () => window.clearInterval(timer);
  }, []);

  useEffect(() => {
    if (!open) return;

    const updatePosition = () => {
      const btn = btnRef.current;
      if (!btn) return;
      const rect = btn.getBoundingClientRect();
      const maxLeft = Math.max(8, window.innerWidth - MENU_WIDTH - 8);
      setMenuPos({
        top: Math.round(rect.bottom + 5),
        left: Math.round(Math.min(Math.max(8, rect.left), maxLeft)),
      });
    };

    const handlePointerDown = (e: PointerEvent) => {
      const target = e.target as Node | null;
      if (
        target &&
        (btnRef.current?.contains(target) || menuRef.current?.contains(target))
      ) {
        return;
      }
      setOpen(false);
    };

    const handleKeyDown = (e: KeyboardEvent) => {
      if (e.key === 'Escape') {
        setOpen(false);
        btnRef.current?.focus();
      }
    };

    const handleResize = () => setOpen(false);

    updatePosition();
    document.addEventListener('pointerdown', handlePointerDown);
    document.addEventListener('keydown', handleKeyDown);
    window.addEventListener('resize', handleResize);
    return () => {
      document.removeEventListener('pointerdown', handlePointerDown);
      document.removeEventListener('keydown', handleKeyDown);
      window.removeEventListener('resize', handleResize);
    };
  }, [open]);

  const clockLabel = formatClockInZone(now, safeTz);
  const fullTitle = `${getTitleFormatter(safeTz).format(now)} — Click to change time zone`;

  return (
    <>
      <button
        ref={btnRef}
        type="button"
        className={`top-clock top-clock-btn ${open ? 'open' : ''}`}
        aria-haspopup="listbox"
        aria-expanded={open}
        aria-label="Time zone clock"
        title={fullTitle}
        onClick={() => {
          if (!open && btnRef.current) {
            const rect = btnRef.current.getBoundingClientRect();
            const maxLeft = Math.max(8, window.innerWidth - MENU_WIDTH - 8);
            setMenuPos({
              top: Math.round(rect.bottom + 5),
              left: Math.round(Math.min(Math.max(8, rect.left), maxLeft)),
            });
          }
          setOpen((v) => !v);
        }}
      >
        <span>{clockLabel}</span>
        <span className="top-clock-caret" aria-hidden="true">
          ▾
        </span>
      </button>

      {open && (
        <div
          ref={menuRef}
          className="tz-menu"
          role="listbox"
          aria-label="Select time zone"
          style={{ top: menuPos.top, left: menuPos.left, width: MENU_WIDTH }}
        >
          {TIME_ZONE_OPTIONS.map((opt) => {
            const active = opt.value === safeTz;
            return (
              <button
                key={opt.value}
                type="button"
                role="option"
                aria-selected={active}
                className={`tz-option ${active ? 'active' : ''}`}
                onClick={() => {
                  onChangeTimeZone(opt.value);
                  setOpen(false);
                }}
              >
                <span>{opt.label}</span>
                <span className="tz-option-abbr">{getTzAbbr(now, opt.value)}</span>
              </button>
            );
          })}
        </div>
      )}
    </>
  );
};
