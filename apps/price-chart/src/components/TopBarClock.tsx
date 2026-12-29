import React, { useCallback, useEffect, useRef, useState } from 'react';
import {
  DEFAULT_TIME_ZONE,
  isValidTimeZone,
  TIME_ZONE_OPTIONS,
} from '../engine/chartMath';

interface TopBarClockProps {
  timeZone: string;
  onChangeTimeZone: (tz: string) => void;
}

const clockFormatters = new Map<string, Intl.DateTimeFormat>();
const tzAbbrFormatters = new Map<string, Intl.DateTimeFormat>();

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

function getTzAbbr(date: Date, timeZone: string): string {
  try {
    let fmt = tzAbbrFormatters.get(timeZone);
    if (!fmt) {
      fmt = new Intl.DateTimeFormat('en-US', {
        timeZone,
        timeZoneName: 'short',
      });
      tzAbbrFormatters.set(timeZone, fmt);
    }
    return fmt.formatToParts(date).find((p) => p.type === 'timeZoneName')?.value ?? '';
  } catch {
    return '';
  }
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
  return tz ? `${hour}:${minute}:${second} ${tz}` : `${hour}:${minute}:${second}`;
}

const MENU_WIDTH = 184;

export const TopBarClock: React.FC<TopBarClockProps> = ({ timeZone, onChangeTimeZone }) => {
  const safeTz = isValidTimeZone(timeZone) ? timeZone : DEFAULT_TIME_ZONE;
  const [now, setNow] = useState<Date>(() => new Date());
  const [open, setOpen] = useState(false);
  const [menuPos, setMenuPos] = useState<{ top: number; left: number }>({ top: 44, left: 12 });
  const btnRef = useRef<HTMLButtonElement | null>(null);
  const menuRef = useRef<HTMLDivElement | null>(null);

  useEffect(() => {
    const timer = window.setInterval(() => setNow(new Date()), 1000);
    return () => window.clearInterval(timer);
  }, []);

  const computePos = useCallback(() => {
    const btn = btnRef.current;
    if (!btn) return;
    const rect = btn.getBoundingClientRect();
    const maxLeft = Math.max(8, window.innerWidth - MENU_WIDTH - 8);
    setMenuPos({
      top: Math.round(rect.bottom + 5),
      left: Math.round(Math.min(Math.max(8, rect.left), maxLeft)),
    });
  }, []);

  useEffect(() => {
    if (!open) return;
    const onPointerDown = (e: PointerEvent) => {
      const target = e.target as Node | null;
      if (target && (btnRef.current?.contains(target) || menuRef.current?.contains(target))) return;
      setOpen(false);
    };
    const onKeyDown = (e: KeyboardEvent) => {
      if (e.key === 'Escape') {
        e.stopPropagation();
        setOpen(false);
        btnRef.current?.focus();
        return;
      }
      if (e.key === 'ArrowDown' || e.key === 'ArrowUp') {
        const items = Array.from(
          menuRef.current?.querySelectorAll<HTMLButtonElement>('[role="option"]') ?? []
        );
        if (items.length === 0) return;
        e.preventDefault();
        const curIdx = items.indexOf(document.activeElement as HTMLButtonElement);
        const nextIdx =
          e.key === 'ArrowDown'
            ? (curIdx + 1) % items.length
            : curIdx <= 0
              ? items.length - 1
              : curIdx - 1;
        items[nextIdx]?.focus();
      }
    };
    const onResize = () => setOpen(false);
    computePos();
    document.addEventListener('pointerdown', onPointerDown);
    document.addEventListener('keydown', onKeyDown, true);
    window.addEventListener('resize', onResize);
    return () => {
      document.removeEventListener('pointerdown', onPointerDown);
      document.removeEventListener('keydown', onKeyDown, true);
      window.removeEventListener('resize', onResize);
    };
  }, [open, computePos]);

  return (
    <>
      <button
        ref={btnRef}
        type="button"
        className={`top-clock top-clock-btn ${open ? 'open' : ''}`}
        aria-haspopup="listbox"
        aria-expanded={open}
        aria-label="Time zone clock"
        title={`${safeTz} — Click to change time zone`}
        onClick={() => {
          if (!open) computePos();
          setOpen((v) => !v);
        }}
      >
        <span>{formatClockInZone(now, safeTz)}</span>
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
