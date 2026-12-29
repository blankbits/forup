import React, { useCallback, useEffect, useRef, useState } from 'react';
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

interface TimeZoneMenuProps {
  timeZone: string;
  referenceDate: Date;
  menuPos: { top: number; left: number };
  menuRef: React.RefObject<HTMLDivElement | null>;
  onSelect: (tz: string) => void;
}

const TimeZoneMenu: React.FC<TimeZoneMenuProps> = ({
  timeZone,
  referenceDate,
  menuPos,
  menuRef,
  onSelect,
}) => (
  <div
    ref={menuRef}
    className="tz-menu"
    role="listbox"
    aria-label="Select time zone"
    style={{ top: menuPos.top, left: menuPos.left, width: MENU_WIDTH }}
  >
    {TIME_ZONE_OPTIONS.map((opt) => {
      const active = opt.value === timeZone;
      return (
        <button
          key={opt.value}
          type="button"
          role="option"
          aria-selected={active}
          className={`tz-option ${active ? 'active' : ''}`}
          onClick={() => onSelect(opt.value)}
        >
          <span>{opt.label}</span>
          <span className="tz-option-abbr">{getTzAbbr(referenceDate, opt.value)}</span>
        </button>
      );
    })}
  </div>
);

function useTimeZoneMenu(btnRef: React.RefObject<HTMLButtonElement | null>) {
  const [open, setOpen] = useState(false);
  const [menuPos, setMenuPos] = useState<{ top: number; left: number }>({ top: 44, left: 12 });
  const menuRef = useRef<HTMLDivElement | null>(null);

  const computePos = useCallback(() => {
    const btn = btnRef.current;
    if (!btn) return;
    const rect = btn.getBoundingClientRect();
    const maxLeft = Math.max(8, window.innerWidth - MENU_WIDTH - 8);
    setMenuPos({
      top: Math.round(rect.bottom + 5),
      left: Math.round(Math.min(Math.max(8, rect.left), maxLeft)),
    });
  }, [btnRef]);

  useEffect(() => {
    if (!open) return;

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

    const handleResize = () => setOpen(false);

    computePos();
    document.addEventListener('pointerdown', handlePointerDown);
    document.addEventListener('keydown', handleKeyDown);
    window.addEventListener('resize', handleResize);
    return () => {
      document.removeEventListener('pointerdown', handlePointerDown);
      document.removeEventListener('keydown', handleKeyDown);
      window.removeEventListener('resize', handleResize);
    };
  }, [open, btnRef, computePos]);

  const toggle = () => {
    if (!open) computePos();
    setOpen((v) => !v);
  };

  return { open, setOpen, menuPos, menuRef, toggle };
}

interface TimeZonePickerButtonProps {
  timeZone: string;
  onChangeTimeZone: (tz: string) => void;
  referenceEpochMs?: number;
  className?: string;
  ariaLabel?: string;
}

/**
 * Compact DST-aware timezone dropdown button for embedding inside the historical time picker.
 */
export const TimeZonePickerButton: React.FC<TimeZonePickerButtonProps> = ({
  timeZone,
  onChangeTimeZone,
  referenceEpochMs,
  className = '',
  ariaLabel = 'Historical time zone',
}) => {
  const safeTz = isValidTimeZone(timeZone) ? timeZone : DEFAULT_TIME_ZONE;
  const btnRef = useRef<HTMLButtonElement | null>(null);
  const { open, setOpen, menuPos, menuRef, toggle } = useTimeZoneMenu(btnRef);

  const refDate =
    referenceEpochMs !== undefined && Number.isFinite(referenceEpochMs) && referenceEpochMs > 0
      ? new Date(referenceEpochMs)
      : new Date();
  const tzAbbr = getTzAbbr(refDate, safeTz) || safeTz;

  return (
    <>
      <button
        ref={btnRef}
        type="button"
        className={`historical-tz-btn ${open ? 'open' : ''} ${className}`.trim()}
        aria-haspopup="listbox"
        aria-expanded={open}
        aria-label={ariaLabel}
        title={`${safeTz} (${tzAbbr}) — Click to change time zone`}
        onClick={toggle}
      >
        <span>{tzAbbr}</span>
        <span className="top-clock-caret" aria-hidden="true">
          ▾
        </span>
      </button>

      {open && (
        <TimeZoneMenu
          timeZone={safeTz}
          referenceDate={refDate}
          menuPos={menuPos}
          menuRef={menuRef}
          onSelect={(tz) => {
            onChangeTimeZone(tz);
            setOpen(false);
          }}
        />
      )}
    </>
  );
};

/**
 * Isolated single clock & time zone dropdown so ticking updates never re-render App or ladders.
 */
export const TopBarClock: React.FC<TopBarClockProps> = ({
  timeZone,
  onChangeTimeZone,
}) => {
  const safeTz = isValidTimeZone(timeZone) ? timeZone : DEFAULT_TIME_ZONE;
  const [now, setNow] = useState<Date>(() => new Date());
  const btnRef = useRef<HTMLButtonElement | null>(null);
  const { open, setOpen, menuPos, menuRef, toggle } = useTimeZoneMenu(btnRef);

  useEffect(() => {
    const timer = window.setInterval(() => {
      setNow(new Date());
    }, 500);
    return () => window.clearInterval(timer);
  }, []);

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
        onClick={toggle}
      >
        <span>{clockLabel}</span>
        <span className="top-clock-caret" aria-hidden="true">
          ▾
        </span>
      </button>

      {open && (
        <TimeZoneMenu
          timeZone={safeTz}
          referenceDate={now}
          menuPos={menuPos}
          menuRef={menuRef}
          onSelect={(tz) => {
            onChangeTimeZone(tz);
            setOpen(false);
          }}
        />
      )}
    </>
  );
};
