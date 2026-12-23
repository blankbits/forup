import React, { useEffect, useState } from 'react';

function getShortTimeZone(timeZone?: string): string {
  try {
    const parts = new Intl.DateTimeFormat(undefined, {
      timeZone,
      timeZoneName: 'short',
    }).formatToParts(new Date());
    return parts.find((p) => p.type === 'timeZoneName')?.value ?? '';
  } catch {
    return '';
  }
}

function formatClock(date: Date): string {
  const hh = String(date.getHours()).padStart(2, '0');
  const mm = String(date.getMinutes()).padStart(2, '0');
  const ss = String(date.getSeconds()).padStart(2, '0');
  return `${hh}:${mm}:${ss}`;
}

const SHORT_TZ = getShortTimeZone();

const NYC_TIME_FORMATTER = new Intl.DateTimeFormat('en-US', {
  timeZone: 'America/New_York',
  hourCycle: 'h23',
  hour: '2-digit',
  minute: '2-digit',
  second: '2-digit',
  timeZoneName: 'short',
});

const NYC_TITLE_FORMATTER = new Intl.DateTimeFormat(undefined, {
  timeZone: 'America/New_York',
  weekday: 'short',
  year: 'numeric',
  month: 'short',
  day: 'numeric',
  hour: '2-digit',
  minute: '2-digit',
  second: '2-digit',
  timeZoneName: 'short',
});

const LOCAL_TITLE_FORMATTER = new Intl.DateTimeFormat(undefined, {
  weekday: 'short',
  year: 'numeric',
  month: 'short',
  day: 'numeric',
  hour: '2-digit',
  minute: '2-digit',
  second: '2-digit',
  timeZoneName: 'short',
});

function formatNycClock(date: Date): string {
  const parts = NYC_TIME_FORMATTER.formatToParts(date);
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

/**
 * Isolated live clock component (NYC + Local) so ticking updates never re-render App or price ladders.
 */
export const TopBarClock: React.FC = () => {
  const [now, setNow] = useState<Date>(() => new Date());

  useEffect(() => {
    const timer = window.setInterval(() => {
      setNow(new Date());
    }, 500);
    return () => window.clearInterval(timer);
  }, []);

  const nycLabel = formatNycClock(now);
  const nycTitle = NYC_TITLE_FORMATTER.format(now);
  const localLabel = SHORT_TZ ? `${formatClock(now)} ${SHORT_TZ}` : formatClock(now);
  const localTitle = LOCAL_TITLE_FORMATTER.format(now);

  return (
    <div className="top-clocks">
      <div className="top-clock top-clock-nyc" aria-label="New York time" title={nycTitle}>
        <span className="top-clock-tag">NYC</span>
        <span>{nycLabel}</span>
      </div>
      <div className="top-clock" aria-label="Local time" title={localTitle}>
        <span className="top-clock-tag">LOCAL</span>
        <span>{localLabel}</span>
      </div>
    </div>
  );
};
