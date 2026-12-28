/* Shared slim connection alert strip helper for `forup` vanilla-JS web apps. */
(function (global) {
  'use strict';

  const DEFAULT_TIME_ZONE = 'America/New_York';

  function formatTime(epochMs, timeZone) {
    const ts = typeof epochMs === 'number' && Number.isFinite(epochMs) ? epochMs : Date.now();
    const tz =
      typeof timeZone === 'string' && timeZone.trim() ? timeZone.trim() : DEFAULT_TIME_ZONE;
    try {
      const parts = new Intl.DateTimeFormat('en-US', {
        timeZone: tz,
        hourCycle: 'h23',
        hour: '2-digit',
        minute: '2-digit',
        second: '2-digit',
        timeZoneName: 'short',
      }).formatToParts(new Date(ts));
      let hour = '00';
      let minute = '00';
      let second = '00';
      let abbr = '';
      for (let i = 0; i < parts.length; i++) {
        const part = parts[i];
        if (part.type === 'hour') hour = part.value === '24' ? '00' : part.value;
        else if (part.type === 'minute') minute = part.value;
        else if (part.type === 'second') second = part.value;
        else if (part.type === 'timeZoneName') abbr = part.value;
      }
      return abbr ? `${hour}:${minute}:${second} ${abbr}` : `${hour}:${minute}:${second}`;
    } catch (_) {
      return `${new Date(ts).toISOString().slice(11, 19)} UTC`;
    }
  }

  function cleanMessage(raw) {
    let msg = String(raw || '').trim();
    msg = msg.replace(/^(Error|TypeError|NetworkError)\s*:\s*/i, '');
    msg = msg.replace(/\s+/g, ' ').trim();
    return msg;
  }

  function classifyError(err, defaultSource, fallbackMessage) {
    let raw = '';
    let status = null;
    if (err && typeof err === 'object') {
      if (typeof err.status === 'number') status = err.status;
      raw = err.message || err.error || '';
    } else if (err !== null && err !== undefined) {
      raw = String(err);
    }

    const text = cleanMessage(raw);
    const lower = text.toLowerCase();

    const isRateLimit =
      status === 429 ||
      /\b429\b/.test(lower) ||
      lower.indexOf('rate limit') !== -1 ||
      lower.indexOf('too many requests') !== -1;

    let source = String(defaultSource || 'GCP').toUpperCase() === 'MASSIVE' ? 'MASSIVE' : 'GCP';
    if (lower.indexOf('massive') !== -1 || lower.indexOf('polygon') !== -1) {
      source = 'MASSIVE';
    } else if (
      lower.indexOf('gcs') !== -1 ||
      lower.indexOf('gcp') !== -1 ||
      lower.indexOf('bigquery') !== -1 ||
      lower.indexOf('parquet') !== -1 ||
      lower.indexOf('bucket') !== -1 ||
      lower.indexOf('storage') !== -1
    ) {
      source = 'GCP';
    }

    const severity = isRateLimit ? 'warn' : 'error';
    const message =
      text ||
      fallbackMessage ||
      (isRateLimit
        ? 'API rate limit reached — retrying automatically'
        : source === 'MASSIVE'
          ? 'Unable to reach Massive API'
          : 'Unable to reach GCP storage');

    return { source: source, severity: severity, message: message };
  }

  function mount(containerOrId, opts) {
    const options = opts || {};
    const el =
      typeof containerOrId === 'string'
        ? document.getElementById(containerOrId)
        : containerOrId;
    if (!el) {
      return {
        show: function () {},
        clear: function () {},
        setRetrying: function () {},
      };
    }

    let activeOnRetry = null;
    let isRetrying = false;
    let retryBtn = null;
    let retryLabel = null;
    let renderSeq = 0;

    function updateRetryVisual(retrying) {
      isRetrying = Boolean(retrying);
      if (!retryBtn || !retryLabel) return;
      retryBtn.disabled = isRetrying;
      retryBtn.classList.toggle('forup-alert-strip__retry--spinning', isRetrying);
      retryLabel.textContent = isRetrying ? 'Retrying…' : 'Retry';
    }

    function clear() {
      renderSeq += 1;
      activeOnRetry = null;
      isRetrying = false;
      retryBtn = null;
      retryLabel = null;
      el.classList.add('hidden');
      el.classList.remove('forup-alert-strip--error', 'forup-alert-strip--warn');
      el.textContent = '';
    }

    function show(config) {
      const cfg = config || {};
      const source = String(cfg.source || 'GCP').toUpperCase() === 'MASSIVE' ? 'MASSIVE' : 'GCP';
      const severity = cfg.severity === 'warn' ? 'warn' : 'error';
      const message = String(cfg.message || 'Connection error');
      const occurredAt = typeof cfg.occurredAt === 'number' ? cfg.occurredAt : Date.now();
      const tz = cfg.timeZone || options.timeZone || DEFAULT_TIME_ZONE;
      renderSeq += 1;
      const mySeq = renderSeq;
      activeOnRetry = typeof cfg.onRetry === 'function' ? cfg.onRetry : null;

      el.classList.remove('hidden', 'forup-alert-strip--error', 'forup-alert-strip--warn');
      el.classList.add('forup-alert-strip', `forup-alert-strip--${severity}`);
      el.setAttribute('role', 'alert');
      el.textContent = '';

      const left = document.createElement('div');
      left.className = 'forup-alert-strip__left';

      const srcEl = document.createElement('span');
      srcEl.className = 'forup-alert-strip__source';
      srcEl.textContent = source;

      const divider = document.createElement('span');
      divider.className = 'forup-alert-strip__divider';
      divider.setAttribute('aria-hidden', 'true');

      const msgEl = document.createElement('span');
      msgEl.className = 'forup-alert-strip__message';
      msgEl.textContent = message;
      msgEl.title = message;

      left.appendChild(srcEl);
      left.appendChild(divider);
      left.appendChild(msgEl);

      const right = document.createElement('div');
      right.className = 'forup-alert-strip__right';

      const timeEl = document.createElement('span');
      timeEl.className = 'forup-alert-strip__time';
      timeEl.textContent = formatTime(occurredAt, tz);
      right.appendChild(timeEl);

      if (activeOnRetry) {
        retryBtn = document.createElement('button');
        retryBtn.type = 'button';
        retryBtn.className = 'forup-alert-strip__retry';

        const icon = document.createElement('span');
        icon.className = 'forup-alert-strip__retry-icon';
        icon.setAttribute('aria-hidden', 'true');
        icon.textContent = '↻';

        retryLabel = document.createElement('span');
        retryLabel.textContent = 'Retry';

        retryBtn.appendChild(icon);
        retryBtn.appendChild(retryLabel);
        retryBtn.addEventListener('click', function () {
          if (isRetrying || !activeOnRetry) return;
          const fn = activeOnRetry;
          updateRetryVisual(true);
          Promise.resolve()
            .then(function () {
              return fn();
            })
            .catch(function () {
              // Caller updates the strip if retry fails
            })
            .finally(function () {
              if (renderSeq === mySeq && retryBtn) updateRetryVisual(false);
            });
        });
        right.appendChild(retryBtn);
      } else {
        retryBtn = null;
        retryLabel = null;
      }

      const dismissBtn = document.createElement('button');
      dismissBtn.type = 'button';
      dismissBtn.className = 'forup-alert-strip__dismiss';
      dismissBtn.setAttribute('aria-label', 'Dismiss alert');
      dismissBtn.textContent = '✕';
      dismissBtn.addEventListener('click', function () {
        clear();
        if (typeof options.onDismiss === 'function') options.onDismiss();
      });
      right.appendChild(dismissBtn);

      el.appendChild(left);
      el.appendChild(right);
      updateRetryVisual(false);
    }

    return {
      show: show,
      clear: clear,
      setRetrying: updateRetryVisual,
    };
  }

  global.ForupAlertStrip = {
    formatTime: formatTime,
    classifyError: classifyError,
    mount: mount,
  };
})(typeof window !== 'undefined' ? window : globalThis);
