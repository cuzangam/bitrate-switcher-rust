// Shared helpers for the BSNJS dashboard pages.
(function () {
  async function api(method, url, body) {
    const res = await fetch(url, {
      method,
      headers: {
        'Content-Type': 'application/json',
        'X-BSNJS': '1'
      },
      credentials: 'same-origin',
      body: body === undefined ? undefined : JSON.stringify(body)
    });

    let data = null;
    try {
      data = await res.json();
    } catch {
      data = null;
    }

    if (!res.ok) {
      throw new Error((data && data.error) || `Request failed (${res.status})`);
    }
    return data;
  }

  function toast(message, kind = 'info', ms = 3200) {
    let host = document.getElementById('toasts');
    if (!host) {
      host = document.createElement('div');
      host.id = 'toasts';
      host.className = 'toasts';
      host.setAttribute('role', 'status');
      host.setAttribute('aria-live', 'polite');
      document.body.appendChild(host);
    }
    const el = document.createElement('div');
    el.className = `toast ${kind === 'error' ? 'is-error' : kind === 'ok' ? 'is-ok' : ''}`;
    el.textContent = message;
    host.appendChild(el);
    setTimeout(() => el.remove(), ms);
  }

  function escapeHtml(value) {
    return String(value ?? '').replace(/[&<>"']/g, (c) => ({
      '&': '&amp;', '<': '&lt;', '>': '&gt;', '"': '&quot;', "'": '&#39;'
    }[c]));
  }

  function formatKbps(kbps) {
    return Number.isFinite(kbps) ? Math.round(kbps).toLocaleString('en-US') : '—';
  }

  function formatDuration(ms) {
    const total = Math.max(0, Math.floor(ms / 1000));
    const h = Math.floor(total / 3600);
    const m = Math.floor((total % 3600) / 60);
    const s = total % 60;
    return `${h}:${String(m).padStart(2, '0')}:${String(s).padStart(2, '0')}`;
  }

  function formatClock(ts) {
    const d = new Date(ts);
    return [d.getHours(), d.getMinutes(), d.getSeconds()].map((n) => String(n).padStart(2, '0')).join(':');
  }

  const TYPE_LABELS = {
    nginx: 'NGINX RTMP',
    irlhosting: 'IRLHosting',
    nodemediaserver: 'Node Media Server',
    nimble: 'Nimble',
    srtliveserver: 'SRT Live Server',
    mediamtx: 'MediaMTX',
    streamertools: 'StreamerTools'
  };

  function typeLabel(type) {
    return TYPE_LABELS[String(type || '').toLowerCase()] || String(type || 'Unknown');
  }

  window.BSNJS = { api, toast, escapeHtml, formatKbps, formatDuration, formatClock, typeLabel };
})();
