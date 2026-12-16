(function () {
  const { api, toast, escapeHtml, formatKbps, formatDuration, formatClock, typeLabel } = window.BSNJS;

  const WINDOW_MS = 60 * 1000;
  const $ = (id) => document.getElementById(id);

  let state = null;
  let receivedAt = 0;          // local clock when `state` arrived
  let pendingScene = null;     // scene the user just tapped
  let autoSwitchBusy = false;
  const serverEls = new Map(); // serverId -> card element
  let lastScenesHtml = '';
  let lastActivityHtml = '';

  // ---------------------------------------------------------------- chart

  function buildLineSvg(points, opts) {
    const { width: W, height: H, from, to, yMax, thresholds = [], strokeWidth = 2, padTop = 6, padBottom = 2 } = opts;
    if (W <= 0 || H <= 0) return '';

    const x = (t) => ((t - from) / (to - from)) * W;
    const y = (v) => H - padBottom - (Math.min(v, yMax) / yMax) * (H - padTop - padBottom);

    const segments = [];
    let current = [];
    for (const [t, v] of points) {
      if (t < from) continue;
      if (v === null || v === undefined || !Number.isFinite(v)) {
        if (current.length) segments.push(current);
        current = [];
        continue;
      }
      current.push([x(t), y(v)]);
    }
    if (current.length) segments.push(current);

    let areas = '';
    let lines = '';
    for (const seg of segments) {
      const d = seg.map(([px, py], i) => `${i ? 'L' : 'M'}${px.toFixed(1)},${py.toFixed(1)}`).join('');
      const first = seg[0];
      const last = seg[seg.length - 1];
      areas += `<path d="${d}L${last[0].toFixed(1)},${H}L${first[0].toFixed(1)},${H}Z" fill="rgba(74,222,128,0.09)"/>`;
      if (seg.length === 1) {
        lines += `<circle cx="${first[0].toFixed(1)}" cy="${first[1].toFixed(1)}" r="${strokeWidth}" fill="#4ade80"/>`;
      } else {
        lines += `<path d="${d}" fill="none" stroke="#4ade80" stroke-width="${strokeWidth}" stroke-linejoin="round" stroke-linecap="round"/>`;
      }
    }

    const guides = thresholds
      .filter((th) => th.value > 0 && th.value < yMax)
      .map((th) => `<line x1="0" x2="${W}" y1="${y(th.value).toFixed(1)}" y2="${y(th.value).toFixed(1)}" stroke="${th.color}" stroke-width="1.2" stroke-dasharray="5 5" opacity="0.85"/>`)
      .join('');

    return `<svg viewBox="0 0 ${W} ${H}" preserveAspectRatio="none" aria-hidden="true">${areas}${guides}${lines}</svg>`;
  }

  function niceMax(values, floor) {
    const max = Math.max(floor, ...values.filter(Number.isFinite));
    return max * 1.12;
  }

  function renderChart() {
    const host = $('chart');
    if (!state) return;
    const active = getActiveServer();
    const points = active ? active.history : [];
    const to = state.now;
    const from = to - WINDOW_MS;
    const visible = points.filter(([t]) => t >= from).map(([, v]) => v);
    const yMax = niceMax(visible, Math.max(state.triggers.low * 1.4, 1000));

    const svg = buildLineSvg(points, {
      width: host.clientWidth,
      height: host.clientHeight,
      from,
      to,
      yMax,
      thresholds: [
        { value: state.triggers.low, color: '#e6b84a' },
        { value: state.triggers.offline, color: '#fb7185' }
      ]
    });

    const empty = !visible.some(Number.isFinite)
      ? `<div class="chart-empty">${active ? 'No bitrate data yet' : 'No ingest servers configured'}</div>`
      : '';
    host.innerHTML = svg + empty;
  }

  function renderSpark(el, server) {
    const to = state.now;
    const from = to - WINDOW_MS;
    const visible = server.history.filter(([t]) => t >= from).map(([, v]) => v);
    const yMax = niceMax(visible, Math.max(state.triggers.low * 1.4, 1000));
    el.innerHTML = buildLineSvg(server.history, {
      width: el.clientWidth,
      height: el.clientHeight,
      from,
      to,
      yMax,
      strokeWidth: 1.5,
      padTop: 2
    });
  }

  // ---------------------------------------------------------------- helpers

  function getActiveServer() {
    if (!state) return null;
    return state.servers.find((s) => s.serverId === state.activeServerId)
      || state.servers.find((s) => s.serverId === state.mainServerId)
      || null;
  }

  function levelClass(kbps) {
    if (!Number.isFinite(kbps)) return '';
    if (kbps <= state.triggers.offline) return 'is-off';
    if (kbps <= state.triggers.low) return 'is-low';
    return '';
  }

  function serverStatus(server) {
    if (!server.enabled) return { text: 'Disabled', cls: '' };
    if (!server.updatedAt) return { text: 'Waiting for data', cls: '' };
    if (server.kbps === null) return { text: 'No feed', cls: 'is-off' };
    if (server.kbps <= state.triggers.offline) return { text: 'offline', cls: 'is-off' };
    if (server.highRtt) return { text: 'high RTT', cls: 'is-low' };
    if (server.kbps <= state.triggers.low) return { text: 'low', cls: 'is-low' };
    return { text: 'live', cls: '' };
  }

  function sceneRole(name) {
    const { scenes, servers } = state;
    if (name === scenes.low) return 'Low scene';
    if (name === scenes.brb) return 'BRB scene';
    const server = servers.find((s) => s.scene === name);
    if (name === scenes.normal) return 'Live scene';
    if (server) return `${server.name} scene`;
    return 'Scene';
  }

  function streamDurationMs() {
    if (!state || !state.stream.active) return 0;
    const skew = state.now - state.stream.at; // how old the OBS reading was when sent
    return state.stream.durationMs + skew + (Date.now() - receivedAt);
  }

  // ---------------------------------------------------------------- render

  function setPill(el, status) {
    el.classList.remove('is-connected', 'is-connecting', 'is-disconnected');
    el.classList.add(`is-${status}`);
  }

  function renderHeader() {
    const active = getActiveServer();
    $('subtitle').textContent = `${state.switcherName} · ${active ? active.name : 'no ingest'} → OBS`;

    setPill($('pill-obs'), state.obs);
    setPill($('pill-chat'), state.chat);
    $('pill-obs').title = `OBS: ${state.obs}`;
    $('pill-chat').title = `Twitch chat: ${state.chat}`;

    const btn = $('stream-btn');
    const live = state.stream.active;
    btn.disabled = state.obs !== 'connected';
    btn.className = `btn ${live ? 'btn-danger' : 'btn-go'}`;
    btn.innerHTML = live
      ? '<i class="stop-square"></i>Stop stream'
      : '<svg viewBox="0 0 24 24" fill="currentColor" aria-hidden="true"><path d="M7 4.5v15l12-7.5z"/></svg>Start stream';
    btn.title = state.obs === 'connected' ? '' : 'OBS is not connected';
  }

  function renderOnAir() {
    const card = $('onair');
    const badge = $('live-badge');
    const { active, reconnecting } = state.stream;

    card.classList.toggle('is-live', active && !reconnecting);
    card.classList.toggle('is-reconnecting', active && reconnecting);
    badge.className = `live-badge ${active ? (reconnecting ? 'is-reconnecting' : 'is-live') : ''}`;
    badge.querySelector('span').textContent = active ? (reconnecting ? 'RECONNECTING' : 'LIVE') : (state.obs === 'connected' ? 'OFFLINE' : 'OBS DOWN');

    $('onair-scene').textContent = state.programScene || '—';
    renderTimer();

    const toggle = $('as-toggle');
    if (!autoSwitchBusy) toggle.setAttribute('aria-checked', String(state.autoSwitch.enabled));

    const sub = $('as-sub');
    const { normal, low, brb } = state.scenes;
    sub.classList.remove('is-warn');
    if (!state.autoSwitch.enabled) {
      sub.textContent = 'Off · scenes only change manually';
    } else if (state.obs !== 'connected') {
      sub.textContent = 'Waiting for OBS';
      sub.classList.add('is-warn');
    } else if (!state.autoSwitch.engaged) {
      sub.textContent = 'Paused on a manual scene · pick a switcher scene to resume';
      sub.classList.add('is-warn');
    } else if (state.autoSwitch.waitingForStream) {
      sub.textContent = 'Waiting for the stream to start';
    } else {
      sub.textContent = `${normal}, ${low} and ${brb} follow the feed`;
    }
  }

  function renderTimer() {
    const timer = $('timer');
    if (!state) return;
    timer.textContent = formatDuration(streamDurationMs());
    timer.classList.toggle('is-idle', !state.stream.active);
  }

  function renderMetrics() {
    const active = getActiveServer();
    const kbps = active ? active.kbps : null;
    $('big-kbps').textContent = formatKbps(kbps);
    $('big-kbps').parentElement.className = `big ${levelClass(kbps)}`;
    $('big-rtt').textContent = active && Number.isFinite(active.rtt) ? Math.round(active.rtt).toLocaleString('en-US') : '—';
    $('lg-low').textContent = `Low ${formatKbps(state.triggers.low)}`;
    $('lg-off').textContent = `Offline ${formatKbps(state.triggers.offline)}`;
  }

  function createServerCard(server) {
    const el = document.createElement('div');
    el.className = 'card server';
    el.innerHTML = `
      <div class="row-between">
        <div class="srv-name"><span class="prio" data-f="prio"></span><b data-f="name"></b></div>
        <span class="type-badge" data-f="type"></span>
      </div>
      <div class="srv-mid">
        <div class="srv-kbps"><span class="mono num" data-f="kbps"></span><span class="unit">kbps</span></div>
        <div class="spark" data-f="spark"></div>
      </div>
      <div class="srv-foot">
        <span class="status-text" data-f="status"></span>
        <span class="tag tag-main" data-f="main" hidden>MAIN</span>
        <span class="tag tag-inuse" data-f="inuse" hidden>IN USE</span>
        <button class="link-btn" data-f="make-main" type="button">Make main</button>
      </div>`;
    el.querySelector('[data-f="make-main"]').addEventListener('click', () => makeMain(server.serverId));
    return el;
  }

  function renderServers() {
    const host = $('servers');
    const ids = new Set(state.servers.map((s) => s.serverId));

    for (const [id, el] of serverEls) {
      if (!ids.has(id)) {
        el.remove();
        serverEls.delete(id);
      }
    }

    if (!state.servers.length) {
      host.innerHTML = '<div class="empty-note">No stream servers yet. Add one in <a href="/settings">Settings</a>.</div>';
      serverEls.clear();
      return;
    }
    host.querySelector('.empty-note')?.remove();

    state.servers.forEach((server, index) => {
      let el = serverEls.get(server.serverId);
      if (!el) {
        el = createServerCard(server);
        serverEls.set(server.serverId, el);
      }
      if (host.children[index] !== el) host.insertBefore(el, host.children[index] || null);

      const f = (name) => el.querySelector(`[data-f="${name}"]`);
      const isActive = server.serverId === state.activeServerId;
      const isMain = server.serverId === state.mainServerId;
      const status = serverStatus(server);

      el.classList.toggle('is-active', isActive);
      el.classList.toggle('is-disabled', !server.enabled);
      f('prio').textContent = `P${index + 1}`;
      f('name').textContent = server.name;
      f('type').textContent = typeLabel(server.type);
      f('kbps').textContent = formatKbps(server.kbps);

      const parts = [];
      if (Number.isFinite(server.rtt)) parts.push(`RTT ${Math.round(server.rtt)} ms`);
      parts.push(status.text);
      f('status').textContent = parts.join(' · ');
      f('status').className = `status-text ${status.cls}`;

      f('main').hidden = !isMain;
      f('inuse').hidden = !isActive;

      const makeMainBtn = f('make-main');
      makeMainBtn.hidden = isMain || !state.canSetMain;
      makeMainBtn.disabled = !server.enabled;
      makeMainBtn.title = server.enabled ? `Make ${server.name} the main ingest (priority 1)` : 'Enable this server in settings first';

      renderSpark(f('spark'), server);
    });
  }

  function renderScenes() {
    const host = $('scenes');
    let names = state.obsScenes;
    let fromConfig = false;

    if (!names.length) {
      fromConfig = true;
      names = [...new Set([state.scenes.normal, state.scenes.low, state.scenes.brb, ...state.servers.map((s) => s.scene)].filter(Boolean))];
    }

    if (pendingScene && pendingScene === state.programScene) pendingScene = null;
    const disabled = state.obs !== 'connected';

    let html = names.map((name) => {
      const onAir = name === state.programScene;
      const cls = ['scene', onAir ? 'is-onair' : '', name === pendingScene ? 'is-pending' : ''].join(' ');
      return `<button class="${cls}" type="button" data-scene="${escapeHtml(name)}" ${disabled ? 'disabled' : ''} ${onAir ? 'aria-current="true"' : ''}>
        <b>${escapeHtml(name)}</b>
        <small>${onAir ? 'On air' : escapeHtml(sceneRole(name))}</small>
      </button>`;
    }).join('');

    if (!names.length) html = '<div class="empty-note" style="grid-column:1/-1">No scenes yet</div>';
    else if (fromConfig && disabled) html += '<div class="empty-note" style="grid-column:1/-1">OBS is not connected. Showing scenes from config.</div>';

    if (html !== lastScenesHtml) {
      host.innerHTML = html;
      lastScenesHtml = html;
    }
  }

  function renderActivity() {
    const host = $('activity');
    const html = state.activity.length
      ? state.activity.map((item) => `
        <div class="act-item">
          <div class="act-top"><b>${escapeHtml(item.title)}</b><time>${formatClock(item.at)}</time></div>
          ${item.detail ? `<div class="act-detail">${escapeHtml(item.detail)}</div>` : ''}
        </div>`).join('')
      : '<div class="empty-note">Scene changes and stream events show up here.</div>';

    if (html !== lastActivityHtml) {
      host.innerHTML = html;
      lastActivityHtml = html;
    }
  }

  function renderFooter() {
    const n = state.servers.filter((s) => s.enabled).length;
    $('foot-left').textContent = `${n} ingest server${n === 1 ? '' : 's'} · checking every ${formatKbps(state.triggers.msTriggerCheck)} ms`;
    $('foot-right').textContent = `LOW below ${formatKbps(state.triggers.low)} kbps · BRB below ${formatKbps(state.triggers.offline)} kbps`;
  }

  function render() {
    if (!state) return;
    renderHeader();
    renderOnAir();
    renderMetrics();
    renderChart();
    renderServers();
    renderScenes();
    renderActivity();
    renderFooter();
  }

  // ---------------------------------------------------------------- actions

  function confirmDialog({ title, text, okLabel, okClass }) {
    return new Promise((resolve) => {
      const dlg = $('confirm');
      $('confirm-title').textContent = title;
      $('confirm-text').innerHTML = text;
      const ok = $('confirm-ok');
      ok.textContent = okLabel;
      ok.className = `btn ${okClass}`;
      dlg.returnValue = 'cancel';
      dlg.addEventListener('close', () => resolve(dlg.returnValue === 'ok'), { once: true });
      dlg.showModal();
    });
  }

  async function onStreamButton() {
    if (!state) return;
    const live = state.stream.active;

    const confirmed = await confirmDialog(live
      ? {
          title: 'Stop the stream?',
          text: `OBS will stop streaming and viewers will see the stream end. You've been live for <strong>${formatDuration(streamDurationMs())}</strong>.`,
          okLabel: 'Stop stream',
          okClass: 'btn-solid-danger'
        }
      : {
          title: 'Start the stream?',
          text: `OBS will go live on scene <strong>${escapeHtml(state.programScene || 'unknown')}</strong>.`,
          okLabel: 'Start stream',
          okClass: 'btn-solid-go'
        });

    if (!confirmed) return;

    const btn = $('stream-btn');
    btn.disabled = true;
    try {
      await api('POST', '/api/stream', { action: live ? 'stop' : 'start' });
      toast(live ? 'Stream stopped' : 'Stream started', 'ok');
    } catch (err) {
      toast(err.message, 'error');
    } finally {
      btn.disabled = !state || state.obs !== 'connected';
    }
  }

  async function onAutoSwitchToggle() {
    if (!state || autoSwitchBusy) return;
    const toggle = $('as-toggle');
    const next = toggle.getAttribute('aria-checked') !== 'true';
    autoSwitchBusy = true;
    toggle.setAttribute('aria-checked', String(next));
    try {
      await api('POST', '/api/autoswitch', { enabled: next });
    } catch (err) {
      toggle.setAttribute('aria-checked', String(!next));
      toast(err.message, 'error');
    } finally {
      autoSwitchBusy = false;
    }
  }

  async function onSceneClick(event) {
    const btn = event.target.closest('[data-scene]');
    if (!btn || btn.disabled) return;
    const sceneName = btn.dataset.scene;
    if (sceneName === state.programScene) return;

    pendingScene = sceneName;
    lastScenesHtml = '';
    renderScenes();
    try {
      await api('POST', '/api/scene', { sceneName });
    } catch (err) {
      pendingScene = null;
      lastScenesHtml = '';
      renderScenes();
      toast(err.message, 'error');
    }
  }

  async function makeMain(serverId) {
    const server = state && state.servers.find((s) => s.serverId === serverId);
    if (!server) return;
    try {
      await api('POST', '/api/main-ingest', { serverId });
      toast(`${server.name} is now the main ingest`, 'ok');
    } catch (err) {
      toast(err.message, 'error');
    }
  }

  // ---------------------------------------------------------------- live data

  function connect() {
    const es = new EventSource('/api/events');
    let staleTimer = null;

    es.onmessage = (event) => {
      try {
        state = JSON.parse(event.data);
      } catch {
        return;
      }
      receivedAt = Date.now();
      clearTimeout(staleTimer);
      $('page').classList.remove('is-stale');
      render();
    };

    es.onerror = () => {
      clearTimeout(staleTimer);
      staleTimer = setTimeout(() => $('page').classList.add('is-stale'), 2500);
      if (es.readyState === EventSource.CLOSED) {
        // Usually an auth failure: reload so the browser asks for credentials again.
        setTimeout(() => location.reload(), 3000);
      }
    };
  }

  $('stream-btn').addEventListener('click', onStreamButton);
  $('as-toggle').addEventListener('click', onAutoSwitchToggle);
  $('scenes').addEventListener('click', onSceneClick);
  setInterval(renderTimer, 1000);

  let resizeFrame = 0;
  new ResizeObserver(() => {
    cancelAnimationFrame(resizeFrame);
    resizeFrame = requestAnimationFrame(() => {
      if (!state) return;
      renderChart();
      renderServers();
    });
  }).observe(document.body);

  connect();
})();
