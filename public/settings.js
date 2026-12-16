(function () {
  const { api, toast, escapeHtml, typeLabel } = window.BSNJS;
  const $ = (id) => document.getElementById(id);

  // Fields shown for each stream server type: [path inside streamServer, label, placeholder, input type]
  const TYPE_FIELDS = {
    nginx: [
      ['statsUrl', 'Stats URL', 'http://localhost:9999/stat'],
      ['application', 'Application', 'live'],
      ['key', 'Stream key', 'live']
    ],
    irlhosting: [
      ['statsUrl', 'Stats URL', 'http://host:8181/stats'],
      ['publisher', 'Publisher', 'publish/live/feed1']
    ],
    NodeMediaServer: [
      ['statsUrl', 'Stats URL', 'http://localhost:8000/api/streams'],
      ['application', 'Application', 'publish'],
      ['key', 'Stream key', 'live'],
      ['auth.username', 'API username', 'optional'],
      ['auth.password', 'API password', 'optional', 'password']
    ],
    Nimble: [
      ['statsUrl', 'API URL', 'http://nimble:8082'],
      ['id', 'Receiver id', '0.0.0.0:1234'],
      ['application', 'Application', 'live'],
      ['key', 'Stream key', 'srt']
    ],
    SrtLiveServer: [
      ['statsUrl', 'Stats URL', 'http://localhost:8181/stats'],
      ['publisher', 'Publisher', 'publish/live/feed1']
    ],
    mediamtx: [
      ['statsUrl', 'Metrics URL', 'http://localhost:9998/metrics'],
      ['path', 'Path', 'live/feed']
    ],
    streamertools: [
      ['statsUrl', 'Stats URL', 'http://host:8181/stats'],
      ['publisher', 'Publisher', 'publish/live/feed1']
    ]
  };

  let original = null;
  let model = null;
  let saving = false;

  const clone = (v) => JSON.parse(JSON.stringify(v));

  function getPath(obj, path) {
    return path.split('.').reduce((acc, key) => (acc == null ? undefined : acc[key]), obj);
  }

  function setPath(obj, path, value) {
    const keys = path.split('.');
    let cur = obj;
    for (const key of keys.slice(0, -1)) {
      if (cur[key] == null || typeof cur[key] !== 'object') cur[key] = {};
      cur = cur[key];
    }
    cur[keys[keys.length - 1]] = value;
  }

  function resolveType(type) {
    const types = Object.keys(TYPE_FIELDS);
    return types.find((t) => t.toLowerCase() === String(type || '').toLowerCase()) || types[0];
  }

  // ---------------------------------------------------------------- dirty tracking

  function comparable(settings) {
    const copy = clone(settings);
    delete copy.obsScenes;
    delete copy.streamServerTypes;
    return JSON.stringify(copy);
  }

  function updateDirty() {
    const dirty = comparable(model) !== comparable(original);
    const bar = $('savebar');
    bar.hidden = !dirty && !bar.classList.contains('is-error');
    if (dirty && !saving) {
      bar.classList.remove('is-error');
      $('save-status').textContent = 'Unsaved changes';
    }
  }

  // ---------------------------------------------------------------- general fields

  function fillGeneralFields() {
    document.querySelectorAll('#form [data-path]').forEach((el) => {
      const value = getPath(model, el.dataset.path);
      if (el.getAttribute('role') === 'switch') {
        el.setAttribute('aria-checked', String(Boolean(value)));
      } else {
        el.value = value ?? '';
      }
    });

    $('obs-password').placeholder = original.OBS.hasPassword ? 'Unchanged' : 'Not set';
    $('chat-channel').value = model.chat.channel ? `#${model.chat.channel}` : '';
    updatePrefixHint();

    $('obs-scenes').innerHTML = (model.obsScenes || []).map((s) => `<option value="${escapeHtml(s)}"></option>`).join('');
  }

  function updatePrefixHint() {
    const prefix = model.chat.prefix || '!';
    $('prefix-hint').textContent = `e.g. ${prefix}bitrate, ${prefix}ss BRB`;
  }

  function readInput(el) {
    if (el.dataset.type === 'number') {
      return el.value === '' ? '' : Number(el.value);
    }
    return el.value;
  }

  // ---------------------------------------------------------------- stream servers

  function renderServers() {
    const host = $('server-list');
    host.innerHTML = '';

    if (!Array.isArray(model.streamServers)) {
      host.innerHTML = '<div class="empty-note">Your config uses an older server format. Edit config.json directly, or switch to "streamServers".</div>';
      $('add-server').disabled = true;
      return;
    }

    if (!model.streamServers.length) {
      host.innerHTML = '<div class="empty-note">No stream servers yet. Add one to start switching.</div>';
    }

    const template = $('server-template');
    model.streamServers.forEach((entry, index) => {
      const node = template.content.firstElementChild.cloneNode(true);
      node.dataset.index = String(index);
      node.classList.toggle('is-off', entry.enabled === false);

      node.querySelector('[data-f="prio"]').textContent = `P${index + 1}`;
      node.querySelector('[data-k="name"]').value = entry.name || '';
      node.querySelector('[data-k="enabled"]').setAttribute('aria-checked', String(entry.enabled !== false));
      node.querySelector('[data-act="up"]').disabled = index === 0;
      node.querySelector('[data-act="down"]').disabled = index === model.streamServers.length - 1;

      if (index === 0) {
        const tag = document.createElement('span');
        tag.className = 'tag tag-main';
        tag.textContent = 'MAIN';
        node.querySelector('[data-f="prio"]').after(tag);
      }

      renderServerFields(node.querySelector('[data-f="fields"]'), entry);
      host.appendChild(node);
    });
  }

  function renderServerFields(host, entry) {
    const type = resolveType(entry.streamServer?.type);
    const typeOptions = Object.keys(TYPE_FIELDS)
      .map((t) => `<option value="${t}" ${t === type ? 'selected' : ''}>${escapeHtml(typeLabel(t))}</option>`)
      .join('');

    const fields = TYPE_FIELDS[type].map(([key, label, placeholder, inputType]) => `
      <label class="field">
        <span>${escapeHtml(label)}</span>
        <input type="${inputType || 'text'}" data-k="streamServer.${key}" value="${escapeHtml(getPath(entry.streamServer, key) ?? '')}" placeholder="${escapeHtml(placeholder)}" autocomplete="off">
      </label>`).join('');

    host.innerHTML = `
      <label class="field">
        <span>Type</span>
        <select data-k="streamServer.type">${typeOptions}</select>
      </label>
      <label class="field">
        <span>Scene</span>
        <input type="text" list="obs-scenes" data-k="scene" value="${escapeHtml(entry.scene || '')}" placeholder="${escapeHtml(model.switcher.scenes.normal || 'LIVE')}">
      </label>
      ${fields}`;
  }

  function changeServerType(entry, newType) {
    const old = entry.streamServer || {};
    const next = { type: newType };
    // Carry over values for fields the new type also uses.
    for (const [key] of TYPE_FIELDS[newType]) {
      const value = getPath(old, key);
      if (value !== undefined && value !== '') setPath(next, key, value);
    }
    entry.streamServer = next;
  }

  function onServerInput(event) {
    const el = event.target.closest('[data-k]');
    const card = event.target.closest('.srv-edit');
    if (!el || !card || el.getAttribute('role') === 'switch') return;

    const entry = model.streamServers[Number(card.dataset.index)];
    const key = el.dataset.k;

    if (key === 'streamServer.type') {
      changeServerType(entry, el.value);
      renderServerFields(card.querySelector('[data-f="fields"]'), entry);
    } else {
      setPath(entry, key, el.value);
    }
    updateDirty();
  }

  function onServerClick(event) {
    const card = event.target.closest('.srv-edit');
    if (!card) return;
    const index = Number(card.dataset.index);
    const list = model.streamServers;

    const toggle = event.target.closest('[data-k="enabled"]');
    if (toggle) {
      list[index].enabled = list[index].enabled === false;
      toggle.setAttribute('aria-checked', String(list[index].enabled));
      card.classList.toggle('is-off', !list[index].enabled);
      updateDirty();
      return;
    }

    const action = event.target.closest('[data-act]')?.dataset.act;
    if (!action) return;

    if (action === 'up' && index > 0) {
      [list[index - 1], list[index]] = [list[index], list[index - 1]];
    } else if (action === 'down' && index < list.length - 1) {
      [list[index + 1], list[index]] = [list[index], list[index + 1]];
    } else if (action === 'remove') {
      const name = list[index].name || `server ${index + 1}`;
      if (!confirm(`Remove ${name}? This takes effect when you save.`)) return;
      list.splice(index, 1);
    } else {
      return;
    }

    renderServers();
    updateDirty();
  }

  function addServer() {
    if (!Array.isArray(model.streamServers)) return;
    const n = model.streamServers.length + 1;
    model.streamServers.push({
      name: `Server ${n}`,
      streamServer: { type: 'SrtLiveServer', statsUrl: '', publisher: '' },
      scene: model.switcher.scenes.normal || '',
      enabled: true
    });
    renderServers();
    updateDirty();
    const cards = $('server-list').querySelectorAll('.srv-edit');
    const last = cards[cards.length - 1];
    last?.scrollIntoView({ behavior: 'smooth', block: 'center' });
    last?.querySelector('[data-k="name"]').select();
  }

  // ---------------------------------------------------------------- load / save

  function applyLoaded(settings) {
    original = clone(settings);
    model = clone(settings);
    fillGeneralFields();
    renderServers();
    updateDirty();
  }

  async function load() {
    try {
      const settings = await api('GET', '/api/settings');
      applyLoaded(settings);
      $('loading').hidden = true;
      $('form').hidden = false;
    } catch (err) {
      $('loading').textContent = `Couldn't load settings: ${err.message}`;
    }
  }

  async function save() {
    if (saving) return;
    saving = true;
    const bar = $('savebar');
    const btn = $('save');
    btn.disabled = true;
    $('save-status').textContent = 'Saving…';
    bar.classList.remove('is-error');

    const payload = {
      switcher: model.switcher,
      streamServers: Array.isArray(model.streamServers) ? model.streamServers : undefined,
      OBS: {
        addr: model.OBS.addr,
        port: model.OBS.port,
        password: model.OBS.password || undefined,
        'record-when-streaming': model.OBS['record-when-streaming']
      },
      chat: { prefix: model.chat.prefix },
      user: { name: model.user.name, password: model.user.password || undefined },
      web: model.web
    };

    try {
      const res = await api('PUT', '/api/settings', payload);
      applyLoaded(res.settings);
      toast('Settings saved', 'ok');
      (res.notes || []).forEach((note) => toast(note, 'info', 6000));
    } catch (err) {
      bar.hidden = false;
      bar.classList.add('is-error');
      $('save-status').textContent = err.message;
    } finally {
      saving = false;
      btn.disabled = false;
    }
  }

  // ---------------------------------------------------------------- wiring

  $('form').addEventListener('input', (event) => {
    if (event.target.closest('#server-list')) return onServerInput(event);
    const el = event.target.closest('[data-path]');
    if (!el || el.getAttribute('role') === 'switch') return;
    setPath(model, el.dataset.path, readInput(el));
    if (el.dataset.path === 'chat.prefix') updatePrefixHint();
    updateDirty();
  });

  $('form').addEventListener('click', (event) => {
    if (event.target.closest('#server-list')) return onServerClick(event);
    const el = event.target.closest('[role="switch"][data-path]');
    if (!el) return;
    const next = el.getAttribute('aria-checked') !== 'true';
    el.setAttribute('aria-checked', String(next));
    setPath(model, el.dataset.path, next);
    updateDirty();
  });

  $('add-server').addEventListener('click', addServer);
  $('save').addEventListener('click', save);
  $('discard').addEventListener('click', () => {
    applyLoaded(original);
    $('savebar').classList.remove('is-error');
    $('savebar').hidden = true;
  });

  document.addEventListener('keydown', (event) => {
    if ((event.ctrlKey || event.metaKey) && event.key.toLowerCase() === 's') {
      event.preventDefault();
      if (!$('savebar').hidden) save();
    }
  });

  window.addEventListener('beforeunload', (event) => {
    if (model && comparable(model) !== comparable(original)) {
      event.preventDefault();
      event.returnValue = '';
    }
  });

  load();
})();
