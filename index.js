const { OBSWebSocket } = require('obs-websocket-js');
const obs = new OBSWebSocket();

const chalk = require('chalk').default
const tmi = require('tmi.js');
const WebSocket = require('ws');
const express = require('express');

const path = require("path");
const fs = require('fs');
const http = require('http');
const https = require('https');
const xml2js = require('xml2js');

const app = express();
const ENABLE_CLOUDFLARE_API = String(process.env.BSNJS_ENABLE_CLOUDFLARE_API || 'false').toLowerCase() === 'true';
const BSNJS_API_PORT = Number(process.env.BSNJS_API_PORT || 8099);
let cloudflareApiStarted = false;

let switcher = true
let obsState = "disconnected"
let lastAutoScene
let streamIsActive = false;
let isBitrateCheckRunning = false;
let switcherCheckTimeout = null;
let chatClient = null;
let chatAccessTokenInUse = null;
let chatReconnectTimeout = null;
let pubSubSocket = null;
let pubSubPingInterval = null;
let pubSubReconnectTimeout = null;
let obsListenersBound = false;
const recentCommandEvents = new Map();
const recentRaidSignalEvents = new Map();
let pendingRaidStopTimeout = null;
let pendingRaidTarget = null;
let activeServerKey = null;
const latestServerBitrates = new Map();
const mediamtxState = new Map();

// ---------------- DASHBOARD STATE ----------------
const crypto = require('crypto');
const CONFIG_PATH = path.join(__dirname, 'config.json');
let appConfig = null;
let autoSwitchEnabled = true;          // user-controlled master toggle (persisted as switcher.enabled)
let programScene = null;               // current OBS program scene, as reported by OBS
let obsSceneList = [];                 // scene names in OBS order
let streamStatusCache = { active: false, reconnecting: false, durationMs: 0, at: 0 };
const serverHistory = new Map();       // serverId -> [{ t, kbps }]
const latestServerStatus = new Map();  // serverId -> { kbps, rtt, highRtt, online, at }
const activityLog = [];
let pendingSceneReason = null;         // { scene, detail, at }
let pendingStreamReason = null;        // { detail, at }
let forcedServerId = null;             // set when a new main ingest is picked from the dashboard
const sseClients = new Set();
const HISTORY_WINDOW_MS = 90 * 1000;

function saveConfig(config) {
  const tmpPath = `${CONFIG_PATH}.tmp`;
  fs.writeFileSync(tmpPath, JSON.stringify(config, null, 2), 'utf8');
  fs.renameSync(tmpPath, CONFIG_PATH);
}

function addActivity(title, detail = '') {
  activityLog.unshift({ title, detail, at: Date.now() });
  if (activityLog.length > 100) activityLog.length = 100;
  broadcastDashboardState();
}

function setPendingSceneReason(scene, detail) {
  pendingSceneReason = { scene: String(scene), detail, at: Date.now() };
}

function setPendingStreamReason(detail) {
  pendingStreamReason = { detail, at: Date.now() };
}

function takePendingReason(pending, matchScene) {
  if (!pending) return null;
  if (Date.now() - pending.at > 8000) return null;
  if (matchScene !== undefined && pending.scene !== matchScene) return null;
  return pending.detail;
}

async function formatAllServerBitrates(config) {
  const servers = getConfiguredServers(config).filter((server) => server.enabled !== false);
  if (!servers.length) {
    return 'No enabled stream servers configured.';
  }

  const triggers = config?.control?.ingest?.switcher?.trigger || {};
  const parts = [];

  for (const server of servers) {
    const label = String(server.name || server.key || 'Server').trim();
    let current = null;

    try {
      const metrics = await getServerMetrics(server, triggers);
      current = Number.isFinite(metrics?.kbps) ? metrics.kbps : null;
    } catch {
      current = null;
    }

    if (Number.isFinite(current)) {
      latestServerBitrates.set(server.serverId, current);
    } else {
      current = latestServerBitrates.get(server.serverId);
    }

    const formatted = Number.isFinite(current) ? `${Math.floor(current)} kbps` : 'N/A';
    parts.push(`${label}: ${formatted}`);
  }

  return parts.join(' | ');
}

// Restarts every Ingest Sync Player source through the plugin's obs-websocket
// vendor request. `available` is false when the plugin isn't installed.
async function restartIngestSyncPlayers() {
  try {
    const response = await obs.call('CallVendorRequest', {
      vendorName: 'ingest-sync-player',
      requestType: 'RestartSource',
      requestData: {}
    });

    const data = response?.responseData || {};
    const restarted = Array.isArray(data.restarted)
      ? data.restarted.length
      : Number(data.restarted) || 0;

    return {
      available: true,
      restarted,
      error: data.success === false ? String(data.error || 'unknown error') : null
    };
  } catch (err) {
    // Plugin not installed / vendor not registered: nothing to restart.
    const message = String(err?.message || '').toLowerCase();
    if (message.includes('vendor') || err?.code === 604 || err?.code === 605) {
      return { available: false, restarted: 0, error: null };
    }
    return { available: true, restarted: 0, error: err?.message || 'request failed' };
  }
}

function hasModeratorAccess(tags) {
  if (!tags) return false;
  if (tags.mod === true || tags.mod === 1 || tags.mod === '1') return true;
  if (tags.badges && tags.badges.moderator === '1') return true;
  if (tags.badges && tags.badges.broadcaster === '1') return true;
  return false;
}

function scheduleChatReconnect(config, delayMs = 2000) {
  if (chatReconnectTimeout) return;

  chatReconnectTimeout = setTimeout(() => {
    chatReconnectTimeout = null;
    connectChatAndPubSub(config);
  }, delayMs);
}

function isDuplicateCommandEvent(target, tags, message) {
  const now = Date.now();
  const messageId = typeof tags?.id === 'string' ? tags.id : '';
  const sentTimestamp = typeof tags?.['tmi-sent-ts'] === 'string' ? tags['tmi-sent-ts'] : '';
  const username = typeof tags?.username === 'string' ? tags.username : '';
  const dedupeKey = messageId || `${username}:${sentTimestamp}:${target}:${message}`;

  const lastSeenAt = recentCommandEvents.get(dedupeKey);
  if (lastSeenAt && now - lastSeenAt < 10000) {
    return true;
  }

  recentCommandEvents.set(dedupeKey, now);

  if (recentCommandEvents.size > 1000) {
    for (const [key, seenAt] of recentCommandEvents) {
      if (now - seenAt > 15000) {
        recentCommandEvents.delete(key);
      }
    }
  }

  return false;
}

async function requestJson(url, options = {}) {
  return await new Promise((resolve, reject) => {
    const requestUrl = new URL(url);
    const req = https.request({
      method: options.method || 'GET',
      hostname: requestUrl.hostname,
      path: `${requestUrl.pathname}${requestUrl.search}`,
      port: requestUrl.port || 443,
      headers: options.headers || {}
    }, (res) => {
      let data = '';

      res.on('data', (chunk) => {
        data += chunk;
      });

      res.on('end', () => {
        let parsedData = null;
        try {
          parsedData = data ? JSON.parse(data) : null;
        } catch {
          parsedData = null;
        }

        resolve({
          status: res.statusCode || 0,
          ok: (res.statusCode || 0) >= 200 && (res.statusCode || 0) < 300,
          data: parsedData,
          raw: data
        });
      });
    });

    req.on('error', reject);

    if (options.body) {
      req.write(options.body);
    }

    req.end();
  });
}

async function refreshAccessToken(config) {
  const chatConfig = config.chat || {};

  const clientId = (chatConfig['client-id'] || '').trim();
  const clientSecret = (chatConfig['client-secret'] || '').trim();
  const refreshToken = (chatConfig['refresh-token'] || '').trim();

  if (!clientId || !clientSecret || !refreshToken) {
    throw new Error('Missing client-id/client-secret/refresh-token in chat config');
  }

  const body = new URLSearchParams({
    grant_type: 'refresh_token',
    refresh_token: refreshToken,
    client_id: clientId,
    client_secret: clientSecret
  }).toString();

  const response = await requestJson('https://id.twitch.tv/oauth2/token', {
    method: 'POST',
    headers: {
      'Content-Type': 'application/x-www-form-urlencoded',
      'Content-Length': Buffer.byteLength(body)
    },
    body
  });

  if (!response.ok || !response.data || !response.data.access_token) {
    throw new Error(`Token refresh failed (${response.status})`);
  }

  config.chat['access-token'] = response.data.access_token;

  if (response.data.refresh_token) {
    config.chat['refresh-token'] = response.data.refresh_token;
  }

  saveConfig(config);

  return config.chat['access-token'];
}

async function getValidAccessToken(config, forceRefresh = false) {
  const chatConfig = config.chat || {};
  let accessToken = (chatConfig['access-token'] || '').trim();

  if (!accessToken) {
    throw new Error('Missing access-token in chat config');
  }

  if (accessToken.startsWith('oauth:')) {
    accessToken = accessToken.slice(6);
    config.chat['access-token'] = accessToken;
    saveConfig(config);
  }

  if (forceRefresh) {
    return await refreshAccessToken(config);
  }

  const validation = await requestJson('https://id.twitch.tv/oauth2/validate', {
    headers: {
      Authorization: `OAuth ${accessToken}`
    }
  });

  if (validation.ok) {
    return accessToken;
  }

  return await refreshAccessToken(config);
}

async function stopStreamOnRaid(config, raiderName, viewers) {
  if (!config.control?.ingest?.switcher?.['auto-stop-on-raid']) return;
  if (obsState !== 'connected') return;

  try {
    const streamStatus = await obs.call('GetStreamStatus');

    if (!streamStatus.outputActive) return;

    setPendingStreamReason(`Auto-stop after raid to ${raiderName}`);
    await obs.call('StopStream');
    console.log(chalk.yellow(`[BSNJS] ${await gettimedate()} | Outgoing raid to ${raiderName} completed, stream stopped by auto-stop-on-raid`));
  } catch (err) {
    console.log(chalk.red(`[BSNJS] ${await gettimedate()} | Failed to stop stream after outgoing raid: ${err.message}`));
  }
}

function cancelPendingRaidStop() {
  if (!pendingRaidStopTimeout) return false;

  clearTimeout(pendingRaidStopTimeout);
  pendingRaidStopTimeout = null;
  pendingRaidTarget = null;
  return true;
}

function isDuplicateRaidSignalEvent(noticeId = '', noticeMessage = '') {
  const now = Date.now();
  const normalizedId = String(noticeId || '').trim().toLowerCase();
  const normalizedMessage = String(noticeMessage || '').trim().toLowerCase();
  const dedupeKey = `${normalizedId}:${normalizedMessage}`;

  const lastSeenAt = recentRaidSignalEvents.get(dedupeKey);
  if (lastSeenAt && now - lastSeenAt < 10000) {
    return true;
  }

  recentRaidSignalEvents.set(dedupeKey, now);

  if (recentRaidSignalEvents.size > 500) {
    for (const [key, seenAt] of recentRaidSignalEvents) {
      if (now - seenAt > 15000) {
        recentRaidSignalEvents.delete(key);
      }
    }
  }

  return false;
}

function isRaidCancelEvent(noticeId = '', noticeMessage = '') {
  const id = String(noticeId || '').toLowerCase();
  const message = String(noticeMessage || '').toLowerCase();

  if (id === 'unraid_success' || id.startsWith('raid_error') || id === 'raid_cancelled' || id === 'raid_canceled') {
    return true;
  }

  return (
    message.includes('raid has been cancelled') ||
    message.includes('raid has been canceled') ||
    message.includes('raid cancelled') ||
    message.includes('raid canceled')
  );
}

function isOutgoingRaidStartEvent(noticeId = '', noticeMessage = '', tags = null) {
  const id = String(noticeId || tags?.['msg-id'] || '').toLowerCase();
  const message = String(noticeMessage || '').toLowerCase();

  if (id === 'raid_success' || id === 'msg_raid_success') {
    return true;
  }

  if (
    message.includes('you are now raiding') ||
    message.includes('/unraid') ||
    message.includes('raid begins in') ||
    message.includes('raid will start in') ||
    message.includes('raid starts in')
  ) {
    return true;
  }

  if (id === 'raid' || id === 'msg_raid') {
    return (
      message.includes('you are now raiding') ||
      message.includes('/unraid') ||
      message.includes('raid begins in') ||
      message.includes('raid will start in') ||
      message.includes('raid starts in')
    );
  }

  return false;
}

function getOutgoingRaidTarget(noticeMessage = '', tags = null) {
  const candidateTagTargets = [
    tags?.['msg-param-target-user-login'],
    tags?.['msg-param-target-login'],
    tags?.['msg-param-login'],
    tags?.['msg-param-displayName']
  ];

  for (const candidate of candidateTagTargets) {
    if (typeof candidate !== 'string') continue;
    const trimmed = candidate.trim();
    if (/^[a-z0-9_]+$/i.test(trimmed)) {
      return trimmed;
    }
  }

  const message = String(noticeMessage || '');
  const patterns = [
    /\b(?:now\s+)?raiding\s+@?([a-z0-9_]+)/i,
    /\braid(?:ing)?\s+to\s+@?([a-z0-9_]+)/i,
    /\btarget\s+@?([a-z0-9_]+)/i
  ];

  for (const pattern of patterns) {
    const match = pattern.exec(message);
    if (match && match[1]) {
      return match[1];
    }
  }

  return 'unknown';
}

function getRaidStopDelayMs(noticeMessage = '') {
  const message = String(noticeMessage || '').toLowerCase();
  const secondsMatch = message.match(/(\d+)\s*seconds?/);

  if (secondsMatch) {
    const seconds = Number(secondsMatch[1]);
    if (Number.isFinite(seconds) && seconds >= 0) {
      return seconds * 1000;
    }
  }

  if (message.includes('now raiding')) {
    return 0;
  }

  return 0;
}

function scheduleStopOnOutgoingRaid(config, raidTarget, delayMs) {
  if (!config.control?.ingest?.switcher?.['auto-stop-on-raid']) return;

  if (pendingRaidStopTimeout) {
    clearTimeout(pendingRaidStopTimeout);
  }

  pendingRaidTarget = raidTarget || 'unknown';
  pendingRaidStopTimeout = setTimeout(async () => {
    pendingRaidStopTimeout = null;
    const target = pendingRaidTarget || 'unknown';
    pendingRaidTarget = null;
    await stopStreamOnRaid(config, target, 0);
  }, Math.max(0, delayMs));
}

async function handleOutgoingRaidSignal(config, noticeId = '', noticeMessage = '', tags = null) {
  const normalizedId = String(noticeId || tags?.['msg-id'] || '').toLowerCase();
  const normalizedMessage = String(noticeMessage || '').trim();

  if (!normalizedId && !normalizedMessage) return;
  if (isDuplicateRaidSignalEvent(normalizedId, normalizedMessage)) return;

  if (isRaidCancelEvent(normalizedId, normalizedMessage)) {
    if (cancelPendingRaidStop()) {
      console.log(chalk.yellow(`[BSNJS] ${await gettimedate()} | Outgoing raid cancelled, pending auto-stop cleared`));
    }
    return;
  }

  if (!isOutgoingRaidStartEvent(normalizedId, normalizedMessage, tags)) return;

  const raidTarget = getOutgoingRaidTarget(normalizedMessage, tags);
  const delayMs = getRaidStopDelayMs(normalizedMessage);

  scheduleStopOnOutgoingRaid(config, raidTarget, delayMs);
  const delayText = delayMs <= 0 ? 'immediately on completion' : `in ${Math.ceil(delayMs / 1000)}s`;
  console.log(chalk.yellow(`[BSNJS] ${await gettimedate()} | Outgoing raid detected to ${raidTarget}, stream will stop ${delayText}`));
}

async function connectChatAndPubSub(config) {
  const chatConfig = config.chat || {};

  const channel = (chatConfig.channel || '').trim();
  const username = (chatConfig['bot-username'] || '').trim();
  let token = '';
  const configuredPrefix = (chatConfig.prefix || '!').trim();
  const prefix = configuredPrefix || '!';

  if (!channel || !username) {
    console.log(chalk.yellow(`[BSNJS] ${await gettimedate()} | Chat not started: missing chat config values`));
    return;
  }

  try {
    token = await getValidAccessToken(config);
  } catch (err) {
    console.log(chalk.red(`[BSNJS] ${await gettimedate()} | Token validation/refresh failed: ${err.message}`));
    return;
  }

  if (chatClient && chatAccessTokenInUse !== token) {
    try {
      await chatClient.disconnect();
    } catch {
      // Ignore disconnect errors while rotating token
    }
    chatClient = null;
  }

  chatAccessTokenInUse = token;
  const ircToken = `oauth:${token}`;

  if (!chatClient) {
    chatClient = new tmi.Client({
      identity: {
        username,
        password: ircToken
      },
      channels: [channel]
    });

    const activeChatClient = chatClient;

    chatClient.on('connected', async () => {
      if (chatClient !== activeChatClient) return;
      broadcastDashboardState();
      console.log(chalk.greenBright(`[BSNJS] ${await gettimedate()} | IRC connected as ${username} to #${channel}`));
    });

    chatClient.on('message', async (target, tags, message, self) => {
      if (chatClient !== activeChatClient) return;
      if (self) return;
      // Read the prefix live so changes from the dashboard apply immediately.
      const prefix = String(config.chat?.prefix || '!').trim() || '!';
      if (!message.startsWith(prefix)) return;
      if (isDuplicateCommandEvent(target, tags, message)) return;

      const content = message.slice(prefix.length).trim();
      if (!content) return;

      const [rawCommand, ...args] = content.split(/\s+/);
      const command = (rawCommand || '').toLowerCase();

      if (command === 'b' || command === 'bitrate') {
        await chatClient.say(target, await formatAllServerBitrates(config));
        return;
      }

      if (command === 'f' || command === 'fix') {
        if (!hasModeratorAccess(tags)) {
          await chatClient.say(target, 'Only moderators can use this command.');
          return;
        }

        if (obsState !== 'connected') {
          await chatClient.say(target, 'OBS is not connected.');
          return;
        }

        try {
          const inputList = await obs.call('GetInputList');
          let restarted = 0;

          function sleep(ms) {
            return new Promise(resolve => setTimeout(resolve, ms));
          }

          for (const input of inputList.inputs) {
            if (input.inputKind === 'ffmpeg_source' || input.inputKind === 'vlc_source') {
              try {
                await obs.call('TriggerMediaInputAction', {
                  inputName: input.inputName,
                  mediaAction: 'OBS_WEBSOCKET_MEDIA_INPUT_ACTION_RESTART'
                });

                restarted++;
                await sleep(100);
              } catch (err) {
                console.log(`Failed: ${input.inputName}`, err.message);
              }
            }
          }

          const players = await restartIngestSyncPlayers();

          const parts = [`${restarted} media source(s)`];
          if (players.available) parts.push(`${players.restarted} Ingest Sync Player(s)`);
          const summary = `Restarted ${parts.join(' and ')}`;

          addActivity('Feed fixed', `${summary} · by ${tags?.['display-name'] || tags?.username || 'mod'} (Twitch chat)`);
          await chatClient.say(target, players.error
            ? `Fix complete. ${summary}. Ingest Sync Player error: ${players.error}`
            : `Fix complete. ${summary}.`);
        } catch (err) {
          await chatClient.say(target, `Fix failed: ${err.message}`);
        }
        return;
      }

      if (command === 'start') {
        if (!hasModeratorAccess(tags)) {
          await chatClient.say(target, 'Only moderators can use this command.');
          return;
        }

        if (obsState !== 'connected') {
          await chatClient.say(target, 'OBS is not connected.');
          return;
        }

        try {
          const status = await obs.call('GetStreamStatus');
          if (status.outputActive) {
            await chatClient.say(target, 'Stream is already running.');
            return;
          }

          setPendingStreamReason(`by ${tags?.['display-name'] || tags?.username || 'mod'} (Twitch chat)`);
          await obs.call('StartStream');
          await chatClient.say(target, 'Stream started.');
        } catch (err) {
          await chatClient.say(target, `Start failed: ${err.message}`);
        }
        return;
      }

      if (command === 'stop') {
        if (!hasModeratorAccess(tags)) {
          await chatClient.say(target, 'Only moderators can use this command.');
          return;
        }

        if (obsState !== 'connected') {
          await chatClient.say(target, 'OBS is not connected.');
          return;
        }

        try {
          const status = await obs.call('GetStreamStatus');
          if (!status.outputActive) {
            await chatClient.say(target, 'Stream is already stopped.');
            return;
          }

          setPendingStreamReason(`by ${tags?.['display-name'] || tags?.username || 'mod'} (Twitch chat)`);
          await obs.call('StopStream');
          await chatClient.say(target, 'Stream stopped.');
        } catch (err) {
          await chatClient.say(target, `Stop failed: ${err.message}`);
        }
        return;
      }

      if (command === 'status') {
        if (!hasModeratorAccess(tags)) {
          await chatClient.say(target, 'Only moderators can use this command.');
          return;
        }

        if (obsState !== 'connected') {
          await chatClient.say(target, `OBS: ${obsState} | Switcher: ${autoSwitchEnabled && switcher ? 'on' : 'off'} | Bitrate: ${bitrate ?? 'N/A'} kbps`);
          return;
        }

        try {
          const streamStatus = await obs.call('GetStreamStatus');
          const sceneStatus = await obs.call('GetCurrentProgramScene');

          await chatClient.say(
            target,
            `OBS: connected | Stream: ${streamStatus.outputActive ? 'live' : 'offline'} | Scene: ${sceneStatus.currentProgramSceneName} | Switcher: ${autoSwitchEnabled && switcher ? 'on' : 'off'} | Bitrate: ${bitrate ?? 'N/A'} kbps`
          );
        } catch (err) {
          await chatClient.say(target, `Status failed: ${err.message}`);
        }
        return;
      }

      if (command === 'ss') {
        if (!hasModeratorAccess(tags)) {
          await chatClient.say(target, 'Only moderators can use this command.');
          return;
        }

        const sceneName = args.join(' ').trim();

        if (!sceneName) {
          await chatClient.say(target, `Usage: ${prefix}ss <scene name>`);
          return;
        }

        if (obsState !== 'connected') {
          await chatClient.say(target, 'OBS is not connected.');
          return;
        }

        try {
          setPendingSceneReason(sceneName, `by ${tags?.['display-name'] || tags?.username || 'mod'} (Twitch chat)`);
          await obs.call('SetCurrentProgramScene', { sceneName });
          lastAutoScene = sceneName;
          await chatClient.say(target, `Scene switched to ${sceneName}`);
        } catch (err) {
          await chatClient.say(target, `Scene switch failed: ${err.message}`);
        }
      }
    });

    chatClient.on('notice', async (targetChannel, msgid, noticeMessage) => {
      if (chatClient !== activeChatClient) return;
      await handleOutgoingRaidSignal(config, msgid, noticeMessage);
    });

    chatClient.on('usernotice', async (targetChannel, tags, noticeMessage, self) => {
      if (chatClient !== activeChatClient) return;
      if (self) return;
      await handleOutgoingRaidSignal(config, tags?.['msg-id'] || '', noticeMessage, tags);
    });

    chatClient.on('raw_message', async (messageCloned, rawMessage) => {
      if (chatClient !== activeChatClient) return;
      if (!rawMessage || typeof rawMessage !== 'object') return;

      const rawCommand = String(rawMessage.command || '').toUpperCase();
      if (rawCommand !== 'NOTICE' && rawCommand !== 'USERNOTICE') return;

      const rawTags = rawMessage.tags || null;
      const rawNoticeId = String(rawTags?.['msg-id'] || '');
      const rawText = Array.isArray(rawMessage.params)
        ? String(rawMessage.params[rawMessage.params.length - 1] || '')
        : '';

      const looksRaidRelated = rawNoticeId.toLowerCase().includes('raid') || rawText.toLowerCase().includes('raid');
      if (!looksRaidRelated) return;

      await handleOutgoingRaidSignal(config, rawNoticeId, rawText, rawTags);
    });

    chatClient.on('raided', async (targetChannel, raider, viewerCount) => {
      if (chatClient !== activeChatClient) return;
      console.log(chalk.gray(`[BSNJS] ${await gettimedate()} | Incoming raid from ${raider} (${viewerCount} viewers) detected, auto-stop ignored`));
    });

    chatClient.on('disconnected', async (reason) => {
      if (chatClient !== activeChatClient) return;
      cancelPendingRaidStop();
      console.log(chalk.yellow(`[BSNJS] ${await gettimedate()} | IRC disconnected: ${reason}`));
      chatClient = null;
      broadcastDashboardState();
      scheduleChatReconnect(config, 2000);
    });
  }

  const chatState = chatClient.readyState();
  if (chatState === 'CLOSED') {
    try {
      await chatClient.connect();
    } catch (error) {
      console.log(chalk.red(`[BSNJS] ${await gettimedate()} | IRC connection failed: ${error.message}`));

      const canRetryWithRefresh = error.message && error.message.toLowerCase().includes('authentication');
      if (canRetryWithRefresh) {
        try {
          const refreshedToken = await getValidAccessToken(config, true);
          chatAccessTokenInUse = refreshedToken;

          if (chatClient) {
            try {
              await chatClient.disconnect();
            } catch {
            }
          }

          chatClient = null;
          await connectChatAndPubSub(config);
          return;
        } catch (refreshErr) {
          console.log(chalk.red(`[BSNJS] ${await gettimedate()} | IRC re-auth failed after refresh: ${refreshErr.message}`));
          scheduleChatReconnect(config, 3000);
        }
      } else {
        scheduleChatReconnect(config, 3000);
      }
    }
  }

  if (pubSubSocket && (pubSubSocket.readyState === WebSocket.OPEN || pubSubSocket.readyState === WebSocket.CONNECTING)) {
    return;
  }

  try {
    pubSubSocket = new WebSocket('wss://pubsub-edge.twitch.tv');

    pubSubSocket.on('open', async () => {
      console.log(chalk.greenBright(`[BSNJS] ${await gettimedate()} | PubSub connected`));

      const payload = {
        type: 'LISTEN',
        nonce: Date.now().toString(),
        data: {
          topics: [`video-playback.${channel}`],
          auth_token: token
        }
      };

      pubSubSocket.send(JSON.stringify(payload));
    });

    pubSubSocket.on('message', async (raw) => {
      try {
        const msg = JSON.parse(raw.toString());

        if (msg.type === 'RESPONSE' && typeof msg.error === 'string' && msg.error.includes('ERR_BADAUTH')) {
          console.log(chalk.yellow(`[BSNJS] ${await gettimedate()} | PubSub auth expired, refreshing token`));
          try {
            const refreshedToken = await getValidAccessToken(config, true);
            chatAccessTokenInUse = refreshedToken;

            if (chatClient) {
              try {
                await chatClient.disconnect();
              } catch {
                // Ignore disconnect failures during token rotation
              }
              chatClient = null;
            }

            if (pubSubSocket && pubSubSocket.readyState === WebSocket.OPEN) {
              pubSubSocket.close();
            }
          } catch (refreshErr) {
            console.log(chalk.red(`[BSNJS] ${await gettimedate()} | PubSub token refresh failed: ${refreshErr.message}`));
          }
          return;
        }

        if (msg.type === 'MESSAGE' && msg.data && msg.data.message) {
          try {
            const topicData = JSON.parse(msg.data.message);
            if (topicData?.type === 'raid') {
              // Incoming raid payload (being raided) is intentionally ignored for auto-stop.
            }
          } catch {
            // Ignore topic payload parsing errors
          }
        }

        if (msg.type === 'RECONNECT') {
          console.log(chalk.yellow(`[BSNJS] ${await gettimedate()} | PubSub requested reconnect`));
          pubSubSocket.close();
        }
      } catch {
        // Ignore malformed messages
      }
    });

    pubSubSocket.on('close', async () => {
      console.log(chalk.yellow(`[BSNJS] ${await gettimedate()} | PubSub disconnected, reconnecting in 2 seconds`));
      pubSubSocket = null;

      if (pubSubPingInterval) {
        clearInterval(pubSubPingInterval);
        pubSubPingInterval = null;
      }

      if (!pubSubReconnectTimeout) {
        pubSubReconnectTimeout = setTimeout(() => {
          pubSubReconnectTimeout = null;
          connectChatAndPubSub(config);
        }, 2000);
      }
    });

    pubSubSocket.on('error', async (err) => {
      console.log(chalk.red(`[BSNJS] ${await gettimedate()} | PubSub error: ${err.message}`));
    });

    pubSubPingInterval = setInterval(() => {
      if (pubSubSocket && pubSubSocket.readyState === WebSocket.OPEN) {
        pubSubSocket.send(JSON.stringify({ type: 'PING' }));
      }
    }, 240000);
  } catch (error) {
    console.log(chalk.red(`[BSNJS] ${await gettimedate()} | PubSub connection failed: ${error.message}`));
  }
}

async function connectOBS(config) {
  if (obsState !== "disconnected") return false;

  obsState = "connecting";
  console.log(`[BSNJS] ${await gettimedate()} | Trying to connect to ${chalk.bold(config.OBS.addr)} via port ${chalk.bold(config.OBS.port)}`)
  try {
    await obs.connect(`ws://${config.OBS.addr}:${config.OBS.port}`, config.OBS.password);

    obsState = "connected";
    addActivity('OBS connected', `${config.OBS.addr}:${config.OBS.port}`);
    await refreshObsSceneList();
    await refreshObsStreamStatus();
    console.log(chalk.greenBright(`[BSNJS] ${await gettimedate()} | OBS connected via ${chalk.bold(config.OBS.addr)}:${chalk.bold(config.OBS.port)}`));
    console.log(chalk.bgGray.black(`[BSNJS] ------------------------------`))


    try {
      const scenelist = await obs.call('GetSceneList');
      const obsScenes = scenelist.scenes.map(scene => scene.sceneName);

      const requiredScenes = getSwitcherScenes(config);

      for (const sceneName of requiredScenes) {
        if (obsScenes.includes(sceneName)) {
          //console.log(`[BSNJS] ${await gettimedate()} | Scene "${sceneName}" exists - continuing`);

        } else {
          console.log(`[BSNJS] ${await gettimedate()} | Scene "${sceneName}" is missing - switcher disabled`);
          switcher = false
        }
      };
      if (switcher === true) {
        console.log(`[BSNJS] ${await gettimedate()} | All scenes exist, continuing`)
      }
      console.log(chalk.bgGray.black(`[BSNJS] ------------------------------`))



    } catch (err) {
      console.log("Scene list failed:", err.message);
    }
    if (config.control.ingest.switcher['only-switch-when-streaming'] === false) {
      console.log(chalk.gray(`[BSNJS] ${await gettimedate()} | Switcher active by config "only-switch-when-streaming" is false`))

    } else {
      try {
        const status = await obs.call('GetStreamStatus');
        streamIsActive = status.outputActive === true;

        if (status.outputActive === true) {
          console.log(
            chalk.gray(`[BSNJS] ${await gettimedate()} | Stream active, switcher active`)
          );
          if (config.OBS['record-when-streaming'] === true) {
            await obs.call('StartRecord')
          }
        } else {
          console.log(
            chalk.gray(`[BSNJS] ${await gettimedate()} | Waiting for OBS to start streaming`)
          );
        }

      } catch (err) {
        streamIsActive = false;
        console.log(
          chalk.red(`[BSNJS] ${await gettimedate()} | ERROR | ${err.message}`)
        );
      }
    }
    if (!obsListenersBound) {
      obsListenersBound = true;

      obs.on('CurrentProgramSceneChanged', async (event) => {
        const requiredScenes = getSwitcherScenes(config);

        const previousScene = programScene;
        programScene = event.sceneName;
        const reason = takePendingReason(pendingSceneReason, event.sceneName) || 'Changed in OBS';
        pendingSceneReason = null;
        if (previousScene !== event.sceneName) {
          addActivity(`${previousScene || '—'} → ${event.sceneName}`, reason);
        }

        lastAutoScene = event.sceneName;
        const mappedServerKey = getServerKeyByConfiguredScene(config, event.sceneName);
        if (mappedServerKey) {
          activeServerKey = mappedServerKey;
        }

        if (requiredScenes.includes(event.sceneName)) {
          if (switcher === false) {
            console.log(`[BSNJS] ${await gettimedate()} | Scene ${event.sceneName} is a switchable scene, switcher re enabled`);
          }
          switcher = true;
        } else {
          if (switcher === true) {
            console.log(`[BSNJS] ${await gettimedate()} | Scene ${event.sceneName} is NOT a switchable scene, switcher disabled`);
          }
          switcher = false;
        }
      });

      obs.on('StreamStateChanged', async (event) => {
        streamIsActive = Boolean(event.outputActive);

        const outputState = String(event.outputState || '');
        const streamEventTitles = {
          OBS_WEBSOCKET_OUTPUT_STARTED: 'Stream started',
          OBS_WEBSOCKET_OUTPUT_STOPPED: 'Stream stopped',
          OBS_WEBSOCKET_OUTPUT_RECONNECTING: 'Stream reconnecting',
          OBS_WEBSOCKET_OUTPUT_RECONNECTED: 'Stream reconnected'
        };
        if (streamEventTitles[outputState]) {
          const isUserAction = outputState === 'OBS_WEBSOCKET_OUTPUT_STARTED' || outputState === 'OBS_WEBSOCKET_OUTPUT_STOPPED';
          const reason = isUserAction ? (takePendingReason(pendingStreamReason) || 'From OBS') : 'OBS output';
          if (isUserAction) pendingStreamReason = null;
          addActivity(streamEventTitles[outputState], reason);
        }
        refreshObsStreamStatus().then(broadcastDashboardState);

        if (!config.OBS['record-when-streaming']) return;

        try {
          const recordStatus = await obs.call('GetRecordStatus');

          if (event.outputActive) {
            if (!recordStatus.outputActive) {
              await obs.call('StartRecord');
            }
          } else {
            if (recordStatus.outputActive) {
              await obs.call('StopRecord');
            }
          }

        } catch (err) {
          console.log(`[BSNJS] Record state error: ${err.code}`);
        }
      });

      for (const sceneEvent of ['SceneCreated', 'SceneRemoved', 'SceneNameChanged', 'SceneListChanged']) {
        obs.on(sceneEvent, () => refreshObsSceneList());
      }

      obs.on('ConnectionClosed', async () => {
        if (obsState === "disconnected") return;

        obsState = "disconnected";
        streamIsActive = false;
        addActivity('OBS disconnected', 'Reconnecting…');
        console.log(chalk.yellow(`[BSNJS] ${await gettimedate()} | OBS connection closed, reconnecting in 2 seconds.`));

        setTimeout(() => {
          connectOBS(config);
        }, 2000);
      });
    }
  } catch (error) {
    console.log(chalk.red(`[BSNJS] ${await gettimedate()} | OBS Disconnected `));
    obsState = "disconnected";
    streamIsActive = false;
    console.log(chalk.yellow(`[BSNJS] ${await gettimedate()} | OBS failed to connect via ${chalk.bold(config.OBS.addr)}:${chalk.bold(config.OBS.port)}, trying again in 2 seconds.`))
    console.log(chalk.bgGray.black(`[BSNJS] ------------------------------`))

    setTimeout(async () => {
      connectOBS(config);

    }, 2000);
  }
}

async function gettimedate() {
  const currentDate = new Date();

  const options = {
    year: 'numeric',
    month: '2-digit',
    day: '2-digit',
    hour: '2-digit',
    minute: '2-digit',
    second: '2-digit',
    hour12: true,
    timeZoneName: 'short',
  };

  return new Intl.DateTimeFormat('en-US', options).format(currentDate);
}

async function fetchRemoteText(url, headers = {}, redirectCount = 0) {
  return await new Promise((resolve) => {
    try {
      const parsedUrl = new URL(url);
      const isHttps = parsedUrl.protocol === 'https:';
      const client = isHttps ? https : http;

      const req = client.get({
        protocol: parsedUrl.protocol,
        hostname: parsedUrl.hostname,
        port: parsedUrl.port ,
        path: `${parsedUrl.pathname}${parsedUrl.search}`,
        headers: {
          'User-Agent': 'BSNJS/1.0',
          ...headers
        },
        servername: parsedUrl.hostname,
        rejectUnauthorized: false
      }, async (res) => {
        if (res.statusCode && res.statusCode >= 300 && res.statusCode < 400 && res.headers.location && redirectCount < 5) {
          const redirectedUrl = new URL(res.headers.location, parsedUrl).toString();
          resolve(await fetchRemoteText(redirectedUrl, headers, redirectCount + 1));
          return;
        }

        if (res.statusCode && res.statusCode >= 400) {
          resolve(null);
          return;
        }

        let data = '';
        res.on('data', chunk => data += chunk);
        res.on('end', () => resolve(data));
      });

      req.on('error', () => resolve(null));
      req.setTimeout(8000, () => {
        req.destroy();
        resolve(null);
      });
    } catch {
      resolve(null);
    }
  });
}

function sanitizeString(input) {
  return String(input || '').trim().replace(/[^a-zA-Z0-9_-]/g, '');
}

function coerceConfigBoolean(value, defaultValue = true) {
  if (value === undefined || value === null) return defaultValue;
  if (typeof value === 'boolean') return value;
  if (typeof value === 'number') return value !== 0;

  if (typeof value === 'string') {
    const normalized = value.trim().toLowerCase();
    if (['false', '0', 'no', 'off', 'disabled'].includes(normalized)) return false;
    if (['true', '1', 'yes', 'on', 'enabled'].includes(normalized)) return true;
  }

  return Boolean(value);
}

function getConfiguredServers(config) {
  const switcherConfig = config?.control?.ingest?.switcher || {};
  const streamServersConfig = switcherConfig.streamServers;
  const serversConfig = switcherConfig.servers;
  const fallbackLowScene = switcherConfig?.scenes?.low;
  const servers = [];

  // Preferred format: streamServers array
  if (Array.isArray(streamServersConfig)) {
    streamServersConfig.forEach((entry, index) => {
      if (!entry || typeof entry !== 'object') return;

      const baseServer = entry.streamServer && typeof entry.streamServer === 'object'
        ? entry.streamServer
        : null;

      if (!baseServer || !baseServer.type) return;

      const prioValue = Number(entry.prio ?? entry.priority ?? baseServer.prio ?? baseServer.priority);
      const sceneValue = entry.scene ?? entry.Scene ?? baseServer.scene ?? baseServer.Scene ?? fallbackLowScene;
      const keyValue = entry.key || entry.name || baseServer.name || `server_${index + 1}`;

      servers.push({
        key: String(keyValue),
        name: String(entry.name || baseServer.name || keyValue),
        ...baseServer,
        prio: Number.isFinite(prioValue) && prioValue > 0 ? prioValue : 999,
        scene: String(sceneValue || '').trim(),
        enabled: coerceConfigBoolean(entry.enabled ?? baseServer.enabled, true),
        // Stable identity (index in streamServers). `key` can't be used: it is
        // overwritten by stream-key fields of the server definition.
        serverId: `s${index}`,
        configIndex: index
      });
    });
  }

  // Backward compatible format: servers object map
  if (!servers.length && serversConfig && typeof serversConfig === 'object' && !Array.isArray(serversConfig)) {
    for (const [key, value] of Object.entries(serversConfig)) {
      if (!value || typeof value !== 'object') continue;

      const prioValue = Number(value.prio);
      servers.push({
        key,
        ...value,
        prio: Number.isFinite(prioValue) && prioValue > 0 ? prioValue : 999,
        scene: String(value.scene || value.Scene || fallbackLowScene || '').trim(),
        enabled: coerceConfigBoolean(value.enabled, true),
        serverId: `m_${key}`
      });
    }
  }

  // Backward compatibility for old single-server config.
  if (!servers.length && switcherConfig.server && typeof switcherConfig.server === 'object') {
    const legacy = switcherConfig.server;
    const prioValue = Number(legacy.prio);
    servers.push({
      key: 'default',
      ...legacy,
      prio: Number.isFinite(prioValue) && prioValue > 0 ? prioValue : 1,
      scene: String(legacy.scene || legacy.Scene || fallbackLowScene || '').trim(),
      enabled: coerceConfigBoolean(legacy.enabled, true),
      serverId: 'legacy'
    });
  }

  servers.sort((a, b) => {
    if (a.prio !== b.prio) return a.prio - b.prio;
    if (Number.isFinite(a.configIndex) && Number.isFinite(b.configIndex)) return a.configIndex - b.configIndex;
    return String(a.key).localeCompare(String(b.key));
  });

  return servers;
}

function getSwitcherScenes(config) {
  const switcherConfig = config?.control?.ingest?.switcher || {};
  const scenes = [];

  if (switcherConfig?.scenes?.normal) scenes.push(String(switcherConfig.scenes.normal));
  if (switcherConfig?.scenes?.low) scenes.push(String(switcherConfig.scenes.low));
  if (switcherConfig?.scenes?.brb) scenes.push(String(switcherConfig.scenes.brb));

  const servers = getConfiguredServers(config);
  for (const server of servers) {
    if (server.scene) scenes.push(String(server.scene));
  }

  return Array.from(new Set(scenes.filter(Boolean)));
}

function getServerKeyByConfiguredScene(config, sceneName) {
  const normalizedScene = String(sceneName || '').trim();
  if (!normalizedScene) return null;

  const servers = getConfiguredServers(config);
  const match = servers.find((server) => String(server.scene || '').trim() === normalizedScene);
  return match ? match.serverId : null;
}

async function setLowSceneActiveServerScene(config, activeServerSceneName) {
  const lowScene = String(config?.control?.ingest?.switcher?.scenes?.low || '').trim();
  const targetSourceName = String(activeServerSceneName || '').trim();
  if (!lowScene || !targetSourceName || obsState !== 'connected') return;

  const servers = getConfiguredServers(config);
  const managedSourceNames = new Set(servers.map((server) => String(server.scene || '').trim()).filter(Boolean));
  if (!managedSourceNames.size) return;

  try {
    const sceneItems = await obs.call('GetSceneItemList', { sceneName: lowScene });
    const items = Array.isArray(sceneItems?.sceneItems) ? sceneItems.sceneItems : [];

    for (const item of items) {
      const sourceName = String(item?.sourceName || '').trim();
      if (!managedSourceNames.has(sourceName)) continue;

      const shouldEnable = sourceName === targetSourceName;
      if (item.sceneItemEnabled === shouldEnable) continue;

      await obs.call('SetSceneItemEnabled', {
        sceneName: lowScene,
        sceneItemId: item.sceneItemId,
        sceneItemEnabled: shouldEnable
      });
    }
  } catch (err) {
    console.log(chalk.red(`[BSNJS] ${await gettimedate()} | LOW scene source switch failed: ${err.message}`));
  }
}

async function getServerMetrics(server, triggers) {
  if (!server || !server.type) {
    return { supported: false, kbps: null, highRtt: false, rtt: null };
  }

  const serverType = String(server.type || '').toLowerCase();
  let kbps = null;
  let highRtt = false;
  let rtt = null;

  // ---------------- NGINX ----------------
  if (serverType === 'nginx') {
    const raw = await fetchRemoteText(server.statsUrl);
    if (raw !== null) {
      try {
        const result = await xml2js.parseStringPromise(raw);

        const applications = result?.rtmp?.server?.[0]?.application;
        const app = Array.isArray(applications)
          ? applications.find(item => item?.name?.[0] === server.application)
          : null;

        if (!app || !app.live || !app.live[0].stream) {
          kbps = 0;
        } else {
          const stream = app.live[0].stream[0];
          const bwVideo = Number(stream?.bw_video?.[0]);
          if (Number.isFinite(bwVideo)) {
            kbps = (bwVideo * 8) / 1000;
          }
        }
      } catch {
        kbps = null;
      }
    }
  }

  // ---------------- MEDIAMTX ----------------
  else if (serverType === 'mediamtx') {
    const raw = await fetchRemoteText(server.statsUrl);
    if (raw !== null) {
      try {
        const pathName = getMediaMtxPathName(server);

        if (!pathName) {
          kbps = 0;
        } else {
          const bytes = extractMediaMtxBytesReceived(raw, pathName);

          if (!Number.isFinite(bytes)) {
            kbps = 0;
          } else {
            const key = `${server.statsUrl}|${pathName}`;
            const prev = mediamtxState.get(key);
            const metrics = parsePrometheusMetrics(raw);
            const instantKbps = extractMediaMtxInstantKbps(metrics, pathName);

            if (!prev) {
              mediamtxState.set(key, { bytes, time: Date.now() });
              kbps = Number.isFinite(instantKbps) ? instantKbps : 0;
            } else {
              const now = Date.now();
              const timeDiff = (now - prev.time) / 1000;
              const byteDiff = bytes - prev.bytes;

              mediamtxState.set(key, { bytes, time: now });

              kbps = timeDiff > 0 && byteDiff >= 0
                ? (byteDiff * 8) / 1000 / timeDiff
                : (Number.isFinite(instantKbps) ? instantKbps : 0);
            }
          }
        }
      } catch {
        kbps = null;
      }
    }
  }

  // ---------------- IRLHOSTING ----------------
  else if (serverType === 'irlhosting') {
    const raw = await fetchRemoteText(server.statsUrl);
    if (raw !== null) {
      const json = tryParseJson(raw);

      if (json) {
        const publisherData = json.publishers && server.publisher
          ? json.publishers[server.publisher]
          : null;

        if (!json.publishers || !publisherData) {
          kbps = 0;
        } else {
          // IRLHosting bitrate is already kbps.
          kbps = Number(publisherData.bitrate);
          rtt = Number.isFinite(Number(publisherData.rtt)) ? Number(publisherData.rtt) : null;
        }
      }
    }
  }

  // ---------------- NODE-MEDIA-SERVER ----------------
  else if (serverType === 'nodemediaserver') {
    const headers = {};
    if (server.auth && server.auth.username && server.auth.password) {
      headers.Authorization = `Basic ${Buffer.from(`${server.auth.username}:${server.auth.password}`).toString('base64')}`;
    }

    const raw = await fetchRemoteText(server.statsUrl, headers);
    if (raw !== null) {
      const json = tryParseJson(raw);
      if (json) {
        const streamNode = findNodeMediaStream(json, server.application, server.key);
        const source = streamNode || json;
        kbps = extractBitrateKbps(source);
      }
    }
  }

  // ---------------- NIMBLE ----------------
  else if (serverType === 'nimble') {
    const baseUrl = (server.statsUrl || '').replace(/\/$/, '');
    const urls = [
      baseUrl,
      `${baseUrl}/manage/srt_receiver_stats`,
      `${baseUrl}/manage/srt_receiver_stats?id=${encodeURIComponent(server.id || '')}`,
      `${baseUrl}/manage/srt_receiver_stats?receiver=${encodeURIComponent(server.id || '')}`
    ];

    for (const url of urls) {
      const raw = await fetchRemoteText(url);
      if (raw === null) continue;

      const json = tryParseJson(raw);
      if (!json) continue;

      let source = json;

      if (Array.isArray(json)) {
        const matched = json.find(item => {
          if (!item || typeof item !== 'object') return false;

          const idMatch = server.id && (
            item.id === server.id ||
            item.listener_id === server.id ||
            item.receiver_id === server.id
          );

          const appKeyMatch = server.application && server.key && (
            item.application === server.application ||
            item.app === server.application
          ) && (
              item.key === server.key ||
              item.stream === server.key ||
              item.name === server.key
            );

          return idMatch || appKeyMatch;
        });

        if (matched) source = matched;
      }

      const possibleKbps = extractBitrateKbps(source);
      if (possibleKbps !== null) {
        kbps = possibleKbps;
      }

      const rttMs = findFirstNumericByKey(source, ['rtt', 'rtt_ms', 'srtt', 'latency_ms']);
      if (Number.isFinite(rttMs)) rtt = rttMs;
      if (Number.isFinite(rttMs) && Number.isFinite(triggers.highRtt) && rttMs >= triggers.highRtt) {
        highRtt = true;
      }

      if (kbps !== null || highRtt) {
        break;
      }
    }
  }

  // ---------------- SRT-LIVE-SERVER ----------------
  else if (serverType === 'srtliveserver') {
    const raw = await fetchRemoteText(server.statsUrl);
    if (raw !== null) {
      const json = tryParseJson(raw);

      if (json) {
        if (json.publishers && server.publisher && json.publishers[server.publisher]) {
          kbps = Number(json.publishers[server.publisher].bitrate);
          const slsRtt = Number(json.publishers[server.publisher].rtt);
          if (Number.isFinite(slsRtt)) rtt = slsRtt;
        }

        if (!Number.isFinite(kbps)) {
          kbps = extractBitrateKbps(json);
        }
      }
    }
  }

  // ---------------- CLOUDFLARE STREAM ----------------
  else if (serverType === 'streamertools') {
    const raw = await fetchRemoteText(server.statsUrl);
    if (raw !== null) {
      const json = tryParseJson(raw);

      if (json) {
        const publisherData = json.publishers && server.publisher
          ? json.publishers[server.publisher]
          : null;

        if (!json.publishers || !publisherData) {
          kbps = 0;
        } else {
          // IRLHosting bitrate is already kbps.
          kbps = Number(publisherData.bitrate);
          rtt = Number.isFinite(Number(publisherData.rtt)) ? Number(publisherData.rtt) : null;
        }
      }
    }
  }

  else {
    return { supported: false, kbps: null, highRtt: false, rtt: null };
  }

  return { supported: true, kbps, highRtt, rtt };
}

async function fetchCloudflareManifestBitrateKbps(uid) {
  const safeUid = sanitizeString(uid);
  if (!safeUid) {
    return 0;
  }

  const endpoint = `https://streamertools.org/api/v1/cloudflarestat?uid=${encodeURIComponent(safeUid)}`;
  const response = await requestJson(endpoint);

  if (!response.ok) {
    throw new Error(`Cloudflarestat request failed: ${response.status}`);
  }

  const payload = response.data;

  if (typeof payload === 'number' && Number.isFinite(payload)) {
    return Math.max(0, Math.floor(payload));
  }

  const parsedRaw = Number(String(response.raw || '').trim());
  if (Number.isFinite(parsedRaw)) {
    return Math.max(0, Math.floor(parsedRaw));
  }

  const nestedKbps = findFirstNumericByKey(payload, ['kbps', 'bitrate', 'value']);
  if (Number.isFinite(nestedKbps)) {
    return Math.max(0, Math.floor(nestedKbps));
  }

  return 0;
}

app.get('/api/v1/cloudflarestat', async (req, res, next) => {
  if (!ENABLE_CLOUDFLARE_API) return next();
  const uid = sanitizeString(req.query.uid);

  if (!uid) {
    return res.status(400).json({ error: 'Missing uid' });
  }

  try {
    const kbps = await fetchCloudflareManifestBitrateKbps(uid);
    return res.json(kbps);
  } catch (error) {
    console.error(`Failed to read Cloudflarestat bitrate for ${uid}:`, error.message);
    return res.status(502).json({ error: 'Failed to fetch Cloudflare bitrate' });
  }
});

function maybeStartCloudflareApi() {
  if (!ENABLE_CLOUDFLARE_API || cloudflareApiStarted) return;
  if (!Number.isFinite(BSNJS_API_PORT) || BSNJS_API_PORT <= 0) return;

  app.listen(BSNJS_API_PORT, async () => {
    console.log(chalk.gray(`[BSNJS] ${await gettimedate()} | CloudflareStat API enabled on port ${BSNJS_API_PORT}`));
  });

  cloudflareApiStarted = true;
}

function tryParseJson(data) {
  try {
    return JSON.parse(data);
  } catch {
    return null;
  }
}

function parsePrometheusMetrics(text) {
  if (typeof text !== 'string') return [];

  const lines = text.split('\n');
  const result = [];

  for (const line of lines) {
    if (!line || line.startsWith('#')) continue;

    const match = line.match(/^([a-zA-Z0-9_]+)(\{([^}]*)\})?\s+([0-9.e+-]+)$/);
    if (!match) continue;

    const [, name, , labelStr, value] = match;
    const labels = {};

    if (labelStr) {
      for (const part of labelStr.split(',')) {
        const [k, v] = part.split('=');
        if (!k || v === undefined) continue;
        labels[k.trim()] = v.replace(/"/g, '');
      }
    }

    result.push({
      name,
      labels,
      value: Number(value)
    });
  }

  return result;
}

function getMediaMtxPathName(server) {
  return String(server?.path || server?.publisher || server?.key || '').trim();
}

function extractMediaMtxInstantKbps(metrics, pathName) {
  if (!Array.isArray(metrics) || !pathName) return null;

  const srtRate = metrics.find((entry) => (
    entry.name === 'srt_conns_mbps_receive_rate' &&
    entry.labels?.path === pathName &&
    String(entry.labels?.state || '') === 'publish' &&
    Number.isFinite(entry.value)
  ));

  if (srtRate) {
    return srtRate.value * 1000;
  }

  return null;
}

function extractMediaMtxBytesReceived(raw, pathName) {
  if (!raw || !pathName) return null;

  const metrics = parsePrometheusMetrics(raw);
  if (!metrics.length) return null;

  const candidates = [
    { metric: 'paths_bytes_received', label: 'name', preferredStates: ['ready', 'publish'] },
    { metric: 'paths_inbound_bytes', label: 'name', preferredStates: ['ready', 'publish'] },
    { metric: 'srt_conns_bytes_received', label: 'path', preferredStates: ['publish'] },
    { metric: 'webrtc_sessions_bytes_received', label: 'path', preferredStates: ['publish'] }
  ];

  for (const candidate of candidates) {
    const matches = metrics.filter((entry) => (
      entry.name === candidate.metric &&
      entry.labels?.[candidate.label] === pathName &&
      Number.isFinite(entry.value)
    ));

    for (const state of candidate.preferredStates) {
      const preferred = matches
        .filter((entry) => String(entry.labels?.state || '') === state)
        .map((entry) => entry.value);

      if (preferred.length) {
        return Math.max(...preferred);
      }
    }

    if (matches.length) {
      return Math.max(...matches.map((entry) => entry.value));
    }
  }

  const instantKbps = extractMediaMtxInstantKbps(metrics, pathName);
  if (Number.isFinite(instantKbps)) {
    return instantKbps * 125;
  }

  return null;
}

function findFirstNumericByKey(obj, keys) {
  if (!obj || typeof obj !== 'object') return null;

  const keySet = new Set(keys.map(key => key.toLowerCase()));
  const stack = [obj];

  while (stack.length) {
    const current = stack.pop();
    if (!current || typeof current !== 'object') continue;

    for (const [key, value] of Object.entries(current)) {
      const normalizedKey = key.toLowerCase();

      if (keySet.has(normalizedKey)) {
        const numeric = Number(value);
        if (Number.isFinite(numeric)) {
          return numeric;
        }
      }

      if (value && typeof value === 'object') {
        stack.push(value);
      }
    }
  }

  return null;
}

function findNodeMediaStream(json, application, key) {
  if (!json || typeof json !== 'object') return null;

  if (json.live && json.live[application] && json.live[application][key]) {
    return json.live[application][key];
  }

  if (json[application] && json[application][key]) {
    return json[application][key];
  }

  return null;
}

function extractBitrateKbps(source) {
  if (!source || typeof source !== 'object') return null;

  const kbpsDirect = findFirstNumericByKey(source, [
    'bitrate',
    'kbps',
    'bw_video',
    'video_bitrate',
    'bit_rate_kbps'
  ]);

  if (Number.isFinite(kbpsDirect) && kbpsDirect >= 0) {
    return kbpsDirect;
  }

  const bps = findFirstNumericByKey(source, ['bps', 'bit_rate']);
  if (Number.isFinite(bps) && bps >= 0) {
    return bps / 1000;
  }

  const bytesPerSecond = findFirstNumericByKey(source, [
    'bytespersecond',
    'bytes_per_second',
    'byte_rate'
  ]);
  if (Number.isFinite(bytesPerSecond) && bytesPerSecond >= 0) {
    return (bytesPerSecond * 8) / 1000;
  }

  return null;
}


let bitrate

function formatKbps(kbps) {
  return Number.isFinite(kbps) ? Math.round(kbps).toLocaleString('en-US') : 'N/A';
}

function canAutoSwitch(config) {
  if (!autoSwitchEnabled || !switcher) return false;
  if (obsState !== "connected") return false;
  if (config.control.ingest.switcher['only-switch-when-streaming'] === true && !streamIsActive) return false;
  return true;
}

function getAdaptiveSwitcherDelayMs(config) {
  const configuredInterval = Number(config?.control?.ingest?.switcher?.trigger?.msTriggerCheck);
  const baseMs = Number.isFinite(configuredInterval) && configuredInterval > 0 ? configuredInterval : 1500;

  // Someone is watching the dashboard: keep the graphs live.
  if (sseClients.size > 0) {
    return baseMs;
  }

  if (!autoSwitchEnabled || !switcher || obsState !== "connected") {
    return Math.max(baseMs * 4, 6000);
  }

  if (config.control.ingest.switcher['only-switch-when-streaming'] === true && !streamIsActive) {
    return Math.max(baseMs * 6, 9000);
  }

  return baseMs;
}

let switcherLoopRunning = false;
let switcherLoopKick = false;

function scheduleSwitcherLoop(config, delayMs) {
  if (switcherCheckTimeout) clearTimeout(switcherCheckTimeout);
  switcherCheckTimeout = setTimeout(() => runSwitcherLoop(config), delayMs);
}

async function runSwitcherLoop(config) {
  switcherCheckTimeout = null;
  switcherLoopRunning = true;
  try {
    await runSwitcherCycle(config);
  } catch {
    // Keep scheduler alive even if a polling cycle fails
  } finally {
    switcherLoopRunning = false;
    const kick = switcherLoopKick;
    switcherLoopKick = false;
    scheduleSwitcherLoop(config, kick ? 0 : getAdaptiveSwitcherDelayMs(config));
  }
}

function startAdaptiveSwitcherLoop(config) {
  scheduleSwitcherLoop(config, 0);
}

// Run a cycle as soon as possible (without starting a second loop).
function kickSwitcherLoop(config) {
  if (switcherLoopRunning) {
    switcherLoopKick = true;
    return;
  }
  scheduleSwitcherLoop(config, 0);
}

async function refreshObsStreamStatus() {
  if (obsState !== 'connected') {
    streamStatusCache = { active: false, reconnecting: false, durationMs: 0, at: Date.now() };
    return;
  }

  try {
    const status = await obs.call('GetStreamStatus');
    streamStatusCache = {
      active: Boolean(status.outputActive),
      reconnecting: Boolean(status.outputReconnecting),
      durationMs: Number(status.outputDuration) || 0,
      at: Date.now()
    };
    streamIsActive = streamStatusCache.active;
  } catch {
    // keep last known status
  }
}

async function pollServerMetrics(config) {
  const servers = getConfiguredServers(config).filter((server) => server.enabled !== false);
  const triggers = config.control.ingest.switcher.trigger || {};

  const results = await Promise.all(servers.map(async (server) => {
    try {
      return { server, metrics: await getServerMetrics(server, triggers) };
    } catch {
      return { server, metrics: { supported: true, kbps: null, highRtt: false, rtt: null } };
    }
  }));

  const now = Date.now();
  const statuses = [];

  for (const { server, metrics } of results) {
    if (!metrics.supported) continue;

    const kbps = Number.isFinite(metrics.kbps) ? metrics.kbps : null;
    const rtt = Number.isFinite(metrics.rtt) ? metrics.rtt : null;
    const isOnline = kbps !== null && kbps > triggers.offline;

    statuses.push({ ...server, kbps, rtt, highRtt: Boolean(metrics.highRtt), isOnline });

    latestServerBitrates.set(server.serverId, kbps);
    latestServerStatus.set(server.serverId, { kbps, rtt, highRtt: Boolean(metrics.highRtt), online: isOnline, at: now });

    const history = serverHistory.get(server.serverId) || [];
    history.push({ t: now, kbps });
    while (history.length && history[0].t < now - HISTORY_WINDOW_MS) history.shift();
    serverHistory.set(server.serverId, history);
  }

  return statuses;
}

async function runSwitcherCycle(config) {
  if (isBitrateCheckRunning) return;

  const dashboardWatching = sseClients.size > 0;
  if (!canAutoSwitch(config) && !dashboardWatching) return;

  isBitrateCheckRunning = true;

  try {
    if (dashboardWatching) {
      await refreshObsStreamStatus();
    }

    const statuses = await pollServerMetrics(config);

    if (canAutoSwitch(config)) {
      await applySwitcherDecision(config, statuses);
    }
  } finally {
    isBitrateCheckRunning = false;
    broadcastDashboardState();
  }
}

async function applySwitcherDecision(config, statuses) {
  if (!statuses.length) return;

  const triggers = config.control.ingest.switcher.trigger;
  const switcherLogBitrate = coerceConfigBoolean(config?.control?.ingest?.switcher?.['log-bitrate-in-console'], false);
  const lockLastSelectedMainIngest = coerceConfigBoolean(config?.control?.ingest?.switcher?.['lock-last-selected-main-ingest'], true);

  const onlineStatuses = statuses.filter((item) => item.isOnline || item.highRtt);
  const anyOnline = onlineStatuses.length > 0;
  const highestPrioOnline = anyOnline ? onlineStatuses[0] : null;

  const normalScene = config.control.ingest.switcher.scenes.normal;
  const lowScene = config.control.ingest.switcher.scenes.low;
  const brbScene = config.control.ingest.switcher.scenes.brb;
  const currentScene = String(lastAutoScene || '').trim();
  const mappedServerKey = getServerKeyByConfiguredScene(config, currentScene);

  if (forcedServerId) {
    // A new main ingest was picked from the dashboard: it wins over the
    // ingest implied by the current scene, once.
    if (statuses.some((item) => item.serverId === forcedServerId)) {
      activeServerKey = forcedServerId;
    }
    forcedServerId = null;
  } else if (mappedServerKey) {
    activeServerKey = mappedServerKey;
  } else if (!activeServerKey && highestPrioOnline) {
    activeServerKey = highestPrioOnline.serverId;
  }

  let activeStatus = statuses.find((item) => item.serverId === activeServerKey);

  if (!lockLastSelectedMainIngest && currentScene === normalScene && highestPrioOnline) {
    activeServerKey = highestPrioOnline.serverId;
    activeStatus = highestPrioOnline;
  } else if (!activeStatus && highestPrioOnline) {
    activeServerKey = highestPrioOnline.serverId;
    activeStatus = highestPrioOnline;
  }

  let targetScene = brbScene;
  let reason = 'Automatic · all ingests offline';

  if (anyOnline && activeStatus) {
    const label = activeStatus.name || activeStatus.key;

    if (activeStatus.kbps !== null) {
      bitrate = activeStatus.kbps.toFixed(0);
    }

    if (switcherLogBitrate || activeStatus["log-bitrate-in-console"] === true) {
      if (activeStatus.kbps === null && activeStatus.highRtt) {
        console.log(`[BSNJS] ${await gettimedate()} | ${label} | RTT over trigger`);
      } else if (activeStatus.highRtt) {
        console.log(`[BSNJS] ${await gettimedate()} | ${label} | Bitrate: ${activeStatus.kbps.toFixed(0)} kbps | RTT over trigger`);
      } else if (activeStatus.kbps !== null) {
        console.log(`[BSNJS] ${await gettimedate()} | ${label} | Bitrate: ${activeStatus.kbps.toFixed(0)} kbps`);
      }
    }

    reason = activeStatus.kbps !== null
      ? `Automatic · ${label} at ${formatKbps(activeStatus.kbps)} kbps`
      : `Automatic · ${label}`;

    if (activeStatus.kbps !== null && activeStatus.kbps <= triggers.offline) {
      targetScene = brbScene;
    } else if ((activeStatus.kbps !== null && activeStatus.kbps <= triggers.low) || activeStatus.highRtt) {
      targetScene = lowScene;
      if (activeStatus.highRtt) reason = `Automatic · ${label} RTT over ${triggers.highRtt} ms`;
    } else {
      targetScene = activeStatus.scene || normalScene;
    }
  }

  if (targetScene === lowScene && activeStatus?.scene) {
    await setLowSceneActiveServerScene(config, activeStatus.scene);
  }

  if (lastAutoScene === targetScene) return;

  // Re-check guards after the awaited metric fetches above. The scene may have
  // been changed to a non-switcher scene mid-cycle, which flips `switcher` off
  // via the CurrentProgramSceneChanged handler. Without this we'd override the
  // manual scene with a stale target computed before the change.
  if (!canAutoSwitch(config)) return;

  try {
    setPendingSceneReason(targetScene, reason);
    await obs.call('SetCurrentProgramScene', {
      sceneName: targetScene
    });

    lastAutoScene = targetScene;

    console.log(`[BSNJS] ${await gettimedate()} | Auto switched to ${targetScene}`);

  } catch (err) {
    pendingSceneReason = null;
    console.log(`[BSNJS] ${await gettimedate()} | OBS switch failed: ${err.code}`);
  }
}

// =====================================================================
//  WEB DASHBOARD
// =====================================================================

const STREAM_SERVER_TYPES = ['nginx', 'irlhosting', 'NodeMediaServer', 'Nimble', 'SrtLiveServer', 'mediamtx', 'streamertools'];

function getChatState() {
  if (!chatClient) return 'disconnected';
  try {
    const state = chatClient.readyState();
    if (state === 'OPEN') return 'connected';
    if (state === 'CONNECTING') return 'connecting';
  } catch {
    // ignore
  }
  return 'disconnected';
}

function buildDashboardState() {
  const config = appConfig;
  if (!config) return null;

  const switcherConfig = config.control?.ingest?.switcher || {};
  const servers = getConfiguredServers(config);
  const mainServer = servers[0] || null;
  const onlyWhenStreaming = switcherConfig['only-switch-when-streaming'] === true;

  return {
    now: Date.now(),
    obs: obsState,
    chat: getChatState(),
    stream: obsState === 'connected'
      ? streamStatusCache
      : { active: false, reconnecting: false, durationMs: 0, at: Date.now() },
    programScene,
    obsScenes: obsSceneList,
    autoSwitch: {
      enabled: autoSwitchEnabled,
      engaged: autoSwitchEnabled && switcher,
      waitingForStream: onlyWhenStreaming && !streamIsActive
    },
    switcherName: switcherConfig.name || 'Switcher',
    scenes: {
      normal: switcherConfig.scenes?.normal || '',
      low: switcherConfig.scenes?.low || '',
      brb: switcherConfig.scenes?.brb || ''
    },
    triggers: {
      low: Number(switcherConfig.trigger?.low) || 0,
      offline: Number(switcherConfig.trigger?.offline) || 0,
      highRtt: Number(switcherConfig.trigger?.highRtt) || 0,
      msTriggerCheck: Number(switcherConfig.trigger?.msTriggerCheck) || 1500
    },
    activeServerId: activeServerKey,
    mainServerId: mainServer ? mainServer.serverId : null,
    canSetMain: Array.isArray(switcherConfig.streamServers),
    servers: servers.map((server) => {
      const status = latestServerStatus.get(server.serverId) || {};
      return {
        serverId: server.serverId,
        name: server.name || server.key,
        type: server.type,
        prio: server.prio,
        enabled: server.enabled !== false,
        scene: server.scene,
        kbps: status.kbps ?? null,
        rtt: status.rtt ?? null,
        highRtt: Boolean(status.highRtt),
        online: Boolean(status.online),
        updatedAt: status.at || null,
        history: (serverHistory.get(server.serverId) || []).map((point) => [point.t, point.kbps])
      };
    }),
    activity: activityLog.slice(0, 50)
  };
}

let dashboardBroadcastQueued = false;

function broadcastDashboardState() {
  if (!sseClients.size || dashboardBroadcastQueued) return;
  dashboardBroadcastQueued = true;

  setImmediate(() => {
    dashboardBroadcastQueued = false;
    const state = buildDashboardState();
    if (!state) return;

    const payload = `data: ${JSON.stringify(state)}\n\n`;
    for (const res of sseClients) {
      try {
        res.write(payload);
      } catch {
        // dropped client is cleaned up on 'close'
      }
    }
  });
}

async function refreshObsSceneList() {
  if (obsState !== 'connected') return;
  try {
    const list = await obs.call('GetSceneList');
    // OBS returns scenes bottom-to-top; reverse to match the OBS UI order.
    obsSceneList = list.scenes.map((scene) => scene.sceneName).reverse();
    if (list.currentProgramSceneName) programScene = list.currentProgramSceneName;
    broadcastDashboardState();
  } catch {
    // ignore
  }
}

function safeEqual(a, b) {
  const ha = crypto.createHash('sha256').update(String(a)).digest();
  const hb = crypto.createHash('sha256').update(String(b)).digest();
  return crypto.timingSafeEqual(ha, hb);
}

function requireDashboardAuth(req, res, next) {
  const user = appConfig?.user || {};
  const expectedName = String(user.name || '');
  const expectedPassword = String(user.password || '');

  if (!expectedName && !expectedPassword) return next();

  const header = String(req.headers.authorization || '');
  const [scheme, encoded] = header.split(' ');

  if (scheme === 'Basic' && encoded) {
    const decoded = Buffer.from(encoded, 'base64').toString('utf8');
    const sep = decoded.indexOf(':');
    const name = sep >= 0 ? decoded.slice(0, sep) : decoded;
    const password = sep >= 0 ? decoded.slice(sep + 1) : '';
    const nameOk = safeEqual(name, expectedName);
    const passOk = safeEqual(password, expectedPassword);
    if (nameOk && passOk) return next();
  }

  res.set('WWW-Authenticate', 'Basic realm="BSNJS", charset="UTF-8"');
  res.status(401).send('Authentication required');
}

function toBool(value, fallback) {
  if (value === undefined) return fallback;
  return coerceConfigBoolean(value, fallback);
}

function toPositiveNumber(value, fallback, { min = 0, integer = true } = {}) {
  if (value === undefined || value === null || value === '') return fallback;
  const n = Number(value);
  if (!Number.isFinite(n) || n < min) throw new Error(`Invalid number: ${value}`);
  return integer ? Math.round(n) : n;
}

function toTrimmedString(value, fallback) {
  if (value === undefined || value === null) return fallback;
  return String(value).trim();
}

function getSettingsPayload(config) {
  const switcherConfig = config.control?.ingest?.switcher || {};
  return {
    user: { name: config.user?.name || '' },
    web: {
      port: Number(config.web?.port) || BSNJS_API_PORT,
      host: config.web?.host || '0.0.0.0'
    },
    OBS: {
      addr: config.OBS?.addr || 'localhost',
      port: Number(config.OBS?.port) || 4455,
      hasPassword: Boolean(config.OBS?.password),
      'record-when-streaming': config.OBS?.['record-when-streaming'] === true
    },
    switcher: {
      name: switcherConfig.name || '',
      enabled: switcherConfig.enabled !== false,
      'log-bitrate-in-console': switcherConfig['log-bitrate-in-console'] === true,
      'only-switch-when-streaming': switcherConfig['only-switch-when-streaming'] === true,
      'lock-last-selected-main-ingest': coerceConfigBoolean(switcherConfig['lock-last-selected-main-ingest'], true),
      'auto-stop-on-raid': switcherConfig['auto-stop-on-raid'] === true,
      scenes: {
        normal: switcherConfig.scenes?.normal || '',
        low: switcherConfig.scenes?.low || '',
        brb: switcherConfig.scenes?.brb || ''
      },
      trigger: {
        msTriggerCheck: Number(switcherConfig.trigger?.msTriggerCheck) || 1000,
        low: Number(switcherConfig.trigger?.low) || 0,
        offline: Number(switcherConfig.trigger?.offline) || 0,
        highRtt: Number(switcherConfig.trigger?.highRtt) || 0
      }
    },
    // Sorted by priority: the settings page uses list order as priority.
    streamServers: Array.isArray(switcherConfig.streamServers)
      ? switcherConfig.streamServers
          .map((entry, index) => ({ entry, index }))
          .sort((a, b) => (Number(a.entry.prio) || 999) - (Number(b.entry.prio) || 999) || a.index - b.index)
          .map(({ entry }) => entry)
      : null,
    streamServerTypes: STREAM_SERVER_TYPES,
    chat: {
      prefix: config.chat?.prefix || '!',
      channel: config.chat?.channel || '',
      'bot-username': config.chat?.['bot-username'] || ''
    },
    obsScenes: obsSceneList
  };
}

function normalizeStreamServers(input) {
  if (!Array.isArray(input)) throw new Error('streamServers must be a list');

  return input.map((entry, index) => {
    if (!entry || typeof entry !== 'object') throw new Error(`Server #${index + 1} is invalid`);

    const name = toTrimmedString(entry.name, '');
    if (!name) throw new Error(`Server #${index + 1} needs a name`);

    const streamServer = entry.streamServer && typeof entry.streamServer === 'object' ? { ...entry.streamServer } : null;
    if (!streamServer || !streamServer.type) throw new Error(`${name}: choose a server type`);

    const knownType = STREAM_SERVER_TYPES.find((type) => type.toLowerCase() === String(streamServer.type).toLowerCase());
    if (!knownType) throw new Error(`${name}: unsupported server type "${streamServer.type}"`);
    streamServer.type = knownType;

    for (const [key, value] of Object.entries(streamServer)) {
      if (typeof value === 'string') streamServer[key] = value.trim();
    }

    if (streamServer.auth && typeof streamServer.auth === 'object') {
      const username = toTrimmedString(streamServer.auth.username, '');
      const password = String(streamServer.auth.password ?? '');
      if (!username && !password) delete streamServer.auth;
      else streamServer.auth = { username, password };
    }

    return {
      ...entry,
      name,
      streamServer,
      scene: toTrimmedString(entry.scene, ''),
      prio: index + 1,
      enabled: toBool(entry.enabled, true)
    };
  });
}

async function applySettings(config, body) {
  const notes = [];

  const previousObs = JSON.stringify([config.OBS.addr, config.OBS.port, config.OBS.password]);
  const previousServers = JSON.stringify(config.control.ingest.switcher.streamServers || null);
  const previousWeb = JSON.stringify([config.web?.port, config.web?.host]);

  // Validate everything into a draft first so a bad value doesn't half-apply.
  const draft = JSON.parse(JSON.stringify(config));
  const draftSwitcher = draft.control.ingest.switcher;

  if (body.switcher) {
    const s = body.switcher;
    draftSwitcher.name = toTrimmedString(s.name, draftSwitcher.name);
    draftSwitcher.enabled = toBool(s.enabled, draftSwitcher.enabled !== false);
    draftSwitcher['log-bitrate-in-console'] = toBool(s['log-bitrate-in-console'], draftSwitcher['log-bitrate-in-console']);
    draftSwitcher['only-switch-when-streaming'] = toBool(s['only-switch-when-streaming'], draftSwitcher['only-switch-when-streaming']);
    draftSwitcher['lock-last-selected-main-ingest'] = toBool(s['lock-last-selected-main-ingest'], draftSwitcher['lock-last-selected-main-ingest']);
    draftSwitcher['auto-stop-on-raid'] = toBool(s['auto-stop-on-raid'], draftSwitcher['auto-stop-on-raid']);

    if (s.scenes) {
      draftSwitcher.scenes = draftSwitcher.scenes || {};
      for (const key of ['normal', 'low', 'brb']) {
        const value = toTrimmedString(s.scenes[key], draftSwitcher.scenes[key]);
        if (!value) throw new Error(`The ${key.toUpperCase()} scene can't be empty`);
        draftSwitcher.scenes[key] = value;
      }
    }

    if (s.trigger) {
      draftSwitcher.trigger = draftSwitcher.trigger || {};
      draftSwitcher.trigger.msTriggerCheck = toPositiveNumber(s.trigger.msTriggerCheck, draftSwitcher.trigger.msTriggerCheck, { min: 250 });
      draftSwitcher.trigger.low = toPositiveNumber(s.trigger.low, draftSwitcher.trigger.low);
      draftSwitcher.trigger.offline = toPositiveNumber(s.trigger.offline, draftSwitcher.trigger.offline);
      draftSwitcher.trigger.highRtt = toPositiveNumber(s.trigger.highRtt, draftSwitcher.trigger.highRtt);
      if (draftSwitcher.trigger.offline >= draftSwitcher.trigger.low) {
        throw new Error('The BRB (offline) threshold must be lower than the LOW threshold');
      }
    }
  }

  if (body.streamServers !== undefined) {
    draftSwitcher.streamServers = normalizeStreamServers(body.streamServers);
  }

  if (body.OBS) {
    draft.OBS.addr = toTrimmedString(body.OBS.addr, draft.OBS.addr) || 'localhost';
    draft.OBS.port = toPositiveNumber(body.OBS.port, draft.OBS.port, { min: 1 });
    if (typeof body.OBS.password === 'string' && body.OBS.password !== '') {
      draft.OBS.password = body.OBS.password;
    }
    draft.OBS['record-when-streaming'] = toBool(body.OBS['record-when-streaming'], draft.OBS['record-when-streaming']);
  }

  if (body.chat) {
    const prefix = toTrimmedString(body.chat.prefix, draft.chat?.prefix);
    if (!prefix) throw new Error('The chat command prefix can\'t be empty');
    draft.chat = draft.chat || {};
    draft.chat.prefix = prefix;
  }

  if (body.user) {
    draft.user = draft.user || {};
    const name = toTrimmedString(body.user.name, draft.user.name);
    if (!name) throw new Error('The dashboard username can\'t be empty');
    if (name !== draft.user.name) notes.push('Dashboard username changed: your browser will ask you to sign in again.');
    draft.user.name = name;
    if (typeof body.user.password === 'string' && body.user.password !== '') {
      draft.user.password = body.user.password;
      notes.push('Dashboard password changed: your browser will ask you to sign in again.');
    }
  }

  if (body.web) {
    draft.web = draft.web || {};
    draft.web.port = toPositiveNumber(body.web.port, draft.web.port ?? BSNJS_API_PORT, { min: 1 });
    draft.web.host = toTrimmedString(body.web.host, draft.web.host ?? '0.0.0.0') || '0.0.0.0';
  }

  // Commit the draft into the live config object (shared by every subsystem).
  for (const key of Object.keys(draft)) {
    config[key] = draft[key];
  }
  saveConfig(config);

  autoSwitchEnabled = config.control.ingest.switcher.enabled !== false;

  if (JSON.stringify(config.control.ingest.switcher.streamServers || null) !== previousServers) {
    serverHistory.clear();
    latestServerStatus.clear();
    latestServerBitrates.clear();
    mediamtxState.clear();
    activeServerKey = null;
    forcedServerId = null;
  }

  if (programScene) {
    switcher = getSwitcherScenes(config).includes(programScene);
  }

  if (JSON.stringify([config.OBS.addr, config.OBS.port, config.OBS.password]) !== previousObs) {
    notes.push('Reconnecting to OBS with the new connection settings.');
    if (obsState === 'connected') {
      try {
        await obs.disconnect();
      } catch {
        // ConnectionClosed handler takes care of reconnecting
      }
    }
  }

  if (JSON.stringify([config.web?.port, config.web?.host]) !== previousWeb) {
    notes.push('Restart BSNJS to move the dashboard to the new address/port.');
  }

  addActivity('Settings updated', 'From dashboard');
  kickSwitcherLoop(config);

  return notes;
}

function setMainIngest(config, serverId) {
  const entries = config.control?.ingest?.switcher?.streamServers;
  if (!Array.isArray(entries)) throw new Error('Main ingest can only be changed for "streamServers" configs');

  const match = /^s(\d+)$/.exec(String(serverId || ''));
  const index = match ? Number(match[1]) : -1;
  const target = entries[index];
  if (!target) throw new Error('Unknown stream server');
  if (!coerceConfigBoolean(target.enabled, true)) {
    throw new Error(`${target.name || 'This server'} is disabled. Enable it in settings first.`);
  }

  const ordered = entries
    .map((entry, i) => ({ entry, i, prio: Number(entry.prio) }))
    .sort((a, b) => {
      const pa = Number.isFinite(a.prio) && a.prio > 0 ? a.prio : 999;
      const pb = Number.isFinite(b.prio) && b.prio > 0 ? b.prio : 999;
      return pa - pb || a.i - b.i;
    })
    .filter((item) => item.i !== index);

  ordered.unshift({ entry: target, i: index });
  ordered.forEach((item, rank) => {
    item.entry.prio = rank + 1;
  });

  saveConfig(config);

  activeServerKey = `s${index}`;
  forcedServerId = `s${index}`;

  return target.name || `Server ${index + 1}`;
}

function startDashboard(config) {
  const web = config.web || {};
  if (web.enabled === false) return null;

  const port = Number(web.port) || BSNJS_API_PORT;
  const host = web.host || '0.0.0.0';

  app.use(requireDashboardAuth);
  app.use(express.json({ limit: '256kb' }));

  // Basic-auth credentials are sent automatically by the browser, so require a
  // custom header on every write: other sites can't add it without CORS.
  app.use('/api', (req, res, next) => {
    if (req.method !== 'GET' && req.get('X-BSNJS') !== '1') {
      return res.status(403).json({ error: 'Missing request header' });
    }
    next();
  });

  app.use(express.static(path.join(__dirname, 'public'), { extensions: ['html'] }));

  app.get('/api/state', (req, res) => {
    res.json(buildDashboardState());
  });

  app.get('/api/events', (req, res) => {
    res.set({
      'Content-Type': 'text/event-stream',
      'Cache-Control': 'no-cache, no-transform',
      Connection: 'keep-alive',
      'X-Accel-Buffering': 'no'
    });
    res.flushHeaders();
    res.write(`retry: 3000\n\ndata: ${JSON.stringify(buildDashboardState())}\n\n`);

    sseClients.add(res);
    const heartbeat = setInterval(() => res.write(': ping\n\n'), 20000);

    refreshObsStreamStatus().then(broadcastDashboardState);
    kickSwitcherLoop(config);

    req.on('close', () => {
      clearInterval(heartbeat);
      sseClients.delete(res);
    });
  });

  app.post('/api/stream', async (req, res) => {
    const action = req.body?.action;
    if (action !== 'start' && action !== 'stop') return res.status(400).json({ error: 'Unknown action' });
    if (obsState !== 'connected') return res.status(409).json({ error: 'OBS is not connected' });

    try {
      const status = await obs.call('GetStreamStatus');
      if (action === 'start' && status.outputActive) return res.status(409).json({ error: 'Stream is already running' });
      if (action === 'stop' && !status.outputActive) return res.status(409).json({ error: 'Stream is already stopped' });

      setPendingStreamReason('From dashboard');
      await obs.call(action === 'start' ? 'StartStream' : 'StopStream');
      console.log(`[BSNJS] ${await gettimedate()} | Stream ${action === 'start' ? 'started' : 'stopped'} from dashboard`);
      res.json({ ok: true });
    } catch (err) {
      pendingStreamReason = null;
      res.status(500).json({ error: err.message || 'OBS request failed' });
    } finally {
      await refreshObsStreamStatus();
      broadcastDashboardState();
    }
  });

  app.post('/api/scene', async (req, res) => {
    const sceneName = String(req.body?.sceneName || '').trim();
    if (!sceneName) return res.status(400).json({ error: 'Missing scene name' });
    if (obsState !== 'connected') return res.status(409).json({ error: 'OBS is not connected' });

    try {
      setPendingSceneReason(sceneName, 'Manual · dashboard');
      await obs.call('SetCurrentProgramScene', { sceneName });
      lastAutoScene = sceneName;
      res.json({ ok: true });
    } catch (err) {
      pendingSceneReason = null;
      res.status(500).json({ error: err.message || 'Scene switch failed' });
    }
  });

  app.post('/api/autoswitch', (req, res) => {
    const enabled = req.body?.enabled;
    if (typeof enabled !== 'boolean') return res.status(400).json({ error: 'enabled must be true or false' });

    autoSwitchEnabled = enabled;
    config.control.ingest.switcher.enabled = enabled;
    saveConfig(config);

    if (enabled && programScene && getSwitcherScenes(config).includes(programScene)) {
      switcher = true;
    }

    addActivity(`Auto switch ${enabled ? 'on' : 'off'}`, 'From dashboard');
    kickSwitcherLoop(config);
    res.json({ ok: true });
  });

  app.post('/api/main-ingest', (req, res) => {
    try {
      const name = setMainIngest(config, req.body?.serverId);
      addActivity(`Main ingest → ${name}`, 'From dashboard');
      console.log(`[BSNJS] Main ingest set to ${name} from dashboard`);
      kickSwitcherLoop(config);
      res.json({ ok: true });
    } catch (err) {
      res.status(400).json({ error: err.message });
    }
  });

  app.get('/api/settings', (req, res) => {
    res.json(getSettingsPayload(config));
  });

  app.put('/api/settings', async (req, res) => {
    try {
      const notes = await applySettings(config, req.body || {});
      res.json({ ok: true, notes, settings: getSettingsPayload(config) });
    } catch (err) {
      res.status(400).json({ error: err.message });
    }
  });

  const server = app.listen(port, host, async () => {
    const shownHost = host === '0.0.0.0' ? 'localhost' : host;
    console.log(chalk.greenBright(`[BSNJS] ${await gettimedate()} | Dashboard running at http://${shownHost}:${port}`));
    if (config.user?.password === 'DefaultPassword') {
      console.log(chalk.yellow(`[BSNJS] ${await gettimedate()} | Dashboard is using the default password, change it in Settings`));
    }
  });

  server.on('error', async (err) => {
    console.log(chalk.red(`[BSNJS] ${await gettimedate()} | Dashboard failed to start on port ${port}: ${err.message}`));
  });

  return port;
}

async function StartApp() {
  const config = JSON.parse(fs.readFileSync(CONFIG_PATH, 'utf8'))
  appConfig = config;

  autoSwitchEnabled = coerceConfigBoolean(config.control.ingest.switcher.enabled, true);

  const dashboardPort = startDashboard(config);
  if (dashboardPort !== BSNJS_API_PORT) {
    // When they share a port, the dashboard listener also serves the CloudflareStat route.
    maybeStartCloudflareApi();
  }

  console.log(chalk.bgGray.black(`[BSNJS] ------------------------------`))
  console.log(`[BSNJS] ${await gettimedate()} | Currently logged in as ${chalk.bold(config.user.name)}`)
  console.log(`[BSNJS] ${await gettimedate()} | Switcher Enabled value: ${chalk.bold(config.control.ingest.switcher.enabled)}`)
  const configuredServers = getConfiguredServers(config);
  const serverSummary = configuredServers.length
    ? configuredServers.map((item) => `${item.name || item.key}(prio:${item.prio})`).join(', ')
    : 'No servers configured';
  console.log(`[BSNJS] ${await gettimedate()} | Ingest servers: ${chalk.bold(serverSummary)}`)
  console.log(chalk.bgGray.black(`[BSNJS] ------------------------------`))

  // The loop always runs: it switches scenes when allowed and feeds the dashboard.
  startAdaptiveSwitcherLoop(config);

  await connectOBS(config);
  await connectChatAndPubSub(config);
}

StartApp()
