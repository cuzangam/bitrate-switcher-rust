# BSNJS

Bitrate-based OBS scene switcher with Twitch chat control, automatic Twitch token refresh, and optional raid auto-stop.

## Features

- Connects to OBS via WebSocket v5
- Auto-switches scenes based on bitrate
- Supports stream stats from:
  - NGINX RTMP stats XML
  - IRLHosting stats JSON
  - Node-Media-Server API
  - Nimble Streamer API (bitrate + RTT trigger)
  - SRT Live Server stats JSON
  - MediaMTX Prometheus metrics
  - Cloudflare Stream (UID)
- Twitch IRC chat commands with configurable prefix
- Moderator-only control commands (`fix`, `ss`, `start`, `stop`, `status`)
- Twitch OAuth access token validation + refresh
- Optional auto-stop stream on raid

---

## Requirements

- Windows (the `bsnjs.exe` program) or Node.js 18+ (the original `index.js`)
- OBS Studio 30.2+ with WebSocket enabled (default port `4455`)

### Run the .exe (no Node.js needed)

1. Download `bsnjs.exe` from the GitHub release (or build it, see below) and put it in its own folder.
2. Run it. On first start it creates an empty `config.json` next to the `.exe`.
3. Open `http://localhost:8099` (user `admin`, password `DefaultPassword`), go to **Settings** and fill in
   OBS, scenes and stream servers. Change the dashboard password there too.
4. For Twitch chat, put the chat values in `config.json` (see below) and restart `bsnjs.exe`.

The dashboard pages are built into the `.exe`; the `public/` folder isn't needed next to it.

### Build the .exe

Install Rust from https://rustup.rs, then in this folder:

```bash
cargo build --release
```

The program is `target/release/bsnjs.exe`.

### Run with Node.js

```bash
npm install
node index.js
```

---

## Web dashboard

BSNJS serves a live dashboard at `http://localhost:8099` (log in with `user.name` / `user.password` from `config.json`).

- Live bitrate/RTT graph, on-air scene, stream timer and activity log
- **Make main** on a stream server sets it to priority 1 (rewrites `prio` in `config.json`) and switches to it
- Tap a scene to switch, toggle auto switch, start/stop the stream (with confirmation)
- **Settings** page edits the switcher, thresholds, scenes, stream servers, OBS connection, chat prefix and dashboard login

Optional config:

```json
"web": { "port": 8099, "host": "0.0.0.0", "enabled": true }
```

---

## Configuration

Copy `config.example.json` to `config.json`, then edit `config.json` (`bsnjs.exe` creates it for you on first run).
`config.json` holds your passwords and tokens, so it is kept out of git.

### OBS

```json
"OBS": {
  "addr": "localhost",
  "password": "YOUR_OBS_WEBSOCKET_PASSWORD",
  "port": 4455,
  "record-when-streaming": true
}
```

### Switcher

```json
"control": {
  "ingest": {
    "switcher": {
      "enabled": true,
      "name": "Main Switcher",
      "log-bitrate-in-console": true,
      "only-switch-when-streaming": false,
      "auto-stop-on-raid": true,
      "scenes": {
        "normal": "LIVE",
        "low": "LOW",
        "brb": "BRB"
      },
      "trigger": {
        "msTriggerCheck": 1000,
        "low": 1500,
        "offline": 400,
        "highRtt": 250
      },
      "streamServers": [
        {
          "name": "Cloudflare Main",
          "streamServer": {
            "type": "cloudflare",
            "uid": "YOUR_UID"
          },
          "scene": "LOW_PRIMARY",
          "prio": 1,
          "enabled": true
        },
        {
          "name": "NGINX Backup",
          "streamServer": {
            "type": "nginx",
            "statsUrl": "http://localhost:9999/stat",
            "application": "live",
            "key": "live"
          },
          "scene": "LOW_BACKUP",
          "prio": 2,
          "enabled": true
        }
      ]
    }
  }
}
```

Notes:
- Use `streamServers` for ingest definitions.
- `prio: 1` is highest priority.
- `name` helps identify each server in logs and chat bitrate command output.
- `enabled: true/false` controls whether each server participates in switching.
- `log-bitrate-in-console` can be set at switcher level to force bitrate logs globally.
- `scenes.low` is the single shared LOW program scene.
- Each server `scene` is that server's NORMAL scene name.
- In `scenes.low`, add those server scenes as scene-items/sources.
- Switching behavior:
  - If all ingests are offline -> `brb`
  - For active server: `kbps <= offline` -> `brb`
  - For active server: `kbps <= low` OR Nimble RTT >= `highRtt` -> `scenes.low`
  - Inside `scenes.low`, all server scene-items are hidden except the active server `scene`
  - otherwise -> active server `scene` (normal)
- Manual lock behavior:
  - If you are on `low` or `brb`, the app does not auto-jump to a higher-priority ingest.
  - It stays on the current server selection until you manually switch scenes.
  - After manual switch to `normal`, switcher can pick highest priority again.

### Twitch Chat + OAuth

```json
"chat": {
  "access-token": "YOUR_ACCESS_TOKEN",
  "refresh-token": "YOUR_REFRESH_TOKEN",
  "client-id": "YOUR_CLIENT_ID",
  "client-secret": "YOUR_CLIENT_SECRET",
  "bot-username": "YOUR_BOT_USERNAME",
  "channel": "YOUR_CHANNEL",
  "prefix": "!"
}
```

Token behavior:
- Access token is validated on startup.
- If expired/invalid, token is refreshed automatically.
- Updated tokens are saved back to `config.json`.

---

## Stream Server Types

Every server type works the same way with scenes:
- `scene` is that server's own scene (for example `LOW_NGINX`, `LOW_SRT`, `LOW_MEDIAMTX`).
- Add **every** server scene as a source inside your `scenes.low` scene, so the LOW scene holds all of them.
- When the switcher goes to LOW, it shows only the active server's source and hides the rest.

### 1) NGINX RTMP

```json
{
  "streamServer": {
    "type": "nginx",
    "statsUrl": "http://localhost:9999/stat",
    "application": "live",
    "key": "live"
  },
  "scene": "LOW_NGINX",
  "prio": 2,
  "enabled": true
}
```

### 2) IRLHosting

```json
{
  "streamServer": {
    "type": "irlhosting",
    "statsUrl": "http://host:8181/stats",
    "publisher": "publish/live/feed1"
  },
  "scene": "LOW_IRL",
  "prio": 2,
  "enabled": true
}
```

### 3) Node-Media-Server

```json
{
  "streamServer": {
    "type": "NodeMediaServer",
    "statsUrl": "http://localhost:8000/api/streams",
    "application": "publish",
    "key": "live",
    "auth": {
      "username": "admin",
      "password": "admin"
    }
  },
  "scene": "LOW_NMS",
  "prio": 2,
  "enabled": true
}
```

`auth` is optional.

### 4) Nimble Streamer (SRT)

```json
{
  "streamServer": {
    "type": "Nimble",
    "statsUrl": "http://nimble:8082",
    "id": "0.0.0.0:1234",
    "application": "live",
    "key": "srt"
  },
  "scene": "LOW_NIMBLE",
  "prio": 2,
  "enabled": true
}
```

Nimble can trigger low scene by bitrate or RTT (`trigger.highRtt`).

### 5) SRT Live Server

```json
{
  "streamServer": {
    "type": "SrtLiveServer",
    "statsUrl": "http://localhost:8181/stats",
    "publisher": "publish/live/feed1"
  },
  "scene": "LOW_SRT",
  "prio": 2,
  "enabled": true
}
```

### 6) Cloudflare Stream

Configure only `uid` for Cloudflare server entries:

```json
{
  "streamServer": {
    "type": "cloudflare",
    "uid": "YOUR_UID"
  },
  "scene": "LOW_CF",
  "prio": 1,
  "enabled": true
}
```

How bitrate is read:
- Calls StreamerTools endpoint directly:
  - `https://streamertools.org/api/v1/cloudflarestat?uid=<uid>`
- The endpoint response is used as bitrate kbps.

No Cloudflare API token/account environment variables are required for this mode.

Optional built-in CloudflareStat API route:
- Enable with `BSNJS_ENABLE_CLOUDFLARE_API=true`
- Port via `BSNJS_API_PORT` (default `8099`)
- Route: `GET /api/v1/cloudflarestat?uid=<uid>`

### 7) MediaMTX

```json
{
  "streamServer": {
    "type": "mediamtx",
    "statsUrl": "http://localhost:9998/metrics",
    "path": "live/feed"
  },
  "scene": "LOW_MEDIAMTX",
  "prio": 2,
  "enabled": true
}
```

- `scene` (`LOW_MEDIAMTX`) must also be added as a source inside your `scenes.low` scene, like every other server scene.
- `statsUrl` is the MediaMTX Prometheus metrics endpoint. Enable it in `mediamtx.yml` with `metrics: yes` (default address `:9998`).
- `path` is the MediaMTX path name the feed publishes to. If `path` is missing, `publisher` and then `key` are used instead.
- Bitrate is worked out from the change in received bytes between checks (`paths_bytes_received`, `paths_inbound_bytes`, `srt_conns_bytes_received` or `webrtc_sessions_bytes_received`). On the first check after startup, the SRT receive rate (`srt_conns_mbps_receive_rate`) is used when it's available.
- If the path isn't publishing, the bitrate reads as `0`.

---

## Chat Commands

All commands use the configured `chat.prefix`.

### Public

- `!b`
- `!bitrate`

Returns all current server bitrates in one line:
- `Name: bitrate | Name: bitrate`

### Moderator+ only

- `!f`
- `!fix`
  - Restarts media inputs (`ffmpeg_source`, `vlc_source`)
- `!ss <scene name>`
  - Switches current program scene
- `!start`
  - Starts OBS stream
- `!stop`
  - Stops OBS stream
- `!status`
  - Reports OBS connection, stream state, current scene, switcher state, and bitrate

Moderator+ means Twitch moderator or broadcaster.

---

## Raid Auto-Stop

If enabled:

```json
"auto-stop-on-raid": true
```

The app stops the stream when your outgoing raid goes through (detected from Twitch chat notices). Cancelling the raid cancels the stop.

---

## Troubleshooting

- **OBS not connected**
  - Verify OBS WebSocket password, address, and port.
- **Commands not responding**
  - Check `chat.prefix`, `channel`, and `bot-username`.
- **Auth/token errors**
  - Confirm `client-id`, `client-secret`, and `refresh-token` are valid.
- **No bitrate switching**
  - Verify selected `server` type and stats endpoint data.

---

## Security Notes

- Keep `config.json` secret (contains OAuth credentials).
- Do not commit real tokens/client secret to public repositories.
- `.gitignore` already excludes `config.json`, backups (`*.bak`) and zips.
