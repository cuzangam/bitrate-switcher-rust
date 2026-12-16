//! Dashboard web server: basic auth, embedded static files, SSE and the JSON API.

use std::collections::HashMap;
use std::convert::Infallible;
use std::sync::atomic::Ordering;
use std::sync::Arc;
use std::time::Duration;

use axum::body::{Body, Bytes};
use axum::extract::{DefaultBodyLimit, Query, Request, State};
use axum::http::{header, HeaderValue, Method, StatusCode, Uri};
use axum::middleware::{self, Next};
use axum::response::{IntoResponse, Response};
use axum::routing::{get, post};
use axum::{Json, Router};
use base64::Engine;
use obws::requests::scenes::SceneId;
use serde_json::{json, Map, Value};
use sha2::{Digest, Sha256};
use tokio::sync::broadcast;

use crate::app::{
    at, coerce_bool, configured_servers, js_num_opt, js_number, js_string, now_ms, num_value, str_at, switcher_cfg,
    switcher_scenes, truthy, App, ObsState,
};
use crate::logc;
use crate::obs::refresh_stream_status;

const STREAM_SERVER_TYPES: [&str; 7] =
    ["nginx", "irlhosting", "NodeMediaServer", "Nimble", "SrtLiveServer", "mediamtx", "streamertools"];

type ApiResult = Result<Response, Response>;

fn api_error(code: StatusCode, msg: impl Into<String>) -> Response {
    (code, Json(json!({ "error": msg.into() }))).into_response()
}

fn ok() -> Response {
    Json(json!({ "ok": true })).into_response()
}

/// `Number(x) || fallback`
fn num_or(v: Option<&Value>, fallback: f64) -> Value {
    let n = js_num_opt(v);
    if n.is_nan() || n == 0.0 {
        num_value(fallback)
    } else {
        num_value(n)
    }
}

/// `x || ''`
fn str_or_empty(v: Option<&Value>) -> String {
    if truthy(v) {
        js_string(v.unwrap())
    } else {
        String::new()
    }
}

// ------------------------------------------------------------ dashboard state

pub fn dashboard_state(app: &Arc<App>) -> Option<Value> {
    let config = app.cfg();
    let sw = switcher_cfg(&config);
    let servers = configured_servers(&config);
    let only_streaming = sw.get("only-switch-when-streaming") == Some(&json!(true));
    let trig = sw.get("trigger").cloned().unwrap_or(json!({}));
    let scenes = sw.get("scenes").cloned().unwrap_or(json!({}));
    let st = app.st.lock().unwrap();

    let stream = if st.obs_state == ObsState::Connected {
        let c = &st.stream_cache;
        json!({ "active": c.active, "reconnecting": c.reconnecting, "durationMs": c.duration_ms, "at": c.at })
    } else {
        json!({ "active": false, "reconnecting": false, "durationMs": 0, "at": now_ms() })
    };

    let server_list: Vec<Value> = servers
        .iter()
        .map(|s| {
            let status = st.latest_server_status.get(&s.server_id).cloned().unwrap_or_default();
            let history: Vec<Value> = st
                .server_history
                .get(&s.server_id)
                .map(|h| h.iter().map(|(t, k)| json!([t, k.map(num_value)])).collect())
                .unwrap_or_default();
            json!({
                "serverId": s.server_id,
                "name": s.label(),
                "type": s.type_name(),
                "prio": num_value(s.prio),
                "enabled": s.enabled,
                "scene": s.scene,
                "kbps": status.kbps.map(num_value),
                "rtt": status.rtt.map(num_value),
                "highRtt": status.high_rtt,
                "online": status.online,
                "updatedAt": (status.at != 0).then_some(status.at),
                "history": history,
            })
        })
        .collect();

    let switcher_name = if truthy(sw.get("name")) { js_string(&sw["name"]) } else { "Switcher".into() };
    Some(json!({
        "now": now_ms(),
        "obs": st.obs_state.as_str(),
        "chat": st.chat_state,
        "stream": stream,
        "programScene": st.program_scene,
        "obsScenes": st.obs_scene_list,
        "autoSwitch": {
            "enabled": st.auto_switch_enabled,
            "engaged": st.auto_switch_enabled && st.switcher,
            "waitingForStream": only_streaming && !st.stream_is_active,
        },
        "switcherName": switcher_name,
        "scenes": {
            "normal": str_or_empty(scenes.get("normal")),
            "low": str_or_empty(scenes.get("low")),
            "brb": str_or_empty(scenes.get("brb")),
        },
        "triggers": {
            "low": num_or(trig.get("low"), 0.0),
            "offline": num_or(trig.get("offline"), 0.0),
            "highRtt": num_or(trig.get("highRtt"), 0.0),
            "msTriggerCheck": num_or(trig.get("msTriggerCheck"), 1500.0),
        },
        "activeServerId": st.active_server_key,
        "mainServerId": servers.first().map(|s| s.server_id.clone()),
        "canSetMain": sw.get("streamServers").is_some_and(Value::is_array),
        "servers": server_list,
        "activity": st.activity.iter().take(50).cloned().collect::<Vec<_>>(),
    }))
}

// ------------------------------------------------------------ settings

fn settings_payload(app: &App, config: &Value) -> Value {
    let sw = switcher_cfg(config);
    let trig = sw.get("trigger").cloned().unwrap_or(json!({}));
    let scenes = sw.get("scenes").cloned().unwrap_or(json!({}));
    let stream_servers = sw.get("streamServers").and_then(Value::as_array).map(|list| {
        let prio = |e: &Value| {
            let n = js_num_opt(e.get("prio"));
            if n.is_nan() || n == 0.0 {
                999.0
            } else {
                n
            }
        };
        let mut indexed: Vec<(usize, &Value)> = list.iter().enumerate().collect();
        indexed.sort_by(|(ia, a), (ib, b)| {
            prio(a).partial_cmp(&prio(b)).unwrap_or(std::cmp::Ordering::Equal).then(ia.cmp(ib))
        });
        Value::Array(indexed.into_iter().map(|(_, e)| e.clone()).collect())
    });
    let obs_scenes = app.st.lock().unwrap().obs_scene_list.clone();
    let chat_or = |k: &str, d: &str| {
        let v = at(config, &["chat", k]);
        if truthy(v) {
            js_string(v.unwrap())
        } else {
            d.to_string()
        }
    };
    let or_default = |s: String, d: &str| if s.is_empty() { d.to_string() } else { s };
    let web_host = or_default(str_or_empty(at(config, &["web", "host"])), "0.0.0.0");
    let obs_addr = or_default(str_or_empty(at(config, &["OBS", "addr"])), "localhost");
    json!({
        "user": { "name": str_or_empty(at(config, &["user", "name"])) },
        "web": {
            "port": num_or(at(config, &["web", "port"]), app.api_port as f64),
            "host": web_host,
        },
        "OBS": {
            "addr": obs_addr,
            "port": num_or(at(config, &["OBS", "port"]), 4455.0),
            "hasPassword": truthy(at(config, &["OBS", "password"])),
            "record-when-streaming": at(config, &["OBS", "record-when-streaming"]) == Some(&json!(true)),
        },
        "switcher": {
            "name": str_or_empty(sw.get("name")),
            "enabled": sw.get("enabled") != Some(&json!(false)),
            "log-bitrate-in-console": sw.get("log-bitrate-in-console") == Some(&json!(true)),
            "only-switch-when-streaming": sw.get("only-switch-when-streaming") == Some(&json!(true)),
            "lock-last-selected-main-ingest": coerce_bool(sw.get("lock-last-selected-main-ingest"), true),
            "auto-stop-on-raid": sw.get("auto-stop-on-raid") == Some(&json!(true)),
            "scenes": {
                "normal": str_or_empty(scenes.get("normal")),
                "low": str_or_empty(scenes.get("low")),
                "brb": str_or_empty(scenes.get("brb")),
            },
            "trigger": {
                "msTriggerCheck": num_or(trig.get("msTriggerCheck"), 1000.0),
                "low": num_or(trig.get("low"), 0.0),
                "offline": num_or(trig.get("offline"), 0.0),
                "highRtt": num_or(trig.get("highRtt"), 0.0),
            },
        },
        "streamServers": stream_servers,
        "streamServerTypes": STREAM_SERVER_TYPES,
        "chat": {
            "prefix": chat_or("prefix", "!"),
            "channel": chat_or("channel", ""),
            "bot-username": chat_or("bot-username", ""),
        },
        "obsScenes": obs_scenes,
    })
}

/// `toBool(value, fallback)`
fn to_bool(v: Option<&Value>, fallback: Option<Value>) -> Option<Value> {
    match v {
        None | Some(Value::Null) => fallback,
        Some(x) => Some(json!(coerce_bool(Some(x), truthy(fallback.as_ref())))),
    }
}

/// `toPositiveNumber(value, fallback, { min })` (rounded to an integer)
fn to_positive_number(v: Option<&Value>, fallback: Option<Value>, min: f64) -> Result<Option<Value>, String> {
    match v {
        None | Some(Value::Null) => Ok(fallback),
        Some(Value::String(s)) if s.is_empty() => Ok(fallback),
        Some(x) => {
            let n = js_number(x);
            if !n.is_finite() || n < min {
                return Err(format!("Invalid number: {}", js_string(x)));
            }
            Ok(Some(num_value((n + 0.5).floor())))
        }
    }
}

/// `toTrimmedString(value, fallback)`
fn to_trimmed(v: Option<&Value>, fallback: Option<Value>) -> Option<Value> {
    match v {
        None | Some(Value::Null) => fallback,
        Some(x) => Some(json!(js_string(x).trim())),
    }
}

fn set_opt(obj: &mut Map<String, Value>, key: &str, v: Option<Value>) {
    match v {
        Some(v) => {
            obj.insert(key.into(), v);
        }
        None => {
            obj.remove(key);
        }
    }
}

/// Get `obj[key]` as an object, creating it when it's missing or not an object.
fn obj_entry<'a>(obj: &'a mut Map<String, Value>, key: &str) -> &'a mut Map<String, Value> {
    let entry = obj.entry(key.to_string()).or_insert_with(|| json!({}));
    if !entry.is_object() {
        *entry = json!({});
    }
    entry.as_object_mut().unwrap()
}

fn normalize_stream_servers(input: &Value) -> Result<Value, String> {
    let Some(list) = input.as_array() else { return Err("streamServers must be a list".into()) };
    let mut out = Vec::new();
    for (index, entry) in list.iter().enumerate() {
        let Some(entry) = entry.as_object() else { return Err(format!("Server #{} is invalid", index + 1)) };
        let name = to_trimmed(entry.get("name"), None).map(|v| js_string(&v)).unwrap_or_default();
        if name.is_empty() {
            return Err(format!("Server #{} needs a name", index + 1));
        }
        let mut server = match entry.get("streamServer") {
            Some(Value::Object(o)) => o.clone(),
            Some(Value::Array(_)) => Map::new(),
            _ => return Err(format!("{name}: choose a server type")),
        };
        if !truthy(server.get("type")) {
            return Err(format!("{name}: choose a server type"));
        }
        let ty = js_string(&server["type"]);
        let Some(known) = STREAM_SERVER_TYPES.iter().find(|t| t.to_lowercase() == ty.to_lowercase()) else {
            return Err(format!("{name}: unsupported server type \"{ty}\""));
        };
        server.insert("type".into(), json!(known));
        for v in server.values_mut() {
            if let Value::String(s) = v {
                *s = s.trim().to_string();
            }
        }
        if let Some(Value::Object(auth)) = server.get("auth").cloned() {
            let username = to_trimmed(auth.get("username"), None).map(|v| js_string(&v)).unwrap_or_default();
            let password = match auth.get("password") {
                None | Some(Value::Null) => String::new(),
                Some(v) => js_string(v),
            };
            if username.is_empty() && password.is_empty() {
                server.remove("auth");
            } else {
                server.insert("auth".into(), json!({ "username": username, "password": password }));
            }
        }
        let mut e = entry.clone();
        e.insert("name".into(), json!(name));
        e.insert("streamServer".into(), Value::Object(server));
        e.insert("scene".into(), to_trimmed(entry.get("scene"), None).unwrap_or(json!("")));
        e.insert("prio".into(), json!(index + 1));
        e.insert("enabled".into(), to_bool(entry.get("enabled"), Some(json!(true))).unwrap_or(json!(true)));
        out.push(Value::Object(e));
    }
    Ok(Value::Array(out))
}

fn apply_settings(app: &Arc<App>, body: &Value) -> Result<Vec<String>, String> {
    let mut notes = Vec::new();
    let config = app.cfg();
    let obs_key = |c: &Value| {
        json!([at(c, &["OBS", "addr"]), at(c, &["OBS", "port"]), at(c, &["OBS", "password"])]).to_string()
    };
    let servers_key = |c: &Value| {
        at(c, &["control", "ingest", "switcher", "streamServers"]).cloned().unwrap_or(Value::Null).to_string()
    };
    let web_key = |c: &Value| json!([at(c, &["web", "port"]), at(c, &["web", "host"])]).to_string();
    let (prev_obs, prev_servers, prev_web) = (obs_key(&config), servers_key(&config), web_key(&config));

    // Validate everything into a draft first so a bad value doesn't half-apply.
    let mut draft = config.clone();
    if !draft.is_object() {
        draft = json!({});
    }
    let root = draft.as_object_mut().unwrap();

    {
        let sw = obj_entry(obj_entry(obj_entry(root, "control"), "ingest"), "switcher");
        if let Some(s) = body.get("switcher").filter(|v| truthy(Some(v))) {
            let v = to_trimmed(s.get("name"), sw.get("name").cloned());
            set_opt(sw, "name", v);
            let enabled_fallback = sw.get("enabled") != Some(&json!(false));
            let v = to_bool(s.get("enabled"), Some(json!(enabled_fallback)));
            set_opt(sw, "enabled", v);
            for k in ["log-bitrate-in-console", "only-switch-when-streaming", "lock-last-selected-main-ingest", "auto-stop-on-raid"] {
                let v = to_bool(s.get(k), sw.get(k).cloned());
                set_opt(sw, k, v);
            }
            if let Some(scenes_in) = s.get("scenes").filter(|v| truthy(Some(v))) {
                let scenes = obj_entry(sw, "scenes");
                for key in ["normal", "low", "brb"] {
                    let value = to_trimmed(scenes_in.get(key), scenes.get(key).cloned());
                    if !truthy(value.as_ref()) {
                        return Err(format!("The {} scene can't be empty", key.to_uppercase()));
                    }
                    set_opt(scenes, key, value);
                }
            }
            if let Some(t) = s.get("trigger").filter(|v| truthy(Some(v))) {
                let trig = obj_entry(sw, "trigger");
                let v = to_positive_number(t.get("msTriggerCheck"), trig.get("msTriggerCheck").cloned(), 250.0)?;
                set_opt(trig, "msTriggerCheck", v);
                for k in ["low", "offline", "highRtt"] {
                    let v = to_positive_number(t.get(k), trig.get(k).cloned(), 0.0)?;
                    set_opt(trig, k, v);
                }
                if let (Some(off), Some(low)) = (trig.get("offline"), trig.get("low")) {
                    if js_number(off) >= js_number(low) {
                        return Err("The BRB (offline) threshold must be lower than the LOW threshold".into());
                    }
                }
            }
        }
        if let Some(list) = body.get("streamServers") {
            sw.insert("streamServers".into(), normalize_stream_servers(list)?);
        }
    }

    if let Some(o) = body.get("OBS").filter(|v| truthy(Some(v))) {
        let obs = obj_entry(root, "OBS");
        let addr = to_trimmed(o.get("addr"), obs.get("addr").cloned());
        obs.insert("addr".into(), if truthy(addr.as_ref()) { addr.unwrap() } else { json!("localhost") });
        let v = to_positive_number(o.get("port"), obs.get("port").cloned(), 1.0)?;
        set_opt(obs, "port", v);
        if let Some(Value::String(p)) = o.get("password") {
            if !p.is_empty() {
                obs.insert("password".into(), json!(p));
            }
        }
        let v = to_bool(o.get("record-when-streaming"), obs.get("record-when-streaming").cloned());
        set_opt(obs, "record-when-streaming", v);
    }

    if let Some(c) = body.get("chat").filter(|v| truthy(Some(v))) {
        let chat = obj_entry(root, "chat");
        let prefix = to_trimmed(c.get("prefix"), chat.get("prefix").cloned());
        if !truthy(prefix.as_ref()) {
            return Err("The chat command prefix can't be empty".into());
        }
        set_opt(chat, "prefix", prefix);
    }

    if let Some(u) = body.get("user").filter(|v| truthy(Some(v))) {
        let user = obj_entry(root, "user");
        let name = to_trimmed(u.get("name"), user.get("name").cloned());
        if !truthy(name.as_ref()) {
            return Err("The dashboard username can't be empty".into());
        }
        if name.as_ref() != user.get("name") {
            notes.push("Dashboard username changed: your browser will ask you to sign in again.".into());
        }
        set_opt(user, "name", name);
        if let Some(Value::String(p)) = u.get("password") {
            if !p.is_empty() {
                user.insert("password".into(), json!(p));
                notes.push("Dashboard password changed: your browser will ask you to sign in again.".into());
            }
        }
    }

    if let Some(w) = body.get("web").filter(|v| truthy(Some(v))) {
        let api_port = app.api_port;
        let web = obj_entry(root, "web");
        let fallback = web.get("port").filter(|v| !v.is_null()).cloned().unwrap_or(json!(api_port));
        let v = to_positive_number(w.get("port"), Some(fallback), 1.0)?;
        set_opt(web, "port", v);
        let fallback = web.get("host").filter(|v| !v.is_null()).cloned().unwrap_or(json!("0.0.0.0"));
        let host = to_trimmed(w.get("host"), Some(fallback));
        web.insert("host".into(), if truthy(host.as_ref()) { host.unwrap() } else { json!("0.0.0.0") });
    }

    // Commit the draft.
    *app.config.lock().unwrap() = draft.clone();
    app.save_config();

    let servers_changed = servers_key(&draft) != prev_servers;
    {
        let mut st = app.st.lock().unwrap();
        st.auto_switch_enabled = at(&draft, &["control", "ingest", "switcher", "enabled"]) != Some(&json!(false));
        if servers_changed {
            st.server_history.clear();
            st.latest_server_status.clear();
            st.latest_server_bitrates.clear();
            st.mediamtx_state.clear();
            st.active_server_key = None;
            st.forced_server_id = None;
        }
        if let Some(scene) = st.program_scene.clone() {
            st.switcher = switcher_scenes(&draft).contains(&scene);
        }
    }

    if obs_key(&draft) != prev_obs {
        notes.push("Reconnecting to OBS with the new connection settings.".into());
        if app.obs_state() == ObsState::Connected {
            app.obs_reconnect.notify_one();
        }
    }
    if web_key(&draft) != prev_web {
        notes.push("Restart BSNJS to move the dashboard to the new address/port.".into());
    }

    app.add_activity("Settings updated", "From dashboard");
    app.kick_switcher();
    Ok(notes)
}

fn set_main_ingest(app: &App, server_id: Option<&Value>) -> Result<String, String> {
    let id = server_id.map(|v| if v.is_null() { String::new() } else { js_string(v) }).unwrap_or_default();
    let name = {
        let mut config = app.config.lock().unwrap();
        let Some(entries) = config
            .pointer_mut("/control/ingest/switcher/streamServers")
            .and_then(Value::as_array_mut)
        else {
            return Err("Main ingest can only be changed for \"streamServers\" configs".into());
        };
        let index = id
            .strip_prefix('s')
            .filter(|d| !d.is_empty() && d.chars().all(|c| c.is_ascii_digit()))
            .and_then(|d| d.parse::<usize>().ok());
        let Some(index) = index.filter(|i| entries.get(*i).is_some_and(|e| truthy(Some(e)))) else {
            return Err("Unknown stream server".into());
        };
        let target = &entries[index];
        let target_name = target.get("name").filter(|v| truthy(Some(v))).map(js_string);
        if !coerce_bool(target.get("enabled"), true) {
            return Err(format!("{} is disabled. Enable it in settings first.", target_name.as_deref().unwrap_or("This server")));
        }
        let prio = |e: &Value| {
            let n = js_num_opt(e.get("prio"));
            if n.is_finite() && n > 0.0 {
                n
            } else {
                999.0
            }
        };
        let mut ordered: Vec<usize> = (0..entries.len()).filter(|i| *i != index).collect();
        ordered.sort_by(|a, b| {
            prio(&entries[*a]).partial_cmp(&prio(&entries[*b])).unwrap_or(std::cmp::Ordering::Equal).then(a.cmp(b))
        });
        ordered.insert(0, index);
        for (rank, i) in ordered.into_iter().enumerate() {
            if let Some(obj) = entries[i].as_object_mut() {
                obj.insert("prio".into(), json!(rank + 1));
            }
        }
        target_name.unwrap_or_else(|| format!("Server {}", index + 1))
    };
    app.save_config();
    let mut st = app.st.lock().unwrap();
    let key = id;
    st.active_server_key = Some(key.clone());
    st.forced_server_id = Some(key);
    Ok(name)
}

// ------------------------------------------------------------ middleware

fn sha256(s: &str) -> [u8; 32] {
    Sha256::digest(s.as_bytes()).into()
}

fn safe_equal(a: &str, b: &str) -> bool {
    let (ha, hb) = (sha256(a), sha256(b));
    ha.iter().zip(hb.iter()).fold(0u8, |acc, (x, y)| acc | (x ^ y)) == 0
}

async fn require_auth(State(app): State<Arc<App>>, req: Request, next: Next) -> Response {
    let config = app.cfg();
    let expected_name = str_at(&config, &["user", "name"]);
    let expected_password = str_at(&config, &["user", "password"]);
    if expected_name.is_empty() && expected_password.is_empty() {
        return next.run(req).await;
    }
    let header = req.headers().get(header::AUTHORIZATION).and_then(|h| h.to_str().ok()).unwrap_or("");
    let mut parts = header.split(' ');
    if let (Some("Basic"), Some(encoded)) = (parts.next(), parts.next()) {
        if let Ok(bytes) = base64::engine::general_purpose::STANDARD.decode(encoded) {
            let decoded = String::from_utf8_lossy(&bytes);
            let (name, password) = decoded.split_once(':').unwrap_or((&decoded, ""));
            let name_ok = safe_equal(name, &expected_name);
            let pass_ok = safe_equal(password, &expected_password);
            if name_ok && pass_ok {
                return next.run(req).await;
            }
        }
    }
    let mut res = (StatusCode::UNAUTHORIZED, "Authentication required").into_response();
    res.headers_mut()
        .insert(header::WWW_AUTHENTICATE, HeaderValue::from_static("Basic realm=\"BSNJS\", charset=\"UTF-8\""));
    res
}

/// Basic-auth credentials are sent automatically by the browser, so require a
/// custom header on every write: other sites can't add it without CORS.
async fn require_write_header(req: Request, next: Next) -> Response {
    let path = req.uri().path();
    let is_api = path == "/api" || path.starts_with("/api/");
    if is_api && req.method() != Method::GET && req.method() != Method::HEAD {
        let ok = req.headers().get("x-bsnjs").and_then(|h| h.to_str().ok()) == Some("1");
        if !ok {
            return api_error(StatusCode::FORBIDDEN, "Missing request header");
        }
    }
    next.run(req).await
}

fn parse_body(body: &Bytes) -> Result<Value, Response> {
    if body.iter().all(u8::is_ascii_whitespace) {
        return Ok(json!({}));
    }
    serde_json::from_slice(body).map_err(|_| api_error(StatusCode::BAD_REQUEST, "Invalid JSON body"))
}

// ------------------------------------------------------------ static files

struct Asset {
    path: &'static str,
    bytes: &'static [u8],
    mime: &'static str,
}

const HTML: &str = "text/html; charset=UTF-8";
const JS: &str = "application/javascript; charset=UTF-8";
const CSS: &str = "text/css; charset=UTF-8";

static ASSETS: &[Asset] = &[
    Asset { path: "/index.html", bytes: include_bytes!("../public/index.html"), mime: HTML },
    Asset { path: "/settings.html", bytes: include_bytes!("../public/settings.html"), mime: HTML },
    Asset { path: "/common.js", bytes: include_bytes!("../public/common.js"), mime: JS },
    Asset { path: "/dashboard.js", bytes: include_bytes!("../public/dashboard.js"), mime: JS },
    Asset { path: "/settings.js", bytes: include_bytes!("../public/settings.js"), mime: JS },
    Asset { path: "/styles.css", bytes: include_bytes!("../public/styles.css"), mime: CSS },
    Asset { path: "/settings.css", bytes: include_bytes!("../public/settings.css"), mime: CSS },
];

async fn static_files(method: Method, uri: Uri) -> Response {
    let path = uri.path();
    let lookup = match path {
        "/" => "/index.html".to_string(),
        p if !p.contains('.') => format!("{}.html", p.trim_end_matches('/')),
        p => p.to_string(),
    };
    if method == Method::GET || method == Method::HEAD {
        if let Some(asset) = ASSETS.iter().find(|a| a.path == lookup) {
            return ([(header::CONTENT_TYPE, asset.mime), (header::CACHE_CONTROL, "no-cache")], asset.bytes)
                .into_response();
        }
    }
    (StatusCode::NOT_FOUND, format!("Cannot {method} {path}")).into_response()
}

// ------------------------------------------------------------ handlers

async fn get_state(State(app): State<Arc<App>>) -> Response {
    Json(dashboard_state(&app)).into_response()
}

struct SseClient(Arc<App>);
impl Drop for SseClient {
    fn drop(&mut self) {
        self.0.sse_clients.fetch_sub(1, Ordering::SeqCst);
    }
}

struct SseStream {
    first: Option<String>,
    rx: broadcast::Receiver<String>,
    ping: tokio::time::Interval,
    _client: SseClient,
}

async fn events(State(app): State<Arc<App>>) -> Response {
    let rx = app.sse_tx.subscribe();
    app.sse_clients.fetch_add(1, Ordering::SeqCst);
    let first = format!("retry: 3000\n\ndata: {}\n\n", dashboard_state(&app).unwrap_or(Value::Null));
    let ping = tokio::time::interval_at(
        tokio::time::Instant::now() + Duration::from_secs(20),
        Duration::from_secs(20),
    );
    let state = SseStream { first: Some(first), rx, ping, _client: SseClient(Arc::clone(&app)) };

    {
        let app = Arc::clone(&app);
        tokio::spawn(async move {
            refresh_stream_status(&app).await;
            app.broadcast();
        });
    }
    app.kick_switcher();

    let stream = futures_util::stream::unfold(state, |mut s| async move {
        if let Some(first) = s.first.take() {
            return Some((Ok::<_, Infallible>(first), s));
        }
        loop {
            tokio::select! {
                msg = s.rx.recv() => match msg {
                    Ok(m) => return Some((Ok(m), s)),
                    Err(broadcast::error::RecvError::Lagged(_)) => continue,
                    Err(broadcast::error::RecvError::Closed) => return None,
                },
                _ = s.ping.tick() => return Some((Ok(": ping\n\n".to_string()), s)),
            }
        }
    });

    Response::builder()
        .header(header::CONTENT_TYPE, "text/event-stream")
        .header(header::CACHE_CONTROL, "no-cache, no-transform")
        .header(header::CONNECTION, "keep-alive")
        .header("X-Accel-Buffering", "no")
        .body(Body::from_stream(stream))
        .unwrap()
}

async fn post_stream(State(app): State<Arc<App>>, body: Bytes) -> ApiResult {
    let body = parse_body(&body)?;
    let action = body.get("action").and_then(Value::as_str).unwrap_or("");
    if action != "start" && action != "stop" {
        return Err(api_error(StatusCode::BAD_REQUEST, "Unknown action"));
    }
    let Some(client) = app.obs_client() else {
        return Err(api_error(StatusCode::CONFLICT, "OBS is not connected"));
    };
    let start = action == "start";
    let result: Result<Response, Response> = async {
        let status = client
            .streaming()
            .status()
            .await
            .map_err(|e| api_error(StatusCode::INTERNAL_SERVER_ERROR, e.to_string()))?;
        if start && status.active {
            return Err(api_error(StatusCode::CONFLICT, "Stream is already running"));
        }
        if !start && !status.active {
            return Err(api_error(StatusCode::CONFLICT, "Stream is already stopped"));
        }
        app.set_pending_stream_reason("From dashboard");
        let r = if start { client.streaming().start().await } else { client.streaming().stop().await };
        if let Err(e) = r {
            app.st.lock().unwrap().pending_stream_reason = None;
            return Err(api_error(StatusCode::INTERNAL_SERVER_ERROR, e.to_string()));
        }
        crate::log!("Stream {} from dashboard", if start { "started" } else { "stopped" });
        Ok(ok())
    }
    .await;
    refresh_stream_status(&app).await;
    app.broadcast();
    result
}

async fn post_scene(State(app): State<Arc<App>>, body: Bytes) -> ApiResult {
    let body = parse_body(&body)?;
    let scene = body.get("sceneName").filter(|v| truthy(Some(v))).map(js_string).unwrap_or_default();
    let scene = scene.trim().to_string();
    if scene.is_empty() {
        return Err(api_error(StatusCode::BAD_REQUEST, "Missing scene name"));
    }
    let Some(client) = app.obs_client() else {
        return Err(api_error(StatusCode::CONFLICT, "OBS is not connected"));
    };
    app.set_pending_scene_reason(&scene, "Manual · dashboard");
    match client.scenes().set_current_program_scene(SceneId::Name(&scene)).await {
        Ok(()) => {
            app.st.lock().unwrap().last_auto_scene = Some(scene);
            Ok(ok())
        }
        Err(e) => {
            app.st.lock().unwrap().pending_scene_reason = None;
            Err(api_error(StatusCode::INTERNAL_SERVER_ERROR, e.to_string()))
        }
    }
}

async fn post_autoswitch(State(app): State<Arc<App>>, body: Bytes) -> ApiResult {
    let body = parse_body(&body)?;
    let Some(enabled) = body.get("enabled").and_then(Value::as_bool) else {
        return Err(api_error(StatusCode::BAD_REQUEST, "enabled must be true or false"));
    };
    {
        let mut config = app.config.lock().unwrap();
        let root = config.as_object_mut().ok_or_else(|| api_error(StatusCode::INTERNAL_SERVER_ERROR, "Bad config"))?;
        obj_entry(obj_entry(obj_entry(root, "control"), "ingest"), "switcher").insert("enabled".into(), json!(enabled));
    }
    app.save_config();
    let config = app.cfg();
    {
        let mut st = app.st.lock().unwrap();
        st.auto_switch_enabled = enabled;
        if enabled {
            if let Some(scene) = st.program_scene.clone() {
                if switcher_scenes(&config).contains(&scene) {
                    st.switcher = true;
                }
            }
        }
    }
    app.add_activity(format!("Auto switch {}", if enabled { "on" } else { "off" }), "From dashboard");
    app.kick_switcher();
    Ok(ok())
}

async fn post_main_ingest(State(app): State<Arc<App>>, body: Bytes) -> ApiResult {
    let body = parse_body(&body)?;
    let name = set_main_ingest(&app, body.get("serverId")).map_err(|e| api_error(StatusCode::BAD_REQUEST, e))?;
    app.add_activity(format!("Main ingest → {name}"), "From dashboard");
    println!("[BSNJS] Main ingest set to {name} from dashboard");
    app.kick_switcher();
    Ok(ok())
}

async fn get_settings(State(app): State<Arc<App>>) -> Response {
    Json(settings_payload(&app, &app.cfg())).into_response()
}

async fn put_settings(State(app): State<Arc<App>>, body: Bytes) -> ApiResult {
    let body = parse_body(&body)?;
    let body = if body.is_object() { body } else { json!({}) };
    let notes = apply_settings(&app, &body).map_err(|e| api_error(StatusCode::BAD_REQUEST, e))?;
    Ok(Json(json!({ "ok": true, "notes": notes, "settings": settings_payload(&app, &app.cfg()) })).into_response())
}

async fn cloudflarestat(State(app): State<Arc<App>>, Query(q): Query<HashMap<String, String>>) -> Response {
    if !app.cloudflare_api {
        return (StatusCode::NOT_FOUND, "Cannot GET /api/v1/cloudflarestat").into_response();
    }
    let uid = crate::metrics::sanitize(q.get("uid").map(String::as_str).unwrap_or(""));
    if uid.is_empty() {
        return api_error(StatusCode::BAD_REQUEST, "Missing uid");
    }
    match crate::metrics::cloudflare_kbps(&app, &uid).await {
        Ok(kbps) => Json(num_value(kbps)).into_response(),
        Err(e) => {
            eprintln!("Failed to read Cloudflarestat bitrate for {uid}: {e}");
            api_error(StatusCode::BAD_GATEWAY, "Failed to fetch Cloudflare bitrate")
        }
    }
}

// ------------------------------------------------------------ server

fn router(app: &Arc<App>) -> Router {
    let protected = Router::new()
        .route("/api/state", get(get_state))
        .route("/api/events", get(events))
        .route("/api/stream", post(post_stream))
        .route("/api/scene", post(post_scene))
        .route("/api/autoswitch", post(post_autoswitch))
        .route("/api/main-ingest", post(post_main_ingest))
        .route("/api/settings", get(get_settings).put(put_settings))
        .fallback(static_files)
        .layer(middleware::from_fn(require_write_header))
        .layer(middleware::from_fn_with_state(Arc::clone(app), require_auth));
    // Registered before the auth middleware in the JS version: no auth.
    Router::new()
        .route("/api/v1/cloudflarestat", get(cloudflarestat))
        .merge(protected)
        .layer(DefaultBodyLimit::max(256 * 1024))
        .with_state(Arc::clone(app))
}

async fn listen(app: &Arc<App>, host: &str, port: u16) -> Result<(), String> {
    let addr = if host.contains(':') && !host.starts_with('[') { format!("[{host}]:{port}") } else { format!("{host}:{port}") };
    let listener = tokio::net::TcpListener::bind(&addr).await.map_err(|e| e.to_string())?;
    let r = router(app);
    tokio::spawn(async move {
        if let Err(e) = axum::serve(listener, r).await {
            logc!(red, "Dashboard server error: {e}");
        }
    });
    Ok(())
}

/// Start the dashboard (and the CloudflareStat API port, when enabled).
pub async fn start(app: &Arc<App>) {
    let config = app.cfg();
    let web_enabled = at(&config, &["web", "enabled"]) != Some(&json!(false));
    let mut dashboard_port = None;
    if web_enabled {
        let p = js_num_opt(at(&config, &["web", "port"]));
        let port = if p.is_finite() && p > 0.0 && p < 65536.0 { p as u16 } else { app.api_port };
        let host = {
            let h = str_or_empty(at(&config, &["web", "host"]));
            if h.is_empty() {
                "0.0.0.0".to_string()
            } else {
                h
            }
        };
        match listen(app, &host, port).await {
            Ok(()) => {
                let shown = if host == "0.0.0.0" { "localhost" } else { host.as_str() };
                logc!(green, "Dashboard running at http://{shown}:{port}");
                if str_at(&config, &["user", "password"]) == "DefaultPassword" {
                    logc!(yellow, "Dashboard is using the default password, change it in Settings");
                }
            }
            Err(e) => logc!(red, "Dashboard failed to start on port {port}: {e}"),
        }
        dashboard_port = Some(port);
    }
    // When they share a port, the dashboard listener also serves the CloudflareStat route.
    if app.cloudflare_api && dashboard_port != Some(app.api_port) && app.api_port > 0 {
        match listen(app, "0.0.0.0", app.api_port).await {
            Ok(()) => logc!(gray, "CloudflareStat API enabled on port {}", app.api_port),
            Err(e) => logc!(red, "CloudflareStat API failed to start on port {}: {e}", app.api_port),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn normalizes_servers() {
        let input = json!([{ "name": " a ", "streamServer": { "type": "MEDIAMTX", "statsUrl": " http://x " }, "enabled": "false" }]);
        let out = normalize_stream_servers(&input).unwrap();
        assert_eq!(out[0]["name"], "a");
        assert_eq!(out[0]["streamServer"]["type"], "mediamtx");
        assert_eq!(out[0]["streamServer"]["statsUrl"], "http://x");
        assert_eq!(out[0]["prio"], 1);
        assert_eq!(out[0]["enabled"], false);
        assert!(normalize_stream_servers(&json!([{ "name": "b", "streamServer": { "type": "x" } }])).is_err());
    }

    #[test]
    fn positive_numbers() {
        assert_eq!(to_positive_number(Some(&json!("1500.4")), None, 250.0).unwrap(), Some(json!(1500)));
        assert!(to_positive_number(Some(&json!(100)), None, 250.0).is_err());
        assert_eq!(to_positive_number(Some(&json!("")), Some(json!(7)), 0.0).unwrap(), Some(json!(7)));
    }

    #[test]
    fn constant_time_compare() {
        assert!(safe_equal("abc", "abc"));
        assert!(!safe_equal("abc", "abd"));
    }
}
