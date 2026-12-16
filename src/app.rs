//! Shared state, config helpers and console logging.

use std::collections::{HashMap, HashSet, VecDeque};
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, RwLock};

use serde_json::{json, Map, Value};
use tokio::sync::{broadcast, mpsc, Notify};

pub const HISTORY_WINDOW_MS: i64 = 90 * 1000;

pub fn now_ms() -> i64 {
    chrono::Utc::now().timestamp_millis()
}

// ---------------------------------------------------------------- logging

pub fn ts() -> String {
    chrono::Local::now().format("%m/%d/%Y, %I:%M:%S %p").to_string()
}

pub fn green(s: &str) -> String {
    format!("\x1b[92m{s}\x1b[0m")
}
pub fn yellow(s: &str) -> String {
    format!("\x1b[33m{s}\x1b[0m")
}
pub fn red(s: &str) -> String {
    format!("\x1b[31m{s}\x1b[0m")
}
pub fn gray(s: &str) -> String {
    format!("\x1b[90m{s}\x1b[0m")
}
pub fn bold(s: impl std::fmt::Display) -> String {
    format!("\x1b[1m{s}\x1b[22m")
}
pub fn separator() {
    println!("\x1b[100;30m[BSNJS] ------------------------------\x1b[0m");
}

/// `[BSNJS] <time> | <msg>`
#[macro_export]
macro_rules! log {
    ($($arg:tt)*) => {
        println!("[BSNJS] {} | {}", $crate::app::ts(), format!($($arg)*))
    };
}
/// Same as `log!` but the whole line in one colour.
#[macro_export]
macro_rules! logc {
    ($color:ident, $($arg:tt)*) => {
        println!("{}", $crate::app::$color(&format!("[BSNJS] {} | {}", $crate::app::ts(), format!($($arg)*))))
    };
}

// ---------------------------------------------------------- JS-like values

/// JavaScript `Number(value)`.
pub fn js_number(v: &Value) -> f64 {
    match v {
        Value::Null => 0.0,
        Value::Bool(b) => {
            if *b {
                1.0
            } else {
                0.0
            }
        }
        Value::Number(n) => n.as_f64().unwrap_or(f64::NAN),
        Value::String(s) => js_str_number(s),
        Value::Array(a) => match a.len() {
            0 => 0.0,
            1 => js_number(&Value::String(js_string(&a[0]))),
            _ => f64::NAN,
        },
        Value::Object(_) => f64::NAN,
    }
}

fn js_str_number(s: &str) -> f64 {
    let t = s.trim();
    if t.is_empty() {
        return 0.0;
    }
    match t {
        "Infinity" | "+Infinity" => return f64::INFINITY,
        "-Infinity" => return f64::NEG_INFINITY,
        _ => {}
    }
    if let Some(hex) = t.strip_prefix("0x").or_else(|| t.strip_prefix("0X")) {
        return i64::from_str_radix(hex, 16).map(|n| n as f64).unwrap_or(f64::NAN);
    }
    if t.chars().any(|c| c.is_alphabetic() && c != 'e' && c != 'E') {
        return f64::NAN;
    }
    t.parse::<f64>().unwrap_or(f64::NAN)
}

/// `Number(x)` for an optional value (`undefined` -> NaN).
pub fn js_num_opt(v: Option<&Value>) -> f64 {
    v.map(js_number).unwrap_or(f64::NAN)
}

/// JavaScript `String(value)`.
pub fn js_string(v: &Value) -> String {
    match v {
        Value::Null => "null".into(),
        Value::Bool(b) => b.to_string(),
        Value::Number(n) => {
            let f = n.as_f64().unwrap_or(0.0);
            if f.fract() == 0.0 && f.abs() < 1e21 {
                format!("{}", f as i64)
            } else {
                format!("{f}")
            }
        }
        Value::String(s) => s.clone(),
        Value::Array(a) => a.iter().map(|x| if x.is_null() { String::new() } else { js_string(x) }).collect::<Vec<_>>().join(","),
        Value::Object(_) => "[object Object]".into(),
    }
}

/// JavaScript truthiness.
pub fn truthy(v: Option<&Value>) -> bool {
    match v {
        None | Some(Value::Null) => false,
        Some(Value::Bool(b)) => *b,
        Some(Value::Number(n)) => n.as_f64().map(|f| f != 0.0 && !f.is_nan()).unwrap_or(false),
        Some(Value::String(s)) => !s.is_empty(),
        Some(_) => true,
    }
}

/// `value ?? next` chains: first present and non-null.
pub fn coalesce<'a>(vals: &[Option<&'a Value>]) -> Option<&'a Value> {
    vals.iter().copied().flatten().find(|v| !v.is_null())
}

pub fn coerce_bool(v: Option<&Value>, default: bool) -> bool {
    match v {
        None | Some(Value::Null) => default,
        Some(Value::Bool(b)) => *b,
        Some(Value::Number(n)) => n.as_f64().map(|f| f != 0.0).unwrap_or(true),
        Some(Value::String(s)) => {
            let n = s.trim().to_lowercase();
            if ["false", "0", "no", "off", "disabled"].contains(&n.as_str()) {
                false
            } else if ["true", "1", "yes", "on", "enabled"].contains(&n.as_str()) {
                true
            } else {
                !s.is_empty()
            }
        }
        Some(other) => truthy(Some(other)),
    }
}

/// Integer-valued numbers are stored as integers (like JSON.stringify does).
pub fn num_value(f: f64) -> Value {
    if f.fract() == 0.0 && f.abs() < 9.0e15 {
        json!(f as i64)
    } else {
        json!(f)
    }
}

/// Follow a dotted path through objects.
pub fn at<'a>(v: &'a Value, path: &[&str]) -> Option<&'a Value> {
    let mut cur = v;
    for p in path {
        cur = cur.get(*p)?;
    }
    Some(cur)
}

pub fn str_at(v: &Value, path: &[&str]) -> String {
    match at(v, path) {
        Some(Value::String(s)) => s.clone(),
        Some(Value::Null) | None => String::new(),
        Some(other) => js_string(other),
    }
}

pub fn switcher_cfg(config: &Value) -> Value {
    at(config, &["control", "ingest", "switcher"]).cloned().unwrap_or_else(|| json!({}))
}

// ---------------------------------------------------------- servers

#[derive(Clone, Debug)]
pub struct Server {
    /// The merged entry (`{key, name, ...streamServer, prio, scene, enabled}`).
    pub fields: Map<String, Value>,
    pub key: String,
    pub name: String,
    pub prio: f64,
    pub scene: String,
    pub enabled: bool,
    pub server_id: String,
    pub config_index: Option<usize>,
}

impl Server {
    pub fn get(&self, k: &str) -> Option<&Value> {
        self.fields.get(k)
    }
    pub fn s(&self, k: &str) -> String {
        match self.fields.get(k) {
            Some(Value::String(s)) => s.clone(),
            None | Some(Value::Null) => String::new(),
            Some(v) => js_string(v),
        }
    }
    pub fn type_name(&self) -> Value {
        self.fields.get("type").cloned().unwrap_or(Value::Null)
    }
    pub fn label(&self) -> String {
        if !self.name.is_empty() {
            self.name.clone()
        } else {
            self.key.clone()
        }
    }
}

fn prio_of(v: Option<&Value>, default: f64) -> f64 {
    let n = js_num_opt(v);
    if n.is_finite() && n > 0.0 {
        n
    } else {
        default
    }
}

fn scene_string(v: Option<&Value>) -> String {
    match v {
        None | Some(Value::Null) => String::new(),
        Some(Value::String(s)) => s.trim().to_string(),
        Some(other) if !truthy(Some(other)) => String::new(),
        Some(other) => js_string(other).trim().to_string(),
    }
}

pub fn configured_servers(config: &Value) -> Vec<Server> {
    let sw = switcher_cfg(config);
    let fallback_low = sw.get("scenes").and_then(|s| s.get("low")).cloned();
    let mut servers: Vec<Server> = Vec::new();

    // Preferred: streamServers array.
    if let Some(list) = sw.get("streamServers").and_then(Value::as_array) {
        for (index, entry) in list.iter().enumerate() {
            let Some(entry) = entry.as_object() else { continue };
            let Some(base) = entry.get("streamServer").and_then(Value::as_object) else { continue };
            if !truthy(base.get("type")) {
                continue;
            }
            let prio = prio_of(
                coalesce(&[entry.get("prio"), entry.get("priority"), base.get("prio"), base.get("priority")]),
                999.0,
            );
            let scene_v = coalesce(&[
                entry.get("scene"),
                entry.get("Scene"),
                base.get("scene"),
                base.get("Scene"),
                fallback_low.as_ref(),
            ]);
            let key_v = [entry.get("key"), entry.get("name"), base.get("name")]
                .into_iter()
                .flatten()
                .find(|v| truthy(Some(v)))
                .map(js_string)
                .unwrap_or_else(|| format!("server_{}", index + 1));
            let name_v = [entry.get("name"), base.get("name")]
                .into_iter()
                .flatten()
                .find(|v| truthy(Some(v)))
                .map(js_string)
                .unwrap_or_else(|| key_v.clone());

            let mut fields = Map::new();
            fields.insert("key".into(), json!(key_v));
            fields.insert("name".into(), json!(name_v));
            for (k, v) in base {
                fields.insert(k.clone(), v.clone());
            }
            let scene = scene_string(scene_v);
            let enabled = coerce_bool(coalesce(&[entry.get("enabled"), base.get("enabled")]), true);
            fields.insert("prio".into(), num_value(prio));
            fields.insert("scene".into(), json!(scene));
            fields.insert("enabled".into(), json!(enabled));
            let server_id = format!("s{index}");
            fields.insert("serverId".into(), json!(server_id));

            servers.push(Server {
                key: js_string(fields.get("key").unwrap_or(&Value::Null)),
                name: js_string(fields.get("name").unwrap_or(&Value::Null)),
                prio,
                scene,
                enabled,
                server_id,
                config_index: Some(index),
                fields,
            });
        }
    }

    // Older format: `servers` object map.
    if servers.is_empty() {
        if let Some(map) = sw.get("servers").and_then(Value::as_object) {
            for (key, value) in map {
                let Some(obj) = value.as_object() else { continue };
                let prio = prio_of(obj.get("prio"), 999.0);
                let scene = scene_string(coalesce(&[obj.get("scene"), obj.get("Scene"), fallback_low.as_ref()]));
                let enabled = coerce_bool(obj.get("enabled"), true);
                let mut fields = Map::new();
                fields.insert("key".into(), json!(key));
                for (k, v) in obj {
                    fields.insert(k.clone(), v.clone());
                }
                fields.insert("prio".into(), num_value(prio));
                fields.insert("scene".into(), json!(scene));
                fields.insert("enabled".into(), json!(enabled));
                let server_id = format!("m_{key}");
                fields.insert("serverId".into(), json!(server_id));
                servers.push(Server {
                    key: js_string(&fields["key"]),
                    name: fields.get("name").map(js_string).unwrap_or_default(),
                    prio,
                    scene,
                    enabled,
                    server_id,
                    config_index: None,
                    fields,
                });
            }
        }
    }

    // Oldest format: a single `server`.
    if servers.is_empty() {
        if let Some(obj) = sw.get("server").and_then(Value::as_object) {
            let prio = prio_of(obj.get("prio"), 1.0);
            let scene = scene_string(coalesce(&[obj.get("scene"), obj.get("Scene"), fallback_low.as_ref()]));
            let enabled = coerce_bool(obj.get("enabled"), true);
            let mut fields = Map::new();
            fields.insert("key".into(), json!("default"));
            for (k, v) in obj {
                fields.insert(k.clone(), v.clone());
            }
            fields.insert("prio".into(), num_value(prio));
            fields.insert("scene".into(), json!(scene));
            fields.insert("enabled".into(), json!(enabled));
            fields.insert("serverId".into(), json!("legacy"));
            servers.push(Server {
                key: js_string(&fields["key"]),
                name: fields.get("name").map(js_string).unwrap_or_default(),
                prio,
                scene,
                enabled,
                server_id: "legacy".into(),
                config_index: None,
                fields,
            });
        }
    }

    servers.sort_by(|a, b| {
        if a.prio != b.prio {
            return a.prio.partial_cmp(&b.prio).unwrap_or(std::cmp::Ordering::Equal);
        }
        match (a.config_index, b.config_index) {
            (Some(x), Some(y)) => x.cmp(&y),
            _ => a.key.cmp(&b.key),
        }
    });
    servers
}

pub fn switcher_scenes(config: &Value) -> Vec<String> {
    let sw = switcher_cfg(config);
    let mut scenes = Vec::new();
    for k in ["normal", "low", "brb"] {
        if let Some(v) = sw.get("scenes").and_then(|s| s.get(k)) {
            if truthy(Some(v)) {
                scenes.push(js_string(v));
            }
        }
    }
    for s in configured_servers(config) {
        if !s.scene.is_empty() {
            scenes.push(s.scene.clone());
        }
    }
    let mut seen = HashSet::new();
    scenes.into_iter().filter(|s| !s.is_empty() && seen.insert(s.clone())).collect()
}

pub fn server_id_by_scene(config: &Value, scene: &str) -> Option<String> {
    let scene = scene.trim();
    if scene.is_empty() {
        return None;
    }
    configured_servers(config).into_iter().find(|s| s.scene.trim() == scene).map(|s| s.server_id)
}

// ---------------------------------------------------------- state

#[derive(Clone, Debug, Default)]
pub struct ServerStatus {
    pub kbps: Option<f64>,
    pub rtt: Option<f64>,
    pub high_rtt: bool,
    pub online: bool,
    pub at: i64,
}

#[derive(Clone, Debug, Default)]
pub struct StreamCache {
    pub active: bool,
    pub reconnecting: bool,
    pub duration_ms: i64,
    pub at: i64,
}

#[derive(Clone, Debug)]
pub struct Pending {
    pub scene: Option<String>,
    pub detail: String,
    pub at: i64,
}

#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum ObsState {
    Disconnected,
    Connecting,
    Connected,
}

impl ObsState {
    pub fn as_str(self) -> &'static str {
        match self {
            ObsState::Disconnected => "disconnected",
            ObsState::Connecting => "connecting",
            ObsState::Connected => "connected",
        }
    }
}

pub struct State {
    pub switcher: bool,
    pub obs_state: ObsState,
    pub last_auto_scene: Option<String>,
    pub stream_is_active: bool,
    pub active_server_key: Option<String>,
    pub latest_server_bitrates: HashMap<String, Option<f64>>,
    pub mediamtx_state: HashMap<String, (f64, i64)>,
    pub auto_switch_enabled: bool,
    pub program_scene: Option<String>,
    pub obs_scene_list: Vec<String>,
    pub stream_cache: StreamCache,
    pub server_history: HashMap<String, VecDeque<(i64, Option<f64>)>>,
    pub latest_server_status: HashMap<String, ServerStatus>,
    pub activity: VecDeque<Value>,
    pub pending_scene_reason: Option<Pending>,
    pub pending_stream_reason: Option<Pending>,
    pub forced_server_id: Option<String>,
    /// Last bitrate of the active ingest, as shown by `!status`.
    pub bitrate: Option<String>,
    pub chat_state: &'static str,
    pub recent_command_events: HashMap<String, i64>,
    pub recent_raid_events: HashMap<String, i64>,
    pub pending_raid_stop: Option<tokio::task::JoinHandle<()>>,
}

pub struct App {
    pub config_path: PathBuf,
    pub config: Mutex<Value>,
    pub st: Mutex<State>,
    pub obs: RwLock<Option<Arc<obws::Client>>>,
    /// Drop the OBS connection and reconnect (settings changed).
    pub obs_reconnect: Notify,
    /// Run a switcher cycle now.
    pub kick: Notify,
    pub sse_tx: broadcast::Sender<String>,
    pub sse_clients: AtomicUsize,
    broadcast_queued: AtomicBool,
    /// Lines to send to Twitch IRC (PRIVMSG ...).
    pub chat_out: Mutex<Option<mpsc::UnboundedSender<String>>>,
    /// For stream server stats (self-signed certificates allowed, like the JS version).
    pub http_stats: reqwest::Client,
    pub http: reqwest::Client,
    pub api_port: u16,
    pub cloudflare_api: bool,
}

impl App {
    pub fn new(config_path: PathBuf, config: Value, api_port: u16, cloudflare_api: bool) -> Arc<Self> {
        let auto = coerce_bool(at(&config, &["control", "ingest", "switcher", "enabled"]), true);
        let (sse_tx, _) = broadcast::channel(64);
        Arc::new(App {
            config_path,
            config: Mutex::new(config),
            st: Mutex::new(State {
                switcher: true,
                obs_state: ObsState::Disconnected,
                last_auto_scene: None,
                stream_is_active: false,
                active_server_key: None,
                latest_server_bitrates: HashMap::new(),
                mediamtx_state: HashMap::new(),
                auto_switch_enabled: auto,
                program_scene: None,
                obs_scene_list: Vec::new(),
                stream_cache: StreamCache::default(),
                server_history: HashMap::new(),
                latest_server_status: HashMap::new(),
                activity: VecDeque::new(),
                pending_scene_reason: None,
                pending_stream_reason: None,
                forced_server_id: None,
                bitrate: None,
                chat_state: "disconnected",
                recent_command_events: HashMap::new(),
                recent_raid_events: HashMap::new(),
                pending_raid_stop: None,
            }),
            obs: RwLock::new(None),
            obs_reconnect: Notify::new(),
            kick: Notify::new(),
            sse_tx,
            sse_clients: AtomicUsize::new(0),
            broadcast_queued: AtomicBool::new(false),
            chat_out: Mutex::new(None),
            http_stats: reqwest::Client::builder()
                .danger_accept_invalid_certs(true)
                .redirect(reqwest::redirect::Policy::limited(5))
                .timeout(std::time::Duration::from_secs(8))
                .user_agent("BSNJS/1.0")
                .build()
                .expect("http client"),
            http: reqwest::Client::builder()
                .timeout(std::time::Duration::from_secs(15))
                .build()
                .expect("http client"),
            api_port,
            cloudflare_api,
        })
    }

    pub fn cfg(&self) -> Value {
        self.config.lock().unwrap().clone()
    }

    pub fn save_config(&self) {
        let text = {
            let c = self.config.lock().unwrap();
            serde_json::to_string_pretty(&*c).unwrap_or_default()
        };
        let tmp = self.config_path.with_extension("json.tmp");
        if let Err(e) = std::fs::write(&tmp, text).and_then(|_| std::fs::rename(&tmp, &self.config_path)) {
            logc!(red, "Saving config.json failed: {e}");
        }
    }

    pub fn obs_client(&self) -> Option<Arc<obws::Client>> {
        if self.st.lock().unwrap().obs_state != ObsState::Connected {
            return None;
        }
        self.obs.read().unwrap().clone()
    }

    pub fn obs_state(&self) -> ObsState {
        self.st.lock().unwrap().obs_state
    }

    pub fn add_activity(self: &Arc<Self>, title: impl Into<String>, detail: impl Into<String>) {
        {
            let mut st = self.st.lock().unwrap();
            st.activity.push_front(json!({ "title": title.into(), "detail": detail.into(), "at": now_ms() }));
            st.activity.truncate(100);
        }
        self.broadcast();
    }

    pub fn set_pending_scene_reason(&self, scene: &str, detail: impl Into<String>) {
        self.st.lock().unwrap().pending_scene_reason =
            Some(Pending { scene: Some(scene.to_string()), detail: detail.into(), at: now_ms() });
    }

    pub fn set_pending_stream_reason(&self, detail: impl Into<String>) {
        self.st.lock().unwrap().pending_stream_reason = Some(Pending { scene: None, detail: detail.into(), at: now_ms() });
    }

    pub fn kick_switcher(&self) {
        self.kick.notify_one();
    }

    pub fn can_auto_switch(&self, config: &Value) -> bool {
        let st = self.st.lock().unwrap();
        if !st.auto_switch_enabled || !st.switcher {
            return false;
        }
        if st.obs_state != ObsState::Connected {
            return false;
        }
        let only_streaming = at(config, &["control", "ingest", "switcher", "only-switch-when-streaming"]) == Some(&json!(true));
        !(only_streaming && !st.stream_is_active)
    }

    /// Queue one dashboard update (coalesced, like setImmediate in the JS version).
    pub fn broadcast(self: &Arc<Self>) {
        if self.sse_clients.load(Ordering::SeqCst) == 0 {
            return;
        }
        if self.broadcast_queued.swap(true, Ordering::SeqCst) {
            return;
        }
        let app = Arc::clone(self);
        tokio::spawn(async move {
            app.broadcast_queued.store(false, Ordering::SeqCst);
            if let Some(state) = crate::web::dashboard_state(&app) {
                let _ = app.sse_tx.send(format!("data: {state}\n\n"));
            }
        });
    }

    /// Send a chat message to the channel (no-op when chat isn't connected).
    pub fn say(&self, channel: &str, text: &str) {
        if let Some(tx) = self.chat_out.lock().unwrap().as_ref() {
            let clean = text.replace(['\r', '\n'], " ");
            let _ = tx.send(format!("PRIVMSG #{} :{}", channel.trim_start_matches('#'), clean));
        }
    }
}

/// Pending reason, if recent enough (and for this scene, when given).
pub fn take_pending(p: &Option<Pending>, scene: Option<&str>) -> Option<String> {
    let p = p.as_ref()?;
    if now_ms() - p.at > 8000 {
        return None;
    }
    if let Some(s) = scene {
        if p.scene.as_deref() != Some(s) {
            return None;
        }
    }
    Some(p.detail.clone())
}

/// `Math.round(kbps).toLocaleString('en-US')`
pub fn format_kbps(kbps: Option<f64>) -> String {
    match kbps {
        Some(k) if k.is_finite() => {
            let n = (k + 0.5).floor() as i64;
            let digits = n.abs().to_string();
            let mut out = String::new();
            for (i, ch) in digits.chars().enumerate() {
                if i > 0 && (digits.len() - i) % 3 == 0 {
                    out.push(',');
                }
                out.push(ch);
            }
            if n < 0 {
                format!("-{out}")
            } else {
                out
            }
        }
        _ => "N/A".into(),
    }
}
