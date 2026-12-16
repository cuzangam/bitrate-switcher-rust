//! OBS connection, OBS events and the automatic scene switcher.

use std::collections::HashSet;
use std::sync::Arc;
use std::time::Duration;

use futures_util::StreamExt;
use obws::events::{Event, OutputState};
use obws::requests::scene_items::SetEnabled;
use obws::requests::scenes::SceneId;
use serde_json::{json, Value};

use crate::app::{
    at, bold, coerce_bool, configured_servers, js_num_opt, js_string, now_ms, separator, server_id_by_scene,
    str_at, switcher_cfg, switcher_scenes, take_pending, App, ObsState, StreamCache, HISTORY_WINDOW_MS,
};
use crate::metrics::{finite, server_metrics, Metrics};
use crate::{log, logc};

// ------------------------------------------------------------ connection

pub async fn obs_task(app: Arc<App>) {
    loop {
        let config = app.cfg();
        let addr = str_at(&config, &["OBS", "addr"]);
        let port_v = js_num_opt(at(&config, &["OBS", "port"]));
        let port = if port_v.is_finite() && port_v > 0.0 && port_v < 65536.0 { port_v as u16 } else { 4455 };
        let password = str_at(&config, &["OBS", "password"]);

        app.st.lock().unwrap().obs_state = ObsState::Connecting;
        log!("Trying to connect to {} via port {}", bold(&addr), bold(port));

        let connect = obws::Client::connect(addr.clone(), port, (!password.is_empty()).then_some(password.clone()));
        match tokio::time::timeout(Duration::from_secs(15), connect).await {
            Ok(Ok(client)) => {
                let client = Arc::new(client);
                match client.events() {
                    Ok(events) => {
                        *app.obs.write().unwrap() = Some(Arc::clone(&client));
                        app.st.lock().unwrap().obs_state = ObsState::Connected;
                        on_connected(&app, &client, &config, &addr, port).await;
                        run_events(&app, events).await;
                    }
                    Err(e) => logc!(red, "OBS events unavailable: {e}"),
                }
                *app.obs.write().unwrap() = None;
                let was_connected = {
                    let mut st = app.st.lock().unwrap();
                    let was = st.obs_state == ObsState::Connected;
                    st.obs_state = ObsState::Disconnected;
                    st.stream_is_active = false;
                    was
                };
                drop(client);
                if was_connected {
                    app.add_activity("OBS disconnected", "Reconnecting…");
                    logc!(yellow, "OBS connection closed, reconnecting in 2 seconds.");
                }
            }
            Ok(Err(e)) => obs_failed(&app, &addr, port, &e.to_string()),
            Err(_) => obs_failed(&app, &addr, port, "timed out"),
        }
        tokio::time::sleep(Duration::from_secs(2)).await;
    }
}

fn obs_failed(app: &Arc<App>, addr: &str, port: u16, why: &str) {
    {
        let mut st = app.st.lock().unwrap();
        st.obs_state = ObsState::Disconnected;
        st.stream_is_active = false;
    }
    logc!(red, "OBS Disconnected ({why})");
    logc!(yellow, "OBS failed to connect via {}:{}, trying again in 2 seconds.", bold(addr), bold(port));
    separator();
}

async fn on_connected(app: &Arc<App>, client: &obws::Client, config: &Value, addr: &str, port: u16) {
    app.add_activity("OBS connected", format!("{addr}:{port}"));
    refresh_scene_list(app).await;
    refresh_stream_status(app).await;
    logc!(green, "OBS connected via {}:{}", bold(addr), bold(port));
    separator();

    match client.scenes().list().await {
        Ok(list) => {
            let obs_scenes: HashSet<String> = list.scenes.iter().map(|s| s.id.name.clone()).collect();
            let mut all = true;
            for scene in switcher_scenes(config) {
                if !obs_scenes.contains(&scene) {
                    log!("Scene \"{scene}\" is missing - switcher disabled");
                    app.st.lock().unwrap().switcher = false;
                    all = false;
                }
            }
            if all && app.st.lock().unwrap().switcher {
                log!("All scenes exist, continuing");
            }
            separator();
        }
        Err(e) => println!("Scene list failed: {e}"),
    }

    let only_streaming = at(config, &["control", "ingest", "switcher", "only-switch-when-streaming"]);
    if only_streaming == Some(&json!(false)) {
        logc!(gray, "Switcher active by config \"only-switch-when-streaming\" is false");
    } else {
        match client.streaming().status().await {
            Ok(status) => {
                app.st.lock().unwrap().stream_is_active = status.active;
                if status.active {
                    logc!(gray, "Stream active, switcher active");
                    if at(config, &["OBS", "record-when-streaming"]) == Some(&json!(true)) {
                        let _ = client.recording().start().await;
                    }
                } else {
                    logc!(gray, "Waiting for OBS to start streaming");
                }
            }
            Err(e) => {
                app.st.lock().unwrap().stream_is_active = false;
                logc!(red, "ERROR | {e}");
            }
        }
    }
}

async fn run_events(app: &Arc<App>, events: obws::events::EventStream) {
    tokio::pin!(events);
    loop {
        tokio::select! {
            ev = events.next() => match ev {
                None | Some(Event::ServerStopped) => return,
                Some(ev) => handle_event(app, ev).await,
            },
            _ = app.obs_reconnect.notified() => return,
        }
    }
}

async fn handle_event(app: &Arc<App>, ev: Event) {
    match ev {
        Event::CurrentProgramSceneChanged { id } => on_program_scene(app, id.name).await,
        Event::StreamStateChanged { active, state } => on_stream_state(app, active, state).await,
        Event::SceneCreated { .. }
        | Event::SceneRemoved { .. }
        | Event::SceneNameChanged { .. }
        | Event::SceneListChanged { .. } => {
            let app = Arc::clone(app);
            tokio::spawn(async move { refresh_scene_list(&app).await });
        }
        _ => {}
    }
}

async fn on_program_scene(app: &Arc<App>, scene: String) {
    let config = app.cfg();
    let required = switcher_scenes(&config);
    let mapped = server_id_by_scene(&config, &scene);
    let (previous, reason, was_switcher) = {
        let mut st = app.st.lock().unwrap();
        let previous = st.program_scene.replace(scene.clone());
        let reason = take_pending(&st.pending_scene_reason, Some(&scene)).unwrap_or_else(|| "Changed in OBS".into());
        st.pending_scene_reason = None;
        st.last_auto_scene = Some(scene.clone());
        if let Some(m) = mapped {
            st.active_server_key = Some(m);
        }
        let was = st.switcher;
        st.switcher = required.contains(&scene);
        (previous, reason, was)
    };
    if previous.as_deref() != Some(scene.as_str()) {
        app.add_activity(format!("{} → {scene}", previous.as_deref().unwrap_or("—")), reason);
    }
    let now = required.contains(&scene);
    if now && !was_switcher {
        log!("Scene {scene} is a switchable scene, switcher re enabled");
    } else if !now && was_switcher {
        log!("Scene {scene} is NOT a switchable scene, switcher disabled");
    }
}

async fn on_stream_state(app: &Arc<App>, active: bool, state: OutputState) {
    app.st.lock().unwrap().stream_is_active = active;
    let title = match state {
        OutputState::Started => Some("Stream started"),
        OutputState::Stopped => Some("Stream stopped"),
        OutputState::Reconnecting => Some("Stream reconnecting"),
        OutputState::Reconnected => Some("Stream reconnected"),
        _ => None,
    };
    if let Some(title) = title {
        let user_action = matches!(state, OutputState::Started | OutputState::Stopped);
        let reason = if user_action {
            let mut st = app.st.lock().unwrap();
            let r = take_pending(&st.pending_stream_reason, None).unwrap_or_else(|| "From OBS".into());
            st.pending_stream_reason = None;
            r
        } else {
            "OBS output".into()
        };
        app.add_activity(title, reason);
    }
    {
        let app = Arc::clone(app);
        tokio::spawn(async move {
            refresh_stream_status(&app).await;
            app.broadcast();
        });
    }

    let config = app.cfg();
    if !crate::app::truthy(at(&config, &["OBS", "record-when-streaming"])) {
        return;
    }
    let Some(client) = app.obs_client() else { return };
    let res: Result<(), obws::error::Error> = async {
        let rec = client.recording().status().await?;
        if active && !rec.active {
            client.recording().start().await?;
        } else if !active && rec.active {
            client.recording().stop().await?;
        }
        Ok(())
    }
    .await;
    if let Err(e) = res {
        println!("[BSNJS] Record state error: {e}");
    }
}

pub async fn refresh_scene_list(app: &Arc<App>) {
    let Some(client) = app.obs_client() else { return };
    if let Ok(list) = client.scenes().list().await {
        let mut names: Vec<String> = list.scenes.iter().map(|s| s.id.name.clone()).collect();
        // OBS lists scenes bottom-to-top; reverse to match the OBS UI order.
        names.reverse();
        {
            let mut st = app.st.lock().unwrap();
            st.obs_scene_list = names;
            if let Some(cur) = list.current_program_scene {
                st.program_scene = Some(cur.name);
            }
        }
        app.broadcast();
    }
}

pub async fn refresh_stream_status(app: &Arc<App>) {
    let Some(client) = app.obs_client() else {
        app.st.lock().unwrap().stream_cache = StreamCache { at: now_ms(), ..Default::default() };
        return;
    };
    if let Ok(status) = client.streaming().status().await {
        let mut st = app.st.lock().unwrap();
        st.stream_cache = StreamCache {
            active: status.active,
            reconnecting: status.reconnecting,
            duration_ms: status.duration.whole_milliseconds() as i64,
            at: now_ms(),
        };
        st.stream_is_active = status.active;
    }
}

/// Restart every Ingest Sync Player through the plugin's obs-websocket vendor
/// request. `available` is false when the plugin isn't installed.
pub struct PlayerRestart {
    pub available: bool,
    pub restarted: i64,
    pub error: Option<String>,
}

pub async fn restart_ingest_sync_players(client: &obws::Client) -> PlayerRestart {
    let req = obws::requests::general::CallVendorRequest {
        vendor_name: "ingest-sync-player",
        request_type: "RestartSource",
        request_data: &json!({}),
    };
    match client.general().call_vendor_request::<Value, Value>(req).await {
        Ok(res) => {
            let data = res.response_data;
            let restarted = match data.get("restarted") {
                Some(Value::Array(a)) => a.len() as i64,
                v => {
                    let n = js_num_opt(v);
                    if n.is_finite() {
                        n as i64
                    } else {
                        0
                    }
                }
            };
            let error = (data.get("success") == Some(&json!(false)))
                .then(|| data.get("error").map(js_string).unwrap_or_else(|| "unknown error".into()));
            PlayerRestart { available: true, restarted, error }
        }
        Err(e) => {
            let msg = e.to_string().to_lowercase();
            let code_unavailable = match &e {
                obws::error::Error::Api { code, message } => {
                    let c = format!("{code:?}");
                    c == "InvalidResourceState"
                        || c == "InvalidInputKind"
                        || message.as_deref().unwrap_or("").to_lowercase().contains("vendor")
                }
                _ => false,
            };
            if msg.contains("vendor") || code_unavailable {
                PlayerRestart { available: false, restarted: 0, error: None }
            } else {
                PlayerRestart { available: true, restarted: 0, error: Some(e.to_string()) }
            }
        }
    }
}

// ------------------------------------------------------------ switcher

fn adaptive_delay(app: &App, config: &Value) -> Duration {
    let configured = js_num_opt(at(config, &["control", "ingest", "switcher", "trigger", "msTriggerCheck"]));
    let base = if configured.is_finite() && configured > 0.0 { configured } else { 1500.0 };
    let ms = if app.sse_clients.load(std::sync::atomic::Ordering::SeqCst) > 0 {
        base
    } else {
        let st = app.st.lock().unwrap();
        let only_streaming = at(config, &["control", "ingest", "switcher", "only-switch-when-streaming"]) == Some(&json!(true));
        if !st.auto_switch_enabled || !st.switcher || st.obs_state != ObsState::Connected {
            (base * 4.0).max(6000.0)
        } else if only_streaming && !st.stream_is_active {
            (base * 6.0).max(9000.0)
        } else {
            base
        }
    };
    Duration::from_millis(ms as u64)
}

pub async fn switcher_task(app: Arc<App>) {
    loop {
        run_cycle(&app).await;
        let delay = adaptive_delay(&app, &app.cfg());
        tokio::select! {
            _ = tokio::time::sleep(delay) => {}
            _ = app.kick.notified() => {}
        }
    }
}

async fn run_cycle(app: &Arc<App>) {
    let config = app.cfg();
    let watching = app.sse_clients.load(std::sync::atomic::Ordering::SeqCst) > 0;
    if !app.can_auto_switch(&config) && !watching {
        return;
    }
    if watching {
        refresh_stream_status(app).await;
    }
    let statuses = poll_server_metrics(app, &config).await;
    if app.can_auto_switch(&config) {
        apply_decision(app, &config, statuses).await;
    }
    app.broadcast();
}

#[derive(Clone)]
pub struct Status {
    pub server: crate::app::Server,
    pub kbps: Option<f64>,
    pub high_rtt: bool,
    pub is_online: bool,
}

async fn poll_server_metrics(app: &Arc<App>, config: &Value) -> Vec<Status> {
    let servers: Vec<_> = configured_servers(config).into_iter().filter(|s| s.enabled).collect();
    let triggers = switcher_cfg(config).get("trigger").cloned().unwrap_or(json!({}));
    let results: Vec<(crate::app::Server, Metrics)> = futures_util::future::join_all(servers.into_iter().map(|s| {
        let app = Arc::clone(app);
        let triggers = triggers.clone();
        async move {
            let m = server_metrics(&app, &s, &triggers).await;
            (s, m)
        }
    }))
    .await;

    let offline = js_num_opt(triggers.get("offline"));
    let now = now_ms();
    let mut statuses = Vec::new();
    let mut st = app.st.lock().unwrap();
    for (server, metrics) in results {
        if !metrics.supported {
            continue;
        }
        let kbps = finite(metrics.kbps);
        let rtt = finite(metrics.rtt);
        let is_online = kbps.is_some_and(|k| k > offline);
        st.latest_server_bitrates.insert(server.server_id.clone(), kbps);
        st.latest_server_status.insert(
            server.server_id.clone(),
            crate::app::ServerStatus { kbps, rtt, high_rtt: metrics.high_rtt, online: is_online, at: now },
        );
        let history = st.server_history.entry(server.server_id.clone()).or_default();
        history.push_back((now, kbps));
        while history.front().is_some_and(|(t, _)| *t < now - HISTORY_WINDOW_MS) {
            history.pop_front();
        }
        statuses.push(Status { server, kbps, high_rtt: metrics.high_rtt, is_online });
    }
    statuses
}

async fn apply_decision(app: &Arc<App>, config: &Value, statuses: Vec<Status>) {
    if statuses.is_empty() {
        return;
    }
    let sw = switcher_cfg(config);
    let triggers = sw.get("trigger").cloned().unwrap_or(json!({}));
    let (t_low, t_offline, t_high_rtt) = (
        js_num_opt(triggers.get("low")),
        js_num_opt(triggers.get("offline")),
        js_num_opt(triggers.get("highRtt")),
    );
    let log_bitrate = coerce_bool(sw.get("log-bitrate-in-console"), false);
    let lock_main = coerce_bool(sw.get("lock-last-selected-main-ingest"), true);
    let scene = |k: &str| sw.get("scenes").and_then(|s| s.get(k)).map(js_string).unwrap_or_default();
    let (normal_scene, low_scene, brb_scene) = (scene("normal"), scene("low"), scene("brb"));

    let online: Vec<&Status> = statuses.iter().filter(|s| s.is_online || s.high_rtt).collect();
    let highest = online.first().copied();

    let (current_scene, active_status) = {
        let mut st = app.st.lock().unwrap();
        let current = st.last_auto_scene.clone().unwrap_or_default().trim().to_string();
        let mapped = server_id_by_scene(config, &current);
        if let Some(forced) = st.forced_server_id.take() {
            // A new main ingest was picked from the dashboard: it wins over the
            // ingest implied by the current scene, once.
            if statuses.iter().any(|s| s.server.server_id == forced) {
                st.active_server_key = Some(forced);
            }
        } else if let Some(m) = mapped {
            st.active_server_key = Some(m);
        } else if st.active_server_key.is_none() {
            if let Some(h) = highest {
                st.active_server_key = Some(h.server.server_id.clone());
            }
        }

        let mut active = statuses.iter().find(|s| Some(&s.server.server_id) == st.active_server_key.as_ref());
        if !lock_main && current == normal_scene && highest.is_some() {
            st.active_server_key = highest.map(|h| h.server.server_id.clone());
            active = highest;
        } else if active.is_none() && highest.is_some() {
            st.active_server_key = highest.map(|h| h.server.server_id.clone());
            active = highest;
        }
        (current, active.cloned())
    };

    let mut target = brb_scene.clone();
    let mut reason = "Automatic · all ingests offline".to_string();

    if let (false, Some(a)) = (online.is_empty(), active_status.as_ref()) {
        let label = a.server.label();
        if let Some(k) = a.kbps {
            app.st.lock().unwrap().bitrate = Some(format!("{k:.0}"));
        }
        if log_bitrate || a.server.get("log-bitrate-in-console") == Some(&json!(true)) {
            match (a.kbps, a.high_rtt) {
                (None, true) => log!("{label} | RTT over trigger"),
                (Some(k), true) => log!("{label} | Bitrate: {k:.0} kbps | RTT over trigger"),
                (Some(k), false) => log!("{label} | Bitrate: {k:.0} kbps"),
                _ => {}
            }
        }
        reason = match a.kbps {
            Some(k) => format!("Automatic · {label} at {} kbps", crate::app::format_kbps(Some(k))),
            None => format!("Automatic · {label}"),
        };
        if a.kbps.is_some_and(|k| k <= t_offline) {
            target = brb_scene.clone();
        } else if a.kbps.is_some_and(|k| k <= t_low) || a.high_rtt {
            target = low_scene.clone();
            if a.high_rtt {
                reason = format!("Automatic · {label} RTT over {} ms", js_string(&crate::app::num_value(t_high_rtt)));
            }
        } else {
            target = if a.server.scene.is_empty() { normal_scene.clone() } else { a.server.scene.clone() };
        }
    }

    if target == low_scene {
        if let Some(a) = active_status.as_ref().filter(|a| !a.server.scene.is_empty()) {
            set_low_scene_active_source(app, config, &a.server.scene).await;
        }
    }

    if app.st.lock().unwrap().last_auto_scene.as_deref() == Some(target.as_str()) {
        return;
    }
    let _ = current_scene;
    // Re-check after the awaited fetches: the scene may have been changed to a
    // non-switcher scene meanwhile, which turns the switcher off.
    if !app.can_auto_switch(config) {
        return;
    }
    let Some(client) = app.obs_client() else { return };
    app.set_pending_scene_reason(&target, reason);
    match client.scenes().set_current_program_scene(SceneId::Name(&target)).await {
        Ok(()) => {
            app.st.lock().unwrap().last_auto_scene = Some(target.clone());
            log!("Auto switched to {target}");
        }
        Err(e) => {
            app.st.lock().unwrap().pending_scene_reason = None;
            log!("OBS switch failed: {e}");
        }
    }
}

/// In the LOW scene, show only the source that belongs to the active ingest.
async fn set_low_scene_active_source(app: &Arc<App>, config: &Value, active_scene: &str) {
    let low = str_at(config, &["control", "ingest", "switcher", "scenes", "low"]).trim().to_string();
    let target = active_scene.trim();
    if low.is_empty() || target.is_empty() {
        return;
    }
    let Some(client) = app.obs_client() else { return };
    let managed: HashSet<String> =
        configured_servers(config).iter().map(|s| s.scene.trim().to_string()).filter(|s| !s.is_empty()).collect();
    if managed.is_empty() {
        return;
    }
    let res: Result<(), obws::error::Error> = async {
        for item in client.scene_items().list(SceneId::Name(&low)).await? {
            let name = item.source_name.trim();
            if !managed.contains(name) {
                continue;
            }
            let should = name == target;
            if client.scene_items().enabled(SceneId::Name(&low), item.id).await? == should {
                continue;
            }
            client
                .scene_items()
                .set_enabled(SetEnabled { scene: SceneId::Name(&low), item_id: item.id, enabled: should })
                .await?;
        }
        Ok(())
    }
    .await;
    if let Err(e) = res {
        logc!(red, "LOW scene source switch failed: {e}");
    }
}

/// `!b`: every enabled server's bitrate.
pub async fn format_all_bitrates(app: &Arc<App>) -> String {
    let config = app.cfg();
    let servers: Vec<_> = configured_servers(&config).into_iter().filter(|s| s.enabled).collect();
    if servers.is_empty() {
        return "No enabled stream servers configured.".into();
    }
    let triggers = switcher_cfg(&config).get("trigger").cloned().unwrap_or(json!({}));
    let mut parts = Vec::new();
    for server in servers {
        let label = {
            let l = if !server.name.is_empty() { server.name.clone() } else { server.key.clone() };
            let l = l.trim().to_string();
            if l.is_empty() {
                "Server".into()
            } else {
                l
            }
        };
        let mut current = finite(server_metrics(app, &server, &triggers).await.kbps);
        {
            let mut st = app.st.lock().unwrap();
            match current {
                Some(k) => {
                    st.latest_server_bitrates.insert(server.server_id.clone(), Some(k));
                }
                None => current = st.latest_server_bitrates.get(&server.server_id).copied().flatten(),
            }
        }
        let formatted = match current {
            Some(k) => format!("{} kbps", k.floor() as i64),
            None => "N/A".into(),
        };
        parts.push(format!("{label}: {formatted}"));
    }
    parts.join(" | ")
}
