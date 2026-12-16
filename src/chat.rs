//! Twitch chat (IRC over WebSocket): commands, outgoing-raid auto-stop and
//! OAuth token validation / refresh.

use std::collections::HashMap;
use std::sync::{Arc, OnceLock};
use std::time::Duration;

use futures_util::{SinkExt, StreamExt};
use obws::common::MediaAction;
use obws::requests::inputs::InputId;
use obws::requests::scenes::SceneId;
use regex::Regex;
use serde_json::{json, Value};
use tokio::sync::mpsc;
use tokio_tungstenite::tungstenite::Message;

use crate::app::{now_ms, str_at, App, ObsState};
use crate::obs::{format_all_bitrates, restart_ingest_sync_players};
use crate::logc;

const IRC_URL: &str = "wss://irc-ws.chat.twitch.tv:443";

// ------------------------------------------------------------ tokens

async fn refresh_access_token(app: &App) -> anyhow::Result<String> {
    let config = app.cfg();
    let client_id = str_at(&config, &["chat", "client-id"]).trim().to_string();
    let client_secret = str_at(&config, &["chat", "client-secret"]).trim().to_string();
    let refresh = str_at(&config, &["chat", "refresh-token"]).trim().to_string();
    if client_id.is_empty() || client_secret.is_empty() || refresh.is_empty() {
        anyhow::bail!("Missing client-id/client-secret/refresh-token in chat config");
    }
    let res = app
        .http
        .post("https://id.twitch.tv/oauth2/token")
        .form(&[
            ("grant_type", "refresh_token"),
            ("refresh_token", refresh.as_str()),
            ("client_id", client_id.as_str()),
            ("client_secret", client_secret.as_str()),
        ])
        .send()
        .await?;
    let status = res.status();
    let data: Value = res.json().await.unwrap_or(Value::Null);
    let Some(access) = data.get("access_token").and_then(Value::as_str).filter(|_| status.is_success()) else {
        anyhow::bail!("Token refresh failed ({})", status.as_u16());
    };
    {
        let mut c = app.config.lock().unwrap();
        if let Some(chat) = c.get_mut("chat").and_then(Value::as_object_mut) {
            chat.insert("access-token".into(), json!(access));
            if let Some(r) = data.get("refresh_token").and_then(Value::as_str) {
                chat.insert("refresh-token".into(), json!(r));
            }
        }
    }
    app.save_config();
    Ok(access.to_string())
}

async fn valid_access_token(app: &App, force_refresh: bool) -> anyhow::Result<String> {
    let mut token = str_at(&app.cfg(), &["chat", "access-token"]).trim().to_string();
    if token.is_empty() {
        anyhow::bail!("Missing access-token in chat config");
    }
    if let Some(stripped) = token.strip_prefix("oauth:") {
        token = stripped.to_string();
        if let Some(chat) = app.config.lock().unwrap().get_mut("chat").and_then(Value::as_object_mut) {
            chat.insert("access-token".into(), json!(token));
        }
        app.save_config();
    }
    if force_refresh {
        return refresh_access_token(app).await;
    }
    let ok = app
        .http
        .get("https://id.twitch.tv/oauth2/validate")
        .header("Authorization", format!("OAuth {token}"))
        .send()
        .await
        .map(|r| r.status().is_success())
        .unwrap_or(false);
    if ok {
        Ok(token)
    } else {
        refresh_access_token(app).await
    }
}

// ------------------------------------------------------------ IRC parsing

#[derive(Debug, Default)]
struct IrcMessage {
    tags: HashMap<String, String>,
    prefix: String,
    command: String,
    params: Vec<String>,
}

impl IrcMessage {
    fn tag(&self, k: &str) -> Option<&str> {
        self.tags.get(k).map(String::as_str)
    }
    fn last(&self) -> &str {
        self.params.last().map(String::as_str).unwrap_or("")
    }
    fn nick(&self) -> &str {
        self.prefix.split('!').next().unwrap_or("")
    }
}

fn unescape_tag(v: &str) -> String {
    let mut out = String::new();
    let mut it = v.chars();
    while let Some(c) = it.next() {
        if c == '\\' {
            match it.next() {
                Some(':') => out.push(';'),
                Some('s') => out.push(' '),
                Some('\\') => out.push('\\'),
                Some('r') => out.push('\r'),
                Some('n') => out.push('\n'),
                Some(o) => out.push(o),
                None => {}
            }
        } else {
            out.push(c);
        }
    }
    out
}

fn parse_irc(line: &str) -> Option<IrcMessage> {
    let mut rest = line.trim_end_matches(['\r', '\n']);
    if rest.is_empty() {
        return None;
    }
    let mut msg = IrcMessage::default();
    if let Some(r) = rest.strip_prefix('@') {
        let (tags, r) = r.split_once(' ')?;
        for t in tags.split(';') {
            let (k, v) = t.split_once('=').unwrap_or((t, ""));
            msg.tags.insert(k.to_string(), unescape_tag(v));
        }
        rest = r.trim_start();
    }
    if let Some(r) = rest.strip_prefix(':') {
        let (p, r) = r.split_once(' ').unwrap_or((r, ""));
        msg.prefix = p.to_string();
        rest = r.trim_start();
    }
    let (cmd, mut r) = rest.split_once(' ').unwrap_or((rest, ""));
    msg.command = cmd.to_uppercase();
    while !r.is_empty() {
        if let Some(trailing) = r.strip_prefix(':') {
            msg.params.push(trailing.to_string());
            break;
        }
        let (p, next) = r.split_once(' ').unwrap_or((r, ""));
        msg.params.push(p.to_string());
        r = next.trim_start();
    }
    Some(msg)
}

fn has_mod_access(m: &IrcMessage) -> bool {
    if m.tag("mod") == Some("1") {
        return true;
    }
    let badges = m.tag("badges").unwrap_or("");
    badges.split(',').any(|b| b == "moderator/1" || b == "broadcaster/1")
}

fn display_name(m: &IrcMessage) -> String {
    m.tag("display-name")
        .filter(|s| !s.is_empty())
        .or_else(|| Some(m.nick()).filter(|s| !s.is_empty()))
        .unwrap_or("mod")
        .to_string()
}

// ------------------------------------------------------------ task

enum Exit {
    /// Connection dropped: reconnect after a short wait.
    Dropped(String, u64),
    /// Login failed: refresh the token and reconnect.
    AuthFailed,
}

pub async fn chat_task(app: Arc<App>) {
    let mut force_refresh = false;
    loop {
        let config = app.cfg();
        let channel = str_at(&config, &["chat", "channel"]).trim().to_lowercase();
        let username = str_at(&config, &["chat", "bot-username"]).trim().to_lowercase();
        if channel.is_empty() || username.is_empty() {
            logc!(yellow, "Chat not started: missing chat config values");
            return;
        }

        let token = match valid_access_token(&app, force_refresh).await {
            Ok(t) => t,
            Err(e) => {
                logc!(red, "Token validation/refresh failed: {e} (retrying in 60 seconds)");
                tokio::time::sleep(Duration::from_secs(60)).await;
                continue;
            }
        };
        force_refresh = false;

        app.st.lock().unwrap().chat_state = "connecting";
        app.broadcast();
        let exit = run_irc(&app, &channel, &username, &token).await;
        *app.chat_out.lock().unwrap() = None;
        cancel_pending_raid_stop(&app);
        app.st.lock().unwrap().chat_state = "disconnected";
        app.broadcast();

        match exit {
            Exit::Dropped(reason, wait) => {
                logc!(yellow, "IRC disconnected: {reason}");
                tokio::time::sleep(Duration::from_secs(wait)).await;
            }
            Exit::AuthFailed => {
                logc!(red, "IRC connection failed: Login authentication failed, refreshing the token");
                force_refresh = true;
                tokio::time::sleep(Duration::from_secs(1)).await;
            }
        }
    }
}

async fn run_irc(app: &Arc<App>, channel: &str, username: &str, token: &str) -> Exit {
    let ws = match tokio::time::timeout(Duration::from_secs(15), tokio_tungstenite::connect_async(IRC_URL)).await {
        Ok(Ok((ws, _))) => ws,
        Ok(Err(e)) => return Exit::Dropped(format!("connection failed: {e}"), 3),
        Err(_) => return Exit::Dropped("connection timed out".into(), 3),
    };
    let (mut sink, mut stream) = ws.split();
    for line in [
        "CAP REQ :twitch.tv/tags twitch.tv/commands".to_string(),
        format!("PASS oauth:{token}"),
        format!("NICK {username}"),
        format!("JOIN #{channel}"),
    ] {
        if sink.send(Message::text(line)).await.is_err() {
            return Exit::Dropped("send failed".into(), 3);
        }
    }

    let (tx, mut rx) = mpsc::unbounded_channel::<String>();
    *app.chat_out.lock().unwrap() = Some(tx);
    let mut ping = tokio::time::interval(Duration::from_secs(60));
    ping.tick().await;
    let mut last_rx = tokio::time::Instant::now();

    loop {
        tokio::select! {
            out = rx.recv() => {
                let Some(line) = out else { return Exit::Dropped("closed".into(), 2) };
                if sink.send(Message::text(line)).await.is_err() {
                    return Exit::Dropped("send failed".into(), 2);
                }
            }
            _ = ping.tick() => {
                if last_rx.elapsed() > Duration::from_secs(360) {
                    return Exit::Dropped("ping timeout".into(), 2);
                }
                let _ = sink.send(Message::text("PING :tmi.twitch.tv")).await;
            }
            msg = stream.next() => {
                let text = match msg {
                    Some(Ok(Message::Text(t))) => t.to_string(),
                    Some(Ok(Message::Close(_))) | None => return Exit::Dropped("Connection closed.".into(), 2),
                    Some(Ok(_)) => continue,
                    Some(Err(e)) => return Exit::Dropped(e.to_string(), 2),
                };
                last_rx = tokio::time::Instant::now();
                for line in text.split("\r\n") {
                    let Some(m) = parse_irc(line) else { continue };
                    match m.command.as_str() {
                        "PING" => {
                            let _ = sink.send(Message::text(format!("PONG :{}", m.last()))).await;
                        }
                        "001" => {
                            app.st.lock().unwrap().chat_state = "connected";
                            app.broadcast();
                            logc!(green, "IRC connected as {username} to #{channel}");
                        }
                        "RECONNECT" => return Exit::Dropped("Twitch asked to reconnect".into(), 1),
                        "NOTICE" => {
                            let text = m.last().to_string();
                            let lower = text.to_lowercase();
                            if lower.contains("login authentication failed") || lower.contains("improperly formatted auth") {
                                return Exit::AuthFailed;
                            }
                            handle_raid_signal(app, m.tag("msg-id").unwrap_or(""), &text, Some(&m)).await;
                        }
                        "USERNOTICE" => {
                            if m.tag("msg-id") == Some("raid") && m.tag("login").is_some_and(|l| l != channel) {
                                logc!(gray, "Incoming raid from {} ({} viewers) detected, auto-stop ignored",
                                    m.tag("msg-param-login").unwrap_or("?"), m.tag("msg-param-viewerCount").unwrap_or("?"));
                            }
                            handle_raid_signal(app, m.tag("msg-id").unwrap_or(""), m.last(), Some(&m)).await;
                        }
                        "PRIVMSG" => {
                            if m.nick().eq_ignore_ascii_case(username) {
                                continue;
                            }
                            let app = Arc::clone(app);
                            let channel = channel.to_string();
                            tokio::spawn(async move { handle_command(&app, &channel, m).await });
                        }
                        _ => {}
                    }
                }
            }
        }
    }
}

// ------------------------------------------------------------ commands

fn is_duplicate_command(app: &App, m: &IrcMessage, target: &str, message: &str) -> bool {
    let now = now_ms();
    let key = match m.tag("id").filter(|s| !s.is_empty()) {
        Some(id) => id.to_string(),
        None => format!("{}:{}:{target}:{message}", m.nick(), m.tag("tmi-sent-ts").unwrap_or("")),
    };
    let mut st = app.st.lock().unwrap();
    if st.recent_command_events.get(&key).is_some_and(|t| now - t < 10_000) {
        return true;
    }
    st.recent_command_events.insert(key, now);
    if st.recent_command_events.len() > 1000 {
        st.recent_command_events.retain(|_, t| now - *t <= 15_000);
    }
    false
}

async fn handle_command(app: &Arc<App>, channel: &str, m: IrcMessage) {
    let message = m.last().to_string();
    // Read the prefix live so changes from the dashboard apply at once.
    let prefix = {
        let p = str_at(&app.cfg(), &["chat", "prefix"]).trim().to_string();
        if p.is_empty() {
            "!".to_string()
        } else {
            p
        }
    };
    if !message.starts_with(&prefix) {
        return;
    }
    let target = format!("#{channel}");
    if is_duplicate_command(app, &m, &target, &message) {
        return;
    }
    let content = message[prefix.len()..].trim();
    if content.is_empty() {
        return;
    }
    let mut words = content.split_whitespace();
    let command = words.next().unwrap_or("").to_lowercase();
    let args: Vec<&str> = words.collect();
    let say = |text: String| app.say(channel, &text);
    let by = format!("by {} (Twitch chat)", display_name(&m));

    let needs_mod = ["f", "fix", "start", "stop", "status", "ss"].contains(&command.as_str());
    if needs_mod && !has_mod_access(&m) {
        say("Only moderators can use this command.".into());
        return;
    }

    match command.as_str() {
        "b" | "bitrate" => say(format_all_bitrates(app).await),
        "f" | "fix" => {
            let Some(client) = app.obs_client() else { return say("OBS is not connected.".into()) };
            let res: Result<String, obws::error::Error> = async {
                let mut restarted = 0;
                for input in client.inputs().list(None).await? {
                    if input.kind == "ffmpeg_source" || input.kind == "vlc_source" {
                        match client.media_inputs().trigger_action(InputId::Name(&input.id.name), MediaAction::Restart).await {
                            Ok(()) => {
                                restarted += 1;
                                tokio::time::sleep(Duration::from_millis(100)).await;
                            }
                            Err(e) => println!("Failed: {} {e}", input.id.name),
                        }
                    }
                }
                let players = restart_ingest_sync_players(&client).await;
                let mut parts = vec![format!("{restarted} media source(s)")];
                if players.available {
                    parts.push(format!("{} Ingest Sync Player(s)", players.restarted));
                }
                let summary = format!("Restarted {}", parts.join(" and "));
                app.add_activity("Feed fixed", format!("{summary} · {by}"));
                Ok(match players.error {
                    Some(err) => format!("Fix complete. {summary}. Ingest Sync Player error: {err}"),
                    None => format!("Fix complete. {summary}."),
                })
            }
            .await;
            say(res.unwrap_or_else(|e| format!("Fix failed: {e}")));
        }
        "start" | "stop" => {
            let start = command == "start";
            let Some(client) = app.obs_client() else { return say("OBS is not connected.".into()) };
            let res: Result<String, obws::error::Error> = async {
                let status = client.streaming().status().await?;
                if start && status.active {
                    return Ok("Stream is already running.".into());
                }
                if !start && !status.active {
                    return Ok("Stream is already stopped.".into());
                }
                app.set_pending_stream_reason(by.clone());
                if start {
                    client.streaming().start().await?;
                    Ok("Stream started.".into())
                } else {
                    client.streaming().stop().await?;
                    Ok("Stream stopped.".into())
                }
            }
            .await;
            say(res.unwrap_or_else(|e| format!("{} failed: {e}", if start { "Start" } else { "Stop" })));
        }
        "status" => {
            let (switcher_on, bitrate, obs_state) = {
                let st = app.st.lock().unwrap();
                (st.auto_switch_enabled && st.switcher, st.bitrate.clone(), st.obs_state)
            };
            let sw = if switcher_on { "on" } else { "off" };
            let br = bitrate.unwrap_or_else(|| "N/A".into());
            let client = app.obs_client();
            let Some(client) = client.filter(|_| obs_state == ObsState::Connected) else {
                return say(format!("OBS: {} | Switcher: {sw} | Bitrate: {br} kbps", obs_state.as_str()));
            };
            let res: Result<String, obws::error::Error> = async {
                let stream = client.streaming().status().await?;
                let scene = client.scenes().current_program_scene().await?;
                Ok(format!(
                    "OBS: connected | Stream: {} | Scene: {} | Switcher: {sw} | Bitrate: {br} kbps",
                    if stream.active { "live" } else { "offline" },
                    scene.id.name
                ))
            }
            .await;
            say(res.unwrap_or_else(|e| format!("Status failed: {e}")));
        }
        "ss" => {
            let scene = args.join(" ").trim().to_string();
            if scene.is_empty() {
                return say(format!("Usage: {prefix}ss <scene name>"));
            }
            let Some(client) = app.obs_client() else { return say("OBS is not connected.".into()) };
            app.set_pending_scene_reason(&scene, by.clone());
            match client.scenes().set_current_program_scene(SceneId::Name(&scene)).await {
                Ok(()) => {
                    app.st.lock().unwrap().last_auto_scene = Some(scene.clone());
                    say(format!("Scene switched to {scene}"));
                }
                Err(e) => say(format!("Scene switch failed: {e}")),
            }
        }
        _ => {}
    }
}

// ------------------------------------------------------------ raids

fn cancel_pending_raid_stop(app: &App) -> bool {
    match app.st.lock().unwrap().pending_raid_stop.take() {
        Some(h) => {
            h.abort();
            true
        }
        None => false,
    }
}

fn is_duplicate_raid(app: &App, id: &str, message: &str) -> bool {
    let now = now_ms();
    let key = format!("{}:{}", id.trim().to_lowercase(), message.trim().to_lowercase());
    let mut st = app.st.lock().unwrap();
    if st.recent_raid_events.get(&key).is_some_and(|t| now - t < 10_000) {
        return true;
    }
    st.recent_raid_events.insert(key, now);
    if st.recent_raid_events.len() > 500 {
        st.recent_raid_events.retain(|_, t| now - *t <= 15_000);
    }
    false
}

fn is_raid_cancel(id: &str, message: &str) -> bool {
    let id = id.to_lowercase();
    let msg = message.to_lowercase();
    if id == "unraid_success" || id.starts_with("raid_error") || id == "raid_cancelled" || id == "raid_canceled" {
        return true;
    }
    ["raid has been cancelled", "raid has been canceled", "raid cancelled", "raid canceled"].iter().any(|p| msg.contains(p))
}

fn is_outgoing_raid_start(id: &str, message: &str) -> bool {
    let id = id.to_lowercase();
    let msg = message.to_lowercase();
    if id == "raid_success" || id == "msg_raid_success" {
        return true;
    }
    ["you are now raiding", "/unraid", "raid begins in", "raid will start in", "raid starts in"]
        .iter()
        .any(|p| msg.contains(p))
}

fn raid_target(message: &str, m: Option<&IrcMessage>) -> String {
    static WORD: OnceLock<Regex> = OnceLock::new();
    static PATTERNS: OnceLock<Vec<Regex>> = OnceLock::new();
    let word = WORD.get_or_init(|| Regex::new(r"(?i)^[a-z0-9_]+$").unwrap());
    if let Some(m) = m {
        for k in ["msg-param-target-user-login", "msg-param-target-login", "msg-param-login", "msg-param-displayName"] {
            if let Some(v) = m.tag(k) {
                let v = v.trim();
                if word.is_match(v) {
                    return v.to_string();
                }
            }
        }
    }
    let patterns = PATTERNS.get_or_init(|| {
        [r"(?i)\b(?:now\s+)?raiding\s+@?([a-z0-9_]+)", r"(?i)\braid(?:ing)?\s+to\s+@?([a-z0-9_]+)", r"(?i)\btarget\s+@?([a-z0-9_]+)"]
            .iter()
            .map(|p| Regex::new(p).unwrap())
            .collect()
    });
    for p in patterns {
        if let Some(c) = p.captures(message) {
            return c[1].to_string();
        }
    }
    "unknown".into()
}

fn raid_stop_delay_ms(message: &str) -> u64 {
    static RE: OnceLock<Regex> = OnceLock::new();
    let re = RE.get_or_init(|| Regex::new(r"(\d+)\s*seconds?").unwrap());
    re.captures(&message.to_lowercase()).and_then(|c| c[1].parse::<u64>().ok()).map(|s| s * 1000).unwrap_or(0)
}

async fn handle_raid_signal(app: &Arc<App>, notice_id: &str, message: &str, m: Option<&IrcMessage>) {
    let id = notice_id.to_lowercase();
    let message = message.trim();
    if id.is_empty() && message.is_empty() {
        return;
    }
    if is_duplicate_raid(app, &id, message) {
        return;
    }
    if is_raid_cancel(&id, message) {
        if cancel_pending_raid_stop(app) {
            logc!(yellow, "Outgoing raid cancelled, pending auto-stop cleared");
        }
        return;
    }
    if !is_outgoing_raid_start(&id, message) {
        return;
    }
    let target = raid_target(message, m);
    let delay = raid_stop_delay_ms(message);
    if !crate::app::truthy(crate::app::at(&app.cfg(), &["control", "ingest", "switcher", "auto-stop-on-raid"])) {
        return;
    }
    cancel_pending_raid_stop(app);
    let task_app = Arc::clone(app);
    let task_target = target.clone();
    let handle = tokio::spawn(async move {
        tokio::time::sleep(Duration::from_millis(delay)).await;
        task_app.st.lock().unwrap().pending_raid_stop = None;
        stop_stream_on_raid(&task_app, &task_target).await;
    });
    app.st.lock().unwrap().pending_raid_stop = Some(handle);
    let when = if delay == 0 { "immediately on completion".to_string() } else { format!("in {}s", delay.div_ceil(1000)) };
    logc!(yellow, "Outgoing raid detected to {target}, stream will stop {when}");
}

async fn stop_stream_on_raid(app: &Arc<App>, target: &str) {
    if !crate::app::truthy(crate::app::at(&app.cfg(), &["control", "ingest", "switcher", "auto-stop-on-raid"])) {
        return;
    }
    let Some(client) = app.obs_client() else { return };
    let res: Result<bool, obws::error::Error> = async {
        if !client.streaming().status().await?.active {
            return Ok(false);
        }
        app.set_pending_stream_reason(format!("Auto-stop after raid to {target}"));
        client.streaming().stop().await?;
        Ok(true)
    }
    .await;
    match res {
        Ok(true) => logc!(yellow, "Outgoing raid to {target} completed, stream stopped by auto-stop-on-raid"),
        Ok(false) => {}
        Err(e) => logc!(red, "Failed to stop stream after outgoing raid: {e}"),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_privmsg_with_tags() {
        let m = parse_irc("@badges=moderator/1,subscriber/6;display-name=Some\\sOne;id=abc :someone!someone@someone.tmi.twitch.tv PRIVMSG #chan :!ss Main Scene\r\n").unwrap();
        assert_eq!(m.command, "PRIVMSG");
        assert_eq!(m.nick(), "someone");
        assert_eq!(m.last(), "!ss Main Scene");
        assert_eq!(m.tag("display-name"), Some("Some One"));
        assert!(has_mod_access(&m));
    }

    #[test]
    fn raid_detection() {
        assert!(is_outgoing_raid_start("", "You are now raiding coolguy. Raid begins in 90 seconds"));
        assert_eq!(raid_target("You are now raiding coolguy", None), "coolguy");
        assert_eq!(raid_stop_delay_ms("Raid begins in 90 seconds"), 90_000);
        assert!(is_raid_cancel("unraid_success", ""));
        assert!(!is_outgoing_raid_start("raid", "10 raiders from x have joined!"));
    }
}
