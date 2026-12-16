//! BSNJS: bitrate-based OBS scene switcher with a web dashboard and Twitch chat control.

mod app;
mod chat;
mod metrics;
mod obs;
mod web;

use std::path::PathBuf;

use app::{at, bold, configured_servers, js_string, separator, str_at};

/// Written as config.json on first run.
const CONFIG_TEMPLATE: &str = include_str!("../config.example.json");

fn config_path() -> PathBuf {
    // Next to the .exe, so double-clicking it from anywhere uses the same file.
    std::env::current_exe()
        .ok()
        .and_then(|p| p.parent().map(|d| d.join("config.json")))
        .unwrap_or_else(|| PathBuf::from("config.json"))
}

fn pause_and_exit(code: i32) -> ! {
    println!("Press Enter to exit...");
    let _ = std::io::stdin().read_line(&mut String::new());
    std::process::exit(code);
}

#[tokio::main]
async fn main() {
    let _ = enable_ansi_support::enable_ansi_support();

    let path = config_path();
    if !path.exists() {
        if let Err(e) = std::fs::write(&path, CONFIG_TEMPLATE) {
            logc!(red, "Could not create {}: {e}", path.display());
            pause_and_exit(1);
        }
        logc!(yellow, "Created {} with empty settings.", path.display());
        logc!(yellow, "Open the dashboard (user \"admin\", password \"DefaultPassword\") and fill in Settings,");
        logc!(yellow, "or edit config.json (OBS password, scenes, stream servers, Twitch chat values) and restart.");
    }
    let text = match std::fs::read_to_string(&path) {
        Ok(t) => t,
        Err(e) => {
            logc!(red, "Could not read {}: {e}", path.display());
            pause_and_exit(1);
        }
    };
    let config: serde_json::Value = match serde_json::from_str(text.trim_start_matches('\u{feff}')) {
        Ok(c) => c,
        Err(e) => {
            logc!(red, "config.json is not valid JSON: {e}");
            pause_and_exit(1);
        }
    };

    let cloudflare_api =
        std::env::var("BSNJS_ENABLE_CLOUDFLARE_API").map(|v| v.to_lowercase() == "true").unwrap_or(false);
    let api_port = std::env::var("BSNJS_API_PORT").ok().and_then(|v| v.trim().parse::<u16>().ok()).unwrap_or(8099);

    let app = app::App::new(path, config.clone(), api_port, cloudflare_api);

    web::start(&app).await;

    separator();
    log!("Currently logged in as {}", bold(str_at(&config, &["user", "name"])));
    let enabled = at(&config, &["control", "ingest", "switcher", "enabled"])
        .map(js_string)
        .unwrap_or_else(|| "undefined".into());
    log!("Switcher Enabled value: {}", bold(enabled));
    let servers = configured_servers(&config);
    let summary = if servers.is_empty() {
        "No servers configured".to_string()
    } else {
        servers
            .iter()
            .map(|s| format!("{}(prio:{})", s.label(), js_string(&app::num_value(s.prio))))
            .collect::<Vec<_>>()
            .join(", ")
    };
    log!("Ingest servers: {}", bold(summary));
    separator();

    // The loop always runs: it switches scenes when allowed and feeds the dashboard.
    tokio::spawn(obs::switcher_task(app.clone()));
    tokio::spawn(obs::obs_task(app.clone()));
    tokio::spawn(chat::chat_task(app.clone()));

    let _ = tokio::signal::ctrl_c().await;
    log!("Shutting down");
}
