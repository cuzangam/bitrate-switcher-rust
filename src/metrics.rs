//! Reading bitrate / RTT from each kind of stream server.

use std::sync::{Arc, OnceLock};

use regex::Regex;
use serde_json::Value;

use crate::app::{js_number, js_num_opt, js_string, now_ms, truthy, App, Server};

#[derive(Clone, Debug)]
pub struct Metrics {
    pub supported: bool,
    /// May be NaN (like `Number(x)` in the JS version); check `is_finite`.
    pub kbps: Option<f64>,
    pub high_rtt: bool,
    pub rtt: Option<f64>,
}

impl Metrics {
    fn unsupported() -> Self {
        Metrics { supported: false, kbps: None, high_rtt: false, rtt: None }
    }
}

pub fn finite(v: Option<f64>) -> Option<f64> {
    v.filter(|f| f.is_finite())
}

/// GET a URL as text: None on error, status >= 400 or timeout (8 s).
pub async fn fetch_text(app: &App, url: &str, headers: &[(&str, String)]) -> Option<String> {
    let mut req = app.http_stats.get(url);
    for (k, v) in headers {
        req = req.header(*k, v);
    }
    let res = req.send().await.ok()?;
    if res.status().as_u16() >= 400 {
        return None;
    }
    res.text().await.ok()
}

fn parse_json(raw: &str) -> Option<Value> {
    serde_json::from_str(raw).ok()
}

// ------------------------------------------------------------ helpers

/// Depth-first search (same order as the JS version) for the first key in
/// `keys` (case-insensitive) whose value is a finite number.
pub fn find_first_numeric_by_key(obj: &Value, keys: &[&str]) -> Option<f64> {
    if !obj.is_object() && !obj.is_array() {
        return None;
    }
    let keys: Vec<String> = keys.iter().map(|k| k.to_lowercase()).collect();
    let mut stack: Vec<&Value> = vec![obj];
    while let Some(current) = stack.pop() {
        let entries: Vec<(String, &Value)> = match current {
            Value::Object(m) => m.iter().map(|(k, v)| (k.clone(), v)).collect(),
            Value::Array(a) => a.iter().enumerate().map(|(i, v)| (i.to_string(), v)).collect(),
            _ => continue,
        };
        for (key, value) in entries {
            if keys.contains(&key.to_lowercase()) {
                let n = js_number(value);
                if n.is_finite() {
                    return Some(n);
                }
            }
            if value.is_object() || value.is_array() {
                stack.push(value);
            }
        }
    }
    None
}

pub fn extract_bitrate_kbps(source: &Value) -> Option<f64> {
    if !source.is_object() && !source.is_array() {
        return None;
    }
    if let Some(k) = find_first_numeric_by_key(source, &["bitrate", "kbps", "bw_video", "video_bitrate", "bit_rate_kbps"]) {
        if k >= 0.0 {
            return Some(k);
        }
    }
    if let Some(bps) = find_first_numeric_by_key(source, &["bps", "bit_rate"]) {
        if bps >= 0.0 {
            return Some(bps / 1000.0);
        }
    }
    if let Some(bytes) = find_first_numeric_by_key(source, &["bytespersecond", "bytes_per_second", "byte_rate"]) {
        if bytes >= 0.0 {
            return Some(bytes * 8.0 / 1000.0);
        }
    }
    None
}

fn find_node_media_stream<'a>(json: &'a Value, application: &str, key: &str) -> Option<&'a Value> {
    if let Some(v) = json.get("live").and_then(|l| l.get(application)).and_then(|a| a.get(key)) {
        if truthy(Some(v)) {
            return Some(v);
        }
    }
    if let Some(v) = json.get(application).and_then(|a| a.get(key)) {
        if truthy(Some(v)) {
            return Some(v);
        }
    }
    None
}

#[derive(Debug)]
pub struct PromMetric {
    pub name: String,
    pub labels: std::collections::HashMap<String, String>,
    pub value: f64,
}

pub fn parse_prometheus(text: &str) -> Vec<PromMetric> {
    static RE: OnceLock<Regex> = OnceLock::new();
    let re = RE.get_or_init(|| Regex::new(r"^([a-zA-Z0-9_]+)(\{([^}]*)\})?\s+([0-9.e+-]+)$").unwrap());
    let mut out = Vec::new();
    for line in text.split('\n') {
        if line.is_empty() || line.starts_with('#') {
            continue;
        }
        let Some(c) = re.captures(line) else { continue };
        let mut labels = std::collections::HashMap::new();
        if let Some(l) = c.get(3) {
            for part in l.as_str().split(',') {
                let mut it = part.split('=');
                let (Some(k), Some(v)) = (it.next(), it.next()) else { continue };
                if k.is_empty() {
                    continue;
                }
                labels.insert(k.trim().to_string(), v.replace('"', ""));
            }
        }
        out.push(PromMetric {
            name: c[1].to_string(),
            labels,
            value: c[4].parse::<f64>().unwrap_or(f64::NAN),
        });
    }
    out
}

fn mediamtx_path_name(server: &Server) -> String {
    for k in ["path", "publisher", "key"] {
        if let Some(v) = server.get(k) {
            if truthy(Some(v)) {
                return js_string(v).trim().to_string();
            }
        }
    }
    String::new()
}

fn mediamtx_instant_kbps(metrics: &[PromMetric], path: &str) -> Option<f64> {
    if path.is_empty() {
        return None;
    }
    metrics
        .iter()
        .find(|m| {
            m.name == "srt_conns_mbps_receive_rate"
                && m.labels.get("path").map(String::as_str) == Some(path)
                && m.labels.get("state").map(String::as_str).unwrap_or("") == "publish"
                && m.value.is_finite()
        })
        .map(|m| m.value * 1000.0)
}

fn mediamtx_bytes_received(raw: &str, path: &str) -> Option<f64> {
    if raw.is_empty() || path.is_empty() {
        return None;
    }
    let metrics = parse_prometheus(raw);
    if metrics.is_empty() {
        return None;
    }
    let candidates: [(&str, &str, &[&str]); 4] = [
        ("paths_bytes_received", "name", &["ready", "publish"]),
        ("paths_inbound_bytes", "name", &["ready", "publish"]),
        ("srt_conns_bytes_received", "path", &["publish"]),
        ("webrtc_sessions_bytes_received", "path", &["publish"]),
    ];
    for (metric, label, states) in candidates {
        let matches: Vec<&PromMetric> = metrics
            .iter()
            .filter(|m| m.name == metric && m.labels.get(label).map(String::as_str) == Some(path) && m.value.is_finite())
            .collect();
        for state in states {
            let preferred: Vec<f64> = matches
                .iter()
                .filter(|m| m.labels.get("state").map(String::as_str).unwrap_or("") == *state)
                .map(|m| m.value)
                .collect();
            if !preferred.is_empty() {
                return Some(preferred.into_iter().fold(f64::NEG_INFINITY, f64::max));
            }
        }
        if !matches.is_empty() {
            return Some(matches.iter().map(|m| m.value).fold(f64::NEG_INFINITY, f64::max));
        }
    }
    mediamtx_instant_kbps(&metrics, path).map(|k| k * 125.0)
}

/// `Basic base64(user:pass)`
fn basic_auth(user: &str, pass: &str) -> String {
    use base64::Engine;
    format!("Basic {}", base64::engine::general_purpose::STANDARD.encode(format!("{user}:{pass}")))
}

fn encode_component(s: &str) -> String {
    let mut out = String::new();
    for b in s.bytes() {
        match b {
            b'A'..=b'Z' | b'a'..=b'z' | b'0'..=b'9' | b'-' | b'_' | b'.' | b'!' | b'~' | b'*' | b'\'' | b'(' | b')' => {
                out.push(b as char)
            }
            _ => out.push_str(&format!("%{b:02X}")),
        }
    }
    out
}

// ------------------------------------------------------------ per type

pub async fn server_metrics(app: &Arc<App>, server: &Server, triggers: &Value) -> Metrics {
    if !truthy(server.get("type")) {
        return Metrics::unsupported();
    }
    let kind = js_string(&server.type_name()).to_lowercase();
    let stats_url = server.s("statsUrl");
    let mut kbps: Option<f64> = None;
    let mut high_rtt = false;
    let mut rtt: Option<f64> = None;

    match kind.as_str() {
        "nginx" => {
            if let Some(raw) = fetch_text(app, &stats_url, &[]).await {
                kbps = nginx_kbps(&raw, &server.s("application"));
            }
        }
        "mediamtx" => {
            if let Some(raw) = fetch_text(app, &stats_url, &[]).await {
                let path = mediamtx_path_name(server);
                if path.is_empty() {
                    kbps = Some(0.0);
                } else {
                    match mediamtx_bytes_received(&raw, &path) {
                        Some(bytes) if bytes.is_finite() => {
                            let key = format!("{stats_url}|{path}");
                            let metrics = parse_prometheus(&raw);
                            let instant = mediamtx_instant_kbps(&metrics, &path);
                            let now = now_ms();
                            let mut st = app.st.lock().unwrap();
                            let prev = st.mediamtx_state.insert(key, (bytes, now));
                            kbps = Some(match prev {
                                None => instant.unwrap_or(0.0),
                                Some((pbytes, ptime)) => {
                                    let secs = (now - ptime) as f64 / 1000.0;
                                    let diff = bytes - pbytes;
                                    if secs > 0.0 && diff >= 0.0 {
                                        diff * 8.0 / 1000.0 / secs
                                    } else {
                                        instant.unwrap_or(0.0)
                                    }
                                }
                            });
                        }
                        _ => kbps = Some(0.0),
                    }
                }
            }
        }
        "irlhosting" | "streamertools" => {
            if let Some(json) = fetch_text(app, &stats_url, &[]).await.and_then(|r| parse_json(&r)) {
                let publisher = server.s("publisher");
                let data = if !publisher.is_empty() {
                    json.get("publishers").and_then(|p| p.get(&publisher)).filter(|v| truthy(Some(v)))
                } else {
                    None
                };
                match (truthy(json.get("publishers")), data) {
                    (true, Some(d)) => {
                        // Already kbps.
                        kbps = Some(js_num_opt(d.get("bitrate")));
                        let r = js_num_opt(d.get("rtt"));
                        rtt = r.is_finite().then_some(r);
                    }
                    _ => kbps = Some(0.0),
                }
            }
        }
        "nodemediaserver" => {
            let mut headers = Vec::new();
            if let Some(auth) = server.get("auth") {
                let (u, p) = (auth.get("username"), auth.get("password"));
                if truthy(u) && truthy(p) {
                    headers.push(("Authorization", basic_auth(&js_string(u.unwrap()), &js_string(p.unwrap()))));
                }
            }
            if let Some(json) = fetch_text(app, &stats_url, &headers).await.and_then(|r| parse_json(&r)) {
                let source = find_node_media_stream(&json, &server.s("application"), &server.s("key")).unwrap_or(&json);
                kbps = extract_bitrate_kbps(source);
            }
        }
        "nimble" => {
            let base = stats_url.strip_suffix('/').unwrap_or(&stats_url).to_string();
            let id = server.s("id");
            let urls = [
                base.clone(),
                format!("{base}/manage/srt_receiver_stats"),
                format!("{base}/manage/srt_receiver_stats?id={}", encode_component(&id)),
                format!("{base}/manage/srt_receiver_stats?receiver={}", encode_component(&id)),
            ];
            let high_trigger = js_num_opt(triggers.get("highRtt"));
            for url in urls {
                let Some(json) = fetch_text(app, &url, &[]).await.and_then(|r| parse_json(&r)) else { continue };
                let mut source = &json;
                if let Some(list) = json.as_array() {
                    if let Some(m) = list.iter().find(|item| nimble_matches(item, server)) {
                        source = m;
                    }
                }
                if let Some(k) = extract_bitrate_kbps(source) {
                    kbps = Some(k);
                }
                let rtt_ms = find_first_numeric_by_key(source, &["rtt", "rtt_ms", "srtt", "latency_ms"]);
                if let Some(r) = rtt_ms {
                    rtt = Some(r);
                    if high_trigger.is_finite() && r >= high_trigger {
                        high_rtt = true;
                    }
                }
                if kbps.is_some() || high_rtt {
                    break;
                }
            }
        }
        "srtliveserver" => {
            if let Some(json) = fetch_text(app, &stats_url, &[]).await.and_then(|r| parse_json(&r)) {
                let publisher = server.s("publisher");
                if let Some(p) = json.get("publishers").and_then(|p| p.get(&publisher)).filter(|v| truthy(Some(v))) {
                    if !publisher.is_empty() {
                        kbps = Some(js_num_opt(p.get("bitrate")));
                        let r = js_num_opt(p.get("rtt"));
                        if r.is_finite() {
                            rtt = Some(r);
                        }
                    }
                }
                if finite(kbps).is_none() {
                    kbps = extract_bitrate_kbps(&json);
                }
            }
        }
        _ => return Metrics::unsupported(),
    }

    Metrics { supported: true, kbps, high_rtt, rtt }
}

fn nimble_matches(item: &Value, server: &Server) -> bool {
    if !item.is_object() {
        return false;
    }
    let id = server.get("id").filter(|v| truthy(Some(v)));
    let id_match = id.is_some_and(|id| {
        item.get("id") == Some(id) || item.get("listener_id") == Some(id) || item.get("receiver_id") == Some(id)
    });
    let app_v = server.get("application").filter(|v| truthy(Some(v)));
    let key_v = server.get("key").filter(|v| truthy(Some(v)));
    let app_key_match = match (app_v, key_v) {
        (Some(a), Some(k)) => {
            (item.get("application") == Some(a) || item.get("app") == Some(a))
                && (item.get("key") == Some(k) || item.get("stream") == Some(k) || item.get("name") == Some(k))
        }
        _ => false,
    };
    id_match || app_key_match
}

/// NGINX RTMP stat XML: rtmp/server[0]/application[name]/live[0]/stream[0]/bw_video.
fn nginx_kbps(raw: &str, application: &str) -> Option<f64> {
    let doc = roxmltree::Document::parse(raw).ok()?;
    let root = doc.root_element();
    if root.tag_name().name() != "rtmp" {
        return Some(0.0);
    }
    fn child<'a, 'i>(n: roxmltree::Node<'a, 'i>, name: &str) -> Option<roxmltree::Node<'a, 'i>> {
        n.children().find(|c| c.is_element() && c.tag_name().name() == name)
    }
    let text_of = |n: roxmltree::Node<'_, '_>, name: &str| child(n, name).and_then(|c| c.text()).unwrap_or("").to_string();

    let Some(server) = child(root, "server") else { return Some(0.0) };
    let app = server
        .children()
        .filter(|c| c.is_element() && c.tag_name().name() == "application")
        .find(|a| child(*a, "name").is_some() && text_of(*a, "name") == application);
    let Some(app) = app else { return Some(0.0) };
    let Some(live) = child(app, "live") else { return Some(0.0) };
    let Some(stream) = child(live, "stream") else { return Some(0.0) };
    let bw = js_number(&Value::String(text_of(stream, "bw_video")));
    if child(stream, "bw_video").is_some() && bw.is_finite() {
        Some(bw * 8.0 / 1000.0)
    } else {
        None
    }
}

/// Bitrate in kbps from the streamertools.org CloudflareStat API.
pub async fn cloudflare_kbps(app: &App, uid: &str) -> anyhow::Result<f64> {
    let uid = sanitize(uid);
    if uid.is_empty() {
        return Ok(0.0);
    }
    let url = format!("https://streamertools.org/api/v1/cloudflarestat?uid={}", encode_component(&uid));
    let res = app.http.get(url).send().await?;
    let status = res.status();
    let raw = res.text().await.unwrap_or_default();
    if !status.is_success() {
        anyhow::bail!("Cloudflarestat request failed: {}", status.as_u16());
    }
    let payload: Option<Value> = serde_json::from_str(&raw).ok();
    if let Some(Value::Number(n)) = &payload {
        if let Some(f) = n.as_f64() {
            return Ok(f.floor().max(0.0));
        }
    }
    let parsed = js_number(&Value::String(raw.trim().to_string()));
    if parsed.is_finite() {
        return Ok(parsed.floor().max(0.0));
    }
    if let Some(p) = payload {
        if let Some(k) = find_first_numeric_by_key(&p, &["kbps", "bitrate", "value"]) {
            return Ok(k.floor().max(0.0));
        }
    }
    Ok(0.0)
}

pub fn sanitize(s: &str) -> String {
    s.trim().chars().filter(|c| c.is_ascii_alphanumeric() || *c == '_' || *c == '-').collect()
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn prometheus_lines() {
        let m = parse_prometheus("# HELP x\npaths_bytes_received{name=\"live/a\",state=\"ready\"} 1234\nbad line\n");
        assert_eq!(m.len(), 1);
        assert_eq!(m[0].labels["name"], "live/a");
        assert_eq!(m[0].value, 1234.0);
    }

    #[test]
    fn bytes_prefers_ready_state() {
        let raw = "paths_bytes_received{name=\"live/a\",state=\"notready\"} 9\npaths_bytes_received{name=\"live/a\",state=\"ready\"} 5\n";
        assert_eq!(mediamtx_bytes_received(raw, "live/a"), Some(5.0));
    }

    #[test]
    fn numeric_search_follows_js_order() {
        let v = json!({ "a": { "bitrate": "120" }, "kbps": null });
        // `kbps: null` is Number(null) = 0 and is found first (top level).
        assert_eq!(find_first_numeric_by_key(&v, &["bitrate", "kbps"]), Some(0.0));
        assert_eq!(extract_bitrate_kbps(&json!({ "x": { "bps": 5000 } })), Some(5.0));
    }

    #[test]
    fn nginx_xml() {
        let xml = "<rtmp><server><application><name>live</name><live><stream><bw_video>125000</bw_video></stream></live></application></server></rtmp>";
        assert_eq!(nginx_kbps(xml, "live"), Some(1000.0));
        assert_eq!(nginx_kbps(xml, "other"), Some(0.0));
    }

    #[test]
    fn kbps_format() {
        assert_eq!(crate::app::format_kbps(Some(12345.6)), "12,346");
        assert_eq!(crate::app::format_kbps(None), "N/A");
    }
}
