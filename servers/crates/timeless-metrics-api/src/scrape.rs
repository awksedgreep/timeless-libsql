use std::collections::{BTreeMap, HashMap};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use bytes::Bytes;
use reqwest::header::AUTHORIZATION;
use serde::{Deserialize, Serialize};
use tokio::sync::Mutex;
use tokio::task::JoinHandle;

use crate::Storage;

const MAX_INTERVAL_SECS: u64 = 86_400;
const MAX_TIMEOUT_SECS: u64 = 300;
const MAX_TARGETS: usize = 10_000;

#[derive(Clone, Debug, Default, Deserialize, Serialize, PartialEq, Eq)]
pub struct ScrapeTarget {
    pub id: i64,
    pub job_name: String,
    pub scheme: String,
    pub address: String,
    pub metrics_path: String,
    pub scrape_interval_secs: u64,
    pub scrape_timeout_secs: u64,
    #[serde(default)]
    pub labels: BTreeMap<String, String>,
    #[serde(default)]
    pub auth: Option<ScrapeAuth>,
    #[serde(default = "default_enabled")]
    pub enabled: bool,
}

#[derive(Clone, Debug, Deserialize, Serialize, PartialEq, Eq)]
pub struct ScrapeAuth {
    #[serde(default)]
    pub bearer: Option<String>,
    #[serde(default)]
    pub username: Option<String>,
    #[serde(default)]
    pub password: Option<String>,
}

#[derive(Clone, Debug, Deserialize, Serialize, PartialEq, Eq)]
pub struct ScrapeTargetSet {
    pub version: u64,
    pub targets: Vec<ScrapeTarget>,
}

#[derive(Clone, Debug, Default, Serialize)]
pub struct ScrapeTargetReport {
    pub target: ScrapeTarget,
    pub health: String,
    pub last_scrape_unix: Option<u64>,
    pub last_duration_ms: Option<u64>,
    pub last_error: Option<String>,
    pub samples_scraped: Option<u64>,
}

#[derive(Clone, Debug, Default, Serialize)]
pub struct ScrapeTargetSetReport {
    pub version: u64,
    pub targets: Vec<ScrapeTargetReport>,
}

// -- Response views ---------------------------------------------------------
//
// GET /api/v1/scrape/targets serializes THESE, never the storage types.
// ScrapeAuth carries stored bearer tokens and basic-auth passwords; returning
// it whole let any read-scoped caller (or, with auth disabled, anyone who can
// reach the port) exfiltrate every target's credentials. The views report
// whether credentials are configured without disclosing them. The storage and
// PUT types stay untouched — their Serialize is used for round-trips, and a
// blanket #[serde(skip_serializing)] there would silently drop credentials on
// write.

#[derive(Clone, Debug, Serialize)]
pub struct ScrapeAuthView {
    pub bearer_configured: bool,
    /// Usernames are identifiers, not secrets; passwords never appear.
    pub username: Option<String>,
    pub password_configured: bool,
}

impl From<&ScrapeAuth> for ScrapeAuthView {
    fn from(auth: &ScrapeAuth) -> Self {
        Self {
            bearer_configured: auth.bearer.as_deref().is_some_and(|b| !b.is_empty()),
            username: auth.username.clone(),
            password_configured: auth.password.as_deref().is_some_and(|p| !p.is_empty()),
        }
    }
}

#[derive(Clone, Debug, Serialize)]
pub struct ScrapeTargetView {
    pub id: i64,
    pub job_name: String,
    pub scheme: String,
    pub address: String,
    pub metrics_path: String,
    pub scrape_interval_secs: u64,
    pub scrape_timeout_secs: u64,
    pub labels: BTreeMap<String, String>,
    pub auth: Option<ScrapeAuthView>,
    pub enabled: bool,
}

impl From<&ScrapeTarget> for ScrapeTargetView {
    fn from(target: &ScrapeTarget) -> Self {
        Self {
            id: target.id,
            job_name: target.job_name.clone(),
            scheme: target.scheme.clone(),
            address: target.address.clone(),
            metrics_path: target.metrics_path.clone(),
            scrape_interval_secs: target.scrape_interval_secs,
            scrape_timeout_secs: target.scrape_timeout_secs,
            labels: target.labels.clone(),
            auth: target.auth.as_ref().map(ScrapeAuthView::from),
            enabled: target.enabled,
        }
    }
}

#[derive(Clone, Debug, Serialize)]
pub struct ScrapeTargetReportView {
    pub target: ScrapeTargetView,
    pub health: String,
    pub last_scrape_unix: Option<u64>,
    pub last_duration_ms: Option<u64>,
    pub last_error: Option<String>,
    pub samples_scraped: Option<u64>,
}

impl From<&ScrapeTargetReport> for ScrapeTargetReportView {
    fn from(report: &ScrapeTargetReport) -> Self {
        Self {
            target: ScrapeTargetView::from(&report.target),
            health: report.health.clone(),
            last_scrape_unix: report.last_scrape_unix,
            last_duration_ms: report.last_duration_ms,
            last_error: report.last_error.clone(),
            samples_scraped: report.samples_scraped,
        }
    }
}

#[derive(Clone, Debug, Default, Serialize)]
pub struct ScrapeTargetSetReportView {
    pub version: u64,
    pub targets: Vec<ScrapeTargetReportView>,
}

impl From<&ScrapeTargetSetReport> for ScrapeTargetSetReportView {
    fn from(report: &ScrapeTargetSetReport) -> Self {
        Self {
            version: report.version,
            targets: report
                .targets
                .iter()
                .map(ScrapeTargetReportView::from)
                .collect(),
        }
    }
}

#[derive(Default)]
struct ScrapeState {
    version: u64,
    targets: HashMap<i64, ScrapeTarget>,
    reports: HashMap<i64, ScrapeTargetReport>,
    tasks: HashMap<i64, JoinHandle<()>>,
}

#[derive(Clone, Default)]
pub struct ScrapeController {
    state: std::sync::Arc<Mutex<ScrapeState>>,
}

impl ScrapeController {
    pub async fn replace(&self, storage: Storage, set: ScrapeTargetSet) -> Result<(), String> {
        validate_set(&set)?;
        let mut state = self.state.lock().await;
        if set.version < state.version {
            return Err(format!(
                "scrape target version {} is older than current version {}",
                set.version, state.version
            ));
        }

        if set.version == state.version
            && state.targets.len() == set.targets.len()
            && set
                .targets
                .iter()
                .all(|target| state.targets.get(&target.id) == Some(target))
        {
            return Ok(());
        }

        for task in state.tasks.drain().map(|(_, task)| task) {
            task.abort();
        }
        state.version = set.version;
        state.targets = set
            .targets
            .iter()
            .cloned()
            .map(|target| (target.id, target))
            .collect();
        state.reports.clear();

        for target in set.targets.into_iter() {
            let report = ScrapeTargetReport {
                target: target.clone(),
                health: "unknown".into(),
                ..Default::default()
            };
            state.reports.insert(target.id, report);
            if !target.enabled {
                continue;
            }
            let controller = self.clone();
            let storage = storage.clone();
            let target_id = target.id;
            state.tasks.insert(
                target_id,
                tokio::spawn(async move {
                    scrape_loop(storage, controller, target).await;
                }),
            );
        }
        Ok(())
    }

    pub async fn report(&self) -> ScrapeTargetSetReport {
        let state = self.state.lock().await;
        ScrapeTargetSetReport {
            version: state.version,
            targets: state.reports.values().cloned().collect(),
        }
    }

    pub async fn shutdown(&self) {
        let mut state = self.state.lock().await;
        for task in state.tasks.drain().map(|(_, task)| task) {
            task.abort();
        }
    }

    async fn update_report<F>(&self, target_id: i64, update: F)
    where
        F: FnOnce(&mut ScrapeTargetReport),
    {
        let mut state = self.state.lock().await;
        if let Some(report) = state.reports.get_mut(&target_id) {
            update(report);
        }
    }
}

/// The HTTP client of one scrape loop, pinned to the validated addresses.
fn scrape_client(
    host: &str,
    pinned: &[std::net::SocketAddr],
    timeout: Duration,
) -> reqwest::Result<reqwest::Client> {
    reqwest::Client::builder()
        .resolve_to_addrs(host, pinned)
        // Only the configured host is validated and pinned: a redirect
        // could send the scrape anywhere, the link-local and metadata
        // ranges included (#168). A 3xx is reported like any other non-2xx.
        .redirect(reqwest::redirect::Policy::none())
        .timeout(timeout)
        .build()
}

/// The most a scrape response may hold.
const MAX_SCRAPE_BODY: usize = 10 * 1024 * 1024;

async fn scrape_loop(storage: Storage, controller: ScrapeController, target: ScrapeTarget) {
    let interval = Duration::from_secs(target.scrape_interval_secs.clamp(1, MAX_INTERVAL_SECS));
    // Resolve and validate before the first request, then pin the connection
    // to the validated address for the life of this loop: a DNS answer that
    // later flips to metadata/link-local space (rebinding) never reaches the
    // socket. A target-set replace rebuilds the loop and re-resolves.
    // A name that does not resolve yet (a pod or record still being
    // created) is tried again every interval: giving up left the target
    // down until the whole target set was replaced (#189). A denied
    // address is retried too; it may be re-pointed.
    let pinned = loop {
        match resolve_validated(&target.address, &target.scheme).await {
            Ok(addrs) => break addrs,
            Err(error) => {
                controller
                    .update_report(target.id, |report| {
                        report.health = "down".into();
                        report.last_error = Some(error);
                    })
                    .await;
                tokio::time::sleep(interval).await;
            }
        }
    };
    let (host, _) = split_address(&target.address, &target.scheme);
    let client = match scrape_client(
        &host,
        &pinned,
        Duration::from_secs(target.scrape_timeout_secs.clamp(1, MAX_TIMEOUT_SECS)),
    ) {
        Ok(client) => client,
        Err(error) => {
            controller
                .update_report(target.id, |report| {
                    report.health = "down".into();
                    report.last_error = Some(format!("build scrape client: {error}"));
                })
                .await;
            return;
        }
    };

    loop {
        let started = Instant::now();
        let result = scrape_once(&client, &target).await;
        let duration_ms = started.elapsed().as_millis().min(u128::from(u64::MAX)) as u64;
        let now = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map(|duration| duration.as_secs())
            .unwrap_or(0);

        match result {
            Ok(body) => match storage.submit_prometheus(body).await {
                Ok((points, _errors)) => {
                    controller
                        .update_report(target.id, |report| {
                            report.health = "up".into();
                            report.last_scrape_unix = Some(now);
                            report.last_duration_ms = Some(duration_ms);
                            report.last_error = None;
                            report.samples_scraped = Some(points as u64);
                        })
                        .await;
                }
                Err(error) => {
                    controller
                        .update_report(target.id, |report| {
                            report.health = "down".into();
                            report.last_scrape_unix = Some(now);
                            report.last_duration_ms = Some(duration_ms);
                            report.last_error = Some(error);
                        })
                        .await;
                }
            },
            Err(error) => {
                controller
                    .update_report(target.id, |report| {
                        report.health = "down".into();
                        report.last_scrape_unix = Some(now);
                        report.last_duration_ms = Some(duration_ms);
                        report.last_error = Some(error);
                    })
                    .await;
            }
        }

        tokio::time::sleep(interval).await;
    }
}

async fn scrape_once(client: &reqwest::Client, target: &ScrapeTarget) -> Result<Bytes, String> {
    let scheme = match target.scheme.as_str() {
        "http" | "https" => target.scheme.as_str(),
        other => return Err(format!("unsupported scrape URL scheme {other:?}")),
    };
    let path = if target.metrics_path.starts_with('/') {
        target.metrics_path.clone()
    } else {
        format!("/{}", target.metrics_path)
    };
    let url = format!("{scheme}://{}{}", target.address, path);
    let mut request = client.get(url);
    if let Some(auth) = &target.auth {
        if let Some(token) = &auth.bearer {
            request = request.header(AUTHORIZATION, format!("Bearer {token}"));
        } else if auth.username.is_some() || auth.password.is_some() {
            request = request.basic_auth(
                auth.username.as_deref().unwrap_or_default(),
                auth.password.as_deref(),
            );
        }
    }
    let response = request
        .send()
        .await
        .map_err(|error| format!("scrape request failed: {error}"))?;
    let status = response.status();
    if !status.is_success() {
        return Err(format!("scrape returned HTTP {status}"));
    }
    // Read up to the cap and no further: buffering the whole body before
    // checking let any target grow the server by gigabytes (#167).
    let too_large = || format!("scrape response exceeds {} MiB", MAX_SCRAPE_BODY >> 20);
    if response
        .content_length()
        .is_some_and(|length| length > MAX_SCRAPE_BODY as u64)
    {
        return Err(too_large());
    }
    let mut response = response;
    let mut body = Vec::new();
    while let Some(chunk) = response
        .chunk()
        .await
        .map_err(|error| format!("read scrape response: {error}"))?
    {
        if body.len() + chunk.len() > MAX_SCRAPE_BODY {
            return Err(too_large());
        }
        body.extend_from_slice(&chunk);
    }
    Ok(decorate_body(Bytes::from(body), &target_labels(target)))
}

/// The labels a target adds to what it exposes: its configured labels, and
/// `job` and `instance` as Prometheus attaches them, unless configured
/// otherwise. Without them, two targets exposing one metric wrote into the
/// same series (#187).
fn target_labels(target: &ScrapeTarget) -> BTreeMap<String, String> {
    let mut labels = target.labels.clone();
    labels
        .entry("job".into())
        .or_insert_with(|| target.job_name.clone());
    labels
        .entry("instance".into())
        .or_insert_with(|| target.address.clone());
    labels
}

fn decorate_body(body: Bytes, labels: &BTreeMap<String, String>) -> Bytes {
    if labels.is_empty() {
        return body;
    }
    let mut output = Vec::with_capacity(body.len() + labels.len() * 24);
    for line in body.split(|byte| *byte == b'\n') {
        if line.is_empty() || line[0] == b'#' {
            output.extend_from_slice(line);
            output.push(b'\n');
            continue;
        }
        let name_end = line
            .iter()
            .position(|byte| *byte == b'{' || byte.is_ascii_whitespace());
        let Some(name_end) = name_end else {
            output.extend_from_slice(line);
            output.push(b'\n');
            continue;
        };
        let mut decorated = Vec::with_capacity(line.len() + labels.len() * 24);
        if line[name_end] == b'{' {
            // The label set is read as the exposition grammar has it, so a
            // `}` or `,` inside a quoted value is not taken for the end of
            // the set: splicing there corrupted the line (#188).
            if let Some((close, existing)) = parse_label_set(line, name_end) {
                decorated.extend_from_slice(&line[..close]);
                // A comma is needed unless the set is empty or already
                // ends with one (a trailing comma is allowed).
                let mut needs_comma = needs_separator(&line[name_end + 1..close]);
                for (key, value) in labels {
                    if existing.contains(&key.as_bytes()) {
                        continue;
                    }
                    if needs_comma {
                        decorated.push(b',');
                    }
                    append_label(&mut decorated, key, value);
                    needs_comma = true;
                }
                decorated.extend_from_slice(&line[close..]);
            } else {
                decorated.extend_from_slice(line);
            }
        } else {
            decorated.extend_from_slice(&line[..name_end]);
            decorated.push(b'{');
            append_labels(&mut decorated, labels);
            decorated.push(b'}');
            decorated.extend_from_slice(&line[name_end..]);
        }
        output.extend_from_slice(&decorated);
        output.push(b'\n');
    }
    Bytes::from(output)
}

fn append_labels(output: &mut Vec<u8>, labels: &BTreeMap<String, String>) {
    for (index, (key, value)) in labels.iter().enumerate() {
        if index > 0 {
            output.push(b',');
        }
        append_label(output, key, value);
    }
}

fn append_label(output: &mut Vec<u8>, key: &str, value: &str) {
    output.extend_from_slice(key.as_bytes());
    output.extend_from_slice(b"=\"");
    for byte in value.bytes() {
        match byte {
            b'\\' => output.extend_from_slice(b"\\\\"),
            b'"' => output.extend_from_slice(b"\\\""),
            b'\n' => output.extend_from_slice(b"\\n"),
            other => output.push(other),
        }
    }
    output.push(b'"');
}

/// Whether a label appended to a set's existing contents needs a comma
/// first: not after an empty set or one that ends with a trailing comma.
fn needs_separator(inner: &[u8]) -> bool {
    let inner = inner.trim_ascii();
    !inner.is_empty() && !inner.ends_with(b",")
}

/// Parse the label set that opens at `open` (`{`): the index of its
/// closing `}` and the names of its labels, quoted names unquoted. A quoted
/// metric name inside the braces is not a label. `None` for a malformed
/// set, which is then left as it is.
fn parse_label_set(line: &[u8], open: usize) -> Option<(usize, Vec<&[u8]>)> {
    fn quoted(line: &[u8], start: usize) -> Option<(usize, &[u8])> {
        // `start` is the opening quote; returns the index past the closing
        // one and the raw content.
        let mut at = start + 1;
        while at < line.len() {
            match line[at] {
                b'\\' => at += 2,
                b'"' => return Some((at + 1, &line[start + 1..at])),
                _ => at += 1,
            }
        }
        None
    }
    let skip = |mut at: usize| {
        while at < line.len() && (line[at] == b' ' || line[at] == b'\t') {
            at += 1;
        }
        at
    };
    let mut names = Vec::new();
    let mut at = skip(open + 1);
    loop {
        match line.get(at)? {
            b'}' => return Some((at, names)),
            b'"' => {
                let (end, token) = quoted(line, at)?;
                at = skip(end);
                if line.get(at) == Some(&b'=') {
                    names.push(token);
                    at = skip(at + 1);
                    if line.get(at) != Some(&b'"') {
                        return None;
                    }
                    let (end, _) = quoted(line, at)?;
                    at = skip(end);
                }
            }
            byte if byte.is_ascii_alphabetic() || *byte == b'_' => {
                let start = at;
                while line
                    .get(at)
                    .is_some_and(|byte| byte.is_ascii_alphanumeric() || *byte == b'_')
                {
                    at += 1;
                }
                names.push(&line[start..at]);
                at = skip(at);
                if line.get(at) != Some(&b'=') {
                    return None;
                }
                at = skip(at + 1);
                if line.get(at) != Some(&b'"') {
                    return None;
                }
                let (end, _) = quoted(line, at)?;
                at = skip(end);
            }
            _ => return None,
        }
        match line.get(at)? {
            b',' => at = skip(at + 1),
            b'}' => return Some((at, names)),
            _ => return None,
        }
    }
}

// -- Scrape address safety --------------------------------------------------
//
// A scrape target makes this server issue outbound HTTP(S) requests with
// caller-chosen credentials attached and the response readable back through
// metrics queries — an SSRF primitive if the address space is unrestricted.
// Link-local (which includes cloud instance metadata at 169.254.169.254) and
// unspecified addresses are denied unconditionally, at PUT time for literal
// IPs and again at scrape time for every resolved address. RFC1918/private
// addresses stay allowed: scraping private infrastructure is the normal case.

fn deny_reason(ip: std::net::IpAddr) -> Option<&'static str> {
    use std::net::IpAddr;
    let ip = match ip {
        IpAddr::V6(v6) => match v6.to_ipv4_mapped() {
            Some(v4) => IpAddr::V4(v4),
            None => IpAddr::V6(v6),
        },
        v4 => v4,
    };
    match ip {
        IpAddr::V4(v4) if v4.is_link_local() => Some("link-local (instance metadata) address"),
        IpAddr::V4(v4) if v4.is_unspecified() => Some("unspecified address"),
        IpAddr::V4(v4) if v4.is_broadcast() => Some("broadcast address"),
        IpAddr::V6(v6) if (v6.segments()[0] & 0xffc0) == 0xfe80 => {
            Some("link-local (instance metadata) address")
        }
        IpAddr::V6(v6) if v6.is_unspecified() => Some("unspecified address"),
        _ => None,
    }
}

/// Splits a target `address` ("host:port", "[v6]:port", bare host) into
/// (host, port), defaulting the port from the scheme.
fn split_address(address: &str, scheme: &str) -> (String, u16) {
    let default_port = if scheme == "https" { 443 } else { 80 };
    if let Some(rest) = address.strip_prefix('[') {
        if let Some((host, tail)) = rest.split_once(']') {
            let port = tail
                .strip_prefix(':')
                .and_then(|p| p.parse().ok())
                .unwrap_or(default_port);
            return (host.to_owned(), port);
        }
    }
    match address.rsplit_once(':') {
        // A second ':' means an unbracketed IPv6 literal, not host:port.
        Some((host, port)) if !host.contains(':') => match port.parse() {
            Ok(port) => (host.to_owned(), port),
            Err(_) => (address.to_owned(), default_port),
        },
        _ => (address.to_owned(), default_port),
    }
}

fn validate_address(address: &str, scheme: &str) -> Result<(), String> {
    let (host, _port) = split_address(address, scheme);
    if let Ok(ip) = host.parse::<std::net::IpAddr>() {
        if let Some(reason) = deny_reason(ip) {
            return Err(format!("scrape address {address:?} is a {reason}"));
        }
    }
    Ok(())
}

/// Scrape-time resolution: returns addresses that pass `deny_reason`,
/// erroring if the host resolves only to denied space. The caller pins the
/// connection to a returned address, so a DNS answer that changes after this
/// check (rebinding) cannot redirect the request.
async fn resolve_validated(
    address: &str,
    scheme: &str,
) -> Result<Vec<std::net::SocketAddr>, String> {
    let (host, port) = split_address(address, scheme);
    let resolved: Vec<std::net::SocketAddr> = tokio::net::lookup_host((host.as_str(), port))
        .await
        .map_err(|error| format!("resolve scrape address {address:?}: {error}"))?
        .collect();
    if resolved.is_empty() {
        return Err(format!("scrape address {address:?} resolved to nothing"));
    }
    let allowed: Vec<std::net::SocketAddr> = resolved
        .iter()
        .copied()
        .filter(|addr| deny_reason(addr.ip()).is_none())
        .collect();
    if allowed.is_empty() {
        let reason = deny_reason(resolved[0].ip()).unwrap_or("denied address");
        return Err(format!("scrape address {address:?} resolves to a {reason}"));
    }
    Ok(allowed)
}

fn validate_set(set: &ScrapeTargetSet) -> Result<(), String> {
    if set.targets.len() > MAX_TARGETS {
        return Err(format!("scrape target count exceeds {MAX_TARGETS}"));
    }
    let mut ids = std::collections::HashSet::with_capacity(set.targets.len());
    for target in &set.targets {
        if target.id <= 0 || target.job_name.trim().is_empty() || target.address.trim().is_empty() {
            return Err("scrape target id, job_name, and address are required".into());
        }
        if !ids.insert(target.id) {
            return Err(format!("duplicate scrape target id {}", target.id));
        }
        validate_address(&target.address, &target.scheme)?;
        if target.scrape_interval_secs == 0 || target.scrape_interval_secs > MAX_INTERVAL_SECS {
            return Err(format!("scrape target {} has invalid interval", target.id));
        }
        if target.scrape_timeout_secs == 0 || target.scrape_timeout_secs > MAX_TIMEOUT_SECS {
            return Err(format!("scrape target {} has invalid timeout", target.id));
        }
        if target.scrape_timeout_secs > target.scrape_interval_secs {
            return Err(format!(
                "scrape target {} timeout exceeds interval",
                target.id
            ));
        }
        for key in target.labels.keys() {
            if key.is_empty()
                || !key
                    .bytes()
                    .all(|byte| byte.is_ascii_alphanumeric() || byte == b'_')
            {
                return Err(format!("scrape target {} has invalid label", target.id));
            }
        }
        validate_auth(target.auth.as_ref())?;
    }
    Ok(())
}

fn validate_auth(auth: Option<&ScrapeAuth>) -> Result<(), String> {
    let Some(auth) = auth else {
        return Ok(());
    };
    if auth.bearer.is_some() && (auth.username.is_some() || auth.password.is_some()) {
        return Err("scrape target auth must use bearer or basic credentials".into());
    }
    if auth.username.is_some() ^ auth.password.is_some() {
        return Err("scrape target basic auth requires username and password".into());
    }
    Ok(())
}

fn default_enabled() -> bool {
    true
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Serve one canned HTTP response per connection on a loopback port.
    async fn serve(response: Vec<u8>, extra: usize) -> std::net::SocketAddr {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        tokio::spawn(async move {
            while let Ok((mut socket, _)) = listener.accept().await {
                let response = response.clone();
                tokio::spawn(async move {
                    let mut request = [0_u8; 4096];
                    let _ = socket.read(&mut request).await;
                    let _ = socket.write_all(&response).await;
                    // Then keep streaming, past any cap, until the reader
                    // goes away.
                    let block = vec![b'#'; 64 * 1024];
                    let mut sent = 0;
                    while sent < extra && socket.write_all(&block).await.is_ok() {
                        sent += block.len();
                    }
                });
            }
        });
        address
    }

    fn target(address: std::net::SocketAddr) -> ScrapeTarget {
        ScrapeTarget {
            id: 1,
            job_name: "test".into(),
            scheme: "http".into(),
            address: address.to_string(),
            metrics_path: "/metrics".into(),
            scrape_interval_secs: 15,
            scrape_timeout_secs: 5,
            labels: BTreeMap::new(),
            auth: None,
            enabled: true,
        }
    }

    async fn scrape(address: std::net::SocketAddr) -> Result<Bytes, String> {
        let client = scrape_client("127.0.0.1", &[address], Duration::from_secs(5)).unwrap();
        scrape_once(&client, &target(address)).await
    }

    /// A redirect is not followed: only the configured host was validated
    /// and pinned, and the next hop could be instance metadata (#168).
    #[tokio::test]
    async fn a_redirect_is_reported_not_followed() {
        let elsewhere = serve(
            b"HTTP/1.1 200 OK\r\nContent-Length: 6\r\n\r\nleak 1".to_vec(),
            0,
        )
        .await;
        let redirect = format!(
            "HTTP/1.1 302 Found\r\nLocation: http://{elsewhere}/metrics\r\nContent-Length: 0\r\n\r\n"
        );
        let address = serve(redirect.into_bytes(), 0).await;
        let error = scrape(address).await.unwrap_err();
        assert!(error.contains("302"), "{error}");
    }

    /// The body is read up to the cap and no further, whether or not the
    /// target declares its length (#167: the whole body was buffered first).
    #[tokio::test]
    async fn an_oversized_body_stops_at_the_cap() {
        let streamed = serve(
            b"HTTP/1.1 200 OK\r\nConnection: close\r\n\r\nup 1\n".to_vec(),
            4 * MAX_SCRAPE_BODY,
        )
        .await;
        let error = scrape(streamed).await.unwrap_err();
        assert!(error.contains("exceeds 10 MiB"), "{error}");

        let declared = serve(
            format!("HTTP/1.1 200 OK\r\nContent-Length: {}\r\n\r\n", 1_u64 << 40).into_bytes(),
            0,
        )
        .await;
        let error = scrape(declared).await.unwrap_err();
        assert!(error.contains("exceeds 10 MiB"), "{error}");

        let fine = serve(
            b"HTTP/1.1 200 OK\r\nContent-Length: 5\r\n\r\nup 1\n".to_vec(),
            0,
        )
        .await;
        let body = scrape(fine).await.unwrap();
        assert!(body.starts_with(b"up{instance=\""), "{body:?}");
    }

    #[test]
    fn decorates_without_overwriting_existing_labels() {
        let body = Bytes::from_static(b"# HELP up test\nup{job=\"x\"} 1\nready 2\n");
        let labels = BTreeMap::from([
            ("job".into(), "new".into()),
            ("cluster".into(), "prod\\east".into()),
        ]);
        let output = decorate_body(body, &labels);
        assert_eq!(
            output,
            Bytes::from_static(
                b"# HELP up test\nup{job=\"x\",cluster=\"prod\\\\east\"} 1\nready{cluster=\"prod\\\\east\",job=\"new\"} 2\n\n"
            )
        );
    }

    /// A `}` or `,` inside a quoted value is part of the value, and a
    /// quoted metric name inside the braces is not a label (#188).
    #[test]
    fn decorating_reads_quoted_values_and_names() {
        let labels = BTreeMap::from([("job".into(), "j".into())]);
        let body = Bytes::from_static(
            b"m{path=\"/x}y\",q=\"a,job=b\"} 1\n\
              {\"dotted.name\",job=\"own\"} 2\n\
              n{} 3\n\
              o{a=\"1\",} 4\n",
        );
        assert_eq!(
            decorate_body(body, &labels),
            Bytes::from_static(
                b"m{path=\"/x}y\",q=\"a,job=b\",job=\"j\"} 1\n\
                  {\"dotted.name\",job=\"own\"} 2\n\
                  n{job=\"j\"} 3\n\
                  o{a=\"1\",job=\"j\"} 4\n\n"
            )
        );
    }

    /// Scraped series carry `job` and `instance` unless the target's
    /// labels or the sample already set them (#187).
    #[test]
    fn targets_add_job_and_instance() {
        let mut target = target("127.0.0.1:9100".parse().unwrap());
        let labels = target_labels(&target);
        assert_eq!(labels.get("job").map(String::as_str), Some("test"));
        assert_eq!(
            labels.get("instance").map(String::as_str),
            Some("127.0.0.1:9100")
        );
        target.labels.insert("instance".into(), "node-a".into());
        assert_eq!(
            target_labels(&target).get("instance").map(String::as_str),
            Some("node-a")
        );
    }

    #[test]
    fn get_view_never_discloses_credentials() {
        let report = ScrapeTargetSetReport {
            version: 3,
            targets: vec![ScrapeTargetReport {
                target: ScrapeTarget {
                    id: 1,
                    job_name: "demo".into(),
                    scheme: "https".into(),
                    address: "localhost:9090".into(),
                    metrics_path: "/metrics".into(),
                    scrape_interval_secs: 15,
                    scrape_timeout_secs: 10,
                    auth: Some(ScrapeAuth {
                        bearer: Some("SECRET-BEARER-TOKEN".into()),
                        username: Some("scraper".into()),
                        password: Some("SECRET-PASSWORD".into()),
                    }),
                    ..Default::default()
                },
                health: "up".into(),
                ..Default::default()
            }],
        };
        let body = serde_json::to_string(&ScrapeTargetSetReportView::from(&report)).unwrap();
        assert!(
            !body.contains("SECRET-BEARER-TOKEN"),
            "bearer leaked: {body}"
        );
        assert!(!body.contains("SECRET-PASSWORD"), "password leaked: {body}");
        assert!(body.contains("\"bearer_configured\":true"));
        assert!(body.contains("\"password_configured\":true"));
        assert!(body.contains("\"username\":\"scraper\""));
        // The operational signal survives redaction.
        assert!(body.contains("\"address\":\"localhost:9090\""));
    }

    #[test]
    fn denies_metadata_and_link_local_scrape_addresses() {
        for bad in [
            "169.254.169.254",
            "169.254.169.254:80",
            "[fe80::1]:9100",
            "0.0.0.0:9100",
            "[::]:9100",
            "[::ffff:169.254.169.254]:80",
        ] {
            assert!(
                validate_address(bad, "http").is_err(),
                "{bad} must be denied"
            );
        }
        for good in [
            "localhost:9090",
            "127.0.0.1:9090",
            "10.0.0.5:9100",
            "192.168.1.20:9100",
            "prometheus.internal:9090",
            "[2001:db8::1]:9100",
        ] {
            assert!(
                validate_address(good, "http").is_ok(),
                "{good} must be allowed"
            );
        }
    }

    #[tokio::test]
    async fn resolution_rejects_hosts_landing_in_denied_space() {
        // Literal denied IP resolves to itself and must be rejected even
        // though lookup_host succeeds.
        assert!(resolve_validated("169.254.169.254:80", "http")
            .await
            .is_err());
        // Loopback resolves and passes.
        assert!(resolve_validated("127.0.0.1:9090", "http").await.is_ok());
    }

    #[test]
    fn rejects_invalid_target_sets() {
        let target = ScrapeTarget {
            id: 1,
            job_name: "demo".into(),
            address: "localhost:9090".into(),
            scrape_interval_secs: 5,
            scrape_timeout_secs: 6,
            ..Default::default()
        };
        assert!(validate_set(&ScrapeTargetSet {
            version: 1,
            targets: vec![target]
        })
        .is_err());
    }
}
