//! Offline operation support (upstream issue #76).
//!
//! * A durable snapshot of the last successful cloud discovery
//!   (`offline-snapshot.json` next to the sqlite cache, i.e. `/data` in the
//!   Home Assistant add-on) so that devices, names, capabilities and scene
//!   lists can be rebuilt when Govee's cloud is unreachable.
//! * A per-host circuit breaker around every Govee cloud HTTP request so that
//!   a dead cloud costs one failed connect, not one timeout per request.
//! * The global local-only switch: when set, no Govee/AWS host is contacted.

use crate::platform_api::HttpDeviceInfo;
use crate::undoc_api::LightEffectCategory;
use chrono::{DateTime, Utc};
use once_cell::sync::Lazy;
use parking_lot::Mutex;
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, HashMap};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, Instant};

/// Upper bound on TCP connect (DNS + connect) for every cloud request.
pub const CONNECT_TIMEOUT: Duration = Duration::from_secs(5);

pub const PLATFORM_HOST: &str = "openapi.api.govee.com";
pub const APP2_HOST: &str = "app2.govee.com";

// ---------------------------------------------------------------------------
// local-only switch

static LOCAL_ONLY: AtomicBool = AtomicBool::new(false);

pub fn set_local_only(on: bool) {
    LOCAL_ONLY.store(on, Ordering::SeqCst);
}

pub fn local_only() -> bool {
    LOCAL_ONLY.load(Ordering::SeqCst)
}

/// Resolve local-only mode: the CLI flag wins, then GOVEE_LOCAL_ONLY when set,
/// then `local_only` in the add-on options file. The add-on's upstream run.sh
/// starts the binary through `with-contenv`, which drops variables exported by
/// a wrapper script, so the options file is the reliable source in the add-on.
pub fn resolve_local_only(cli_flag: bool, env: Option<String>, options_path: &std::path::Path) -> bool {
    if cli_flag {
        return true;
    }
    if let Some(value) = env {
        return truthy(&value);
    }
    std::fs::read(options_path)
        .ok()
        .and_then(|data| serde_json::from_slice::<serde_json::Value>(&data).ok())
        .and_then(|v| v.get("local_only").and_then(|b| b.as_bool()))
        .unwrap_or(false)
}

pub fn addon_options_path() -> std::path::PathBuf {
    std::env::var("GOVEE_ADDON_OPTIONS")
        .unwrap_or_else(|_| "/data/options.json".to_string())
        .into()
}

/// The Govee cloud could not be used: local-only mode, a host marked down by
/// the circuit breaker, or a transport failure (DNS, connect, timeout). These
/// say nothing about the request itself, so they must never be cached as a
/// negative result.
#[derive(Debug)]
pub struct CloudUnavailable(pub String);

impl std::fmt::Display for CloudUnavailable {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.0)
    }
}

impl std::error::Error for CloudUnavailable {}

/// True if `err` (or anything it wraps) is a CloudUnavailable.
pub fn is_cloud_unavailable(err: &anyhow::Error) -> bool {
    err.chain().any(|e| e.is::<CloudUnavailable>())
}

/// Parse a boolean-ish environment value ("true", "1", "yes", "on").
pub fn truthy(value: &str) -> bool {
    matches!(
        value.trim().to_ascii_lowercase().as_str(),
        "1" | "true" | "yes" | "on"
    )
}

// ---------------------------------------------------------------------------
// circuit breaker

const BREAKER_MIN_RETRY: Duration = Duration::from_secs(15);
const BREAKER_MAX_RETRY: Duration = Duration::from_secs(300);

#[derive(Debug)]
struct HostHealth {
    failures: u32,
    next_attempt: Instant,
}

#[derive(Default, Debug)]
pub struct Breaker {
    hosts: HashMap<String, HostHealth>,
}

impl Breaker {
    pub fn is_down(&self, host: &str) -> bool {
        self.hosts.contains_key(host)
    }

    /// Ok if a request to `host` may be attempted now; otherwise the
    /// remaining time until the next trial request.
    pub fn check(&self, host: &str, now: Instant) -> Result<(), Duration> {
        match self.hosts.get(host) {
            Some(h) if now < h.next_attempt => Err(h.next_attempt - now),
            _ => Ok(()),
        }
    }

    /// Returns true if the host was previously down.
    pub fn record_success(&mut self, host: &str) -> bool {
        self.hosts.remove(host).is_some()
    }

    /// Returns true if this is the first failure (host just went down).
    pub fn record_failure(&mut self, host: &str, now: Instant) -> (bool, Duration) {
        let entry = self.hosts.entry(host.to_string()).or_insert(HostHealth {
            failures: 0,
            next_attempt: now,
        });
        entry.failures += 1;
        let shift = (entry.failures - 1).min(8);
        let delay = (BREAKER_MIN_RETRY * (1u32 << shift)).min(BREAKER_MAX_RETRY);
        entry.next_attempt = now + delay;
        (entry.failures == 1, delay)
    }
}

static BREAKER: Lazy<Mutex<Breaker>> = Lazy::new(|| Mutex::new(Breaker::default()));

/// True if the most recent request to `host` failed at the transport level.
pub fn host_down(host: &str) -> bool {
    BREAKER.lock().is_down(host)
}

/// Send a cloud request, honoring local-only mode and the circuit breaker.
/// Transport failures (DNS, connect, timeout) open the breaker for the host;
/// any HTTP response closes it.
pub async fn send(builder: reqwest::RequestBuilder) -> anyhow::Result<reqwest::Response> {
    let (client, request) = builder.build_split();
    let request = request?;
    let host = request.url().host_str().unwrap_or_default().to_string();

    if local_only() {
        return Err(CloudUnavailable(format!("local-only mode: not contacting {host}")).into());
    }
    if let Err(wait) = BREAKER.lock().check(&host, Instant::now()) {
        return Err(CloudUnavailable(format!(
            "{host} is unreachable (next retry in {}s); skipping request",
            wait.as_secs()
        ))
        .into());
    }

    match client.execute(request).await {
        Ok(response) => {
            if BREAKER.lock().record_success(&host) {
                log::info!("Govee cloud: {host} is reachable again");
            }
            Ok(response)
        }
        Err(err) => {
            let (first, delay) = BREAKER.lock().record_failure(&host, Instant::now());
            if first {
                log::warn!(
                    "Govee cloud: {host} unreachable ({err}); using cached/offline data, \
                     next retry in {}s",
                    delay.as_secs()
                );
            } else {
                log::debug!("Govee cloud: {host} still unreachable: {err}");
            }
            Err(CloudUnavailable(format!("{err}")).into())
        }
    }
}

// ---------------------------------------------------------------------------
// snapshot

#[derive(Serialize, Deserialize, Debug, Clone, PartialEq, Eq)]
pub struct SnapshotUndocDevice {
    pub sku: String,
    pub device: String,
    pub room_name: Option<String>,
}

#[derive(Serialize, Deserialize, Debug, Clone, Default)]
pub struct OfflineSnapshot {
    #[serde(default)]
    pub version: u32,
    #[serde(default)]
    pub updated: Option<DateTime<Utc>>,
    /// Platform API device list (names, types, capabilities)
    #[serde(default)]
    pub platform_devices: Vec<HttpDeviceInfo>,
    /// Undocumented API device list (rooms)
    #[serde(default)]
    pub undoc_devices: Vec<SnapshotUndocDevice>,
    /// device id -> full scene/effect list as last reported to HA
    /// (library scenes, snapshots, DIY, music modes)
    #[serde(default)]
    pub scene_names: BTreeMap<String, Vec<String>>,
    /// sku -> Govee light effect library (scene codes for LAN ptReal)
    #[serde(default)]
    pub scene_libraries: BTreeMap<String, Vec<LightEffectCategory>>,
}

impl OfflineSnapshot {
    pub fn is_empty(&self) -> bool {
        self.platform_devices.is_empty()
            && self.undoc_devices.is_empty()
            && self.scene_names.is_empty()
            && self.scene_libraries.is_empty()
    }

    /// Serialized content, excluding the timestamp, for change detection.
    fn content_key(&self) -> String {
        let mut copy = self.clone();
        copy.updated = None;
        serde_json::to_string(&copy).unwrap_or_default()
    }
}

const SNAPSHOT_VERSION: u32 = 1;

pub struct SnapshotStore {
    path: Option<PathBuf>,
    snapshot: OfflineSnapshot,
    written_key: String,
}

impl SnapshotStore {
    pub fn new(path: Option<PathBuf>) -> Self {
        let mut store = Self {
            path,
            snapshot: OfflineSnapshot::default(),
            written_key: String::new(),
        };
        store.load();
        store
    }

    pub fn path(&self) -> Option<&Path> {
        self.path.as_deref()
    }

    fn load(&mut self) {
        let Some(path) = &self.path else {
            return;
        };
        match std::fs::read_to_string(path) {
            Ok(text) => match serde_json::from_str::<OfflineSnapshot>(&text) {
                Ok(snapshot) => {
                    self.written_key = snapshot.content_key();
                    self.snapshot = snapshot;
                }
                Err(err) => {
                    log::warn!(
                        "offline snapshot: ignoring unreadable {}: {err:#}",
                        path.display()
                    );
                }
            },
            Err(err) if err.kind() == std::io::ErrorKind::NotFound => {}
            Err(err) => {
                log::warn!("offline snapshot: cannot read {}: {err:#}", path.display());
            }
        }
    }

    pub fn snapshot(&self) -> &OfflineSnapshot {
        &self.snapshot
    }

    /// Apply a change and persist it if the content changed.
    pub fn update<F: FnOnce(&mut OfflineSnapshot)>(&mut self, f: F) {
        f(&mut self.snapshot);
        self.snapshot.version = SNAPSHOT_VERSION;
        let key = self.snapshot.content_key();
        if key == self.written_key {
            return;
        }
        self.snapshot.updated = Some(Utc::now());
        if let Some(path) = &self.path {
            if let Err(err) = write_atomic(path, &self.snapshot) {
                log::warn!(
                    "offline snapshot: failed to write {}: {err:#}",
                    path.display()
                );
                return;
            }
            log::debug!("offline snapshot: updated {}", path.display());
        }
        self.written_key = key;
    }
}

fn write_atomic(path: &Path, snapshot: &OfflineSnapshot) -> anyhow::Result<()> {
    if let Some(dir) = path.parent() {
        std::fs::create_dir_all(dir)?;
    }
    let tmp = path.with_extension("json.tmp");
    std::fs::write(&tmp, serde_json::to_vec(snapshot)?)?;
    std::fs::rename(&tmp, path)?;
    Ok(())
}

pub fn default_snapshot_path() -> Option<PathBuf> {
    if let Ok(p) = std::env::var("GOVEE_OFFLINE_SNAPSHOT") {
        if !p.trim().is_empty() {
            return Some(PathBuf::from(p.trim()));
        }
    }
    std::env::var("GOVEE_CACHE_DIR")
        .ok()
        .map(PathBuf::from)
        .or_else(dirs_next::cache_dir)
        .map(|dir| dir.join("offline-snapshot.json"))
}

static STORE: Lazy<Mutex<SnapshotStore>> =
    Lazy::new(|| Mutex::new(SnapshotStore::new(default_snapshot_path())));

/// Load the snapshot (if not already loaded) and log a summary.
pub fn log_snapshot_summary() {
    let store = STORE.lock();
    let path = store
        .path()
        .map(|p| p.display().to_string())
        .unwrap_or_else(|| "(no cache dir)".to_string());
    let s = store.snapshot();
    if s.is_empty() {
        log::info!(
            "offline snapshot: none at {path}; it is written after a successful cloud discovery"
        );
    } else {
        log::info!(
            "offline snapshot: {path} from {}: {} devices, {} rooms, {} scene lists, {} scene libraries",
            s.updated
                .map(|t| t.to_rfc3339())
                .unwrap_or_else(|| "unknown time".to_string()),
            s.platform_devices.len(),
            s.undoc_devices.len(),
            s.scene_names.len(),
            s.scene_libraries.len()
        );
    }
}

/// Point the global snapshot store at another file (tests only).
#[cfg(test)]
pub fn use_snapshot_path_for_test(path: PathBuf) {
    *STORE.lock() = SnapshotStore::new(Some(path));
}

pub fn snapshot() -> OfflineSnapshot {
    STORE.lock().snapshot().clone()
}

pub fn record_platform_devices(devices: &[HttpDeviceInfo]) {
    if devices.is_empty() {
        return;
    }
    STORE
        .lock()
        .update(|s| s.platform_devices = devices.to_vec());
}

pub fn record_undoc_devices(devices: Vec<SnapshotUndocDevice>) {
    if devices.is_empty() {
        return;
    }
    STORE.lock().update(|s| s.undoc_devices = devices);
}

pub fn record_scene_names(device_id: &str, names: &[String]) {
    if names.is_empty() {
        return;
    }
    STORE.lock().update(|s| {
        s.scene_names.insert(device_id.to_string(), names.to_vec());
    });
}

pub fn scene_names(device_id: &str) -> Option<Vec<String>> {
    STORE.lock().snapshot().scene_names.get(device_id).cloned()
}

pub fn record_scene_library(sku: &str, library: &[LightEffectCategory]) {
    if library.is_empty() {
        return;
    }
    STORE.lock().update(|s| {
        s.scene_libraries.insert(sku.to_string(), library.to_vec());
    });
}

pub fn scene_library(sku: &str) -> Option<Vec<LightEffectCategory>> {
    STORE.lock().snapshot().scene_libraries.get(sku).cloned()
}

// ---------------------------------------------------------------------------
// startup discovery decision

#[derive(Debug, PartialEq, Eq)]
pub enum DiscoverySource {
    /// The cloud answered
    Cloud,
    /// The cloud failed (reason); fell back to the snapshot
    Snapshot(String),
    /// The cloud failed (reason) and there is no snapshot data
    Nothing(String),
    /// local-only mode: the cloud was not contacted
    LocalOnly,
}

/// Run a cloud discovery step with a time budget; on failure or timeout,
/// or in local-only mode, fall back to the snapshot data.
pub async fn discover_with_fallback<T, Fut>(
    local_only: bool,
    budget: Duration,
    cloud: Fut,
    has_snapshot: bool,
) -> (Option<T>, DiscoverySource)
where
    Fut: std::future::Future<Output = anyhow::Result<T>>,
{
    if local_only {
        return (None, DiscoverySource::LocalOnly);
    }
    let reason = match tokio::time::timeout(budget, cloud).await {
        Ok(Ok(value)) => return (Some(value), DiscoverySource::Cloud),
        Ok(Err(err)) => format!("{err:#}"),
        Err(_) => format!("no answer within {}s", budget.as_secs_f32()),
    };
    if has_snapshot {
        (None, DiscoverySource::Snapshot(reason))
    } else {
        (None, DiscoverySource::Nothing(reason))
    }
}

/// Exponential backoff for background retries.
pub struct Backoff {
    current: Duration,
    min: Duration,
    max: Duration,
}

impl Backoff {
    pub fn new(min: Duration, max: Duration) -> Self {
        Self {
            current: min,
            min,
            max,
        }
    }

    pub fn next_delay(&mut self) -> Duration {
        let delay = self.current;
        self.current = (self.current * 2).min(self.max);
        delay
    }

    pub fn reset(&mut self) {
        self.current = self.min;
    }
}

#[cfg(test)]
mod test {
    use super::*;
    use crate::platform_api::from_json;

    fn temp_path(name: &str) -> PathBuf {
        std::env::temp_dir().join(format!(
            "govee-offline-snapshot-{}-{name}.json",
            std::process::id()
        ))
    }

    pub fn sample_platform_devices() -> Vec<HttpDeviceInfo> {
        #[derive(Deserialize)]
        struct Resp {
            data: Vec<HttpDeviceInfo>,
        }
        let resp: Resp = from_json(include_str!("../test-data/list_devices.json")).unwrap();
        resp.data
    }

    pub fn sample_library() -> Vec<LightEffectCategory> {
        #[derive(Deserialize)]
        struct Data {
            categories: Vec<LightEffectCategory>,
        }
        #[derive(Deserialize)]
        struct Resp {
            data: Data,
        }
        let resp: Resp =
            from_json(include_str!("../test-data/light-effect-library-h6072.json")).unwrap();
        resp.data.categories
    }

    #[test]
    fn snapshot_write_and_read_back() {
        let path = temp_path("rw");
        let _ = std::fs::remove_file(&path);

        let devices = sample_platform_devices();
        assert!(!devices.is_empty());
        let library = sample_library();

        {
            let mut store = SnapshotStore::new(Some(path.clone()));
            assert!(store.snapshot().is_empty());
            store.update(|s| s.platform_devices = devices.clone());
            store.update(|s| {
                s.undoc_devices = vec![SnapshotUndocDevice {
                    sku: "H6072".into(),
                    device: "AA:BB".into(),
                    room_name: Some("Lounge".into()),
                }]
            });
            store.update(|s| {
                s.scene_names
                    .insert("AA:BB".into(), vec!["".into(), "Party Mode".into()]);
            });
            store.update(|s| {
                s.scene_libraries.insert("H6072".into(), library.clone());
            });
        }

        let store = SnapshotStore::new(Some(path.clone()));
        let s = store.snapshot();
        k9::assert_equal!(s.version, 1);
        assert!(s.updated.is_some());
        k9::assert_equal!(s.platform_devices.len(), devices.len());
        k9::assert_equal!(s.platform_devices[0].device, devices[0].device);
        k9::assert_equal!(s.platform_devices[0].device_name, devices[0].device_name);
        k9::assert_equal!(
            s.platform_devices[0].supports_rgb(),
            devices[0].supports_rgb()
        );
        k9::assert_equal!(
            s.platform_devices[0].get_color_temperature_range(),
            devices[0].get_color_temperature_range()
        );
        k9::assert_equal!(s.undoc_devices[0].room_name.as_deref(), Some("Lounge"));
        k9::assert_equal!(s.scene_names["AA:BB"][1], "Party Mode");
        k9::assert_equal!(s.scene_libraries["H6072"].len(), library.len());

        std::fs::remove_file(&path).unwrap();
    }

    #[test]
    fn snapshot_unchanged_content_is_not_rewritten() {
        let path = temp_path("unchanged");
        let _ = std::fs::remove_file(&path);
        let mut store = SnapshotStore::new(Some(path.clone()));
        store.update(|s| {
            s.scene_names.insert("X".into(), vec!["a".into()]);
        });
        let first = store.snapshot().updated;
        std::thread::sleep(Duration::from_millis(5));
        store.update(|s| {
            s.scene_names.insert("X".into(), vec!["a".into()]);
        });
        k9::assert_equal!(store.snapshot().updated, first);
        std::fs::remove_file(&path).unwrap();
    }

    #[test]
    fn snapshot_corrupt_file_is_ignored() {
        let path = temp_path("corrupt");
        std::fs::write(&path, "{ not json").unwrap();
        let store = SnapshotStore::new(Some(path.clone()));
        assert!(store.snapshot().is_empty());
        std::fs::remove_file(&path).unwrap();
    }

    #[test]
    fn breaker_opens_backs_off_and_closes() {
        let mut b = Breaker::default();
        let t0 = Instant::now();
        assert!(b.check("h", t0).is_ok());
        assert!(!b.is_down("h"));

        let (first, delay) = b.record_failure("h", t0);
        assert!(first);
        k9::assert_equal!(delay, Duration::from_secs(15));
        assert!(b.is_down("h"));
        assert!(b.check("h", t0 + Duration::from_secs(1)).is_err());
        assert!(b.check("other", t0).is_ok());
        assert!(b.check("h", t0 + Duration::from_secs(15)).is_ok());

        let (first, delay) = b.record_failure("h", t0);
        assert!(!first);
        k9::assert_equal!(delay, Duration::from_secs(30));
        for _ in 0..10 {
            b.record_failure("h", t0);
        }
        let (_, delay) = b.record_failure("h", t0);
        k9::assert_equal!(delay, BREAKER_MAX_RETRY);

        assert!(b.record_success("h"));
        assert!(!b.is_down("h"));
        assert!(!b.record_success("h"));
    }

    #[tokio::test]
    async fn fallback_decision() {
        let budget = Duration::from_millis(200);

        let (v, src) = discover_with_fallback(false, budget, async { Ok(42) }, true).await;
        k9::assert_equal!(v, Some(42));
        k9::assert_equal!(src, DiscoverySource::Cloud);

        let (v, src) = discover_with_fallback::<i32, _>(
            false,
            budget,
            async { anyhow::bail!("dns error: failed to lookup address") },
            true,
        )
        .await;
        k9::assert_equal!(v, None);
        assert!(matches!(src, DiscoverySource::Snapshot(ref r) if r.contains("dns error")));

        let (v, src) = discover_with_fallback::<i32, _>(
            false,
            budget,
            async { anyhow::bail!("connection refused") },
            false,
        )
        .await;
        k9::assert_equal!(v, None);
        assert!(matches!(src, DiscoverySource::Nothing(_)));

        // a hung cloud is cut off by the budget
        let started = Instant::now();
        let (v, src) = discover_with_fallback::<i32, _>(
            false,
            budget,
            async {
                tokio::time::sleep(Duration::from_secs(30)).await;
                Ok(1)
            },
            true,
        )
        .await;
        assert!(started.elapsed() < Duration::from_secs(2));
        k9::assert_equal!(v, None);
        assert!(matches!(src, DiscoverySource::Snapshot(ref r) if r.contains("no answer")));

        // local-only never polls the cloud future
        let (v, src) = discover_with_fallback::<i32, _>(
            true,
            budget,
            async { panic!("cloud must not be contacted in local-only mode") },
            true,
        )
        .await;
        k9::assert_equal!(v, None);
        k9::assert_equal!(src, DiscoverySource::LocalOnly);
    }

    #[test]
    fn backoff_doubles_and_resets() {
        let mut b = Backoff::new(Duration::from_secs(30), Duration::from_secs(100));
        k9::assert_equal!(b.next_delay(), Duration::from_secs(30));
        k9::assert_equal!(b.next_delay(), Duration::from_secs(60));
        k9::assert_equal!(b.next_delay(), Duration::from_secs(100));
        k9::assert_equal!(b.next_delay(), Duration::from_secs(100));
        b.reset();
        k9::assert_equal!(b.next_delay(), Duration::from_secs(30));
    }

    #[tokio::test]
    async fn library_lookup_from_persisted_snapshot() {
        let path = temp_path("library");
        let _ = std::fs::remove_file(&path);
        let library = sample_library();
        let scene = library
            .iter()
            .flat_map(|c| c.scenes.iter())
            .find(|s| s.light_effects.iter().any(|e| e.scene_code != 0))
            .expect("library has a LAN-settable scene")
            .clone();

        // persisted by one process...
        {
            let mut store = SnapshotStore::new(Some(path.clone()));
            store.update(|s| {
                s.scene_libraries.insert("HTEST1".into(), library.clone());
            });
        }

        // ...and read back by the next one, with the cloud disabled
        use_snapshot_path_for_test(path.clone());
        set_local_only(true);
        let loaded = crate::undoc_api::GoveeUndocumentedApi::get_scenes_for_device("HTEST1").await;
        let missing =
            crate::undoc_api::GoveeUndocumentedApi::get_scenes_for_device("HTEST-NONE").await;
        set_local_only(false);

        let loaded = loaded.expect("persisted library is used in local-only mode");
        let effect = crate::lan_api::find_library_scene(&loaded, &scene.scene_name)
            .expect("scene found in persisted library");
        assert!(effect.scene_code != 0);
        assert!(crate::lan_api::find_library_scene(&loaded, "No Such Scene").is_none());

        let err = format!("{:#}", missing.expect_err("no library and no cloud"));
        assert!(err.contains("local-only"), "{err}");

        std::fs::remove_file(&path).unwrap();
    }

    #[test]
    fn truthy_values() {
        assert!(truthy("true"));
        assert!(truthy(" 1 "));
        assert!(truthy("YES"));
        assert!(!truthy("false"));
        assert!(!truthy(""));
    }

    #[test]
    fn resolve_local_only_precedence() {
        let dir = std::env::temp_dir().join(format!("govee-opts-{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        let on = dir.join("on.json");
        let off = dir.join("off.json");
        let missing = dir.join("missing.json");
        std::fs::write(&on, r#"{"local_only": true, "scan": "1.2.3.4"}"#).unwrap();
        std::fs::write(&off, r#"{"scan": "1.2.3.4"}"#).unwrap();

        // options file is the add-on's source of truth
        assert!(resolve_local_only(false, None, &on));
        assert!(!resolve_local_only(false, None, &off));
        assert!(!resolve_local_only(false, None, &missing));
        // CLI flag wins
        assert!(resolve_local_only(true, None, &off));
        // an explicit env value wins over the file, either way
        assert!(!resolve_local_only(false, Some("false".into()), &on));
        assert!(resolve_local_only(false, Some("1".into()), &off));
        // a corrupt file means "not local-only"
        std::fs::write(&on, "{not json").unwrap();
        assert!(!resolve_local_only(false, None, &on));
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn cloud_unavailable_is_detected_through_context() {
        let err: anyhow::Error = CloudUnavailable("app2.govee.com is unreachable".into()).into();
        assert!(is_cloud_unavailable(&err));
        let wrapped = err.context("login").context("startup");
        assert!(is_cloud_unavailable(&wrapped));
        assert!(!is_cloud_unavailable(&anyhow::anyhow!("Failed with status 429")));
    }

    #[tokio::test]
    async fn transport_failure_is_cloud_unavailable() {
        // Nothing listens on the discard port; the connect is refused.
        let client = reqwest::Client::new();
        let err = send(client.get("http://127.0.0.1:9/x")).await.unwrap_err();
        assert!(is_cloud_unavailable(&err), "{err:#}");
        // and the breaker now short-circuits with the same classification
        let err = send(client.get("http://127.0.0.1:9/x")).await.unwrap_err();
        assert!(is_cloud_unavailable(&err), "{err:#}");
    }
}
