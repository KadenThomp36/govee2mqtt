//! Local scene overrides.
//!
//! Some scenes (user snapshots, DIY scenes, music modes) are not part of
//! Govee's public scene library, so the LAN API cannot resolve them by name
//! and the cloud Platform API would otherwise be used. This module loads a
//! small JSON file of pre-captured ptReal packets so those scenes can be
//! sent over LAN instead:
//!
//! ```json
//! {"36:2B:D1:05:C2:C6:1D:18": {"Party Mode": ["<base64 packet>", "..."]}}
//! ```
//!
//! The path comes from `GOVEE_LOCAL_SCENES`, defaulting to
//! `/app/config/local-scenes.json` (the Home Assistant add-on maps its
//! `addon_config` directory there). The file is re-read whenever its mtime
//! changes, so edits apply without restarting.

use parking_lot::Mutex;
use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::time::SystemTime;

pub const DEFAULT_LOCAL_SCENES_PATH: &str = "/app/config/local-scenes.json";

/// device id -> scene name -> base64 ptReal packets
pub type LocalScenes = HashMap<String, HashMap<String, Vec<String>>>;

pub fn local_scenes_path() -> PathBuf {
    match std::env::var("GOVEE_LOCAL_SCENES") {
        Ok(p) if !p.trim().is_empty() => PathBuf::from(p.trim()),
        _ => PathBuf::from(DEFAULT_LOCAL_SCENES_PATH),
    }
}

/// Parse and validate the override file contents.
pub fn parse_local_scenes(text: &str) -> anyhow::Result<LocalScenes> {
    let mut scenes: LocalScenes = serde_json::from_str(text)?;
    for (device_id, device_scenes) in scenes.iter_mut() {
        device_scenes.retain(|scene_name, packets| {
            if packets.is_empty() {
                log::warn!(
                    "local scenes: {device_id} scene {scene_name:?} has no packets; ignoring it"
                );
                return false;
            }
            true
        });
        for (scene_name, packets) in device_scenes.iter() {
            for (idx, packet) in packets.iter().enumerate() {
                let bytes = data_encoding::BASE64
                    .decode(packet.as_bytes())
                    .map_err(|err| {
                        anyhow::anyhow!(
                            "{device_id} scene {scene_name:?} packet {idx} is not valid base64: {err}"
                        )
                    })?;
                if bytes.len() != 20 {
                    log::warn!(
                        "local scenes: {device_id} scene {scene_name:?} packet {idx} \
                         is {} bytes, expected 20",
                        bytes.len()
                    );
                }
            }
        }
    }
    Ok(scenes)
}

fn device_entry<'a>(
    scenes: &'a LocalScenes,
    device_id: &str,
) -> Option<&'a HashMap<String, Vec<String>>> {
    scenes.get(device_id).or_else(|| {
        scenes
            .iter()
            .find(|(id, _)| id.eq_ignore_ascii_case(device_id))
            .map(|(_, v)| v)
    })
}

/// Find the packets for (device id, scene name). An exact scene name match
/// wins; otherwise a case-insensitive match is accepted. Returns the scene
/// name as written in the file along with its packets.
pub fn lookup_local_scene<'a>(
    scenes: &'a LocalScenes,
    device_id: &str,
    scene: &str,
) -> Option<(&'a str, &'a [String])> {
    let entry = device_entry(scenes, device_id)?;
    if let Some((name, packets)) = entry.get_key_value(scene) {
        return Some((name.as_str(), packets.as_slice()));
    }
    let lower = scene.to_lowercase();
    entry
        .iter()
        .find(|(name, _)| name.to_lowercase() == lower)
        .map(|(name, packets)| (name.as_str(), packets.as_slice()))
}

/// Scene names defined for a device.
pub fn local_scene_names(scenes: &LocalScenes, device_id: &str) -> Vec<String> {
    device_entry(scenes, device_id)
        .map(|entry| entry.keys().cloned().collect())
        .unwrap_or_default()
}

#[derive(Default)]
pub struct LocalScenesCache {
    loaded: Option<(PathBuf, Option<SystemTime>)>,
    scenes: LocalScenes,
}

impl LocalScenesCache {
    /// Return the overrides at `path`, re-reading the file only if the path
    /// or its mtime changed since the last call.
    pub fn get(&mut self, path: &Path) -> LocalScenes {
        let mtime = match std::fs::metadata(path) {
            Ok(meta) => Some(meta.modified().unwrap_or(SystemTime::UNIX_EPOCH)),
            Err(err) => {
                if self.loaded.as_ref() != Some(&(path.to_path_buf(), None)) {
                    log::debug!(
                        "local scenes: {} not loaded ({err}); no local scene overrides",
                        path.display()
                    );
                    self.loaded = Some((path.to_path_buf(), None));
                    self.scenes.clear();
                }
                return LocalScenes::new();
            }
        };

        let key = (path.to_path_buf(), mtime);
        if self.loaded.as_ref() == Some(&key) {
            return self.scenes.clone();
        }

        self.scenes = match std::fs::read_to_string(path)
            .map_err(anyhow::Error::from)
            .and_then(|text| parse_local_scenes(&text))
        {
            Ok(scenes) => {
                let count: usize = scenes.values().map(|s| s.len()).sum();
                log::info!(
                    "local scenes: loaded {count} scene(s) for {} device(s) from {}",
                    scenes.len(),
                    path.display()
                );
                scenes
            }
            Err(err) => {
                log::warn!(
                    "local scenes: ignoring invalid file {}: {err:#}",
                    path.display()
                );
                LocalScenes::new()
            }
        };
        self.loaded = Some(key);
        self.scenes.clone()
    }
}

static CACHE: Mutex<Option<LocalScenesCache>> = parking_lot::const_mutex(None);

/// Load the current overrides from the configured path (cached by mtime).
pub fn load_local_scenes() -> LocalScenes {
    let path = local_scenes_path();
    CACHE
        .lock()
        .get_or_insert_with(LocalScenesCache::default)
        .get(&path)
}

#[cfg(test)]
mod test {
    use super::*;

    const PKT: &str = "MwUEAAAAAAAAAAAAAAAAAAAAADI=";
    const DEV: &str = "36:2B:D1:05:C2:C6:1D:18";

    fn temp_path(name: &str) -> PathBuf {
        std::env::temp_dir().join(format!(
            "govee-local-scenes-{}-{name}.json",
            std::process::id()
        ))
    }

    #[test]
    fn parse_valid() {
        let text =
            format!(r#"{{"{DEV}": {{"Party Mode": ["{PKT}", "{PKT}"], "lions": ["{PKT}"]}}}}"#);
        let scenes = parse_local_scenes(&text).unwrap();
        k9::assert_equal!(scenes[DEV]["Party Mode"].len(), 2);
        k9::assert_equal!(scenes[DEV]["lions"].len(), 1);
        let mut names = local_scene_names(&scenes, DEV);
        names.sort();
        k9::assert_equal!(names, vec!["Party Mode".to_string(), "lions".to_string()]);
        k9::assert_equal!(local_scene_names(&scenes, "nope"), Vec::<String>::new());
    }

    #[test]
    fn parse_invalid() {
        assert!(parse_local_scenes("not json").is_err());
        assert!(parse_local_scenes(r#"{"a": ["x"]}"#).is_err());
        assert!(parse_local_scenes(r#"{"a": {"s": "x"}}"#).is_err());
        assert!(parse_local_scenes(r#"{"a": {"s": ["!!not base64!!"]}}"#).is_err());
        // empty packet lists are dropped, not fatal
        let scenes = parse_local_scenes(r#"{"a": {"s": []}}"#).unwrap();
        assert!(scenes["a"].is_empty());
    }

    #[test]
    fn lookup_exact_and_case_insensitive() {
        let text = format!(
            r#"{{"{DEV}": {{"Party Mode": ["{PKT}"], "party mode": ["{PKT}", "{PKT}"], "lions": ["{PKT}"]}}}}"#
        );
        let scenes = parse_local_scenes(&text).unwrap();

        // exact match wins over case-insensitive candidates
        let (name, packets) = lookup_local_scene(&scenes, DEV, "Party Mode").unwrap();
        k9::assert_equal!(name, "Party Mode");
        k9::assert_equal!(packets.len(), 1);
        let (name, packets) = lookup_local_scene(&scenes, DEV, "party mode").unwrap();
        k9::assert_equal!(name, "party mode");
        k9::assert_equal!(packets.len(), 2);

        // case-insensitive fallback returns the name as written in the file
        let (name, _) = lookup_local_scene(&scenes, DEV, "LIONS").unwrap();
        k9::assert_equal!(name, "lions");

        // device id is matched case-insensitively too
        let (name, _) = lookup_local_scene(&scenes, &DEV.to_lowercase(), "lions").unwrap();
        k9::assert_equal!(name, "lions");

        assert!(lookup_local_scene(&scenes, DEV, "Sunset").is_none());
        assert!(lookup_local_scene(&scenes, "00:00:00:00:00:00:00:00", "lions").is_none());
    }

    #[test]
    fn cache_missing_invalid_and_reload() {
        let path = temp_path("cache");
        let _ = std::fs::remove_file(&path);
        let mut cache = LocalScenesCache::default();

        // missing file: no overrides
        assert!(cache.get(&path).is_empty());

        // valid file
        std::fs::write(&path, format!(r#"{{"{DEV}": {{"lions": ["{PKT}"]}}}}"#)).unwrap();
        let scenes = cache.get(&path);
        assert!(lookup_local_scene(&scenes, DEV, "lions").is_some());

        // edited file (bump mtime explicitly so the test doesn't depend on
        // filesystem timestamp granularity)
        std::fs::write(
            &path,
            format!(r#"{{"{DEV}": {{"Party Mode": ["{PKT}"]}}}}"#),
        )
        .unwrap();
        let later = SystemTime::now() + std::time::Duration::from_secs(10);
        std::fs::File::options()
            .write(true)
            .open(&path)
            .unwrap()
            .set_modified(later)
            .unwrap();
        let scenes = cache.get(&path);
        assert!(lookup_local_scene(&scenes, DEV, "lions").is_none());
        assert!(lookup_local_scene(&scenes, DEV, "Party Mode").is_some());

        // invalid file: ignored
        std::fs::write(&path, "{ broken").unwrap();
        std::fs::File::options()
            .write(true)
            .open(&path)
            .unwrap()
            .set_modified(later + std::time::Duration::from_secs(10))
            .unwrap();
        assert!(cache.get(&path).is_empty());

        // removed again: no overrides
        std::fs::remove_file(&path).unwrap();
        assert!(cache.get(&path).is_empty());
    }
}
