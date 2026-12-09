use anyhow::Context;
use arc_swap::ArcSwap;
use chrono::{DateTime, Utc};
use once_cell::sync::Lazy;
use serde::de::DeserializeOwned;
use serde::{Deserialize, Serialize};
use sqlite_cache::{Cache, CacheConfig};
use std::future::Future;
use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;

pub static CACHE: Lazy<ArcSwap<Cache>> =
    Lazy::new(|| open_cache().expect("failed to initialize cache").into());

fn cache_file_name() -> PathBuf {
    let cache_dir = std::env::var("GOVEE_CACHE_DIR")
        .ok()
        .map(PathBuf::from)
        .or_else(dirs_next::cache_dir)
        .expect("failed to resolve cache dir");

    cache_dir.join("govee2mqtt-cache.sqlite")
}

fn open_cache() -> anyhow::Result<Arc<Cache>> {
    let cache_file = cache_file_name();
    let conn = sqlite_cache::rusqlite::Connection::open(&cache_file)
        .unwrap_or_else(|_| panic!("failed to open {cache_file:?}"));
    Ok(Arc::new(Cache::new(
        // We have low cardinality and can be pretty relaxed
        CacheConfig {
            flush_gc_ratio: 1024,
            flush_interval: Duration::from_secs(900),
            max_ttl: None,
        },
        conn,
    )?))
}

pub fn purge_cache() -> anyhow::Result<()> {
    let cache_file = cache_file_name();
    std::fs::remove_file(&cache_file)
        .with_context(|| format!("removing cache file {cache_file:?}"))?;
    CACHE.store(open_cache()?);
    Ok(())
}

#[derive(Deserialize, Serialize, Debug)]
struct CacheEntry<T> {
    expires: DateTime<Utc>,
    result: CacheResult<T>,
}

#[derive(Deserialize, Serialize, Debug)]
enum CacheResult<T> {
    Ok(T),
    Err(String),
}

impl<T> CacheResult<T> {
    fn into_result(self) -> anyhow::Result<T> {
        match self {
            Self::Ok(v) => Ok(v),
            Self::Err(err) => anyhow::bail!("{err}"),
        }
    }
}

#[derive(Copy, Clone, Debug)]
pub struct CacheGetOptions<'a> {
    pub key: &'a str,
    pub topic: &'a str,
    pub soft_ttl: Duration,
    pub hard_ttl: Duration,
    pub negative_ttl: Duration,
    pub allow_stale: bool,
}

pub enum CacheComputeResult<T> {
    Value(T),
    WithTtl(T, Duration),
}

impl<T> CacheComputeResult<T> {
    #[allow(dead_code)]
    pub fn into_inner(self) -> T {
        match self {
            Self::Value(v) | Self::WithTtl(v, _) => v,
        }
    }
}

pub fn invalidate_key(topic: &str, key: &str) -> anyhow::Result<()> {
    let topic = CACHE.load().topic(topic)?;
    Ok(topic.delete(key)?)
}

/// Cache an item with a soft TTL; we'll retry the operation
/// if the TTL has expired, but allow stale reads
pub async fn cache_get<T, Fut>(options: CacheGetOptions<'_>, future: Fut) -> anyhow::Result<T>
where
    T: Serialize + DeserializeOwned + std::fmt::Debug + Clone,
    Fut: Future<Output = anyhow::Result<CacheComputeResult<T>>>,
{
    let topic = CACHE.load().topic(options.topic)?;
    let (updater, current_value) = topic.get_for_update(options.key).await?;
    let now = Utc::now();

    let mut cache_entry: Option<CacheEntry<T>> = None;

    if let Some(current) = &current_value {
        match serde_json::from_slice::<CacheEntry<T>>(&current.data) {
            Ok(entry) => {
                if now < entry.expires {
                    log::trace!("cache hit for {}", options.key);
                    return entry.result.into_result();
                }

                cache_entry.replace(entry);
            }
            Err(err) => {
                log::warn!(
                    "Error parsing CacheEntry: {err:#} {:?}",
                    String::from_utf8_lossy(&current.data)
                );
            }
        }
    }

    log::trace!("cache miss for {}", options.key);
    let value: anyhow::Result<CacheComputeResult<T>> = future.await;
    match value {
        Ok(CacheComputeResult::WithTtl(value, ttl)) => {
            let entry = CacheEntry {
                expires: Utc::now() + ttl,
                result: CacheResult::Ok(value.clone()),
            };

            let data = serde_json::to_string_pretty(&entry)?;
            updater.write(data.as_bytes(), options.hard_ttl)?;
            Ok(value)
        }
        Ok(CacheComputeResult::Value(value)) => {
            let entry = CacheEntry {
                expires: Utc::now() + options.soft_ttl,
                result: CacheResult::Ok(value.clone()),
            };

            let data = serde_json::to_string_pretty(&entry)?;
            updater.write(data.as_bytes(), options.hard_ttl)?;
            Ok(value)
        }
        Err(err) if crate::offline::is_cloud_unavailable(&err) => match cache_entry.take() {
            // The cloud was not reachable; that says nothing about the request,
            // so serve prior good data if allowed and never store the failure.
            Some(entry) if options.allow_stale && matches!(&entry.result, CacheResult::Ok(_)) => {
                log::warn!("{err:#}, will use prior results");
                entry.result.into_result()
            }
            _ => Err(err),
        },
        Err(err) => match cache_entry.take() {
            Some(mut entry) if options.allow_stale => {
                entry.expires = Utc::now() + options.negative_ttl;

                log::warn!("{err:#}, will use prior results");
                if matches!(&entry.result, CacheResult::Err(_)) {
                    entry.result = CacheResult::Err(format!("{err:#}"));
                }

                let data = serde_json::to_string_pretty(&entry)?;
                updater.write(data.as_bytes(), options.hard_ttl)?;

                entry.result.into_result()
            }
            _ => {
                let entry = CacheEntry {
                    expires: Utc::now() + options.negative_ttl,
                    result: CacheResult::Err(format!("{err:#}")),
                };

                let data = serde_json::to_string_pretty(&entry)?;
                updater.write(data.as_bytes(), options.hard_ttl)?;
                entry.result.into_result()
            }
        },
    }
}

#[cfg(test)]
mod test {
    use super::*;

    fn opts(key: &str, allow_stale: bool) -> CacheGetOptions<'_> {
        CacheGetOptions {
            topic: "test-cloud-unavailable",
            key,
            soft_ttl: Duration::from_secs(3600),
            hard_ttl: Duration::from_secs(3600),
            negative_ttl: Duration::from_secs(900),
            allow_stale,
        }
    }

    #[tokio::test]
    async fn cloud_unavailable_failures_are_not_cached() {
        let key = format!("login-{}", std::process::id());
        let err = cache_get::<String, _>(opts(&key, false), async {
            Err(crate::offline::CloudUnavailable("app2.govee.com unreachable".into()).into())
        })
        .await
        .unwrap_err();
        assert!(crate::offline::is_cloud_unavailable(&err));

        // The cloud is back: the next call must run, not replay the outage.
        let ok = cache_get::<String, _>(opts(&key, false), async {
            Ok(CacheComputeResult::Value("token".to_string()))
        })
        .await
        .unwrap();
        assert_eq!(ok, "token");
    }

    #[tokio::test]
    async fn other_failures_are_still_negatively_cached() {
        let key = format!("bad-creds-{}", std::process::id());
        let _ = cache_get::<String, _>(opts(&key, false), async {
            Err(anyhow::anyhow!("Failed with status 401"))
        })
        .await
        .unwrap_err();
        let replay = cache_get::<String, _>(opts(&key, false), async {
            Ok(CacheComputeResult::Value("never".to_string()))
        })
        .await
        .unwrap_err();
        assert!(format!("{replay:#}").contains("401"));
    }

    #[tokio::test]
    async fn cloud_unavailable_serves_stale_good_data_without_rewriting() {
        let key = format!("stale-{}", std::process::id());
        // Seed a good value that is already past its soft TTL.
        let _ = cache_get::<String, _>(opts(&key, true), async {
            Ok(CacheComputeResult::WithTtl("cached".to_string(), Duration::from_secs(0)))
        })
        .await
        .unwrap();
        let stale = cache_get::<String, _>(opts(&key, true), async {
            Err(crate::offline::CloudUnavailable("down".into()).into())
        })
        .await
        .unwrap();
        assert_eq!(stale, "cached");
        // Expiry was not pushed out by the outage, so the next call refetches.
        let fresh = cache_get::<String, _>(opts(&key, true), async {
            Ok(CacheComputeResult::Value("fresh".to_string()))
        })
        .await
        .unwrap();
        assert_eq!(fresh, "fresh");
    }
}
