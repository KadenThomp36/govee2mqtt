use crate::lan_api::Client as LanClient;
use crate::offline::{self, Backoff, DiscoverySource, OfflineSnapshot, SnapshotUndocDevice};
use crate::platform_api::{DeviceType, GoveeApiClient, HttpDeviceInfo};
use crate::service::device::Device;
use crate::service::hass::spawn_hass_integration;
use crate::service::http::run_http_server;
use crate::service::iot::start_iot_client;
use crate::service::quirks::resolve_quirk;
use crate::service::state::StateHandle;
use crate::undoc_api::{GoveeUndocumentedApi, LoginAccountResponse};
use crate::version_info::govee_version;
use crate::UndocApiArguments;
use anyhow::Context;
use chrono::Utc;
use once_cell::sync::Lazy;
use std::collections::{BTreeMap, HashMap};
use std::sync::Arc;
use tokio::time::{sleep, timeout, Duration};

pub static POLL_INTERVAL: Lazy<chrono::Duration> = Lazy::new(|| chrono::Duration::seconds(900));

#[derive(clap::Parser, Debug)]
pub struct ServeCommand {
    /// The port on which the HTTP API will listen
    #[arg(long, default_value_t = 8056)]
    http_port: u16,

    /// Never contact Govee's cloud (no login, Platform API, undocumented
    /// API, AWS IoT or scene library downloads). Devices come from the
    /// offline snapshot plus LAN discovery. You may also set
    /// GOVEE_LOCAL_ONLY=true via the environment.
    #[arg(long)]
    local_only: bool,
}

async fn poll_single_device(state: &StateHandle, device: &Device) -> anyhow::Result<()> {
    let now = Utc::now();

    if device.is_ble_only_device() == Some(true) {
        // We can't poll this device, we have no ble support
        return Ok(());
    }

    // Collect the device status via the LAN API, if possible.
    // This is partially redundant with the LAN discovery task,
    // but the timing of that is not as regular and predictable
    // because it employs exponential backoff.
    // Some Govee devices have bad firmware that will cause the
    // lights to flicker about a minute after polling, so it
    // is desirable to keep polling on a regular basis.
    // <https://github.com/wez/govee2mqtt/issues/250>
    if let Some(lan_device) = &device.lan_device {
        if let Some(client) = state.get_lan_client().await {
            if let Ok(status) = client.query_status(lan_device).await {
                state
                    .device_mut(&lan_device.sku, &lan_device.device)
                    .await
                    .set_lan_device_status(status);
                state.notify_of_state_change(&lan_device.device).await.ok();
            }
        }
    }

    let poll_interval = device.preferred_poll_interval();

    let can_update = match &device.last_polled {
        None => true,
        Some(last) => now - last > poll_interval,
    };

    if !can_update {
        return Ok(());
    }

    let device_state = device.device_state();
    let needs_update = match &device_state {
        None => true,
        Some(state) => now - state.updated > poll_interval,
    };

    if !needs_update {
        return Ok(());
    }

    let needs_platform = device.needs_platform_poll();

    // Don't interrogate via HTTP if we can use the LAN.
    // If we have LAN and the device is stale, it is likely
    // offline and there is little sense in burning up request
    // quota to the platform API for it
    if device.lan_device.is_some() && !needs_platform {
        log::trace!("LAN-available device {device} needs a status update; it's likely offline.");
        return Ok(());
    }

    if !needs_platform && state.poll_iot_api(device).await? {
        return Ok(());
    }

    if offline::local_only() || offline::host_down(offline::PLATFORM_HOST) {
        log::trace!("{device}: Platform API unavailable; skipping poll");
        return Ok(());
    }

    state.poll_platform_api(device).await?;

    Ok(())
}

async fn periodic_state_poll(state: StateHandle) -> anyhow::Result<()> {
    sleep(Duration::from_secs(20)).await;
    loop {
        for d in state.devices().await {
            if let Err(err) = poll_single_device(&state, &d).await {
                log::error!("while polling {d}: {err:#}");
            }
        }

        sleep(Duration::from_secs(30)).await;
    }
}

async fn enumerate_devices_via_platform_api(
    state: StateHandle,
    client: Option<GoveeApiClient>,
) -> anyhow::Result<usize> {
    let client = match client {
        Some(client) => client,
        None => match state.get_platform_client().await {
            Some(client) => client,
            None => return Ok(0),
        },
    };

    log::info!("Querying platform API for device list");
    let devices = client.get_devices().await?;
    offline::record_platform_devices(&devices);
    let count = devices.len();
    for info in devices {
        let mut device = state.device_mut(&info.sku, &info.device).await;
        device.set_http_device_info(info);
    }
    Ok(count)
}

async fn enumerate_devices_via_undo_api(
    state: StateHandle,
    client: Option<GoveeUndocumentedApi>,
) -> anyhow::Result<Option<LoginAccountResponse>> {
    let client = match client {
        Some(client) => client,
        None => match state.get_undoc_client().await {
            Some(client) => client,
            None => return Ok(None),
        },
    };

    log::info!("Querying undocumented API for device + room list");
    let acct = client.login_account_cached().await?;
    let info = client.get_device_list(&acct.token).await?;
    let mut group_by_id = HashMap::new();
    for group in info.groups {
        group_by_id.insert(group.group_id, group.group_name);
    }
    let mut rooms = vec![];
    for entry in info.devices {
        let mut device = state.device_mut(&entry.sku, &entry.device).await;
        let room_name = group_by_id.get(&entry.group_id).map(|name| name.as_str());
        rooms.push(SnapshotUndocDevice {
            sku: entry.sku.clone(),
            device: entry.device.clone(),
            room_name: room_name.map(|s| s.to_string()),
        });
        device.set_undoc_device_info(entry, room_name);
    }
    offline::record_undoc_devices(rooms);

    Ok(Some(acct))
}

/// Whether a device can be controlled without the cloud.
fn locally_controllable(sku: &str, http: Option<&HttpDeviceInfo>) -> bool {
    match resolve_quirk(sku) {
        Some(q) => q.lan_api_capable,
        None => http
            .map(|info| info.device_type == DeviceType::Light)
            .unwrap_or(false),
    }
}

/// Build devices from the offline snapshot. `platform` and `rooms` select
/// which parts of the snapshot to use (the cloud step that failed).
/// In local-only mode, devices that cannot be controlled over the LAN
/// (cloud/BLE-only SKUs) are left out.
pub fn devices_from_snapshot(
    snapshot: &OfflineSnapshot,
    platform: bool,
    rooms: bool,
    local_only: bool,
) -> Vec<Device> {
    let mut by_id: BTreeMap<String, Device> = BTreeMap::new();
    if platform {
        for info in &snapshot.platform_devices {
            if local_only && !locally_controllable(&info.sku, Some(info)) {
                continue;
            }
            let mut device = Device::new(&info.sku, &info.device);
            device.set_http_device_info(info.clone());
            by_id.insert(info.device.clone(), device);
        }
    }
    if rooms {
        for entry in &snapshot.undoc_devices {
            let device = match by_id.get_mut(&entry.device) {
                Some(d) => d,
                None => {
                    if local_only {
                        let http = snapshot
                            .platform_devices
                            .iter()
                            .find(|i| i.device == entry.device);
                        if !locally_controllable(&entry.sku, http) {
                            continue;
                        }
                    }
                    by_id
                        .entry(entry.device.clone())
                        .or_insert_with(|| Device::new(&entry.sku, &entry.device))
                }
            };
            device.offline_room_name = entry.room_name.clone();
        }
    }
    by_id.into_values().collect()
}

/// Merge snapshot devices into the state without overriding live data.
async fn apply_snapshot_devices(state: &StateHandle, devices: Vec<Device>) -> usize {
    let count = devices.len();
    for snap in devices {
        let mut device = state.device_mut(&snap.sku, &snap.id).await;
        if device.http_device_info.is_none() {
            if let Some(info) = snap.http_device_info {
                device.set_http_device_info(info);
            }
        }
        if device.offline_room_name.is_none() {
            device.offline_room_name = snap.offline_room_name;
        }
    }
    count
}

fn startup_cloud_budget() -> Duration {
    std::env::var("GOVEE_CLOUD_STARTUP_TIMEOUT")
        .ok()
        .and_then(|v| v.trim().parse::<u64>().ok())
        .map(Duration::from_secs)
        .unwrap_or(Duration::from_secs(10))
}

async fn reregister_with_hass(state: &StateHandle) {
    if let Some(hass) = state.get_hass_client().await {
        if let Err(err) = hass.register_with_hass(state).await {
            log::warn!("Re-registering with Home Assistant failed: {err:#}");
        }
    }
}

fn describe_failure<T>(result: &Result<anyhow::Result<T>, tokio::time::error::Elapsed>) -> String {
    match result {
        Ok(Ok(_)) => "cloud still unreachable (serving cached data)".to_string(),
        Ok(Err(err)) => format!("{err:#}"),
        Err(_) => "timed out".to_string(),
    }
}

/// Periodic Platform API discovery; retries with backoff while unhealthy and
/// re-registers with Home Assistant once it recovers.
async fn platform_discovery_loop(state: StateHandle, mut healthy: bool) {
    let mut backoff = Backoff::new(Duration::from_secs(30), Duration::from_secs(600));
    loop {
        let delay = if healthy {
            Duration::from_secs(600)
        } else {
            backoff.next_delay()
        };
        sleep(delay).await;
        let result = timeout(
            Duration::from_secs(60),
            enumerate_devices_via_platform_api(state.clone(), None),
        )
        .await;
        let ok = matches!(result, Ok(Ok(_))) && !offline::host_down(offline::PLATFORM_HOST);
        match (healthy, ok) {
            (true, true) => {}
            (false, true) => {
                log::info!("Govee Platform API is reachable again; device metadata refreshed");
                backoff.reset();
                reregister_with_hass(&state).await;
            }
            (true, false) => log::warn!(
                "Periodic Platform API discovery failed ({}); using cached data, retrying with backoff",
                describe_failure(&result)
            ),
            (false, false) => log::debug!(
                "Platform API still unavailable: {}",
                describe_failure(&result)
            ),
        }
        healthy = ok;
    }
}

/// Periodic undocumented API discovery (rooms); retries with backoff while
/// unhealthy.
async fn undoc_discovery_loop(state: StateHandle, mut healthy: bool) {
    let mut backoff = Backoff::new(Duration::from_secs(30), Duration::from_secs(600));
    loop {
        let delay = if healthy {
            Duration::from_secs(600)
        } else {
            backoff.next_delay()
        };
        sleep(delay).await;
        if !healthy {
            // A failed login is negatively cached for 15 minutes; don't let
            // an outage delay recovery.
            if let Some(client) = state.get_undoc_client().await {
                client.invalidate_account_login();
            }
        }
        let result = timeout(
            Duration::from_secs(60),
            enumerate_devices_via_undo_api(state.clone(), None),
        )
        .await;
        let ok = matches!(result, Ok(Ok(_)));
        match (healthy, ok) {
            (true, true) => {}
            (false, true) => {
                log::info!("Govee account API is reachable again; device + room list refreshed");
                backoff.reset();
            }
            (true, false) => log::warn!(
                "Periodic undocumented API discovery failed ({}); retrying with backoff",
                describe_failure(&result)
            ),
            (false, false) => log::debug!(
                "Undocumented API still unavailable: {}",
                describe_failure(&result)
            ),
        }
        healthy = ok;
    }
}

/// Keep trying to start the AWS IoT client until it connects.
async fn iot_start_loop(args: UndocApiArguments, state: StateHandle) {
    let mut backoff = Backoff::new(Duration::from_secs(30), Duration::from_secs(600));
    loop {
        sleep(backoff.next_delay()).await;
        if offline::host_down(offline::APP2_HOST) {
            if let Ok(client) = args.api_client() {
                client.invalidate_account_login();
            }
        }
        match timeout(
            Duration::from_secs(60),
            start_iot_client(&args, state.clone(), None),
        )
        .await
        {
            Ok(Ok(())) => {
                log::info!("AWS IoT is available again");
                return;
            }
            Ok(Err(err)) => log::debug!("AWS IoT still unavailable: {err:#}"),
            Err(_) => log::debug!("AWS IoT still unavailable: timed out"),
        }
    }
}

impl ServeCommand {
    pub async fn run(&self, args: &crate::Args) -> anyhow::Result<()> {
        log::info!("Starting service. version {}", govee_version());
        let state = Arc::new(crate::service::state::State::new());

        let local_only = offline::resolve_local_only(
            self.local_only,
            std::env::var("GOVEE_LOCAL_ONLY").ok(),
            &offline::addon_options_path(),
        );
        offline::set_local_only(local_only);

        offline::log_snapshot_summary();
        let snapshot = offline::snapshot();
        let budget = startup_cloud_budget();

        if local_only {
            log::warn!(
                "local-only mode: cloud disabled (no Govee login, Platform API, \
                 undocumented API, AWS IoT or scene library downloads)"
            );
            let n =
                apply_snapshot_devices(&state, devices_from_snapshot(&snapshot, true, true, true))
                    .await;
            if snapshot.is_empty() {
                log::warn!(
                    "local-only mode: no offline snapshot; running with LAN-discovered \
                     devices only (default names and capabilities from the SKU)"
                );
            } else {
                log::info!("local-only mode: {n} LAN-capable devices from the offline snapshot");
            }
        } else {
            // First, use the HTTP APIs to determine the list of devices and
            // their names. Both run concurrently under one time budget; if
            // either fails, the offline snapshot stands in for it.
            let platform_client = args.api_args.api_client().ok();
            let undoc_client = args.undoc_args.api_client().ok();
            let started = std::time::Instant::now();

            let platform_fut = async {
                match &platform_client {
                    Some(client) => Some(
                        offline::discover_with_fallback(
                            false,
                            budget,
                            enumerate_devices_via_platform_api(state.clone(), Some(client.clone())),
                            !snapshot.platform_devices.is_empty(),
                        )
                        .await,
                    ),
                    None => None,
                }
            };
            let undoc_fut = async {
                match &undoc_client {
                    Some(client) => Some(
                        offline::discover_with_fallback(
                            false,
                            budget,
                            enumerate_devices_via_undo_api(state.clone(), Some(client.clone())),
                            !snapshot.undoc_devices.is_empty(),
                        )
                        .await,
                    ),
                    None => None,
                }
            };
            let (platform, undoc) = tokio::join!(platform_fut, undoc_fut);
            log::info!(
                "Cloud discovery finished in {:.1}s",
                started.elapsed().as_secs_f32()
            );

            if let (Some(client), Some((_, source))) = (platform_client, platform) {
                let healthy = match source {
                    DiscoverySource::Cloud if offline::host_down(offline::PLATFORM_HOST) => {
                        log::warn!(
                            "Govee Platform API unreachable; using its cached device list + LAN"
                        );
                        false
                    }
                    DiscoverySource::Cloud => true,
                    DiscoverySource::Snapshot(reason) => {
                        let n = apply_snapshot_devices(
                            &state,
                            devices_from_snapshot(&snapshot, true, false, false),
                        )
                        .await;
                        log::warn!(
                            "Govee cloud unreachable (Platform API: {reason}); running from \
                             offline snapshot ({n} devices) + LAN"
                        );
                        false
                    }
                    DiscoverySource::Nothing(reason) => {
                        log::warn!(
                            "Govee cloud unreachable (Platform API: {reason}) and there is no \
                             offline snapshot; running with LAN-discovered devices only"
                        );
                        false
                    }
                    DiscoverySource::LocalOnly => false,
                };
                // The client is kept even when unhealthy: requests fail fast
                // via the circuit breaker and recover on their own.
                state.set_platform_client(client).await;
                tokio::spawn(platform_discovery_loop(state.clone(), healthy));
            }

            if let (Some(client), Some((acct, source))) = (undoc_client, undoc) {
                let healthy = match source {
                    DiscoverySource::Cloud => true,
                    DiscoverySource::Snapshot(reason) => {
                        let n = apply_snapshot_devices(
                            &state,
                            devices_from_snapshot(&snapshot, false, true, false),
                        )
                        .await;
                        log::warn!(
                            "Govee account API unreachable (login/device list: {reason}); \
                             rooms from offline snapshot ({n} devices); AWS IoT disabled until it recovers"
                        );
                        false
                    }
                    DiscoverySource::Nothing(reason) => {
                        log::warn!(
                            "Govee account API unreachable (login/device list: {reason}); \
                             AWS IoT disabled until it recovers"
                        );
                        false
                    }
                    DiscoverySource::LocalOnly => false,
                };
                state.set_undoc_client(client).await;

                let mut iot_ok = false;
                if let Some(Some(acct)) = acct {
                    match timeout(
                        budget,
                        start_iot_client(&args.undoc_args, state.clone(), Some(acct)),
                    )
                    .await
                    {
                        Ok(Ok(())) => iot_ok = true,
                        Ok(Err(err)) => log::warn!(
                            "AWS IoT unavailable ({err:#}); continuing without it, retrying in background"
                        ),
                        Err(_) => log::warn!(
                            "AWS IoT did not connect within {}s; continuing without it, retrying in background",
                            budget.as_secs()
                        ),
                    }
                }
                if !iot_ok {
                    tokio::spawn(iot_start_loop(args.undoc_args.clone(), state.clone()));
                }
                tokio::spawn(undoc_discovery_loop(state.clone(), healthy));
            }
        }

        // Now start LAN discovery

        let options = args.lan_disco_args.to_disco_options()?;
        if !options.is_empty() {
            log::info!("Starting LAN discovery");
            let state = state.clone();
            let (client, mut scan) = LanClient::new(options).await?;

            state.set_lan_client(client.clone()).await;

            tokio::spawn(async move {
                while let Some(lan_device) = scan.recv().await {
                    log::trace!("LAN disco: {lan_device:?}");
                    state
                        .device_mut(&lan_device.sku, &lan_device.device)
                        .await
                        .set_lan_device(lan_device.clone());

                    let state = state.clone();
                    let client = client.clone();
                    tokio::spawn(async move {
                        if let Ok(status) = client.query_status(&lan_device).await {
                            state
                                .device_mut(&lan_device.sku, &lan_device.device)
                                .await
                                .set_lan_device_status(status);

                            log::trace!("LAN disco: update and notify {}", lan_device.device);
                            state.notify_of_state_change(&lan_device.device).await.ok();
                        }
                    });
                }
            });

            // I don't love that this is 10 seconds but since our timeout
            // for query_status is 10 seconds, and we show a warning for
            // devices that didn't respond in the section below, in the
            // interest of reducing false positives we need to wait long
            // enough to provide high-signal warnings.
            log::info!("Waiting 10 seconds for LAN API discovery");
            sleep(Duration::from_secs(10)).await;
        }

        if local_only {
            let devices = state.devices().await;
            let on_lan = devices.iter().filter(|d| d.lan_device.is_some()).count();
            let lan_only = devices
                .iter()
                .filter(|d| d.lan_device.is_some() && d.http_device_info.is_none())
                .count();
            let missing = devices.iter().filter(|d| d.lan_device.is_none()).count();
            log::info!(
                "local-only mode: cloud disabled; {} devices ({on_lan} found on LAN, \
                 {lan_only} of them without snapshot metadata, {missing} from the snapshot \
                 not yet seen on LAN)",
                devices.len()
            );
        }

        log::info!("Devices returned from Govee's APIs");
        for device in state.devices().await {
            log::info!("{device}");
            if let Some(lan) = &device.lan_device {
                log::info!("  LAN API: ip={:?}", lan.ip);
            }
            if let Some(http_info) = &device.http_device_info {
                let kind = &http_info.device_type;
                let rgb = http_info.supports_rgb();
                let bright = http_info.supports_brightness();
                let color_temp = http_info.get_color_temperature_range();
                let segment_rgb = http_info.supports_segmented_rgb();
                log::info!(
                    "  Platform API: {kind}. supports_rgb={rgb} supports_brightness={bright}"
                );
                log::info!("                color_temp={color_temp:?} segment_rgb={segment_rgb:?}");
                log::trace!("{http_info:#?}");
            }
            if let Some(undoc) = &device.undoc_device_info {
                let room = &undoc.room_name;
                let supports_iot = undoc.entry.device_ext.device_settings.topic.is_some();
                let ble_only = undoc.entry.device_ext.device_settings.wifi_name.is_none();
                log::info!(
                    "  Undoc: room={room:?} supports_iot={supports_iot} ble_only={ble_only}"
                );
                log::trace!("{undoc:#?}");
            }
            if let Some(quirk) = device.resolve_quirk() {
                log::info!("  {quirk:?}");

                // Sanity check for LAN devices: if we don't see an API for it,
                // it may indicate a networking issue
                if quirk.lan_api_capable && device.lan_device.is_none() {
                    log::warn!(
                        "  This device should be available via the LAN API, \
                        but didn't respond to probing yet. Possible causes:"
                    );
                    log::warn!("  1) LAN API needs to be enabled in the Govee Home App.");
                    log::warn!("  2) The device is offline.");
                    log::warn!("  3) A network configuration issue is preventing communication.");
                    log::warn!(
                        "  4) The device needs a firmware update before it can enable LAN API."
                    );
                    log::warn!(
                        "  5) The hardware version of the device is too old to enable the LAN API."
                    );
                }
            } else if device.http_device_info.is_none() {
                log::warn!("  Unknown device type. Cannot map to Home Assistant.");
                if !local_only && state.get_platform_client().await.is_none() {
                    log::warn!(
                        "  Recommendation: configure your Govee API Key so that \
                                  metadata can be fetched from Govee"
                    );
                }
            }

            log::info!("");
        }

        // Start periodic status polling
        {
            let state = state.clone();
            tokio::spawn(async move {
                if let Err(err) = periodic_state_poll(state).await {
                    log::error!("periodic_state_poll: {err:#}");
                }
            });
        }

        // start advertising on local mqtt
        spawn_hass_integration(state.clone(), &args.hass_args).await?;

        run_http_server(state.clone(), self.http_port)
            .await
            .with_context(|| format!("Starting HTTP service on port {}", self.http_port))
    }
}

#[cfg(test)]
mod test {
    use super::*;
    use crate::lan_api::LanDevice;
    use crate::platform_api::from_json;
    use crate::service::hass::topic_safe_id;
    use crate::service::state::State;

    fn http_device(sku: &str, id: &str, name: &str, kind: &str) -> HttpDeviceInfo {
        let list: serde_json::Value =
            from_json(include_str!("../../test-data/list_devices.json")).unwrap();
        let mut dev = list["data"][0].clone();
        dev["sku"] = sku.into();
        dev["device"] = id.into();
        dev["deviceName"] = name.into();
        dev["type"] = kind.into();
        serde_json::from_value(dev).unwrap()
    }

    fn lan_device(sku: &str, id: &str, ip: &str) -> LanDevice {
        serde_json::from_value(serde_json::json!({
            "ip": ip,
            "device": id,
            "sku": sku,
            "bleVersionHard": "1",
            "bleVersionSoft": "1",
            "wifiVersionHard": "1",
            "wifiVersionSoft": "1",
        }))
        .unwrap()
    }

    const LAMP: &str = "36:2B:D1:05:C2:C6:1D:18";
    const BAR: &str = "11:22:33:44:55:66:77:88";
    const HUMIDIFIER: &str = "AA:AA:AA:AA:AA:AA:AA:AA";
    const NEW_BULB: &str = "99:88:77:66:55:44:33:22";

    fn snapshot() -> OfflineSnapshot {
        OfflineSnapshot {
            platform_devices: vec![
                http_device("H6072", LAMP, "Floor Lamp", "devices.types.light"),
                http_device("H6047", BAR, "Light Bars", "devices.types.light"),
                http_device(
                    "H7160",
                    HUMIDIFIER,
                    "Humidifier",
                    "devices.types.humidifier",
                ),
            ],
            undoc_devices: vec![SnapshotUndocDevice {
                sku: "H6072".into(),
                device: LAMP.into(),
                room_name: Some("Lounge".into()),
            }],
            ..Default::default()
        }
    }

    #[test]
    fn snapshot_devices_outage_mode_keeps_everything() {
        let devices = devices_from_snapshot(&snapshot(), true, true, false);
        k9::assert_equal!(devices.len(), 3);
    }

    #[test]
    fn snapshot_devices_rooms_only() {
        let devices = devices_from_snapshot(&snapshot(), false, true, false);
        k9::assert_equal!(devices.len(), 1);
        k9::assert_equal!(devices[0].room_name(), Some("Lounge"));
        assert!(devices[0].http_device_info.is_none());
    }

    #[tokio::test]
    async fn local_only_devices_from_snapshot_and_lan() {
        let devices = devices_from_snapshot(&snapshot(), true, true, true);
        // the humidifier can't be controlled over LAN
        let ids: Vec<&str> = devices.iter().map(|d| d.id.as_str()).collect();
        k9::assert_equal!(ids, vec![BAR, LAMP]);

        let state = Arc::new(State::new());
        k9::assert_equal!(apply_snapshot_devices(&state, devices).await, 2);

        // LAN discovery: two known lights plus one that isn't in the snapshot
        for (sku, id, ip) in [
            ("H6072", LAMP, "192.168.10.50"),
            ("H6047", BAR, "192.168.10.51"),
            ("H6008", NEW_BULB, "192.168.10.52"),
        ] {
            state
                .device_mut(sku, id)
                .await
                .set_lan_device(lan_device(sku, id, ip));
        }

        let lamp = state.device_by_id(LAMP).await.unwrap();
        k9::assert_equal!(lamp.name(), "Floor Lamp");
        k9::assert_equal!(lamp.room_name(), Some("Lounge"));
        k9::assert_equal!(topic_safe_id(&lamp), "362BD105C2C61D18");
        assert!(lamp.lan_device.is_some());
        assert!(lamp.supports_rgb());
        assert!(lamp.supports_brightness());
        assert!(lamp.get_color_temperature_range().is_some());
        k9::assert_equal!(lamp.device_type(), DeviceType::Light);

        let bar = state.device_by_id(BAR).await.unwrap();
        k9::assert_equal!(bar.name(), "Light Bars");
        assert!(bar
            .get_capability_by_instance("segmentedColorRgb")
            .is_some());
        assert!(bar.get_capability_by_instance("lightScene").is_some());

        // not in the snapshot: default name and capabilities from the SKU
        let bulb = state.device_by_id(NEW_BULB).await.unwrap();
        k9::assert_equal!(bulb.name(), "H6008_3322");
        assert!(bulb.http_device_info.is_none());
        assert!(bulb.supports_rgb());
        assert!(bulb.supports_brightness());
        assert!(bulb.get_color_temperature_range().is_some());

        k9::assert_equal!(state.devices().await.len(), 3);
    }

    #[tokio::test]
    async fn snapshot_does_not_override_live_data() {
        let state = Arc::new(State::new());
        state
            .device_mut("H6072", LAMP)
            .await
            .set_http_device_info(http_device(
                "H6072",
                LAMP,
                "Live Name",
                "devices.types.light",
            ));
        apply_snapshot_devices(
            &state,
            devices_from_snapshot(&snapshot(), true, true, false),
        )
        .await;
        let lamp = state.device_by_id(LAMP).await.unwrap();
        k9::assert_equal!(lamp.name(), "Live Name");
        k9::assert_equal!(lamp.room_name(), Some("Lounge"));
    }
}
