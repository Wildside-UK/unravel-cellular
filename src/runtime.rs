// SPDX-FileCopyrightText: 2026-Present Nils Andreas Svee mailto:contact@lochnair.net (github @Lochnair)
//
// SPDX-License-Identifier: MPL-2.0

use std::{
    collections::BTreeMap,
    sync::Arc,
    time::{Duration, Instant},
};

use anyhow::Context;
use log::{debug, error, info, warn};
use tokio::{
    sync::{Mutex, mpsc, watch},
    time,
};

use crate::{
    metrics::{Metric, MetricsSender},
    platform::{InterfaceIssue, InterfaceStats, LinkMonitorOps, LinkUpdate, Platform, PlatformOps},
    settings::Settings,
    time::{CLOCK_SAMPLE_INTERVAL, ClockStep, ClockTracker},
};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Direction {
    Download,
    Upload,
}

impl Direction {
    pub(crate) fn as_str(self) -> &'static str {
        match self {
            Direction::Download => "download",
            Direction::Upload => "upload",
        }
    }
}

pub(crate) struct Shaper {
    interface: String,

    pub(crate) base_kbps: f64,
    pub(crate) min_kbps: f64,
    pub(crate) max_kbps: Option<f64>,
    /// The largest packet on the wire, read from the interface and its CAKE
    /// qdisc at startup and refreshed on link recovery or shaper replacement.
    /// `None` where the platform can't tell.
    wire_packet_bytes: watch::Sender<Option<u32>>,
    /// The last rate set, simulated in dry run.
    rate: watch::Sender<Option<f64>>,
    /// The law's delay reports.
    delay: watch::Sender<DelayReports>,
}

/// What a law last saw as delay for one direction: milliseconds above its
/// baseline, and the threshold it reacts to, if it has a single one.
#[derive(Clone, Copy, Debug, PartialEq)]
pub(crate) struct DelaySignal {
    pub(crate) delay_ms: f64,
    pub(crate) threshold_ms: Option<f64>,
}

/// Every delay report a law has made for one direction. The running totals
/// let a reader that looks only now and then average all the reports since it
/// last looked, not just the ones it happened to see.
#[derive(Clone, Copy, Debug, Default, PartialEq)]
#[cfg_attr(
    not(all(any(feature = "ubus", feature = "jsonrpc"), unix)),
    allow(dead_code)
)]
pub(crate) struct DelayReports {
    pub(crate) latest: Option<DelaySignal>,
    pub(crate) total_ms: f64,
    pub(crate) count: u64,
}

impl Shaper {
    async fn new(
        platform: &Platform,
        direction: Direction,
        interface: &str,
        base_kbps: f64,
        min_kbps: f64,
        max_kbps: Option<f64>,
    ) -> Self {
        let wire_packet_bytes =
            platform
                .wire_packet_bytes(direction)
                .await
                .unwrap_or_else(|error| {
                    warn!("Couldn't read the wire packet size of {interface}: {error}");
                    None
                });
        Self {
            interface: interface.to_owned(),
            base_kbps,
            min_kbps,
            max_kbps,
            wire_packet_bytes: watch::channel(wire_packet_bytes).0,
            rate: watch::channel(None).0,
            delay: watch::channel(DelayReports::default()).0,
        }
    }

    /// The largest packet on the wire, if the platform could read it.
    #[cfg_attr(not(feature = "lua"), allow(dead_code))]
    pub(crate) fn wire_packet_bytes(&self) -> Option<u32> {
        *self.wire_packet_bytes.borrow()
    }

    #[cfg_attr(
        not(all(any(feature = "ubus", feature = "jsonrpc"), unix)),
        allow(dead_code)
    )]
    pub(crate) fn interface(&self) -> &str {
        &self.interface
    }

    /// The rate last set, simulated in dry run, if any has been.
    #[cfg_attr(
        not(all(any(feature = "ubus", feature = "jsonrpc"), unix)),
        allow(dead_code)
    )]
    pub(crate) fn rate_kbps(&self) -> Option<f64> {
        *self.rate.borrow()
    }

    /// The law's delay reports so far.
    #[cfg_attr(
        not(all(any(feature = "ubus", feature = "jsonrpc"), unix)),
        allow(dead_code)
    )]
    pub(crate) fn delay(&self) -> DelayReports {
        *self.delay.borrow()
    }
}

#[derive(Clone, Copy, Debug)]
pub struct TrafficRates {
    #[cfg_attr(not(feature = "lua"), allow(dead_code))]
    pub sampled_at: Instant,
    pub _generation: u16,
    pub rx_kbps: f64,
    pub tx_kbps: f64,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct LinkRecovery {
    pub(crate) id: u64,
    pub(crate) recreated: bool,
    pub(crate) shaper_reset: bool,
}

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub(crate) struct LinkHealth {
    pub(crate) issues: BTreeMap<String, InterfaceIssue>,
    pub(crate) last_recovery: Option<LinkRecovery>,
    /// Monotonically incremented whenever a recovery involves a recreated
    /// interface; never reset by later ordinary recoveries so coalesced
    /// watch updates cannot drop a socket-rebind obligation.
    pub(crate) recreation_id: u64,
}

impl LinkHealth {
    pub(crate) fn is_healthy(&self) -> bool {
        self.issues.is_empty()
    }
}

pub struct Runtime {
    platform: Arc<Platform>,
    link_monitor: Mutex<Option<<Platform as PlatformOps>::LinkMonitor>>,
    /// Serializes shaper rate updates with link health transitions so recovery
    /// or qdisc replacement cannot overwrite a concurrent rate update.
    shaper_lock: Mutex<()>,

    traffic_interface: String,
    sample_interval: Duration,
    traffic_tx: watch::Sender<Option<TrafficRates>>,
    clock_steps_tx: watch::Sender<Option<ClockStep>>,
    link_health_tx: watch::Sender<LinkHealth>,
    shaper_changes_tx: watch::Sender<u64>,

    download: Option<Shaper>,
    upload: Option<Shaper>,
    dry_run: bool,
    metrics: MetricsSender,
}

impl Runtime {
    pub(super) async fn new(
        platform: Arc<Platform>,
        settings: Settings,
        sample_interval: Duration,
        traffic_tx: watch::Sender<Option<TrafficRates>>,
        metrics: MetricsSender,
    ) -> anyhow::Result<Self> {
        let traffic_interface = settings
            .network
            .traffic_interface()
            .ok_or_else(|| anyhow::anyhow!("At least one shaping interface must be configured"))?
            .to_owned();
        let monitor = platform
            .open_link_monitor()
            .await
            .context("Opening link health monitor")?;
        let initial_issues = monitor.initial_issues();
        for (interface, issue) in &initial_issues {
            warn!("Starting paused: interface {interface} is {issue}");
            metrics.send(
                Metric::event("link_unhealthy", issue.as_str(), None).tag("interface", interface),
            );
        }
        let link_health_tx = watch::channel(LinkHealth {
            issues: initial_issues,
            last_recovery: None,
            recreation_id: 0,
        })
        .0;
        Ok(Runtime {
            link_monitor: Mutex::new(Some(monitor)),
            shaper_lock: Mutex::new(()),
            traffic_interface,
            sample_interval,
            traffic_tx,
            clock_steps_tx: watch::channel(None).0,
            link_health_tx,
            shaper_changes_tx: watch::channel(0).0,
            download: match settings.network.download_interface() {
                Some(interface) => Some(
                    Shaper::new(
                        &platform,
                        Direction::Download,
                        interface,
                        settings.network.download_base_kbits,
                        settings.network.download_min_kbits(),
                        settings.network.download_max_kbits(),
                    )
                    .await,
                ),
                None => None,
            },
            upload: match settings.network.upload_interface() {
                Some(interface) => Some(
                    Shaper::new(
                        &platform,
                        Direction::Upload,
                        interface,
                        settings.network.upload_base_kbits,
                        settings.network.upload_min_kbits(),
                        settings.network.upload_max_kbits(),
                    )
                    .await,
                ),
                None => None,
            },
            platform,
            metrics,
            dry_run: settings.dry_run,
        })
    }

    pub(super) async fn run(self: Arc<Self>) -> anyhow::Result<()> {
        let mut generation = 0u16;
        let mut clock = ClockTracker::default();
        clock.sample();
        let mut clock_ticker = time::interval(CLOCK_SAMPLE_INTERVAL);
        clock_ticker.set_missed_tick_behavior(time::MissedTickBehavior::Skip);

        let monitor = self.link_monitor.lock().await.take();
        let (link_tx, mut link_rx) = mpsc::channel(64);
        let monitor_fut = async move {
            match monitor {
                Some(monitor) => monitor.run(link_tx).await.map_err(anyhow::Error::from),
                None => std::future::pending().await,
            }
        };
        tokio::pin!(monitor_fut);

        let mut health_tracker =
            LinkHealthTracker::new(self.link_health_tx.borrow().issues.clone());
        let mut wire_refresh_pending = [false; 2];

        let mut previous = if self.link_health_tx.borrow().is_healthy() {
            self.platform
                .read_stats(&self.traffic_interface)
                .await
                .ok()
                .map(|stats| (Instant::now(), stats))
        } else {
            None
        };

        let mut ticker = time::interval_at(
            time::Instant::now() + self.sample_interval,
            self.sample_interval,
        );

        ticker.set_missed_tick_behavior(time::MissedTickBehavior::Delay);

        loop {
            tokio::select! {
                biased;
                result = &mut monitor_fut => {
                    result.context("Link health monitor failed")?;
                    anyhow::bail!("Link health monitor exited unexpectedly");
                }
                Some(update) = link_rx.recv() => {
                    self.handle_link_update(
                        &mut health_tracker,
                        update,
                        &mut previous,
                        &mut generation,
                        &mut wire_refresh_pending,
                    )
                    .await?;
                }
                _ = clock_ticker.tick() => {
                    if let Some(step) = clock.sample() {
                        warn!("Local clock stepped by {:.3} seconds", step.delta_secs);
                        self.clock_steps_tx.send_replace(Some(step));
                    }
                }
                _ = ticker.tick() => {
                    self.sample_traffic(&mut previous, &mut generation, &mut wire_refresh_pending)
                        .await;
                }
            }
        }
    }

    async fn handle_link_update(
        &self,
        tracker: &mut LinkHealthTracker,
        update: LinkUpdate,
        previous: &mut Option<(Instant, InterfaceStats)>,
        generation: &mut u16,
        wire_refresh_pending: &mut [bool; 2],
    ) -> anyhow::Result<()> {
        match tracker.apply(update) {
            LinkTransition::Unhealthy { interface, issue } => {
                if previous.take().is_some() {
                    *generation = generation.wrapping_add(1);
                }
                self.traffic_tx.send_replace(None);
                {
                    let _shaper_guard = self.shaper_lock.lock().await;
                    self.link_health_tx.send_replace(tracker.health.clone());
                }
                warn!(
                    "Interface {interface} unhealthy ({issue}); pausing shaping and measurements"
                );
                self.metrics.send(
                    Metric::event("link_unhealthy", issue.as_str(), None)
                        .tag("interface", &interface),
                );
            }
            LinkTransition::Recovered { recovery } => {
                if previous.take().is_some() {
                    *generation = generation.wrapping_add(1);
                }
                self.traffic_tx.send_replace(None);
                info!("All monitored interfaces healthy; resuming");
                {
                    let _shaper_guard = self.shaper_lock.lock().await;
                    let mut wire_changed = false;
                    for direction in [Direction::Download, Direction::Upload] {
                        let Some(shaper) = self.shaper(direction) else {
                            continue;
                        };
                        let pending = &mut wire_refresh_pending[direction_index(direction)];
                        match self
                            .refresh_wire_packet_bytes(direction, shaper, true)
                            .await
                        {
                            WireRefresh::Changed => {
                                *pending = false;
                                wire_changed = true;
                            }
                            WireRefresh::Unchanged => *pending = false,
                            WireRefresh::Failed => *pending = true,
                        }
                        if self.dry_run {
                            continue;
                        }
                        let Some(rate) = shaper.rate_kbps() else {
                            continue;
                        };
                        if recovery.shaper_reset || recovery.recreated {
                            info!(
                                "Re-applying {direction:?} shaper rate after recovery: {rate:.0} kbps"
                            );
                        }
                        self.apply_platform_rate(direction, shaper, rate).await?;
                    }
                    self.link_health_tx.send_replace(tracker.health.clone());
                    if recovery.shaper_reset || recovery.recreated || wire_changed {
                        self.shaper_changes_tx
                            .send_modify(|revision| *revision = revision.wrapping_add(1));
                    }
                }
                self.metrics.send(Metric::event("link_recovered", "", None));
            }
            LinkTransition::ShaperReplaced { interface } => {
                warn!("Shaper on {interface} was replaced");
                self.metrics
                    .send(Metric::event("shaper_replaced", "", None).tag("interface", &interface));
                let _shaper_guard = self.shaper_lock.lock().await;
                let mut matched = false;
                for direction in [Direction::Download, Direction::Upload] {
                    let Some(shaper) = self.shaper(direction) else {
                        continue;
                    };
                    if shaper.interface != interface {
                        continue;
                    }
                    matched = true;
                    let pending = &mut wire_refresh_pending[direction_index(direction)];
                    match self
                        .refresh_wire_packet_bytes(direction, shaper, true)
                        .await
                    {
                        WireRefresh::Changed | WireRefresh::Unchanged => *pending = false,
                        WireRefresh::Failed => *pending = true,
                    }
                    if self.dry_run {
                        continue;
                    }
                    if let Some(rate) = shaper.rate_kbps() {
                        info!(
                            "Re-applying {direction:?} shaper rate on replaced shaper: {rate:.0} kbps"
                        );
                        self.apply_platform_rate(direction, shaper, rate).await?;
                    }
                }
                if matched {
                    self.shaper_changes_tx
                        .send_modify(|revision| *revision = revision.wrapping_add(1));
                }
            }
            LinkTransition::IssuesUpdated => {
                self.link_health_tx.send_replace(tracker.health.clone());
            }
            LinkTransition::NoChange => {}
        }
        Ok(())
    }

    pub(crate) fn clock_steps(&self) -> watch::Receiver<Option<ClockStep>> {
        let mut receiver = self.clock_steps_tx.subscribe();
        // A late subscriber must also handle an already-detected discontinuity.
        if receiver.borrow().is_some() {
            receiver.mark_changed();
        }
        receiver
    }

    pub(crate) fn link_health(&self) -> watch::Receiver<LinkHealth> {
        self.link_health_tx.subscribe()
    }

    #[cfg_attr(not(feature = "lua"), allow(dead_code))]
    pub(crate) fn shaper_changes(&self) -> watch::Receiver<u64> {
        let mut receiver = self.shaper_changes_tx.subscribe();
        if *receiver.borrow() > 0 {
            receiver.mark_changed();
        }
        receiver
    }

    #[cfg_attr(
        not(all(unix, any(feature = "ubus", feature = "jsonrpc"))),
        allow(dead_code)
    )]
    pub(crate) fn current_link_health(&self) -> LinkHealth {
        self.link_health_tx.borrow().clone()
    }

    pub async fn restore_shaper(&self) -> anyhow::Result<()> {
        let mut failures = Vec::new();
        for direction in [Direction::Download, Direction::Upload] {
            let Some(shaper) = self.shaper(direction) else {
                continue;
            };
            match self
                .platform
                .set_rate(direction, shaper.base_kbps.round() as u64, self.dry_run)
                .await
            {
                Ok(()) => {
                    shaper.rate.send_replace(Some(shaper.base_kbps));
                    self.metrics.send(Metric::rate(direction, shaper.base_kbps));
                }
                Err(err) if Platform::is_transient_shaper_error(&err) => {
                    info!("Skipping {direction:?} shaper restore: {err}");
                }
                #[allow(unreachable_code)]
                Err(err) => {
                    error!("Unable to restore shaper for {direction:?}: {err:?}");
                    failures.push(format!("{direction:?}: {err:#}"));
                }
            }
        }

        anyhow::ensure!(failures.is_empty(), "{}", failures.join("; "));
        Ok(())
    }

    async fn sample_traffic(
        &self,
        previous: &mut Option<(Instant, InterfaceStats)>,
        generation: &mut u16,
        wire_refresh_pending: &mut [bool; 2],
    ) {
        if !self.link_health_tx.borrow().is_healthy() {
            if previous.take().is_some() {
                *generation = generation.wrapping_add(1);
            }
            self.traffic_tx.send_replace(None);
            return;
        }

        if wire_refresh_pending.iter().any(|&pending| pending) {
            let _shaper_guard = self.shaper_lock.lock().await;
            if self.link_health_tx.borrow().is_healthy() {
                let mut wire_changed = false;
                for direction in [Direction::Download, Direction::Upload] {
                    let pending = &mut wire_refresh_pending[direction_index(direction)];
                    if !*pending {
                        continue;
                    }
                    let Some(shaper) = self.shaper(direction) else {
                        *pending = false;
                        continue;
                    };
                    match self
                        .refresh_wire_packet_bytes(direction, shaper, false)
                        .await
                    {
                        WireRefresh::Changed => {
                            *pending = false;
                            wire_changed = true;
                        }
                        WireRefresh::Unchanged => *pending = false,
                        WireRefresh::Failed => {}
                    }
                }
                if wire_changed {
                    self.shaper_changes_tx
                        .send_modify(|revision| *revision = revision.wrapping_add(1));
                }
            }
        }

        let stats = match self.platform.read_stats(&self.traffic_interface).await {
            Ok(stats) => stats,
            Err(err) => {
                log::warn!("Failed to read interface statistics: {err}");

                if previous.take().is_some() {
                    *generation = generation.wrapping_add(1);
                }

                self.traffic_tx.send_replace(None);
                return;
            }
        };

        let now = Instant::now();

        let Some((last_at, last_stats)) = previous.replace((now, stats)) else {
            self.traffic_tx.send_replace(None);
            return;
        };

        if stats.rx_bytes < last_stats.rx_bytes || stats.tx_bytes < last_stats.tx_bytes {
            *generation = generation.wrapping_add(1);
            self.traffic_tx.send_replace(None);
            return;
        }

        let elapsed = now.duration_since(last_at).as_secs_f64();

        if elapsed <= 0.0 {
            self.traffic_tx.send_replace(None);
            return;
        }

        const KBITS_PER_BYTE: f64 = 8.0 / 1_000.0;

        let rates = TrafficRates {
            sampled_at: now,
            _generation: *generation,
            rx_kbps: (stats.rx_bytes - last_stats.rx_bytes) as f64 * KBITS_PER_BYTE / elapsed,
            tx_kbps: (stats.tx_bytes - last_stats.tx_bytes) as f64 * KBITS_PER_BYTE / elapsed,
        };

        self.traffic_tx.send_replace(Some(rates));

        for (direction, traffic_kbps) in [
            (Direction::Download, rates.rx_kbps),
            (Direction::Upload, rates.tx_kbps),
        ] {
            self.metrics.send(Metric::traffic(direction, traffic_kbps));
        }
    }

    /// The latest traffic sample, if the last one succeeded.
    #[cfg_attr(
        not(all(any(feature = "ubus", feature = "jsonrpc"), unix)),
        allow(dead_code)
    )]
    pub(crate) fn traffic(&self) -> Option<TrafficRates> {
        *self.traffic_tx.borrow()
    }

    /// Every traffic sample, `None` after a failed one.
    #[cfg_attr(
        not(all(any(feature = "ubus", feature = "jsonrpc"), unix)),
        allow(dead_code)
    )]
    pub(crate) fn traffic_updates(&self) -> watch::Receiver<Option<TrafficRates>> {
        self.traffic_tx.subscribe()
    }

    pub(crate) fn shaper(&self, direction: Direction) -> Option<&Shaper> {
        match direction {
            Direction::Download => self.download.as_ref(),
            Direction::Upload => self.upload.as_ref(),
        }
    }

    /// Publishes the law's delay signal for `direction`. Only status readers
    /// see it; it changes nothing about shaping.
    pub(crate) fn report_delay(
        &self,
        direction: Direction,
        delay_ms: f64,
        threshold_ms: Option<f64>,
    ) -> anyhow::Result<()> {
        let shaper = self
            .shaper(direction)
            .ok_or_else(|| anyhow::anyhow!("No shaper configured for {direction:?}"))?;
        anyhow::ensure!(delay_ms.is_finite(), "Invalid delay: {delay_ms}");
        anyhow::ensure!(
            threshold_ms.is_none_or(f64::is_finite),
            "Invalid delay threshold: {threshold_ms:?}"
        );
        shaper.delay.send_modify(|reports| {
            reports.latest = Some(DelaySignal {
                delay_ms,
                threshold_ms,
            });
            reports.total_ms += delay_ms;
            reports.count += 1;
        });
        Ok(())
    }

    pub(super) async fn set_rate(
        &self,
        direction: Direction,
        rate_kbps: f64,
    ) -> anyhow::Result<()> {
        let shaper = self
            .shaper(direction)
            .ok_or_else(|| anyhow::anyhow!("No shaper configured for {direction:?}"))?;

        anyhow::ensure!(
            rate_kbps.is_finite() && rate_kbps >= 0.0,
            "Invalid requested shaper rate: {rate_kbps}"
        );

        let mut rate_kbps = rate_kbps;
        if let Some(max_kbps) = shaper.max_kbps
            && rate_kbps > max_kbps
        {
            warn!(
                "Law requested {direction:?} rate above configured maximum: \
                 {rate_kbps} > {max_kbps} kbps, using the maximum"
            );
            rate_kbps = max_kbps;
        }

        if rate_kbps < shaper.min_kbps {
            warn!(
                "Law requested {direction:?} rate below configured minimum: \
                 {rate_kbps} < {} kbps",
                shaper.min_kbps
            );
        }

        let _shaper_guard = self.shaper_lock.lock().await;

        if !self.link_health_tx.borrow().is_healthy() {
            debug!(
                "Deferring {direction:?} rate update ({rate_kbps:.0} kbps) while link is unhealthy"
            );
            shaper.rate.send_replace(Some(rate_kbps));
            return Ok(());
        }

        self.apply_platform_rate(direction, shaper, rate_kbps).await
    }

    async fn refresh_wire_packet_bytes(
        &self,
        direction: Direction,
        shaper: &Shaper,
        warn_on_error: bool,
    ) -> WireRefresh {
        match self.platform.wire_packet_bytes(direction).await {
            Ok(bytes) => {
                let previous = shaper.wire_packet_bytes.send_replace(bytes);
                if previous != bytes {
                    debug!(
                        "Refreshed {direction:?} wire packet size on {}: {previous:?} -> {bytes:?}",
                        shaper.interface
                    );
                    return WireRefresh::Changed;
                }
                WireRefresh::Unchanged
            }
            Err(error) => {
                if warn_on_error {
                    warn!(
                        "Couldn't refresh the wire packet size of {}: {error}",
                        shaper.interface
                    );
                } else {
                    debug!(
                        "Retrying wire packet size refresh of {} failed: {error}",
                        shaper.interface
                    );
                }
                WireRefresh::Failed
            }
        }
    }

    async fn apply_platform_rate(
        &self,
        direction: Direction,
        shaper: &Shaper,
        rate_kbps: f64,
    ) -> anyhow::Result<()> {
        match self
            .platform
            .set_rate(direction, rate_kbps.round() as u64, self.dry_run)
            .await
        {
            Ok(()) => {}
            Err(err) if Platform::is_transient_shaper_error(&err) => {
                warn!("Skipping {direction:?} rate update: {err}");
                shaper.rate.send_replace(Some(rate_kbps));
                return Ok(());
            }
            #[allow(unreachable_code)]
            Err(err) => return Err(err.into()),
        }
        shaper.rate.send_replace(Some(rate_kbps));
        self.metrics.send(Metric::rate(direction, rate_kbps));

        Ok(())
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum WireRefresh {
    Changed,
    Unchanged,
    Failed,
}

fn direction_index(direction: Direction) -> usize {
    match direction {
        Direction::Download => 0,
        Direction::Upload => 1,
    }
}

#[derive(Debug, PartialEq, Eq)]
enum LinkTransition {
    Unhealthy {
        interface: String,
        issue: InterfaceIssue,
    },
    /// One interface cleared its issue while at least one other interface
    /// remains unhealthy; publish the updated `issues` map without resuming.
    IssuesUpdated,
    Recovered {
        recovery: LinkRecovery,
    },
    ShaperReplaced {
        interface: String,
    },
    NoChange,
}

struct LinkHealthTracker {
    health: LinkHealth,
    next_recovery_id: u64,
    outage_recreated: bool,
    outage_shaper_reset: bool,
}

impl LinkHealthTracker {
    fn new(initial_issues: BTreeMap<String, InterfaceIssue>) -> Self {
        let outage_shaper_reset = initial_issues
            .values()
            .any(|issue| matches!(issue, InterfaceIssue::Missing | InterfaceIssue::NoShaper));
        Self {
            health: LinkHealth {
                issues: initial_issues,
                last_recovery: None,
                recreation_id: 0,
            },
            next_recovery_id: 0,
            outage_recreated: false,
            outage_shaper_reset,
        }
    }

    fn apply(&mut self, update: LinkUpdate) -> LinkTransition {
        let was_healthy = self.health.is_healthy();
        self.outage_recreated |= update.recreated;
        if matches!(
            update.issue,
            Some(InterfaceIssue::Missing | InterfaceIssue::NoShaper)
        ) || update.shaper_replaced
        {
            self.outage_shaper_reset = true;
        }

        if let Some(issue) = update.issue {
            let prev = self.health.issues.insert(update.interface.clone(), issue);
            return if prev != Some(issue) {
                LinkTransition::Unhealthy {
                    interface: update.interface,
                    issue,
                }
            } else {
                LinkTransition::NoChange
            };
        }

        let removed = self.health.issues.remove(&update.interface).is_some();
        if !self.health.is_healthy() {
            return if removed {
                LinkTransition::IssuesUpdated
            } else {
                LinkTransition::NoChange
            };
        }

        if !was_healthy {
            self.next_recovery_id += 1;
            let recreated = std::mem::take(&mut self.outage_recreated);
            if recreated {
                self.health.recreation_id += 1;
            }
            let recovery = LinkRecovery {
                id: self.next_recovery_id,
                recreated,
                shaper_reset: std::mem::take(&mut self.outage_shaper_reset),
            };
            self.health.last_recovery = Some(recovery);
            return LinkTransition::Recovered { recovery };
        }

        let recreated = std::mem::take(&mut self.outage_recreated);
        let shaper_reset = std::mem::take(&mut self.outage_shaper_reset);
        if recreated || update.resynced {
            self.next_recovery_id += 1;
            if recreated {
                self.health.recreation_id += 1;
            }
            let recovery = LinkRecovery {
                id: self.next_recovery_id,
                recreated,
                shaper_reset: shaper_reset || update.shaper_replaced,
            };
            self.health.last_recovery = Some(recovery);
            return LinkTransition::Recovered { recovery };
        }

        if update.shaper_replaced {
            return LinkTransition::ShaperReplaced {
                interface: update.interface,
            };
        }

        LinkTransition::NoChange
    }
}
