// SPDX-FileCopyrightText: 2026-Present Nils Andreas Svee mailto:contact@lochnair.net (github @Lochnair)
//
// SPDX-License-Identifier: MPL-2.0

//! Live instance state published over configured status transports (ubus on
//! OpenWrt and/or JSON-RPC over a Unix domain socket). `status` is the current
//! snapshot, `history` the last ten minutes of each direction, and `reflectors`
//! the probe results of each reflector.

#[cfg(feature = "jsonrpc")]
mod rpc;
#[cfg(feature = "ubus")]
mod ubus;

use std::{
    collections::{BTreeMap, HashMap, VecDeque},
    future::Future,
    sync::{Arc, Mutex},
    time::{Duration, Instant},
};

use anyhow::Context;
use serde::Serialize;
use tokio::{
    sync::{broadcast, broadcast::error::RecvError, watch},
    time,
};

use crate::{
    VERSION,
    error::ChannelClosed,
    measurement::{
        model::{
            MeasurementEvent, MeasurementOutcome, MeasurementRole, MeasurementTarget, OneWayStatus,
        },
        plan::AppliedState,
    },
    runtime::{DelayReports, Direction, Runtime, TrafficRates},
    settings::StatusSettings,
};

/// One history slot per this long...
const HISTORY_INTERVAL: Duration = Duration::from_secs(2);
/// ...for ten minutes.
const HISTORY_SLOTS: usize = 300;
/// Reflector figures cover this many of the latest probes.
const REFLECTOR_PROBES: usize = 20;

pub(crate) struct Status {
    #[cfg(feature = "ubus")]
    ubus: Option<ubus::UbusServer>,
    #[cfg(feature = "jsonrpc")]
    rpc: Option<rpc::RpcServer>,
    sampler: Sampler,
}

pub(super) struct State {
    runtime: Arc<Runtime>,
    applied: watch::Receiver<AppliedState>,
    recorded: Arc<Mutex<Recorded>>,
    instance: String,
    law: &'static str,
    dry_run: bool,
    started: Instant,
}

#[derive(Clone, Copy)]
pub(super) enum Method {
    Status,
    History,
    Reflectors,
}

impl Method {
    pub(super) const ALL: &'static [Self] = &[Self::Status, Self::History, Self::Reflectors];

    pub(super) const fn name(self) -> &'static str {
        match self {
            Self::Status => "status",
            Self::History => "history",
            Self::Reflectors => "reflectors",
        }
    }
}

#[derive(Clone, Serialize)]
#[serde(untagged)]
pub(super) enum Reply {
    Status(StatusSnapshot),
    History(HistorySnapshot),
    Reflectors(ReflectorsSnapshot),
}

#[derive(Clone, Serialize)]
pub(super) struct StatusSnapshot {
    pub(super) version: &'static str,
    pub(super) instance: String,
    pub(super) law: &'static str,
    pub(super) dry_run: bool,
    pub(super) uptime: i64,
    pub(super) healthy: bool,
    #[serde(skip_serializing_if = "BTreeMap::is_empty")]
    pub(super) link_issues: BTreeMap<String, &'static str>,
    pub(super) reflectors: i32,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(super) download: Option<DirectionStatus>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(super) upload: Option<DirectionStatus>,
}

#[derive(Clone, Serialize)]
pub(super) struct DirectionStatus {
    pub(super) interface: String,
    pub(super) base_kbps: i64,
    pub(super) min_kbps: i64,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(super) max_kbps: Option<i64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(super) rate_kbps: Option<i64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(super) traffic_kbps: Option<i64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(super) delay_us: Option<i64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(super) delay_threshold_us: Option<i64>,
}

#[derive(Clone, Serialize)]
pub(super) struct HistorySnapshot {
    pub(super) interval: i32,
    pub(super) window: i32,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(super) download: Option<DirectionHistorySnapshot>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(super) upload: Option<DirectionHistorySnapshot>,
}

#[derive(Clone, Serialize)]
pub(super) struct DirectionHistorySnapshot {
    pub(super) rate_kbps: Vec<Option<i32>>,
    pub(super) traffic_kbps: Vec<Option<i32>>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(super) delay_us: Option<Vec<Option<i32>>>,
}

#[derive(Clone, Serialize)]
pub(super) struct ReflectorsSnapshot {
    pub(super) reflectors: Vec<ReflectorSnapshot>,
}

#[derive(Clone, Serialize)]
pub(super) struct ReflectorSnapshot {
    pub(super) reflector: String,
    pub(super) protocol: &'static str,
    pub(super) role: &'static str,
    pub(super) ready: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(super) probes: Option<i32>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(super) loss_pct: Option<i32>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(super) rtt_us: Option<i64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(super) rtt_avg_us: Option<i64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(super) rtt_min_us: Option<i64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(super) jitter_us: Option<i64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(super) last_reply_ms: Option<i64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(super) one_way: Option<&'static str>,
}

impl Status {
    /// Initializes any enabled status transports, or returns `Ok(None)` when
    /// none are active so the sampler does not run unnecessarily.
    pub(crate) fn new(
        runtime: Arc<Runtime>,
        applied: watch::Receiver<AppliedState>,
        measurements: broadcast::Receiver<MeasurementEvent>,
        instance: &str,
        law: &'static str,
        dry_run: bool,
        #[cfg_attr(not(feature = "jsonrpc"), allow(unused_variables))] settings: &StatusSettings,
    ) -> anyhow::Result<Option<Self>> {
        #[cfg(feature = "ubus")]
        let want_ubus = ubus::available();
        #[cfg(not(feature = "ubus"))]
        let want_ubus = false;

        #[cfg(feature = "jsonrpc")]
        let want_rpc = settings.enabled;
        #[cfg(not(feature = "jsonrpc"))]
        let want_rpc = false;

        if !want_ubus && !want_rpc {
            return Ok(None);
        }

        let recorded = Arc::new(Mutex::new(Recorded::new(&runtime)));
        let sampler = Sampler {
            runtime: Arc::clone(&runtime),
            applied: applied.clone(),
            measurements,
            recorded: Arc::clone(&recorded),
        };
        let state = Arc::new(State {
            runtime,
            applied,
            recorded,
            instance: instance.to_owned(),
            law,
            dry_run,
            started: Instant::now(),
        });

        #[cfg(feature = "ubus")]
        let ubus = want_ubus.then(|| ubus::UbusServer::new(Arc::clone(&state), instance));

        #[cfg(feature = "jsonrpc")]
        let rpc = if want_rpc {
            let path = settings.socket_path(instance);
            Some(rpc::RpcServer::new(Arc::clone(&state), path)?)
        } else {
            None
        };

        Ok(Some(Self {
            #[cfg(feature = "ubus")]
            ubus,
            #[cfg(feature = "jsonrpc")]
            rpc,
            sampler,
        }))
    }

    pub(crate) async fn run(self) -> anyhow::Result<()> {
        #[cfg(feature = "ubus")]
        let ubus = run_optional(self.ubus.map(ubus::UbusServer::run));
        #[cfg(not(feature = "ubus"))]
        let ubus = std::future::pending::<anyhow::Result<()>>();

        #[cfg(feature = "jsonrpc")]
        let rpc = run_optional(self.rpc.map(rpc::RpcServer::run));
        #[cfg(not(feature = "jsonrpc"))]
        let rpc = std::future::pending::<anyhow::Result<()>>();

        tokio::select! {
            result = ubus => result,
            result = rpc => result,
            result = self.sampler.run() => result,
        }
    }
}

async fn run_optional<F>(server: Option<F>) -> anyhow::Result<()>
where
    F: Future<Output = anyhow::Result<()>>,
{
    match server {
        Some(fut) => fut.await,
        None => std::future::pending().await,
    }
}

impl State {
    fn recorded(&self) -> std::sync::MutexGuard<'_, Recorded> {
        // The data stays consistent slot by slot, so a panic elsewhere
        // doesn't make it unreadable.
        self.recorded
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }

    pub(super) fn call(&self, method: Method) -> Reply {
        match method {
            Method::Status => Reply::Status(self.status()),
            Method::History => Reply::History(self.history()),
            Method::Reflectors => Reply::Reflectors(self.reflectors()),
        }
    }

    fn status(&self) -> StatusSnapshot {
        let traffic = self.runtime.traffic();
        let health = self.runtime.current_link_health();
        let reflectors = self.applied.borrow().active_targets().len();
        let direction_status = |direction| {
            let shaper = self.runtime.shaper(direction)?;
            let load = traffic.map(|t| match direction {
                Direction::Download => t.rx_kbps,
                Direction::Upload => t.tx_kbps,
            });
            let delay = shaper.delay().latest;
            Some(DirectionStatus {
                interface: shaper.interface().to_owned(),
                base_kbps: kbps(shaper.base_kbps),
                min_kbps: kbps(shaper.min_kbps),
                max_kbps: shaper.max_kbps.map(kbps),
                rate_kbps: shaper.rate_kbps().map(kbps),
                traffic_kbps: load.map(kbps),
                delay_us: delay.map(|d| us(d.delay_ms)),
                delay_threshold_us: delay.and_then(|d| d.threshold_ms.map(us)),
            })
        };
        let healthy = health.is_healthy();
        let link_issues = health
            .issues
            .into_iter()
            .map(|(interface, issue)| (interface, issue.as_str()))
            .collect();
        StatusSnapshot {
            version: VERSION,
            instance: self.instance.clone(),
            law: self.law,
            dry_run: self.dry_run,
            uptime: i64::try_from(self.started.elapsed().as_secs()).unwrap_or(i64::MAX),
            healthy,
            link_issues,
            reflectors: i32::try_from(reflectors).unwrap_or(i32::MAX),
            download: direction_status(Direction::Download),
            upload: direction_status(Direction::Upload),
        }
    }

    fn history(&self) -> HistorySnapshot {
        let recorded = self.recorded();
        let interval = i32::try_from(HISTORY_INTERVAL.as_secs()).unwrap_or(i32::MAX);
        let window = i32::try_from(HISTORY_SLOTS).map_or(i32::MAX, |n| n.saturating_mul(interval));
        HistorySnapshot {
            interval,
            window,
            download: recorded.download.as_ref().map(DirectionHistory::snapshot),
            upload: recorded.upload.as_ref().map(DirectionHistory::snapshot),
        }
    }

    fn reflectors(&self) -> ReflectorsSnapshot {
        let applied = self.applied.borrow();
        let recorded = self.recorded();
        let now = Instant::now();
        // Active reflectors first, each group in the manager's order.
        let mut targets: Vec<_> = applied.targets.iter().collect();
        targets.sort_by_key(|t| t.assignment.role != MeasurementRole::Active);
        let reflectors = targets
            .into_iter()
            .map(|target| {
                let assignment = &target.assignment;
                let role = match assignment.role {
                    MeasurementRole::Active => "active",
                    MeasurementRole::Candidate => "candidate",
                };
                let mut entry = ReflectorSnapshot {
                    reflector: assignment.target.name(),
                    protocol: assignment.target.protocol_name(),
                    role,
                    ready: target.ready,
                    probes: None,
                    loss_pct: None,
                    rtt_us: None,
                    rtt_avg_us: None,
                    rtt_min_us: None,
                    jitter_us: None,
                    last_reply_ms: None,
                    one_way: None,
                };
                if let Some(probes) = recorded.reflectors.get(&assignment.target) {
                    probes.describe(&mut entry, now);
                }
                entry
            })
            .collect();
        ReflectorsSnapshot { reflectors }
    }
}

/// What the sampler has recorded, read by the status handlers.
struct Recorded {
    download: Option<DirectionHistory>,
    upload: Option<DirectionHistory>,
    reflectors: HashMap<MeasurementTarget, Probes>,
}

impl Recorded {
    fn new(runtime: &Runtime) -> Self {
        let history = |direction| {
            runtime
                .shaper(direction)
                .map(|_| DirectionHistory::default())
        };
        Self {
            download: history(Direction::Download),
            upload: history(Direction::Upload),
            reflectors: HashMap::new(),
        }
    }

    fn direction(&mut self, direction: Direction) -> Option<&mut DirectionHistory> {
        match direction {
            Direction::Download => self.download.as_mut(),
            Direction::Upload => self.upload.as_mut(),
        }
    }
}

#[derive(Clone, Copy)]
struct Slot {
    /// The rate at the end of the slot.
    rate_kbps: Option<f64>,
    /// The means of the slot's samples and reports.
    traffic_kbps: Option<f64>,
    delay_ms: Option<f64>,
}

#[derive(Default)]
struct DirectionHistory {
    slots: VecDeque<Slot>,
    traffic: Mean,
    /// The law's delay reports when the last slot closed. Without any the
    /// history leaves `delay_us` out rather than sending nulls.
    delay: DelayReports,
}

impl DirectionHistory {
    fn close_slot(&mut self, rate_kbps: Option<f64>, delay: DelayReports) {
        if self.slots.len() == HISTORY_SLOTS {
            self.slots.pop_front();
        }
        // The mean of every report made during the slot.
        let reports = delay.count - self.delay.count;
        let delay_ms =
            (reports > 0).then_some((delay.total_ms - self.delay.total_ms) / reports as f64);
        self.delay = delay;
        self.slots.push_back(Slot {
            rate_kbps,
            traffic_kbps: self.traffic.take(),
            delay_ms,
        });
    }

    /// Oldest first, `None` (`null`) where a slot has no value.
    fn snapshot(&self) -> DirectionHistorySnapshot {
        DirectionHistorySnapshot {
            rate_kbps: self.slots.iter().map(|s| s.rate_kbps.map(kbps32)).collect(),
            traffic_kbps: self
                .slots
                .iter()
                .map(|s| s.traffic_kbps.map(kbps32))
                .collect(),
            delay_us: (self.delay.count > 0)
                .then(|| self.slots.iter().map(|s| s.delay_ms.map(us32)).collect()),
        }
    }
}

#[derive(Default)]
struct Mean {
    sum: f64,
    count: u32,
}

impl Mean {
    fn add(&mut self, value: f64) {
        self.sum += value;
        self.count += 1;
    }

    fn take(&mut self) -> Option<f64> {
        let mean = (self.count > 0).then(|| self.sum / f64::from(self.count));
        *self = Self::default();
        mean
    }
}

/// The latest probes of one reflector.
#[derive(Default)]
struct Probes {
    /// RTT in milliseconds, `None` for a loss.
    results: VecDeque<Option<f64>>,
    last_reply: Option<Instant>,
    one_way: Option<&'static str>,
}

impl Probes {
    fn record(&mut self, event: &MeasurementEvent) {
        if self.results.len() == REFLECTOR_PROBES {
            self.results.pop_front();
        }
        let rtt = event.rtt_ms();
        self.results.push_back(rtt);
        if let MeasurementOutcome::Reply { one_way, .. } = event.outcome {
            self.last_reply = Some(event.completed_at);
            self.one_way = one_way.map(|o| match o.status {
                OneWayStatus::Usable => "usable",
                OneWayStatus::ReferenceChanged => "reference_changed",
                OneWayStatus::Unusable(rejection) => rejection.reason(),
            });
        }
    }

    fn describe(&self, entry: &mut ReflectorSnapshot, now: Instant) {
        let rtts: Vec<f64> = self.results.iter().flatten().copied().collect();
        let probes = self.results.len();
        entry.probes = Some(i32::try_from(probes).unwrap_or(i32::MAX));
        if probes > 0 {
            let lost = probes - rtts.len();
            entry.loss_pct = Some((100 * lost / probes) as i32);
        }
        if let Some(Some(last)) = self.results.back() {
            entry.rtt_us = Some(us(*last));
        }
        if !rtts.is_empty() {
            let mean = rtts.iter().sum::<f64>() / rtts.len() as f64;
            let min = rtts.iter().copied().fold(f64::INFINITY, f64::min);
            // Mean difference between consecutive replies, as RFC 3550 jitter
            // without the smoothing.
            let jitter = if rtts.len() > 1 {
                rtts.windows(2).map(|w| (w[1] - w[0]).abs()).sum::<f64>() / (rtts.len() - 1) as f64
            } else {
                0.0
            };
            entry.rtt_avg_us = Some(us(mean));
            entry.rtt_min_us = Some(us(min));
            entry.jitter_us = Some(us(jitter));
        }
        if let Some(at) = self.last_reply {
            let age = now.saturating_duration_since(at).as_millis();
            entry.last_reply_ms = Some(i64::try_from(age).unwrap_or(i64::MAX));
        }
        entry.one_way = self.one_way;
    }
}

/// Records history and reflector results while any status transport is up.
struct Sampler {
    runtime: Arc<Runtime>,
    applied: watch::Receiver<AppliedState>,
    measurements: broadcast::Receiver<MeasurementEvent>,
    recorded: Arc<Mutex<Recorded>>,
}

impl Sampler {
    async fn run(mut self) -> anyhow::Result<()> {
        let mut traffic = self.runtime.traffic_updates();
        let mut ticker =
            time::interval_at(time::Instant::now() + HISTORY_INTERVAL, HISTORY_INTERVAL);
        ticker.set_missed_tick_behavior(time::MissedTickBehavior::Delay);

        loop {
            tokio::select! {
                _ = ticker.tick() => self.close_slots(),
                changed = traffic.changed() => {
                    changed.context("Traffic channel closed")?;
                    let sample: Option<TrafficRates> = *traffic.borrow_and_update();
                    if let Some(sample) = sample {
                        self.add_traffic(sample);
                    }
                }
                event = self.measurements.recv() => match event {
                    Ok(event) => self.lock().reflectors.entry(event.target.clone()).or_default().record(&event),
                    // Lost results only thin the reflector figures.
                    Err(RecvError::Lagged(_)) => {}
                    Err(RecvError::Closed) => {
                        return Err(ChannelClosed).context("Measurement channel closed");
                    }
                },
            }
        }
    }

    fn lock(&self) -> std::sync::MutexGuard<'_, Recorded> {
        self.recorded
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }

    fn close_slots(&self) {
        let applied = self.applied.borrow();
        let mut recorded = self.lock();
        for direction in [Direction::Download, Direction::Upload] {
            let Some(shaper) = self.runtime.shaper(direction) else {
                continue;
            };
            if let Some(history) = recorded.direction(direction) {
                history.close_slot(shaper.rate_kbps(), shaper.delay());
            }
        }
        // Forget reflectors the manager has dropped.
        recorded.reflectors.retain(|target, _| {
            applied
                .targets
                .iter()
                .any(|t| &t.assignment.target == target)
        });
    }

    fn add_traffic(&self, sample: TrafficRates) {
        let mut recorded = self.lock();
        for (direction, kbps) in [
            (Direction::Download, sample.rx_kbps),
            (Direction::Upload, sample.tx_kbps),
        ] {
            if let Some(history) = recorded.direction(direction) {
                history.traffic.add(kbps);
            }
        }
    }
}

/// Rates are whole kbit/s; `as` saturates and maps NaN to 0, so a bad value
/// cannot panic the handler.
fn kbps(rate: f64) -> i64 {
    rate.round() as i64
}

/// History rates go out as `INT32` to keep the reply small; that still
/// holds 2 Tbit/s.
fn kbps32(rate: f64) -> i32 {
    rate.round() as i32
}

/// Delays go out as whole microseconds: ubus prints doubles at full
/// precision, and OpenWrt's own objects stick to integers.
fn us(ms: f64) -> i64 {
    (ms * 1000.0).round() as i64
}

fn us32(ms: f64) -> i32 {
    (ms * 1000.0).round() as i32
}
