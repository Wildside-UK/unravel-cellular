// SPDX-FileCopyrightText: 2026-Present Nils Andreas Svee mailto:contact@lochnair.net (github @Lochnair)
//
// SPDX-License-Identifier: MPL-2.0

use std::sync::Arc;

use super::LawStore;
use crate::{
    measurement::{model::MeasurementEvent, plan::AppliedState},
    metrics::MetricsSender,
    runtime::{Direction, LinkHealth, Runtime, Shaper, TrafficRates},
    time::ClockStep,
};
use tokio::sync::{broadcast, watch};

pub struct LawContext {
    pub measurements: broadcast::Receiver<MeasurementEvent>,
    pub metrics: MetricsSender,
    runtime: Arc<Runtime>,
    pub applied: watch::Receiver<AppliedState>,
    pub traffic: watch::Receiver<Option<TrafficRates>>,
    /// Local clock discontinuities. Await `changed()` or poll `has_changed()`,
    /// then acknowledge with `borrow_and_update()`. Updates may coalesce: this
    /// is an invalidation signal, not a log of corrections to sum together.
    pub clock_steps: watch::Receiver<Option<ClockStep>>,
    /// Monitored interface and shaper health. Consumers should seed their initial
    /// paused state from `borrow()` before entering their select loop.
    pub link_health: watch::Receiver<LinkHealth>,
    /// Coalescing invalidation signal incremented whenever a shaper is replaced,
    /// reset, or its detected parameters (such as wire packet size) change.
    #[cfg_attr(not(feature = "lua"), allow(dead_code))]
    pub shaper_changes: watch::Receiver<u64>,
    num_reflectors: usize,
    store: LawStore,
}

impl LawContext {
    pub fn new(
        measurements: broadcast::Receiver<MeasurementEvent>,
        metrics: MetricsSender,
        runtime: Arc<Runtime>,
        applied: watch::Receiver<AppliedState>,
        traffic: watch::Receiver<Option<TrafficRates>>,
        num_reflectors: usize,
        store: LawStore,
    ) -> Self {
        Self {
            clock_steps: runtime.clock_steps(),
            link_health: runtime.link_health(),
            shaper_changes: runtime.shaper_changes(),
            measurements,
            metrics,
            runtime,
            applied,
            traffic,
            num_reflectors,
            store,
        }
    }

    /// Configured number of active reflectors.
    #[cfg_attr(not(feature = "lua"), allow(dead_code))]
    pub fn num_reflectors(&self) -> usize {
        self.num_reflectors
    }

    /// The law's own files, kept across restarts.
    pub fn store(&self) -> &LawStore {
        &self.store
    }

    pub async fn set_rate(&self, direction: Direction, rate_kbps: f64) -> anyhow::Result<()> {
        self.runtime.set_rate(direction, rate_kbps).await
    }

    /// Shows `delay_ms` above the law's baseline, and the threshold it
    /// reacts to, on the status page. Laws call it whenever they decide.
    pub fn report_delay(
        &self,
        direction: Direction,
        delay_ms: f64,
        threshold_ms: Option<f64>,
    ) -> anyhow::Result<()> {
        self.runtime.report_delay(direction, delay_ms, threshold_ms)
    }

    pub fn shaper(&self, direction: Direction) -> Option<&Shaper> {
        self.runtime.shaper(direction)
    }
}
