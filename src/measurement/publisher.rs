// SPDX-FileCopyrightText: 2026-Present Nils Andreas Svee mailto:contact@lochnair.net (github @Lochnair)
//
// SPDX-License-Identifier: MPL-2.0

use super::{
    integrity::MeasurementIntegrity,
    model::{MeasurementEvent, MeasurementOutcome, MeasurementRole, OneWayStatus},
};
use crate::metrics::{Metric, MetricsSender};
use log::trace;
use tokio::sync::broadcast;

/// The last step for every measurement: judge its one-way timing, export it
/// and hand it to the consumers.
pub(super) struct MeasurementPublisher {
    pub integrity: MeasurementIntegrity,
    measurements: broadcast::Sender<MeasurementEvent>,
    metrics: MetricsSender,
}

impl MeasurementPublisher {
    pub fn new(measurements: broadcast::Sender<MeasurementEvent>, metrics: MetricsSender) -> Self {
        Self {
            integrity: MeasurementIntegrity::default(),
            measurements,
            metrics,
        }
    }

    pub fn publish(&mut self, mut event: MeasurementEvent, role: MeasurementRole) {
        self.integrity.assess(&mut event);
        self.export(&event, role);
        if let MeasurementOutcome::Reply {
            one_way: Some(owd), ..
        } = event.outcome
            && let OneWayStatus::Unusable(reason) = owd.status
        {
            trace!("Rejected directional timing: {} {event:?}", reason.reason());
        }
        let _ = self.measurements.send(event);
    }

    /// Raw one-way times are kept, including ones integrity rejected.
    fn export(&self, event: &MeasurementEvent, role: MeasurementRole) {
        let metric = match event.outcome {
            MeasurementOutcome::Loss => Metric::loss(&event.target, role),
            MeasurementOutcome::Reply { one_way, .. } => {
                let Some(rtt_ms) = event.rtt_ms() else {
                    return;
                };
                let one_way = one_way.map(|o| {
                    (
                        o.uplink.as_secs_f64() * 1000.0,
                        o.downlink.as_secs_f64() * 1000.0,
                    )
                });
                Metric::ping(&event.target, role, rtt_ms, one_way)
            }
        };
        self.metrics.send(metric);
    }
}
