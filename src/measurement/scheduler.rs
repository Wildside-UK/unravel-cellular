// SPDX-FileCopyrightText: 2026-Present Nils Andreas Svee mailto:contact@lochnair.net (github @Lochnair)
//
// SPDX-License-Identifier: MPL-2.0

use super::{model::MeasurementTarget, plan::MeasurementAssignment};
use std::{
    collections::BTreeMap,
    time::{Duration, Instant},
};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ProbeSchedule {
    pub period: Duration,
    pub offset: Duration,
}

impl ProbeSchedule {
    pub fn validate(self) -> anyhow::Result<()> {
        anyhow::ensure!(!self.period.is_zero(), "probe period must be nonzero");
        anyhow::ensure!(
            self.offset < self.period,
            "probe offset must be less than period"
        );
        Ok(())
    }

    pub(crate) fn next_probe_at(self, origin: Instant, now: Instant) -> Instant {
        let first = origin + self.offset;
        if now < first {
            return first;
        }
        let remainder = now.duration_since(first).as_nanos() % self.period.as_nanos();
        now + duration_from_nanos(self.period.as_nanos() - remainder)
    }
}

pub fn evenly_spaced_offset(period: Duration, index: usize, count: usize) -> Duration {
    duration_from_nanos(period.as_nanos() * index as u128 / count as u128)
}

fn duration_from_nanos(nanos: u128) -> Duration {
    Duration::new(
        (nanos / 1_000_000_000) as u64,
        (nanos % 1_000_000_000) as u32,
    )
}

/// One target's probe opportunities on the shared grid. A pending opportunity
/// is a lease on one grid slot, not a send. Only socket acceptance commits it.
pub(super) struct ProbeCalendar {
    epoch: Instant,
    schedule: ProbeSchedule,
    next: Instant,
    pending: bool,
    last_committed: Option<Instant>,
}

impl ProbeCalendar {
    pub fn new(epoch: Instant, schedule: ProbeSchedule, now: Instant) -> Self {
        Self {
            epoch,
            schedule,
            next: schedule.next_probe_at(epoch, now),
            pending: false,
            last_committed: None,
        }
    }

    /// Returns whether this withdrew a pending opportunity.
    pub fn reschedule(&mut self, schedule: ProbeSchedule, now: Instant) -> bool {
        if self.schedule == schedule {
            return false;
        }
        self.schedule = schedule;
        self.next = schedule.next_probe_at(self.epoch, now);
        if let Some(last) = self.last_committed {
            self.skip_before(last + schedule.period);
        }
        self.withdraw()
    }

    /// Opens the slot for `now`, skipping missed ones. Returns whether this
    /// withdrew an opportunity still pending from an earlier slot.
    pub fn advance(&mut self, now: Instant) -> bool {
        if now < self.next {
            return false;
        }
        self.next = self.schedule.next_probe_at(self.epoch, now);
        std::mem::replace(&mut self.pending, true)
    }

    pub fn is_pending(&self) -> bool {
        self.pending
    }

    pub fn commit(&mut self, accepted_at: Instant) {
        self.pending = false;
        self.last_committed = Some(accepted_at);
        self.next = self.schedule.next_probe_at(self.epoch, accepted_at);
        // Normal reactor jitter stays on the grid. If a blocked submission
        // consumed most of its slot, skip the following deadline instead
        // of sending a catch-up pair nearly back-to-back. This bound does
        // not shift the epoch or accumulate delay in subsequent periods.
        self.skip_before(accepted_at + self.schedule.period / 2);
    }

    pub fn withdraw(&mut self) -> bool {
        std::mem::take(&mut self.pending)
    }

    pub fn next(&self) -> Instant {
        self.next
    }

    /// Moves the next slot to `earliest` or later without leaving the grid.
    fn skip_before(&mut self, earliest: Instant) {
        if self.next < earliest {
            // The bound is inclusive.
            self.next = self
                .schedule
                .next_probe_at(self.epoch, earliest - Duration::from_nanos(1));
        }
    }
}

/// Calendars for several targets, taking turns when they are due together.
pub struct ProbeScheduler {
    epoch: Instant,
    targets: BTreeMap<MeasurementTarget, ProbeCalendar>,
    cursor: Option<MeasurementTarget>,
}

impl ProbeScheduler {
    pub fn new(epoch: Instant) -> Self {
        Self {
            epoch,
            targets: BTreeMap::new(),
            cursor: None,
        }
    }

    /// Discards pending probe opportunities and aligns all calendars to the
    /// next slot after `now` (e.g., when resuming after a link outage).
    pub fn reset(&mut self, now: Instant) {
        for calendar in self.targets.values_mut() {
            calendar.withdraw();
            calendar.next = calendar.schedule.next_probe_at(self.epoch, now);
            if let Some(last) = calendar.last_committed {
                calendar.skip_before(last + calendar.schedule.period / 2);
            }
        }
    }

    /// Returns targets whose uncommitted protocol preparation must be discarded.
    /// The engine validates the complete plan before calling this method.
    pub fn reconcile(
        &mut self,
        assignments: &[MeasurementAssignment],
        now: Instant,
    ) -> Vec<MeasurementTarget> {
        let mut withdrawn = Vec::new();
        self.targets.retain(|target, calendar| {
            let keep = assignments.iter().any(|a| &a.target == target);
            if !keep && calendar.is_pending() {
                withdrawn.push(target.clone());
            }
            keep
        });
        for MeasurementAssignment {
            target, schedule, ..
        } in assignments
        {
            match self.targets.get_mut(target) {
                Some(calendar) => {
                    if calendar.reschedule(*schedule, now) {
                        withdrawn.push(target.clone());
                    }
                }
                None => {
                    let calendar = ProbeCalendar::new(self.epoch, *schedule, now);
                    self.targets.insert(target.clone(), calendar);
                }
            }
        }
        withdrawn
    }

    /// Skips missed grid slots; at most one opportunity survives per target.
    /// Coincident deadlines are served in rotating target order.
    /// Fills `due` and `withdrawn`, which must start empty.
    pub fn opportunities(
        &mut self,
        now: Instant,
        due: &mut Vec<MeasurementTarget>,
        withdrawn: &mut Vec<MeasurementTarget>,
    ) {
        debug_assert!(due.is_empty() && withdrawn.is_empty());
        for (target, calendar) in &mut self.targets {
            if calendar.advance(now) {
                withdrawn.push(target.clone());
            }
            if calendar.is_pending() {
                due.push(target.clone());
            }
        }
        if let Some(cursor) = &self.cursor {
            let split = due.partition_point(|target| target <= cursor);
            due.rotate_left(split);
        }
        if let Some(first) = due.first() {
            self.cursor = Some(first.clone());
        }
    }

    pub fn committed(&mut self, target: &MeasurementTarget, accepted_at: Instant) {
        if let Some(calendar) = self.targets.get_mut(target) {
            calendar.commit(accepted_at);
        }
    }

    pub fn withdraw(&mut self, target: &MeasurementTarget) {
        if let Some(calendar) = self.targets.get_mut(target) {
            calendar.withdraw();
        }
    }

    pub fn next_deadline(&self) -> Option<Instant> {
        self.targets.values().map(ProbeCalendar::next).min()
    }
}
