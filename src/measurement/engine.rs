// SPDX-FileCopyrightText: 2026-Present Nils Andreas Svee mailto:contact@lochnair.net (github @Lochnair)
//
// SPDX-License-Identifier: MPL-2.0

#[cfg(feature = "irtt")]
use super::irtt::{IrttDriver, SessionContext};
use super::{
    icmp::IcmpDriver,
    model::{MeasurementEvent, MeasurementTarget},
    plan::{AppliedState, AppliedTarget, MeasurementPlan},
    publisher::MeasurementPublisher,
    scheduler::ProbeScheduler,
};
use crate::{
    error::ChannelClosed, metrics::MetricsSender, runtime::LinkHealth, settings::NetworkSettings,
    time::ClockStep,
};
use log::{trace, warn};
use std::{
    future::{Future, poll_fn},
    pin::Pin,
    task::{Context, Poll},
    time::{Duration, Instant},
};
use tokio::{
    sync::{broadcast, watch},
    time::Sleep,
};

const ICMP_REBIND_RETRY: Duration = Duration::from_secs(1);

/// Applies measurement plans and runs the ICMP probes. IRTT sessions run in
/// tasks of their own, which publish their readiness and results directly.
pub struct MeasurementEngine {
    settings: NetworkSettings,
    scheduler: ProbeScheduler,
    icmp: IcmpDriver,
    #[cfg(feature = "irtt")]
    irtt: IrttDriver,
    plan: MeasurementPlan,
    desired: watch::Receiver<MeasurementPlan>,
    applied: watch::Sender<AppliedState>,
    publisher: MeasurementPublisher,
    stop: watch::Receiver<bool>,
    /// Scratch for each pass's due and withdrawn targets, kept for capacity.
    due: Vec<MeasurementTarget>,
    withdrawn: Vec<MeasurementTarget>,
    timer: Pin<Box<Sleep>>,
    clock_steps: watch::Receiver<Option<ClockStep>>,
    link_health: watch::Receiver<LinkHealth>,
    paused: bool,
    last_recovery_id: u64,
    last_recreation_id: u64,
    icmp_rebind_at: Option<Instant>,
}

impl MeasurementEngine {
    #[allow(clippy::too_many_arguments)]
    pub fn new(
        settings: &NetworkSettings,
        desired: watch::Receiver<MeasurementPlan>,
        applied: watch::Sender<AppliedState>,
        measurements: broadcast::Sender<MeasurementEvent>,
        stop: watch::Receiver<bool>,
        clock_steps: watch::Receiver<Option<ClockStep>>,
        link_health: watch::Receiver<LinkHealth>,
        metrics: MetricsSender,
    ) -> anyhow::Result<Self> {
        let initial = desired.borrow().clone();
        initial.validate()?;
        let initial_health = link_health.borrow().clone();
        let paused = !initial_health.is_healthy();
        let last_recovery_id = initial_health.last_recovery.map_or(0, |r| r.id);
        let last_recreation_id = initial_health.recreation_id;
        let epoch = Instant::now();
        let mut engine = Self {
            settings: settings.clone(),
            scheduler: ProbeScheduler::new(epoch),
            icmp: IcmpDriver::new(settings)?,
            #[cfg(feature = "irtt")]
            irtt: IrttDriver::new(SessionContext {
                settings: settings.clone(),
                epoch,
                applied: applied.clone(),
                clock_steps: clock_steps.clone(),
                measurements: measurements.clone(),
                metrics: metrics.clone(),
            }),
            plan: MeasurementPlan {
                revision: 0,
                active_interval: initial.active_interval,
                assignments: Vec::new(),
            },
            desired,
            applied,
            publisher: MeasurementPublisher::new(measurements, metrics),
            stop,
            due: Vec::new(),
            withdrawn: Vec::new(),
            timer: Box::pin(tokio::time::sleep(std::time::Duration::ZERO)),
            clock_steps,
            link_health,
            paused,
            last_recovery_id,
            last_recreation_id,
            icmp_rebind_at: None,
        };
        engine.apply(initial)?;
        Ok(engine)
    }

    fn apply(&mut self, plan: MeasurementPlan) -> anyhow::Result<()> {
        plan.validate()?;
        anyhow::ensure!(
            plan.revision >= self.plan.revision,
            "measurement plan revision went backwards"
        );
        anyhow::ensure!(
            plan.revision != self.plan.revision || plan == self.plan,
            "measurement plan changed without a new revision"
        );
        let icmp = plan
            .assignments
            .iter()
            .filter(|a| !matches!(a.target, MeasurementTarget::Irtt { .. }))
            .cloned()
            .collect::<Vec<_>>();
        let now = Instant::now();
        for target in self.scheduler.reconcile(&icmp, now) {
            self.icmp.discard(&target);
        }
        let targets = icmp.into_iter().map(|a| a.target).collect();
        self.icmp.retain(&targets);
        self.publisher.integrity.retain(&targets);
        // IRTT tasks set their own readiness in this state. Retire and start
        // them under its lock, so that each task sees its own assignment.
        self.applied.send_modify(|state| {
            #[cfg(feature = "irtt")]
            if self.paused {
                self.irtt.retire_all();
            } else {
                self.irtt.retain(&plan);
            }
            state.targets = plan
                .assignments
                .iter()
                .map(|assignment| AppliedTarget {
                    ready: if self.paused {
                        false
                    } else {
                        match &assignment.target {
                            #[cfg(feature = "irtt")]
                            target @ MeasurementTarget::Irtt { .. } => {
                                self.irtt.assign(assignment, now)
                                    && state
                                        .targets
                                        .iter()
                                        .any(|t| t.ready && &t.assignment.target == target)
                            }
                            target => self.icmp.is_ready(target),
                        }
                    },
                    assignment: assignment.clone(),
                })
                .collect();
            state.revision = plan.revision;
            state.rejected_revision = None;
        });
        self.plan = plan;
        Ok(())
    }

    fn publish_icmp_readiness(&self) {
        self.applied.send_if_modified(|state| {
            let mut changed = false;
            for applied in &mut state.targets {
                if !matches!(applied.assignment.target, MeasurementTarget::Irtt { .. }) {
                    let ready = self.icmp.is_ready(&applied.assignment.target);
                    changed |= applied.ready != ready;
                    applied.ready = ready;
                }
            }
            changed
        });
    }

    fn poll_progress(&mut self, cx: &mut Context<'_>) -> Poll<anyhow::Result<()>> {
        #[cfg(feature = "irtt")]
        self.irtt.poll_tasks(cx)?;
        self.sync_link_health()?;
        self.sync_clock()?;
        if self.paused {
            return Poll::Pending;
        }
        let now = Instant::now();
        if let Some(retry_at) = self.icmp_rebind_at {
            if now < retry_at {
                arm_timer(self.timer.as_mut(), retry_at, cx);
                return Poll::Pending;
            }
            match self.icmp.rebind(&self.settings) {
                Ok(()) => {
                    self.icmp_rebind_at = None;
                    self.scheduler.reset(now);
                }
                Err(error) => {
                    warn!("Retrying ICMP socket rebind failed: {error:#}");
                    let next = now + ICMP_REBIND_RETRY;
                    self.icmp_rebind_at = Some(next);
                    arm_timer(self.timer.as_mut(), next, cx);
                    return Poll::Pending;
                }
            }
        }
        let mut completions = Vec::new();
        self.icmp.poll_receive(cx, now, &mut completions)?;
        self.scheduler
            .opportunities(now, &mut self.due, &mut self.withdrawn);
        for target in self.withdrawn.drain(..) {
            self.icmp.discard(&target);
        }
        for target in self.due.drain(..) {
            match self.icmp.poll_send(&target, cx) {
                Poll::Ready(Some(accepted_at)) => {
                    self.scheduler.committed(&target, accepted_at);
                    trace!("Probe accepted: {target:?}");
                }
                Poll::Ready(None) => self.scheduler.withdraw(&target),
                Poll::Pending => {}
            }
        }
        // Consumers must see readiness before the first usable measurement.
        self.publish_icmp_readiness();
        self.sync_clock()?;
        for completion in completions {
            // Retired targets must not recreate integrity state with late replies.
            let Some(role) = self
                .plan
                .assignments
                .iter()
                .find(|a| a.target == completion.target)
                .map(|a| a.role)
            else {
                continue;
            };
            self.publisher.publish(completion, role);
        }
        let deadline = self
            .scheduler
            .next_deadline()
            .into_iter()
            .chain(self.icmp.next_deadline())
            .min();
        if let Some(deadline) = deadline {
            arm_timer(self.timer.as_mut(), deadline, cx);
        }
        Poll::Pending
    }

    pub async fn run(mut self) -> anyhow::Result<()> {
        let result = self.run_until_stop().await;
        self.shutdown().await;
        result
    }

    fn sync_link_health(&mut self) -> anyhow::Result<()> {
        if !self.link_health.has_changed().map_err(|_| ChannelClosed)? {
            return Ok(());
        }
        let health = self.link_health.borrow_and_update().clone();
        if !health.is_healthy() {
            if !self.paused {
                self.paused = true;
                self.icmp.pause();
                #[cfg(feature = "irtt")]
                self.irtt.retire_all();
                self.applied.send_modify(|state| {
                    for target in &mut state.targets {
                        target.ready = false;
                    }
                });
            }
            return Ok(());
        }

        let recovery = health
            .last_recovery
            .filter(|recovery| recovery.id > self.last_recovery_id);
        if let Some(recovery) = recovery {
            self.last_recovery_id = recovery.id;
        }
        let recreated = health.recreation_id > self.last_recreation_id;
        if recreated {
            self.last_recreation_id = health.recreation_id;
        }
        if !self.paused && recovery.is_none() && !recreated {
            return Ok(());
        }

        self.paused = false;
        let now = Instant::now();
        if recreated || self.icmp_rebind_at.is_some() {
            match self.icmp.rebind(&self.settings) {
                Ok(()) => self.icmp_rebind_at = None,
                Err(error) => {
                    warn!("Failed to rebind ICMP socket after link recovery: {error:#}");
                    self.icmp_rebind_at = Some(now + ICMP_REBIND_RETRY);
                    self.icmp.pause();
                }
            }
        } else {
            self.icmp.pause();
        }

        self.scheduler.reset(now);

        self.applied.send_modify(|state| {
            #[cfg(feature = "irtt")]
            {
                if recreated {
                    self.irtt.retire_all();
                }
                self.irtt.retain(&self.plan);
            }
            for target in &mut state.targets {
                target.ready = match &target.assignment.target {
                    #[cfg(feature = "irtt")]
                    MeasurementTarget::Irtt { .. } => {
                        self.irtt.assign(&target.assignment, now) && target.ready
                    }
                    _ => false,
                };
            }
        });

        Ok(())
    }

    fn sync_clock(&mut self) -> anyhow::Result<()> {
        if self.clock_steps.has_changed().map_err(|_| ChannelClosed)? {
            let step = *self.clock_steps.borrow_and_update();
            if let Some(step) = step {
                self.publisher.integrity.local_clock_step(step.detected_at);
                // Prepared ICMP packets already contain a realtime originate
                // timestamp. Don't send one from before the detected change.
                for assignment in &self.plan.assignments {
                    self.icmp.discard(&assignment.target);
                }
            }
        }
        Ok(())
    }

    async fn run_until_stop(&mut self) -> anyhow::Result<()> {
        let mut desired = self.desired.clone();
        let mut stop = self.stop.clone();
        let mut clock_steps = self.clock_steps.clone();
        let mut link_health = self.link_health.clone();
        if *stop.borrow() {
            return Ok(());
        }
        loop {
            tokio::select! {
                biased;
                changed = link_health.changed() => {
                    changed.map_err(|_| ChannelClosed)?;
                    self.sync_link_health()?;
                },
                changed = clock_steps.changed() => {
                    changed.map_err(|_| ChannelClosed)?;
                    self.sync_clock()?;
                },
                changed = desired.changed() => {
                    changed.map_err(|_| ChannelClosed)?;
                    let plan = desired.borrow_and_update().clone();
                    let revision = plan.revision;
                    if let Err(error) = self.apply(plan) {
                        warn!("Rejected measurement plan {revision}: {error:#}");
                        self.applied
                            .send_modify(|state| state.rejected_revision = Some(revision));
                    }
                },
                changed = stop.changed() => { changed.map_err(|_| ChannelClosed)?; if *stop.borrow() { return Ok(()); } },
                result = poll_fn(|cx| self.poll_progress(cx)) => { result?; },
            }
        }
    }

    async fn shutdown(&mut self) {
        #[cfg(feature = "irtt")]
        self.irtt.retire_all();
        self.applied.send_modify(|state| state.targets.clear());
        #[cfg(feature = "irtt")]
        self.irtt.join().await;
    }
}

/// Resetting re-registers with the timer driver, so skip it when the
/// pending deadline is already the one we want.
pub(super) fn arm_timer(mut timer: Pin<&mut Sleep>, deadline: Instant, cx: &mut Context<'_>) {
    let deadline = deadline.into();
    if timer.deadline() != deadline || timer.is_elapsed() {
        timer.as_mut().reset(deadline);
    }
    if timer.poll(cx).is_ready() {
        cx.waker().wake_by_ref();
    }
}
