// SPDX-FileCopyrightText: 2026-Present Nils Andreas Svee mailto:contact@lochnair.net (github @Lochnair)
//
// SPDX-License-Identifier: MPL-2.0

use super::{
    engine::arm_timer,
    model::{
        MeasurementEvent, MeasurementOutcome, MeasurementRole, MeasurementTarget, OneWayLatency,
        OneWayStatus, SignedDuration,
    },
    plan::{AppliedState, MeasurementAssignment, MeasurementPlan},
    publisher::MeasurementPublisher,
    scheduler::{ProbeCalendar, ProbeSchedule},
};
use crate::{
    error::ChannelClosed, metrics::MetricsSender, settings::NetworkSettings, time::ClockStep,
};
use irtt_client::{
    AsyncClient, ClientConfig, ClientEvent, NegotiationPolicy, OpenOutcome, OpenPolicy,
    SendProbeError,
};
use log::{debug, trace, warn};
use std::{
    collections::BTreeMap,
    future::poll_fn,
    pin::{Pin, pin},
    task::{Context, Poll},
    time::{Duration, Instant},
};
use tokio::{
    sync::{broadcast, watch},
    task::{JoinError, JoinSet},
    time::{Sleep, sleep, sleep_until, timeout},
};

const RETRY_DELAY: Duration = Duration::from_secs(5);
const CLOSE_TIMEOUT: Duration = Duration::from_secs(1);
// A remotely expired token can be silently discarded. Repeated protocol
// timeouts trigger session recovery, independently of target selection policy.
const SESSION_TIMEOUT_LIMIT: u32 = 2;

#[derive(Default)]
struct SessionLiveness {
    last_reply_started: Option<Instant>,
    consecutive_timeouts: u32,
}

/// What every session task needs from the engine.
#[derive(Clone)]
pub(super) struct SessionContext {
    pub settings: NetworkSettings,
    /// Start of the probe grid shared with ICMP.
    pub epoch: Instant,
    pub applied: watch::Sender<AppliedState>,
    pub clock_steps: watch::Receiver<Option<ClockStep>>,
    pub measurements: broadcast::Sender<MeasurementEvent>,
    pub metrics: MetricsSender,
}

/// The part of an assignment that can change while its task runs.
#[derive(Clone, Copy, PartialEq)]
struct SessionAssignment {
    role: MeasurementRole,
    schedule: ProbeSchedule,
    /// When the engine applied `schedule`. The task may only see it later.
    scheduled_at: Instant,
}

/// Runs each IRTT target in a task of its own, so activity on one session
/// doesn't wake the others or the engine.
pub(super) struct IrttDriver {
    context: SessionContext,
    interval: Duration,
    tasks: JoinSet<()>,
    /// `None` retires a task. Tasks keep this locked while they send or publish,
    /// so a retired one does neither once the engine has stored `None`.
    running: BTreeMap<MeasurementTarget, watch::Sender<Option<SessionAssignment>>>,
}

impl IrttDriver {
    pub fn new(context: SessionContext) -> Self {
        Self {
            context,
            interval: Duration::ZERO,
            tasks: JoinSet::new(),
            running: BTreeMap::new(),
        }
    }

    /// Retires the tasks that `plan` has no use for.
    pub fn retain(&mut self, plan: &MeasurementPlan) {
        // Sessions negotiate the interval, so a new one needs new sessions.
        if self.interval != plan.active_interval {
            self.interval = plan.active_interval;
            self.retire_all();
        }
        self.retire_unless(|target| plan.assignments.iter().any(|a| &a.target == target));
    }

    pub fn retire_all(&mut self) {
        self.retire_unless(|_| false);
    }

    fn retire_unless(&mut self, keep: impl Fn(&MeasurementTarget) -> bool) {
        self.running.retain(|target, current| {
            let keep = keep(target);
            if !keep {
                current.send_replace(None);
            }
            keep
        });
    }

    /// Hands the assignment to the target's task, starting one if needed.
    /// Returns whether it was already running.
    pub fn assign(&mut self, assignment: &MeasurementAssignment, now: Instant) -> bool {
        let mut next = SessionAssignment {
            role: assignment.role,
            schedule: assignment.schedule,
            scheduled_at: now,
        };
        if let Some(running) = self.running.get(&assignment.target) {
            running.send_if_modified(|current| {
                if let Some(current) = current
                    && current.schedule == next.schedule
                {
                    next.scheduled_at = current.scheduled_at;
                }
                current.replace(next) != Some(next)
            });
            return true;
        }
        let (sender, receiver) = watch::channel(Some(next));
        self.running.insert(assignment.target.clone(), sender);
        let context = self.context.clone();
        let task = SessionTask {
            target: assignment.target.clone(),
            interval: self.interval,
            assignment: receiver,
            calendar: ProbeCalendar::new(context.epoch, assignment.schedule, now),
            publisher: MeasurementPublisher::new(
                context.measurements.clone(),
                context.metrics.clone(),
            ),
            context,
        };
        self.tasks.spawn(task.run());
        false
    }

    /// Reaps retired tasks. Fails if any task panicked.
    pub fn poll_tasks(&mut self, cx: &mut Context<'_>) -> Result<(), JoinError> {
        while let Poll::Ready(Some(result)) = self.tasks.poll_join_next(cx) {
            result?;
        }
        Ok(())
    }

    /// Waits for the retired tasks to close their sessions.
    pub async fn join(&mut self) {
        while let Some(result) = self.tasks.join_next().await {
            if let Err(error) = result {
                warn!("IRTT task failed: {error}");
            }
        }
    }
}

struct SessionTask {
    context: SessionContext,
    target: MeasurementTarget,
    interval: Duration,
    assignment: watch::Receiver<Option<SessionAssignment>>,
    calendar: ProbeCalendar,
    publisher: MeasurementPublisher,
}

impl SessionTask {
    /// Keeps a session open until the driver retires the target.
    async fn run(mut self) {
        let mut assignment = self.assignment.clone();
        let mut retired = pin!(async move { while assignment.changed().await.is_ok() {} });
        loop {
            let opened = tokio::select! {
                biased;
                () = &mut retired => return,
                opened = self.open() => opened,
            };
            let failed_at = match opened {
                Ok(mut client) => {
                    self.set_ready(true);
                    let result = self.measure(&mut client).await;
                    let ended_at = Instant::now();
                    if let Err(error) = &result {
                        self.warn(error);
                    }
                    close(client).await;
                    if result.is_ok() {
                        return;
                    }
                    ended_at
                }
                Err(error) => {
                    self.warn(&error);
                    Instant::now()
                }
            };
            tokio::select! {
                biased;
                () = &mut retired => return,
                () = sleep_until((failed_at + RETRY_DELAY).into()) => {}
            }
        }
    }

    fn warn(&self, error: &anyhow::Error) {
        warn!("IRTT {:?} execution failure: {error:#}", self.target);
    }

    async fn open(&self) -> anyhow::Result<Box<AsyncClient>> {
        let MeasurementTarget::Irtt {
            endpoint,
            authentication,
        } = &self.target
        else {
            unreachable!("IRTT driver requires an IRTT target");
        };
        let mut config = client_config(self.interval, &self.context.settings);
        if let Some(key) = authentication {
            config.auth = irtt_client::Authentication::Hmac(irtt_client::HmacKey::new(
                key.as_bytes().to_vec().into_boxed_slice(),
            ));
        }
        let mut client = Box::new(AsyncClient::connect(endpoint.to_string(), config).await?);
        let OpenOutcome::Started(session) = client.open().await? else {
            anyhow::bail!("server did not establish a probe session");
        };
        debug!("IRTT session started for {}", session.remote);
        Ok(client)
    }

    /// A retired task must not touch the state. The engine retires tasks while
    /// holding the state's lock, so checking under it is enough.
    fn set_ready(&self, ready: bool) {
        self.context.applied.send_if_modified(|state| {
            if self.assignment.borrow().is_none() {
                return false;
            }
            let Some(applied) = state
                .targets
                .iter_mut()
                .find(|t| t.assignment.target == self.target)
            else {
                return false;
            };
            std::mem::replace(&mut applied.ready, ready) != ready
        });
    }

    /// Probes over an open session. Returns `Ok` once the target is retired
    /// and an error if the session fails.
    async fn measure(&mut self, client: &mut AsyncClient) -> anyhow::Result<()> {
        // These only wake the task. `poll_session` reads the originals.
        let mut assignment = self.assignment.clone();
        let mut clock_steps = self.context.clock_steps.clone();
        let mut liveness = SessionLiveness::default();
        let mut timer = pin!(sleep(Duration::ZERO));
        loop {
            tokio::select! {
                biased;
                changed = assignment.changed() => if changed.is_err() {
                    return Ok(());
                },
                changed = clock_steps.changed() => changed.map_err(|_| ChannelClosed)?,
                error = poll_fn(|cx| {
                    self.poll_session(client, &mut liveness, timer.as_mut(), cx)
                }) => return Err(error),
            }
        }
    }

    /// One bounded pass of receiving, expiring and sending probes. Resolves
    /// only if the session fails.
    fn poll_session(
        &mut self,
        client: &mut AsyncClient,
        liveness: &mut SessionLiveness,
        timer: Pin<&mut Sleep>,
        cx: &mut Context<'_>,
    ) -> Poll<anyhow::Error> {
        self.sync_clock(client);
        let now = Instant::now();
        let mut completions = Vec::new();
        let mut failure = None;
        if let Poll::Ready(result) = client.poll_recv(cx) {
            match result {
                Ok(events) => {
                    map_events(&self.target, liveness, events, &mut completions);
                    cx.waker().wake_by_ref();
                }
                Err(error) => failure = Some(error.into()),
            }
        }
        if failure.is_none() {
            match client.poll_timeouts_bounded_at(now, 32) {
                Ok(batch) => {
                    map_events(&self.target, liveness, batch.events, &mut completions);
                    if batch.more_due {
                        cx.waker().wake_by_ref();
                    }
                }
                Err(error) => failure = Some(error.into()),
            }
            if client.is_peer_closed() {
                failure = Some(anyhow::anyhow!("remote closed session"));
            } else if liveness.consecutive_timeouts >= SESSION_TIMEOUT_LIMIT {
                failure = Some(anyhow::anyhow!("session stopped replying to probes"));
            }
        }
        let assignment = self.assignment.borrow();
        let Some(SessionAssignment {
            schedule,
            scheduled_at,
            ..
        }) = *assignment
        else {
            // `measure` wakes for this too and ends the session.
            return Poll::Pending;
        };
        if self.calendar.reschedule(schedule, scheduled_at) | self.calendar.advance(now) {
            client.discard_prepared_probe();
        }
        if failure.is_none() && self.calendar.is_pending() {
            match client.poll_send_probe(cx) {
                Poll::Pending => {}
                Poll::Ready(Ok(receipt)) => {
                    self.calendar.commit(receipt.sent_at.mono);
                    trace!("Probe accepted: {:?}", self.target);
                }
                Poll::Ready(Err(error)) => {
                    // A probe can be sent even if its bookkeeping then fails.
                    if let SendProbeError::AfterCommit { receipt, .. } = &error {
                        self.calendar.commit(receipt.sent_at.mono);
                    } else {
                        self.calendar.withdraw();
                    }
                    failure = Some(error.into());
                }
            }
        }
        // `set_ready` locks the applied state, which the engine locks first.
        drop(assignment);
        // Consumers must see a failed session before its last measurements.
        if failure.is_some() {
            self.set_ready(false);
        }
        self.sync_clock(client);
        // Stays locked for the whole block.
        if let Some(SessionAssignment { role, .. }) = *self.assignment.borrow() {
            for completion in completions {
                self.publisher.publish(completion, role);
            }
        }
        if let Some(error) = failure {
            return Poll::Ready(error);
        }
        let deadline = client
            .next_probe_timeout_deadline()
            .map_or(self.calendar.next(), |at| at.min(self.calendar.next()));
        arm_timer(timer, deadline, cx);
        Poll::Pending
    }

    fn sync_clock(&mut self, client: &mut AsyncClient) {
        // The engine stops the daemon if this channel closes.
        if self.context.clock_steps.has_changed().unwrap_or(false)
            && let Some(step) = *self.context.clock_steps.borrow_and_update()
        {
            self.publisher.integrity.local_clock_step(step.detected_at);
            client.discard_prepared_probe();
        }
    }
}

async fn close(mut client: Box<AsyncClient>) {
    client.discard_prepared_probe();
    match timeout(CLOSE_TIMEOUT, client.close()).await {
        Ok(Ok(_)) => {}
        Ok(Err(error)) => debug!("IRTT retired session close finished with error: {error}"),
        Err(_) => warn!("IRTT retired session close deadline expired"),
    }
}

fn map_events(
    target: &MeasurementTarget,
    liveness: &mut SessionLiveness,
    events: Vec<ClientEvent>,
    completions: &mut Vec<MeasurementEvent>,
) {
    for event in events {
        match &event {
            ClientEvent::EchoReply { sent_at, .. }
                if liveness
                    .last_reply_started
                    .is_none_or(|started| sent_at.mono >= started) =>
            {
                liveness.last_reply_started = Some(sent_at.mono);
                liveness.consecutive_timeouts = 0;
            }
            ClientEvent::EchoLoss { sent_at, .. }
                if liveness
                    .last_reply_started
                    .is_none_or(|started| sent_at.mono > started) =>
            {
                liveness.consecutive_timeouts = liveness.consecutive_timeouts.saturating_add(1);
            }
            _ => {}
        }
        let (started_at, completed_at, outcome) = match event {
            ClientEvent::EchoReply {
                sent_at,
                received_at,
                one_way,
                rtt,
                ..
            } => (
                sent_at.mono,
                received_at.mono,
                MeasurementOutcome::Reply {
                    round_trip: i64::try_from(rtt.effective.as_nanos())
                        .ok()
                        .map(SignedDuration::from_nanos),
                    one_way: one_way.and_then(map_one_way),
                },
            ),
            ClientEvent::EchoLoss {
                sent_at,
                timeout_at,
                ..
            } => {
                debug!(
                    "IRTT {} protocol timeout at {:?}; consecutive timeouts: {}",
                    target.peer(),
                    timeout_at,
                    liveness.consecutive_timeouts
                );
                (sent_at.mono, timeout_at, MeasurementOutcome::Loss)
            }
            _ => continue,
        };
        completions.push(MeasurementEvent {
            target: target.clone(),
            started_at,
            completed_at,
            outcome,
        });
    }
}

fn client_config(interval: Duration, #[allow(unused)] settings: &NetworkSettings) -> ClientConfig {
    ClientConfig {
        socket: irtt_client::SocketConfig {
            #[cfg(any(target_os = "android", target_os = "fuchsia", target_os = "linux"))]
            bind_to_device: settings.measurement_bind_device.clone(),
            #[cfg(any(target_os = "android", target_os = "fuchsia", target_os = "linux"))]
            mark: settings.measurement_mark,
            #[cfg(target_os = "freebsd")]
            fib: settings.measurement_fib,
            ..Default::default()
        },
        request: irtt_client::SessionRequest {
            duration: None,
            interval,
            ..Default::default()
        },
        open: OpenPolicy {
            negotiation: NegotiationPolicy::Strict,
            ..Default::default()
        },
        ..Default::default()
    }
}

fn map_one_way(sample: irtt_client::OneWayDelaySample) -> Option<OneWayLatency> {
    Some(OneWayLatency {
        uplink: SignedDuration::from_nanos(
            i64::try_from(sample.client_to_server?.as_nanos()).ok()?,
        ),
        downlink: SignedDuration::from_nanos(
            i64::try_from(sample.server_to_client?.as_nanos()).ok()?,
        ),
        status: OneWayStatus::Usable,
    })
}
