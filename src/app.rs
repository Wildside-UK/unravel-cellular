// SPDX-FileCopyrightText: 2022-Present Charles Corrigan mailto:chas-iot@runegate.org (github @chas-iot)
// SPDX-FileCopyrightText: 2022-Present Daniel Lakeland mailto:dlakelan@street-artists.org (github @dlakelan)
// SPDX-FileCopyrightText: 2022-Present Mark Baker mailto:mark@vpost.net (github @Fail-Safe)
// SPDX-FileCopyrightText: 2022-Present Nils Andreas Svee mailto:contact@lochnair.net (github @Lochnair)
//
// SPDX-License-Identifier: MPL-2.0

use crate::diagnostics::{self, CsvWriter};
use crate::error::ChannelClosed;
use crate::law::{self, Law, LawContext, LawStore};
use crate::measurement::{
    engine::MeasurementEngine,
    plan::{AppliedState, MeasurementPlan},
};
use crate::metrics::{Metric, Metrics, MetricsSender};
use crate::platform::{Platform, PlatformOps};
use crate::reflector_manager::{self, ReflectorManager};
use crate::runtime::{Direction, Runtime};
use crate::settings::Settings;
use ::log::{error, info};
use anyhow::Context;
use std::path::Path;
use std::sync::Arc;
use std::sync::atomic::AtomicU32;
use std::time::Duration;
use tokio::{
    sync::{broadcast, mpsc, watch},
    task::{JoinError, JoinSet},
};

const SINK_DRAIN_TIMEOUT: Duration = Duration::from_secs(5);
type TaskResult = (&'static str, anyhow::Result<()>);

struct PreparedWorkers {
    engine: MeasurementEngine,
    engine_done: watch::Sender<bool>,
    manager: ReflectorManager,
    law: Box<dyn Law>,
    law_ctx: LawContext,
    #[cfg(all(any(feature = "ubus", feature = "jsonrpc"), unix))]
    status: Option<crate::status::Status>,
}

pub(crate) struct App {
    runtime: Arc<Runtime>,
    prepared: PreparedWorkers,
    exporter: Option<Metrics>,
    csv_writer: Option<CsvWriter>,
    metrics: MetricsSender,
    dry_run: bool,
    measurement_stop: watch::Sender<bool>,
    measurement_done: watch::Receiver<bool>,
}

/// Configuration shared by daemon startup and the configuration-only CLI check.
pub(crate) struct ValidatedConfig {
    settings: Settings,
    inventory: Vec<crate::measurement::model::MeasurementTarget>,
    law: Box<dyn Law>,
    cadence: law::Cadence,
    records: Option<mpsc::Receiver<diagnostics::DiagnosticRecord>>,
}

impl ValidatedConfig {
    pub(crate) fn new(mut settings: Settings) -> anyhow::Result<Self> {
        settings.validate()?;
        // Move the inventory out so settings copies do not carry the pool.
        let inventory =
            reflector_manager::inventory::build(std::mem::take(&mut settings.reflectors.entries))?;

        // The law is built first: it decides the probing and sampling cadence
        // the rest of the pipeline runs at. Its configuration is checked here,
        // before the CSV files of the previous run are replaced.
        let (diagnostics, records) = (!settings.output.suppress_statistics)
            .then(diagnostics::channel)
            .unzip();
        let law = law::build(&settings, diagnostics)?;
        // A law that kept no sender writes no statistics.
        let records = records.filter(|records| !records.is_closed());
        let cadence = law.cadence();
        // Both periods drive timers that panic on a zero or unrepresentable
        // interval, so a law returning one is rejected here.
        for (name, period) in [("probe", cadence.probe), ("traffic", cadence.traffic)] {
            anyhow::ensure!(
                !period.is_zero() && std::time::Instant::now().checked_add(period).is_some(),
                "Law {:?} requested an unusable {name} period: {period:?}",
                settings.law.name.as_str(),
            );
        }
        Ok(Self {
            settings,
            inventory,
            law,
            cadence,
            records,
        })
    }
}

impl App {
    pub(crate) async fn prepare(config: ValidatedConfig, instance: &str) -> anyhow::Result<Self> {
        let ValidatedConfig {
            settings,
            inventory,
            law,
            cadence,
            records,
        } = config;
        if settings.dry_run {
            info!("*** MONITORING MODE ACTIVE — qdisc rates will NOT be changed ***");
        }

        let platform = Arc::new(Platform::new(&settings.network));
        for (direction, interface) in [
            (Direction::Download, settings.network.download_interface()),
            (Direction::Upload, settings.network.upload_interface()),
        ] {
            if interface.is_some() {
                platform.validate_shaper(direction).await?;
            }
        }

        let folder = Path::new(settings.output.folder.trim()).join(instance);
        let store = LawStore::new(&folder, law.name())?;

        let (plan_tx, plan_rx) = watch::channel(MeasurementPlan {
            revision: 0,
            active_interval: cadence.probe,
            assignments: Vec::new(),
        });
        let (applied_tx, applied_rx) = watch::channel(AppliedState::default());
        let (measurement_stop, stop_rx) = watch::channel(false);
        let (engine_done, measurement_done) = watch::channel(false);
        let (measurement_tx, measurement_rx) = broadcast::channel(256);
        let manager_measurements = measurement_tx.subscribe();
        #[cfg(all(any(feature = "ubus", feature = "jsonrpc"), unix))]
        let status_measurements = measurement_tx.subscribe();
        let (traffic_tx, traffic_rx) = watch::channel(None);

        let (metrics, exporter) = if settings.observability.enabled {
            let dropped = Arc::new(AtomicU32::new(0));
            let (tx, rx) = mpsc::channel(1000);
            let exporter = Metrics::new(
                settings.clone(),
                instance,
                law.name(),
                rx,
                Arc::clone(&dropped),
            )
            .await?;
            (
                MetricsSender::new(tx, dropped, &settings.observability),
                Some(exporter),
            )
        } else {
            (MetricsSender::disabled(), None)
        };

        let runtime = Arc::new(
            Runtime::new(
                platform,
                settings.clone(),
                cadence.traffic,
                traffic_tx,
                metrics.clone(),
            )
            .await?,
        );

        let engine = MeasurementEngine::new(
            &settings.network,
            plan_rx,
            applied_tx,
            measurement_tx,
            stop_rx,
            runtime.clock_steps(),
            runtime.link_health(),
            metrics.clone(),
        )?;

        let law_ctx = LawContext::new(
            measurement_rx,
            metrics.clone(),
            Arc::clone(&runtime),
            applied_rx.clone(),
            traffic_rx,
            settings.reflectors.num_reflectors as usize,
            store,
        );
        #[cfg(all(any(feature = "ubus", feature = "jsonrpc"), unix))]
        let status = crate::status::Status::new(
            Arc::clone(&runtime),
            applied_rx.clone(),
            status_measurements,
            instance,
            settings.law.name.as_str(),
            settings.dry_run,
            &settings.status,
        )?;
        let manager = ReflectorManager::new(
            inventory,
            &settings.reflectors,
            cadence.probe,
            plan_tx,
            applied_rx,
            manager_measurements,
            runtime.link_health(),
            metrics.clone(),
        )?;

        // Open diagnostics last so a startup failure (e.g. binding the status
        // socket) cannot truncate the previous run's CSV files.
        let csv_writer = match records {
            Some(records) => {
                tokio::fs::create_dir_all(&folder)
                    .await
                    .with_context(|| format!("Creating output folder {}", folder.display()))?;
                Some(CsvWriter::open(&folder, records).await?)
            }
            None => None,
        };

        Ok(Self {
            runtime,
            prepared: PreparedWorkers {
                engine,
                engine_done,
                manager,
                law,
                law_ctx,
                #[cfg(all(any(feature = "ubus", feature = "jsonrpc"), unix))]
                status,
            },
            exporter,
            csv_writer,
            metrics,
            dry_run: settings.dry_run,
            measurement_stop,
            measurement_done,
        })
    }

    pub(crate) async fn run(self) -> anyhow::Result<()> {
        // Register both handlers eagerly: ctrl_c() alone registers only when polled.
        let mut sigint = tokio::signal::unix::signal(tokio::signal::unix::SignalKind::interrupt())?;
        let mut sigterm =
            tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())?;

        let Self {
            runtime,
            prepared,
            exporter,
            csv_writer,
            metrics,
            dry_run,
            measurement_stop,
            mut measurement_done,
        } = self;
        let mut workers = JoinSet::new();
        let mut sinks = JoinSet::new();
        if let Some(exporter) = exporter {
            sinks.spawn(async move { ("metrics exporter", exporter.run().await) });
        }
        if let Some(writer) = csv_writer {
            sinks.spawn(async move { ("CSV diagnostics", writer.run().await) });
        }
        let starting = Metric::event("starting", "", None);
        metrics.send(if dry_run {
            starting.tag("dry_run", "true")
        } else {
            starting
        });

        let mut restore_required = false;
        let result = tokio::select! {
            biased;
            signal = sigint.recv() => signal.context("SIGINT stream closed").map(|_| ()),
            signal = sigterm.recv() => signal.context("SIGTERM stream closed").map(|_| ()),
            result = async {
                restore_required = true;
                for direction in [Direction::Download, Direction::Upload] {
                    let Some(shaper) = runtime.shaper(direction) else {
                        continue;
                    };
                    let rate = shaper.min_kbps;
                    info!("Requesting minimum {direction:?} shaper rate: {rate}");
                    runtime
                        .set_rate(direction, rate)
                        .await
                        .with_context(|| format!("Initializing {direction:?} shaping"))?;
                }
                info!("Sleeping for 2 seconds to give the shaper a chance to control existing bloat");
                tokio::select! {
                    _ = tokio::time::sleep(Duration::from_secs(2)) => {},
                    completed = sinks.join_next(), if !sinks.is_empty() => {
                        return unexpected_completion(completed);
                    }
                }
                prepared.start(Arc::clone(&runtime), &mut workers);
                tokio::select! {
                    completed = workers.join_next() => unexpected_completion(completed),
                    completed = sinks.join_next(), if !sinks.is_empty() => unexpected_completion(completed),
                }
            } => result,
        };
        measurement_stop.send_replace(true);
        // Allow the single measurement task to close its live sessions.
        let _ = tokio::time::timeout(
            Duration::from_secs(2),
            measurement_done.wait_for(|done| *done),
        )
        .await;
        let cleanup = shutdown(
            runtime,
            workers,
            sinks,
            metrics,
            restore_required,
            result.is_ok(),
        )
        .await;
        match (result, cleanup) {
            (Err(primary), Err(cleanup)) => {
                Err(primary.context(format!("Shutdown also failed: {cleanup:#}")))
            }
            (Err(primary), Ok(())) => Err(primary),
            (Ok(()), cleanup) => cleanup,
        }
    }
}

impl PreparedWorkers {
    fn start(self, runtime: Arc<Runtime>, workers: &mut JoinSet<TaskResult>) {
        let PreparedWorkers {
            engine,
            engine_done,
            manager,
            law,
            law_ctx,
            #[cfg(all(any(feature = "ubus", feature = "jsonrpc"), unix))]
            status,
        } = self;
        #[cfg(all(any(feature = "ubus", feature = "jsonrpc"), unix))]
        if let Some(status) = status {
            workers.spawn(async move { ("status", status.run().await) });
        }
        workers.spawn(async move { ("runtime sampler", runtime.run().await) });
        workers.spawn(async move {
            let result = engine.run().await;
            engine_done.send_replace(true);
            ("measurement engine", result)
        });
        workers.spawn(async move { ("control law", law.run(law_ctx).await) });
        workers.spawn(async move { ("reflector manager", manager.run().await) });
    }
}

async fn shutdown(
    runtime: Arc<Runtime>,
    mut workers: JoinSet<TaskResult>,
    mut sinks: JoinSet<TaskResult>,
    metrics: MetricsSender,
    restore_required: bool,
    signal_teardown: bool,
) -> anyhow::Result<()> {
    let mut failures = Vec::new();
    workers.abort_all();
    while let Some(completed) = workers.join_next().await {
        if let Err(error) = shutdown_completion(completed, signal_teardown) {
            error!("Worker shutdown failed: {error:#}");
            failures.push(format!("{error:#}"));
        }
    }

    if restore_required {
        info!("Restoring shapers to configured base rates");
        if let Err(error) = runtime.restore_shaper().await {
            failures.push(format!("Restoring shapers: {error:#}"));
        }
    }

    let reason = if signal_teardown { "signal" } else { "error" };
    metrics.send(Metric::event("stopping", reason, None));
    // The exporter stops once every sender is gone. The workers' senders went
    // with their tasks; the runtime's goes with the last Arc, held here.
    drop(metrics);
    drop(runtime);
    let drained = tokio::time::timeout(SINK_DRAIN_TIMEOUT, async {
        while let Some(completed) = sinks.join_next().await {
            if let Err(error) = shutdown_completion(completed, false) {
                error!("Output shutdown failed: {error:#}");
                failures.push(format!("{error:#}"));
            }
        }
    })
    .await;
    if drained.is_err() {
        error!("Output sinks did not drain within {SINK_DRAIN_TIMEOUT:?}; aborting");
        failures.push(format!(
            "Output sinks did not drain within {SINK_DRAIN_TIMEOUT:?}"
        ));
        sinks.abort_all();
        while let Some(completed) = sinks.join_next().await {
            if let Err(error) = shutdown_completion(completed, false) {
                failures.push(format!("{error:#}"));
            }
        }
    }
    anyhow::ensure!(failures.is_empty(), "{}", failures.join("; "));
    Ok(())
}

fn unexpected_completion(completed: Option<Result<TaskResult, JoinError>>) -> anyhow::Result<()> {
    match completed {
        Some(Ok((name, result))) => {
            result.with_context(|| format!("{name} failed"))?;
            anyhow::bail!("{name} exited unexpectedly");
        }
        Some(Err(error)) => Err(error).context("Supervised task failed"),
        None => anyhow::bail!("No supervised tasks remaining"),
    }
}

fn shutdown_completion(
    completed: Result<TaskResult, JoinError>,
    signal_teardown: bool,
) -> anyhow::Result<()> {
    match completed {
        Ok((_, Err(error)))
            if signal_teardown && error.chain().any(|cause| cause.is::<ChannelClosed>()) =>
        {
            Ok(())
        }
        Ok((name, result)) => result.with_context(|| format!("{name} failed")),
        Err(error) if error.is_cancelled() => Ok(()),
        Err(error) => Err(error).context("Joining task during shutdown"),
    }
}
