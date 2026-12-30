// SPDX-FileCopyrightText: 2026-Present Nils Andreas Svee mailto:contact@lochnair.net (github @Lochnair)
//
// SPDX-License-Identifier: MPL-2.0

//! OpenWrt ubus transport for `unravel.<instance>`.

use std::{path::Path, sync::Arc};

use log::info;
use tokio_ubus::{DEFAULT_SOCKET, Object, Server, Table, Value};

use super::{
    DirectionHistorySnapshot, DirectionStatus, HistorySnapshot, Method, ReflectorSnapshot,
    ReflectorsSnapshot, Reply, State, StatusSnapshot,
};

pub(super) struct UbusServer {
    server: Server,
}

pub(super) fn available() -> bool {
    if !Path::new(DEFAULT_SOCKET).exists() {
        info!("No ubus socket at {DEFAULT_SOCKET}; not publishing ubus status");
        return false;
    }
    true
}

impl UbusServer {
    pub(super) fn new(state: Arc<State>, instance: &str) -> Self {
        let mut object = Object::new(format!("unravel.{instance}"));
        for &method in Method::ALL {
            let state = Arc::clone(&state);
            object = object.method(method.name(), move |_| {
                let reply = Table::from(state.call(method));
                async move { Ok(Some(reply)) }
            });
        }
        Self {
            server: Server::new().object(object),
        }
    }

    pub(super) async fn run(self) -> anyhow::Result<()> {
        self.server.run().await
    }
}

impl From<Reply> for Table {
    fn from(reply: Reply) -> Self {
        match reply {
            Reply::Status(snapshot) => Self::from(snapshot),
            Reply::History(snapshot) => Self::from(snapshot),
            Reply::Reflectors(snapshot) => Self::from(snapshot),
        }
    }
}

impl From<StatusSnapshot> for Table {
    fn from(snapshot: StatusSnapshot) -> Self {
        let mut table = Table::new()
            .with("version", snapshot.version)
            .with("instance", snapshot.instance)
            .with("law", snapshot.law)
            .with("dry_run", snapshot.dry_run)
            .with("uptime", snapshot.uptime)
            .with("healthy", snapshot.healthy)
            .with("reflectors", snapshot.reflectors);
        if !snapshot.link_issues.is_empty() {
            let mut issues = Table::new();
            for (interface, issue) in snapshot.link_issues {
                issues.push(interface, issue);
            }
            table.push("link_issues", issues);
        }
        if let Some(download) = snapshot.download {
            table.push("download", Table::from(download));
        }
        if let Some(upload) = snapshot.upload {
            table.push("upload", Table::from(upload));
        }
        table
    }
}

impl From<DirectionStatus> for Table {
    fn from(direction: DirectionStatus) -> Self {
        let mut entry = Table::new()
            .with("interface", direction.interface)
            .with("base_kbps", direction.base_kbps)
            .with("min_kbps", direction.min_kbps);
        if let Some(max) = direction.max_kbps {
            entry.push("max_kbps", max);
        }
        if let Some(rate) = direction.rate_kbps {
            entry.push("rate_kbps", rate);
        }
        if let Some(load) = direction.traffic_kbps {
            entry.push("traffic_kbps", load);
        }
        if let Some(delay) = direction.delay_us {
            entry.push("delay_us", delay);
        }
        if let Some(threshold) = direction.delay_threshold_us {
            entry.push("delay_threshold_us", threshold);
        }
        entry
    }
}

impl From<HistorySnapshot> for Table {
    fn from(snapshot: HistorySnapshot) -> Self {
        let mut table = Table::new()
            .with("interval", snapshot.interval)
            .with("window", snapshot.window);
        if let Some(download) = snapshot.download {
            table.push("download", Table::from(download));
        }
        if let Some(upload) = snapshot.upload {
            table.push("upload", Table::from(upload));
        }
        table
    }
}

impl From<DirectionHistorySnapshot> for Table {
    fn from(history: DirectionHistorySnapshot) -> Self {
        let series =
            |values: Vec<Option<i32>>| values.into_iter().map(Value::from).collect::<Vec<Value>>();
        let mut table = Table::new()
            .with("rate_kbps", series(history.rate_kbps))
            .with("traffic_kbps", series(history.traffic_kbps));
        if let Some(delay) = history.delay_us {
            table.push("delay_us", series(delay));
        }
        table
    }
}

impl From<ReflectorsSnapshot> for Table {
    fn from(snapshot: ReflectorsSnapshot) -> Self {
        let list = snapshot
            .reflectors
            .into_iter()
            .map(|entry| Value::Table(Table::from(entry)))
            .collect::<Vec<_>>();
        Table::new().with("reflectors", list)
    }
}

impl From<ReflectorSnapshot> for Table {
    fn from(reflector: ReflectorSnapshot) -> Self {
        let mut entry = Table::new()
            .with("reflector", reflector.reflector)
            .with("protocol", reflector.protocol)
            .with("role", reflector.role)
            .with("ready", reflector.ready);
        if let Some(probes) = reflector.probes {
            entry.push("probes", probes);
        }
        if let Some(loss_pct) = reflector.loss_pct {
            entry.push("loss_pct", loss_pct);
        }
        if let Some(rtt_us) = reflector.rtt_us {
            entry.push("rtt_us", rtt_us);
        }
        if let Some(rtt_avg_us) = reflector.rtt_avg_us {
            entry.push("rtt_avg_us", rtt_avg_us);
        }
        if let Some(rtt_min_us) = reflector.rtt_min_us {
            entry.push("rtt_min_us", rtt_min_us);
        }
        if let Some(jitter_us) = reflector.jitter_us {
            entry.push("jitter_us", jitter_us);
        }
        if let Some(last_reply_ms) = reflector.last_reply_ms {
            entry.push("last_reply_ms", last_reply_ms);
        }
        if let Some(one_way) = reflector.one_way {
            entry.push("one_way", one_way);
        }
        entry
    }
}
