// SPDX-FileCopyrightText: 2026-Present Nils Andreas Svee mailto:contact@lochnair.net (github @Lochnair)
//
// SPDX-License-Identifier: MPL-2.0

use std::collections::BTreeMap;
use std::fmt;

use tokio::sync::mpsc;

use crate::runtime::Direction;
use crate::settings::NetworkSettings;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct InterfaceStats {
    pub(crate) rx_bytes: u64,
    pub(crate) tx_bytes: u64,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[cfg_attr(not(target_os = "linux"), allow(dead_code))]
pub(crate) enum InterfaceIssue {
    Missing,
    AdminDown,
    NoCarrier,
    NoShaper,
}

impl InterfaceIssue {
    pub(crate) fn as_str(self) -> &'static str {
        match self {
            InterfaceIssue::Missing => "missing",
            InterfaceIssue::AdminDown => "admin_down",
            InterfaceIssue::NoCarrier => "no_carrier",
            InterfaceIssue::NoShaper => "no_shaper",
        }
    }
}

impl fmt::Display for InterfaceIssue {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct LinkUpdate {
    pub(crate) interface: String,
    pub(crate) issue: Option<InterfaceIssue>,
    /// True when the interface's OS identity changed (recreated or renamed in),
    /// signaling that interface-bound probe sockets must be reopened.
    pub(crate) recreated: bool,
    /// True when the configured shaper was replaced in-place.
    pub(crate) shaper_replaced: bool,
    /// True when the link monitor resynchronized after missing events (e.g. RTNL
    /// overrun), so a brief outage may have occurred while healthy.
    pub(crate) resynced: bool,
}

pub(crate) trait LinkMonitorOps: Send + 'static {
    type Error: std::error::Error + Send + Sync + 'static;

    fn initial_issues(&self) -> BTreeMap<String, InterfaceIssue>;

    async fn run(self, tx: mpsc::Sender<LinkUpdate>) -> Result<(), Self::Error>;
}

pub(crate) trait PlatformOps: Sized {
    type StatsError: std::error::Error;
    type ShaperError: std::error::Error;
    type MonitorError: std::error::Error + Send + Sync + 'static;
    type LinkMonitor: LinkMonitorOps<Error = Self::MonitorError>;

    fn new(network: &NetworkSettings) -> Self;

    async fn read_stats(&self, interface: &str) -> Result<InterfaceStats, Self::StatsError>;

    async fn validate_shaper(&self, direction: Direction) -> Result<(), Self::ShaperError>;

    async fn wire_packet_bytes(
        &self,
        direction: Direction,
    ) -> Result<Option<u32>, Self::ShaperError>;

    async fn set_rate(
        &self,
        direction: Direction,
        bandwidth_kbit: u64,
        dry_run: bool,
    ) -> Result<(), Self::ShaperError>;

    fn is_transient_shaper_error(_err: &Self::ShaperError) -> bool {
        false
    }

    async fn open_link_monitor(&self) -> Result<Self::LinkMonitor, Self::MonitorError>;
}

#[cfg_attr(target_os = "linux", path = "linux.rs")]
#[cfg_attr(target_os = "freebsd", path = "freebsd.rs")]
#[cfg_attr(target_os = "macos", path = "macos.rs")]
mod imp;

pub(crate) use imp::{Platform, validate_settings, warn_platform_limitations};

#[cfg(not(any(target_os = "linux", target_os = "freebsd", target_os = "macos")))]
compile_error!("unRAVEL supports only Linux, FreeBSD, and macOS");
