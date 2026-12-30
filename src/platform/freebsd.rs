// SPDX-FileCopyrightText: 2026-Present Nils Andreas Svee mailto:contact@lochnair.net (github @Lochnair)
//
// SPDX-License-Identifier: MPL-2.0

use std::collections::BTreeMap;
use std::convert::Infallible;
use std::ffi::CString;
use std::io;
use std::mem::{MaybeUninit, size_of};
use std::ptr;

use log::{debug, warn};
use tokio::sync::mpsc;

use crate::platform::{InterfaceIssue, InterfaceStats, LinkMonitorOps, LinkUpdate, PlatformOps};
use crate::runtime::Direction;
use crate::settings::NetworkSettings;

#[derive(Debug, thiserror::Error)]
pub(crate) enum FreeBsdInterfaceStatsError {
    #[error("interface name contains a NUL byte")]
    InterfaceNameContainsNul(#[source] std::ffi::NulError),

    #[error("interface `{interface}` was not found")]
    InterfaceNotFound {
        interface: String,
        #[source]
        source: io::Error,
    },

    #[error("failed to query statistics for interface `{interface}`")]
    Sysctl {
        interface: String,
        #[source]
        source: io::Error,
    },

    #[error(
        "unexpected interface-statistics response size for `{interface}`: \
         expected {expected} bytes, received {actual}"
    )]
    UnexpectedResponseSize {
        interface: String,
        expected: usize,
        actual: usize,
    },
}

#[derive(Debug, Default)]
pub(crate) struct Platform {}

pub(crate) struct NoopLinkMonitor;

impl LinkMonitorOps for NoopLinkMonitor {
    type Error = Infallible;

    fn initial_issues(&self) -> BTreeMap<String, InterfaceIssue> {
        BTreeMap::new()
    }

    async fn run(self, _tx: mpsc::Sender<LinkUpdate>) -> Result<(), Self::Error> {
        std::future::pending().await
    }
}

impl PlatformOps for Platform {
    type StatsError = FreeBsdInterfaceStatsError;
    type ShaperError = Infallible;
    type MonitorError = Infallible;
    type LinkMonitor = NoopLinkMonitor;

    fn new(_network: &NetworkSettings) -> Self {
        Self {}
    }

    async fn read_stats(&self, interface: &str) -> Result<InterfaceStats, Self::StatsError> {
        let interface_name = CString::new(interface)
            .map_err(FreeBsdInterfaceStatsError::InterfaceNameContainsNul)?;
        let interface_index = unsafe { libc::if_nametoindex(interface_name.as_ptr()) };
        if interface_index == 0 {
            return Err(FreeBsdInterfaceStatsError::InterfaceNotFound {
                interface: interface.to_string(),
                source: io::Error::last_os_error(),
            });
        }

        let mib = [
            libc::CTL_NET,
            libc::PF_LINK,
            libc::NETLINK_GENERIC,
            libc::IFMIB_IFDATA,
            interface_index as libc::c_int,
            libc::IFDATA_GENERAL,
        ];

        let mut ifmd = MaybeUninit::<libc::ifmibdata>::uninit();
        let mut returned_len = size_of::<libc::ifmibdata>();

        let result = unsafe {
            libc::sysctl(
                mib.as_ptr(),
                mib.len() as libc::c_uint,
                ifmd.as_mut_ptr().cast::<libc::c_void>(),
                &mut returned_len,
                ptr::null(),
                0,
            )
        };

        if result == -1 {
            return Err(FreeBsdInterfaceStatsError::Sysctl {
                interface: interface.to_string(),
                source: io::Error::last_os_error(),
            });
        }

        let expected_len = size_of::<libc::ifmibdata>();
        if returned_len != expected_len {
            return Err(FreeBsdInterfaceStatsError::UnexpectedResponseSize {
                interface: interface.to_string(),
                expected: expected_len,
                actual: returned_len,
            });
        }

        let ifmd = unsafe { ifmd.assume_init() };

        Ok(InterfaceStats {
            rx_bytes: ifmd.ifmd_data.ifi_ibytes,
            tx_bytes: ifmd.ifmd_data.ifi_obytes,
        })
    }

    async fn set_rate(
        &self,
        direction: Direction,
        bandwidth_kbit: u64,
        dry_run: bool,
    ) -> Result<(), Self::ShaperError> {
        debug!(
            "Ignoring traffic-control rate request of {} kbit/s for {} (dry_run={})",
            bandwidth_kbit,
            direction.as_str(),
            dry_run
        );
        Ok(())
    }

    async fn validate_shaper(&self, _direction: Direction) -> Result<(), Self::ShaperError> {
        Ok(())
    }

    async fn wire_packet_bytes(
        &self,
        _direction: Direction,
    ) -> Result<Option<u32>, Self::ShaperError> {
        Ok(None)
    }

    async fn open_link_monitor(&self) -> Result<Self::LinkMonitor, Self::MonitorError> {
        Ok(NoopLinkMonitor)
    }
}

pub(crate) fn validate_settings(settings: &crate::settings::Settings, report: &mut garde::Report) {
    if settings.network.measurement_bind_device.is_some() {
        report.append(
            garde::Path::new("network").join("measurement_bind_device"),
            garde::Error::new("only supported on Linux"),
        );
    }
    if settings.network.measurement_mark.is_some() {
        report.append(
            garde::Path::new("network").join("measurement_mark"),
            garde::Error::new("only supported on Linux"),
        );
    }
}

pub(crate) fn warn_platform_limitations() {
    warn!(
        "Traffic control is unavailable on FreeBSD; requested rate changes will be calculated but not applied."
    );
}
