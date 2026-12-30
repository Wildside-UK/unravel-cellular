// SPDX-FileCopyrightText: 2022-Present Nils Andreas Svee mailto:contact@lochnair.net (github @Lochnair)
//
// SPDX-License-Identifier: MPL-2.0

use std::collections::BTreeMap;
use std::io;

use log::{info, warn};
use netlink_bindings::{consts, rt_link, tc, traits::NetlinkRequest};
use netlink_socket2::tokio::{MulticastSocketRaw, NetlinkSocket};
use thiserror::Error;
use tokio::sync::{Mutex, mpsc};

use crate::platform::{InterfaceIssue, InterfaceStats, LinkMonitorOps, LinkUpdate, PlatformOps};
use crate::runtime::Direction;
use crate::settings::NetworkSettings;

const TC_H_ROOT: u32 = 0xffff_ffff;
const IFF_UP: u32 = rt_link::IfinfoFlags::Up as u32;
const IFF_LOWER_UP: u32 = rt_link::IfinfoFlags::LowerUp as u32;
// CAKE's link-layer framing (`atm`/`ptm` in tc).
const CAKE_ATM_ATM: u32 = 1;
const CAKE_ATM_PTM: u32 = 2;

#[derive(Debug, Error)]
pub(crate) enum NetlinkError {
    #[error("Couldn't find interface `{0}`")]
    InterfaceNotFound(String),

    #[error("Netlink error: {0}")]
    Netlink(#[from] io::Error),

    #[error("Netlink reply error: {0}")]
    Reply(#[from] netlink_socket2::ReplyError),

    #[error("Couldn't find root CAKE qdisc on interface `{0}`")]
    NoQdiscFound(String),

    #[error("Root CAKE qdisc on interface `{0}` has a zero handle; refusing to modify it")]
    ZeroQdiscHandle(String),

    #[error("No shaper interface configured for {0:?}")]
    NoShaperConfigured(Direction),

    #[error("Couldn't find interface statistics: `{0}`")]
    NoInterfaceStatsFound(String),
}

pub(crate) struct Platform {
    download_interface: Option<String>,
    upload_interface: Option<String>,
    measurement_bind_device: Option<String>,
    stats_socket: Mutex<NetlinkSocket>,
    shaper_socket: Mutex<NetlinkSocket>,
}

impl Platform {
    fn shaper_interface(&self, direction: Direction) -> Result<&str, NetlinkError> {
        let interface = match direction {
            Direction::Download => self.download_interface.as_deref(),
            Direction::Upload => self.upload_interface.as_deref(),
        };
        interface.ok_or(NetlinkError::NoShaperConfigured(direction))
    }

    fn watched_interfaces(&self) -> Vec<WatchedInterface> {
        let mut watched: Vec<WatchedInterface> = Vec::new();
        for interface in [
            self.download_interface.as_deref(),
            self.upload_interface.as_deref(),
        ]
        .into_iter()
        .flatten()
        {
            if !watched.iter().any(|w| w.name == interface) {
                watched.push(WatchedInterface {
                    name: interface.to_owned(),
                    require_qdisc: true,
                });
            }
        }
        if let Some(device) = self.measurement_bind_device.as_deref()
            && !watched.iter().any(|w| w.name == device)
        {
            watched.push(WatchedInterface {
                name: device.to_owned(),
                require_qdisc: false,
            });
        }
        watched
    }
    async fn root_qdisc(
        socket: &mut NetlinkSocket,
        interface: &str,
    ) -> Result<CakeQdisc, NetlinkError> {
        let ifindex = Self::find_interface(socket, interface).await?;
        let mut header = tc::Tcmsg::new();
        header.ifindex = ifindex;
        header.parent = TC_H_ROOT;
        // Qdisc GET uses the notification path; ECHO requests a unicast reply.
        let request = tc::Request::new()
            .set_flags(consts::NLM_F_ECHO as u16)
            .op_getqdisc_do(&header);

        let mut iter = socket.request(&request).await?;
        let (header, attrs) = iter.recv_one().await?;
        if attrs.get_kind().is_ok_and(|kind| kind == c"cake") {
            // A zero handle can let even a change-only request replace another kind.
            if header.handle == 0 {
                return Err(NetlinkError::ZeroQdiscHandle(interface.to_string()));
            }
            let (framing, overhead) = match attrs.get_options() {
                Ok(tc::OptionsMsg::Cake(cake)) => (
                    cake.get_atm().unwrap_or(0),
                    // The kernel sends a signed value.
                    cake.get_overhead().map_or(0, |overhead| overhead as i32),
                ),
                _ => (0, 0),
            };
            Ok(CakeQdisc {
                header,
                framing,
                overhead,
            })
        } else {
            Err(NetlinkError::NoQdiscFound(interface.to_string()))
        }
    }

    async fn link_mtu(socket: &mut NetlinkSocket, interface: &str) -> Result<u32, NetlinkError> {
        let mut request = rt_link::Request::new().op_getlink_do(&Default::default());
        request.encode().push_ifname_bytes(interface.as_bytes());

        let mut iter = socket.request(&request).await?;
        let (_, attrs) = iter
            .recv_one()
            .await
            .map_err(|_| NetlinkError::InterfaceNotFound(interface.to_string()))?;
        attrs
            .get_mtu()
            .map_err(|_| NetlinkError::InterfaceNotFound(interface.to_string()))
    }

    async fn find_interface(
        socket: &mut NetlinkSocket,
        interface: &str,
    ) -> Result<i32, NetlinkError> {
        let mut request = rt_link::Request::new().op_getlink_do(&Default::default());
        request.encode().push_ifname_bytes(interface.as_bytes());

        let mut iter = socket.request(&request).await?;
        let (header, _) = iter
            .recv_one()
            .await
            .map_err(|_| NetlinkError::InterfaceNotFound(interface.to_string()))?;
        Ok(header.ifi_index)
    }

    async fn link_info(
        socket: &mut NetlinkSocket,
        interface: &str,
    ) -> Result<Option<(i32, u32)>, NetlinkError> {
        let mut request = rt_link::Request::new().op_getlink_do(&Default::default());
        request.encode().push_ifname_bytes(interface.as_bytes());

        let mut iter = socket.request(&request).await?;
        match iter.recv_one().await {
            Ok((header, _)) => Ok(Some((header.ifi_index, header.ifi_flags))),
            Err(reply) if reply.as_io_error().raw_os_error() == Some(libc::ENODEV) => Ok(None),
            Err(reply) => Err(NetlinkError::Reply(reply)),
        }
    }

    async fn root_qdisc_handle(
        socket: &mut NetlinkSocket,
        ifindex: i32,
    ) -> Result<Option<u32>, NetlinkError> {
        let mut header = tc::Tcmsg::new();
        header.ifindex = ifindex;
        header.parent = TC_H_ROOT;
        let request = tc::Request::new()
            .set_flags(consts::NLM_F_ECHO as u16)
            .op_getqdisc_do(&header);

        let mut iter = socket.request(&request).await?;
        match iter.recv_one().await {
            Ok((header, attrs)) => {
                if attrs.get_kind().is_ok_and(|kind| kind == c"cake") && header.handle != 0 {
                    Ok(Some(header.handle))
                } else {
                    Ok(None)
                }
            }
            Err(reply)
                if matches!(
                    reply.as_io_error().raw_os_error(),
                    Some(libc::ENODEV | libc::ENOENT)
                ) =>
            {
                Ok(None)
            }
            Err(reply) => Err(NetlinkError::Reply(reply)),
        }
    }

    async fn snapshot_interface(
        socket: &mut NetlinkSocket,
        name: &str,
        require_qdisc: bool,
    ) -> Result<InterfaceSnapshot, NetlinkError> {
        let Some((ifindex, flags)) = Self::link_info(socket, name).await? else {
            return Ok(InterfaceSnapshot::default());
        };
        let qdisc_handle = if require_qdisc {
            Self::root_qdisc_handle(socket, ifindex).await?
        } else {
            None
        };
        Ok(InterfaceSnapshot {
            ifindex: Some(ifindex),
            flags,
            qdisc_handle,
        })
    }
}

impl PlatformOps for Platform {
    type StatsError = NetlinkError;
    type ShaperError = NetlinkError;
    type MonitorError = NetlinkError;
    type LinkMonitor = LinuxLinkMonitor;

    fn new(network: &NetworkSettings) -> Self {
        Self {
            download_interface: network.download_interface().map(str::to_owned),
            upload_interface: network.upload_interface().map(str::to_owned),
            measurement_bind_device: network.measurement_bind_device.clone(),
            stats_socket: Mutex::new(NetlinkSocket::new()),
            shaper_socket: Mutex::new(NetlinkSocket::new()),
        }
    }

    async fn read_stats(&self, interface: &str) -> Result<InterfaceStats, Self::StatsError> {
        let mut socket = self.stats_socket.lock().await;
        let mut request = rt_link::Request::new().op_getlink_do(&Default::default());
        request
            .encode()
            .push_ifname_bytes(interface.as_bytes())
            .push_ext_mask(1 /* RTEXT_FILTER_VF */);

        let mut iter = socket.request(&request).await?;
        while let Some(reply) = iter.recv().await {
            let (_, attrs) = reply?;
            if let Ok(stats) = attrs.get_stats64() {
                return Ok(InterfaceStats {
                    rx_bytes: stats.rx_bytes,
                    tx_bytes: stats.tx_bytes,
                });
            }
        }

        Err(NetlinkError::NoInterfaceStatsFound(interface.to_string()))
    }

    async fn validate_shaper(&self, direction: Direction) -> Result<(), Self::ShaperError> {
        let interface = self.shaper_interface(direction)?;
        let mut socket = self.shaper_socket.lock().await;
        Self::root_qdisc(&mut socket, interface).await?;
        Ok(())
    }

    /// The largest packet CAKE puts on the wire: the MTU plus CAKE's
    /// overhead, rounded up to whole ATM cells or PTM blocks as CAKE does.
    async fn wire_packet_bytes(
        &self,
        direction: Direction,
    ) -> Result<Option<u32>, Self::ShaperError> {
        let interface = self.shaper_interface(direction)?;
        let mut socket = self.shaper_socket.lock().await;
        let qdisc = Self::root_qdisc(&mut socket, interface).await?;
        let mtu = Self::link_mtu(&mut socket, interface).await?;
        Ok(Some(wire_bytes(mtu, qdisc.framing, qdisc.overhead)))
    }

    async fn set_rate(
        &self,
        direction: Direction,
        bandwidth_kbit: u64,
        dry_run: bool,
    ) -> Result<(), Self::ShaperError> {
        let interface = self.shaper_interface(direction)?;
        // Hold the lock through lookup and acknowledgement so requests sharing this socket
        // cannot consume each other's replies.
        let mut socket = self.shaper_socket.lock().await;
        let qdisc = Self::root_qdisc(&mut socket, interface).await?.header;

        if dry_run {
            info!(
                "dry-run: would set qdisc ifindex={} to {} kbit/s",
                qdisc.ifindex, bandwidth_kbit
            );
            return Ok(());
        }

        let bandwidth = bandwidth_kbit * 1000 / 8;
        let mut header = tc::Tcmsg::new();
        header.ifindex = qdisc.ifindex;
        header.parent = TC_H_ROOT;
        header.handle = qdisc.handle;
        // Modify only: CREATE/REPLACE could recreate a qdisc removed after lookup.
        let mut request = tc::Request::new().op_newqdisc_do(&header);
        request
            .encode()
            .push_kind(c"cake")
            .nested_options_cake()
            .push_base_rate64(bandwidth)
            .end_nested();

        let mut iter = socket.request(&request).await?;
        iter.recv_ack().await?;

        Ok(())
    }

    fn is_transient_shaper_error(err: &Self::ShaperError) -> bool {
        match err {
            NetlinkError::InterfaceNotFound(_)
            | NetlinkError::NoQdiscFound(_)
            | NetlinkError::ZeroQdiscHandle(_) => true,
            NetlinkError::Reply(reply) => matches!(
                reply.as_io_error().raw_os_error(),
                Some(libc::ENODEV | libc::ENOENT)
            ),
            _ => false,
        }
    }

    async fn open_link_monitor(&self) -> Result<Self::LinkMonitor, Self::MonitorError> {
        let interfaces = self.watched_interfaces();
        // Subscribe to multicast groups before taking the initial snapshot so
        // no kernel transition between snapshot and loop start can be missed.
        let mut multicast = MulticastSocketRaw::new(rt_link::PROTONUM)?;
        multicast.listen(libc::RTNLGRP_LINK)?;
        multicast.listen(libc::RTNLGRP_TC)?;

        let mut query_socket = NetlinkSocket::new();
        let mut snapshots = Vec::with_capacity(interfaces.len());
        for watched in &interfaces {
            snapshots.push(
                Self::snapshot_interface(&mut query_socket, &watched.name, watched.require_qdisc)
                    .await?,
            );
        }

        Ok(LinuxLinkMonitor {
            multicast,
            query_socket,
            tracker: LinkTracker::new(interfaces, snapshots),
        })
    }
}

pub(crate) struct LinuxLinkMonitor {
    multicast: MulticastSocketRaw,
    query_socket: NetlinkSocket,
    tracker: LinkTracker,
}

impl LinuxLinkMonitor {
    async fn resync(&mut self, tx: &mpsc::Sender<LinkUpdate>) -> Result<(), NetlinkError> {
        let was_all_healthy = self
            .tracker
            .watched
            .iter()
            .all(|state| state.last_issue.is_none());
        let mut updates = Vec::new();
        for index in 0..self.tracker.watched.len() {
            let name = self.tracker.watched[index].name.clone();
            let require_qdisc = self.tracker.watched[index].require_qdisc;
            let snapshot =
                Platform::snapshot_interface(&mut self.query_socket, &name, require_qdisc).await?;
            if let Some(update) = self.tracker.apply_resync(index, snapshot) {
                updates.push(update);
            }
        }
        let all_healthy = self
            .tracker
            .watched
            .iter()
            .all(|state| state.last_issue.is_none());
        if was_all_healthy
            && all_healthy
            && !updates.iter().any(|update| update.recreated)
            && let Some(first) = self.tracker.watched.first()
        {
            // Overrun while healthy may have hidden a brief outage on any watched
            // interface (including a non-shaper bind device); fold into one resync
            // recovery so probes flush and shaper rates replay if needed.
            let shaper_replaced = updates.iter().any(|update| update.shaper_replaced);
            updates.clear();
            updates.push(LinkUpdate {
                interface: first.name.clone(),
                issue: None,
                recreated: false,
                shaper_replaced,
                resynced: true,
            });
        } else {
            // Emit unhealthy transitions first, then recreations, then ordinary recoveries
            // so Runtime never sees a transient all-clear or misses a rebind mid-resync.
            updates.sort_by_key(|update| (update.issue.is_none(), !update.recreated));
        }
        for update in updates {
            if tx.send(update).await.is_err() {
                return Ok(());
            }
        }
        Ok(())
    }
}

impl LinkMonitorOps for LinuxLinkMonitor {
    type Error = NetlinkError;

    fn initial_issues(&self) -> BTreeMap<String, InterfaceIssue> {
        self.tracker.initial_issues()
    }

    async fn run(mut self, tx: mpsc::Sender<LinkUpdate>) -> Result<(), Self::Error> {
        loop {
            let (recv, buf) = match self.multicast.recv().await {
                Ok(msg) => msg,
                Err(err) if err.as_io_error().raw_os_error() == Some(libc::ENOBUFS) => {
                    warn!("Netlink multicast buffer overrun; resynchronizing interface state");
                    self.resync(&tx).await?;
                    continue;
                }
                Err(err) if err.as_io_error().kind() == io::ErrorKind::Interrupted => continue,
                Err(err) => return Err(NetlinkError::Reply(err)),
            };

            match recv.message_type {
                libc::RTM_NEWLINK => {
                    if buf.len() < rt_link::Ifinfomsg::len() {
                        continue;
                    }
                    let (header, attrs) = rt_link::OpGetlinkDo::decode_reply(buf);
                    let ifindex = header.ifi_index;
                    let flags = header.ifi_flags;
                    let ifname = attrs
                        .get_ifname()
                        .ok()
                        .and_then(|name| name.to_str().ok())
                        .map(str::to_owned);
                    let qdisc_on_attach = if self
                        .tracker
                        .is_unattached_qdisc_target(ifindex, ifname.as_deref())
                    {
                        Platform::root_qdisc_handle(&mut self.query_socket, ifindex).await?
                    } else {
                        None
                    };
                    for update in
                        self.tracker
                            .on_newlink(ifindex, flags, ifname.as_deref(), qdisc_on_attach)
                    {
                        if tx.send(update).await.is_err() {
                            return Ok(());
                        }
                    }
                }
                libc::RTM_DELLINK => {
                    if buf.len() < rt_link::Ifinfomsg::len() {
                        continue;
                    }
                    let (header, _) = rt_link::OpGetlinkDo::decode_reply(buf);
                    if let Some(update) = self.tracker.on_dellink(header.ifi_index)
                        && tx.send(update).await.is_err()
                    {
                        return Ok(());
                    }
                }
                libc::RTM_DELQDISC => {
                    if buf.len() < tc::Tcmsg::len() {
                        continue;
                    }
                    let (header, _) = tc::OpGetqdiscDo::decode_reply(buf);
                    if let Some(update) =
                        self.tracker
                            .on_delqdisc(header.ifindex, header.parent, header.handle)
                        && tx.send(update).await.is_err()
                    {
                        return Ok(());
                    }
                }
                libc::RTM_NEWQDISC => {
                    if buf.len() < tc::Tcmsg::len() {
                        continue;
                    }
                    let (header, attrs) = tc::OpGetqdiscDo::decode_reply(buf);
                    let is_cake = attrs.get_kind().is_ok_and(|kind| kind == c"cake");
                    if let Some(update) = self.tracker.on_newqdisc(
                        header.ifindex,
                        header.parent,
                        header.handle,
                        is_cake,
                    ) && tx.send(update).await.is_err()
                    {
                        return Ok(());
                    }
                }
                _ => {}
            }
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
struct WatchedInterface {
    name: String,
    require_qdisc: bool,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
struct InterfaceSnapshot {
    ifindex: Option<i32>,
    flags: u32,
    qdisc_handle: Option<u32>,
}

#[derive(Debug)]
struct WatchedState {
    name: String,
    require_qdisc: bool,
    ifindex: Option<i32>,
    flags: u32,
    qdisc_handle: Option<u32>,
    last_issue: Option<InterfaceIssue>,
}

impl WatchedState {
    fn evaluate_issue(&self) -> Option<InterfaceIssue> {
        if self.ifindex.is_none() {
            return Some(InterfaceIssue::Missing);
        }
        if self.flags & IFF_UP == 0 {
            return Some(InterfaceIssue::AdminDown);
        }
        if self.flags & IFF_LOWER_UP == 0 {
            return Some(InterfaceIssue::NoCarrier);
        }
        if self.require_qdisc && self.qdisc_handle.is_none() {
            return Some(InterfaceIssue::NoShaper);
        }
        None
    }

    fn detach(&mut self) {
        self.ifindex = None;
        self.flags = 0;
        self.qdisc_handle = None;
    }

    fn finish_update(&mut self, recreated: bool, shaper_replaced: bool) -> Option<LinkUpdate> {
        let issue = self.evaluate_issue();
        let changed = issue != self.last_issue || recreated || shaper_replaced;
        self.last_issue = issue;
        changed.then(|| LinkUpdate {
            interface: self.name.clone(),
            issue,
            recreated,
            shaper_replaced,
            resynced: false,
        })
    }
}

struct LinkTracker {
    watched: Vec<WatchedState>,
}

impl LinkTracker {
    fn new(interfaces: Vec<WatchedInterface>, snapshots: Vec<InterfaceSnapshot>) -> Self {
        let watched = interfaces
            .into_iter()
            .zip(snapshots)
            .map(|(watched, snap)| {
                let mut state = WatchedState {
                    name: watched.name,
                    require_qdisc: watched.require_qdisc,
                    ifindex: snap.ifindex,
                    flags: snap.flags,
                    qdisc_handle: snap.qdisc_handle,
                    last_issue: None,
                };
                state.last_issue = state.evaluate_issue();
                state
            })
            .collect();
        Self { watched }
    }

    fn initial_issues(&self) -> BTreeMap<String, InterfaceIssue> {
        self.watched
            .iter()
            .filter_map(|state| Some((state.name.clone(), state.last_issue?)))
            .collect()
    }

    fn is_unattached_qdisc_target(&self, ifindex: i32, ifname: Option<&str>) -> bool {
        let Some(name) = ifname else {
            return false;
        };
        self.watched.iter().any(|state| {
            state.require_qdisc && state.name == name && state.ifindex != Some(ifindex)
        })
    }

    fn apply_resync(&mut self, index: usize, snap: InterfaceSnapshot) -> Option<LinkUpdate> {
        let state = &mut self.watched[index];
        let old_ifindex = state.ifindex;
        let recreated = snap.ifindex.is_some() && old_ifindex != snap.ifindex;
        // Overrun may have dropped a delete+recreate with the same handle, so
        // conservatively request rate replay for any present required qdisc.
        let shaper_replaced = !recreated && state.require_qdisc && snap.qdisc_handle.is_some();

        state.ifindex = snap.ifindex;
        state.flags = snap.flags;
        state.qdisc_handle = snap.qdisc_handle;
        state.finish_update(recreated, shaper_replaced)
    }

    fn on_newlink(
        &mut self,
        ifindex: i32,
        flags: u32,
        ifname: Option<&str>,
        qdisc_on_attach: Option<u32>,
    ) -> Vec<LinkUpdate> {
        let mut updates = Vec::new();

        if let Some(pos) = self
            .watched
            .iter()
            .position(|state| state.ifindex == Some(ifindex))
        {
            let renamed_away = ifname.is_some_and(|name| name != self.watched[pos].name);
            let state = &mut self.watched[pos];
            if renamed_away {
                state.detach();
                if let Some(update) = state.finish_update(false, false) {
                    updates.push(update);
                }
            } else {
                state.flags = flags;
                if let Some(update) = state.finish_update(false, false) {
                    updates.push(update);
                }
                return updates;
            }
        }

        if let Some(name) = ifname
            && let Some(state) = self
                .watched
                .iter_mut()
                .find(|state| state.name == name && state.ifindex != Some(ifindex))
        {
            state.ifindex = Some(ifindex);
            state.flags = flags;
            state.qdisc_handle = state.require_qdisc.then_some(qdisc_on_attach).flatten();
            if let Some(update) = state.finish_update(true, false) {
                updates.push(update);
            }
        }

        updates
    }

    fn on_dellink(&mut self, ifindex: i32) -> Option<LinkUpdate> {
        let state = self
            .watched
            .iter_mut()
            .find(|state| state.ifindex == Some(ifindex))?;
        state.detach();
        state.finish_update(false, false)
    }

    fn on_delqdisc(&mut self, ifindex: i32, parent: u32, handle: u32) -> Option<LinkUpdate> {
        if parent != TC_H_ROOT {
            return None;
        }
        let state = self
            .watched
            .iter_mut()
            .find(|state| state.require_qdisc && state.ifindex == Some(ifindex))?;
        // Guard against a late DELQDISC for an old handle clobbering a new CAKE qdisc.
        if state.qdisc_handle != Some(handle) {
            return None;
        }
        state.qdisc_handle = None;
        state.finish_update(false, false)
    }

    fn on_newqdisc(
        &mut self,
        ifindex: i32,
        parent: u32,
        handle: u32,
        is_cake: bool,
    ) -> Option<LinkUpdate> {
        if parent != TC_H_ROOT {
            return None;
        }
        let state = self
            .watched
            .iter_mut()
            .find(|state| state.require_qdisc && state.ifindex == Some(ifindex))?;

        if !is_cake || handle == 0 {
            state.qdisc_handle = None;
            return state.finish_update(false, false);
        }

        let old_handle = state.qdisc_handle.replace(handle);
        let qdisc_replaced = old_handle.is_some_and(|old| old != handle);
        state.finish_update(false, qdisc_replaced)
    }
}

struct CakeQdisc {
    header: tc::Tcmsg,
    framing: u32,
    overhead: i32,
}

fn wire_bytes(mtu: u32, framing: u32, overhead: i32) -> u32 {
    let len = (i64::from(mtu) + i64::from(overhead)).max(0) as u64;
    let len = match framing {
        // 48 payload bytes per 53-byte cell.
        CAKE_ATM_ATM => len.div_ceil(48) * 53,
        // One extra byte per 64.
        CAKE_ATM_PTM => len + len.div_ceil(64),
        _ => len,
    };
    u32::try_from(len).unwrap_or(u32::MAX)
}

pub(crate) fn validate_settings(settings: &crate::settings::Settings, report: &mut garde::Report) {
    if settings.network.measurement_fib.is_some() {
        report.append(
            garde::Path::new("network").join("measurement_fib"),
            garde::Error::new("only supported on FreeBSD"),
        );
    }
}

pub(crate) fn warn_platform_limitations() {}
