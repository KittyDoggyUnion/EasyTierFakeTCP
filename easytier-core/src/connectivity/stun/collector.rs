//! Per-instance STUN state and background detection lifecycle.

use std::{
    collections::BTreeSet,
    net::{IpAddr, Ipv4Addr, Ipv6Addr, SocketAddr},
    sync::{
        Arc, Mutex, RwLock,
        atomic::{AtomicBool, Ordering},
    },
    time::{Duration, SystemTime, UNIX_EPOCH},
};

use async_trait::async_trait;
use rand::seq::IteratorRandom as _;
use serde::{Deserialize, Serialize};
use tokio::task::JoinSet;

use crate::{
    config::{
        DEFAULT_TCP_STUN_SERVERS, DEFAULT_TCP_V6_STUN_SERVERS, DEFAULT_UDP_STUN_SERVERS,
        DEFAULT_UDP_V6_STUN_SERVERS, default_stun_servers,
    },
    proto::common::{NatProbe, NatType, StunInfo},
    socket::{
        IpVersion, SocketContext,
        udp::{VirtualUdpSocket, VirtualUdpSocketFactory},
    },
};

use super::client::{
    HostResolverIter, StunDnsRuntime, StunNatTypeDetectResult, StunSocketRuntime,
    TcpNatTypeDetector, UdpNatTypeDetector, stun_udp_bind_options, tcp_bind_request,
    udp_bind_request,
};

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct StunServerConfig {
    pub udp_servers: Vec<String>,
    pub tcp_servers: Vec<String>,
    pub udp_v6_servers: Vec<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub tcp_v6_servers: Vec<String>,
}

impl Default for StunServerConfig {
    fn default() -> Self {
        Self {
            udp_servers: default_stun_servers(DEFAULT_UDP_STUN_SERVERS),
            tcp_servers: default_stun_servers(DEFAULT_TCP_STUN_SERVERS),
            udp_v6_servers: default_stun_servers(DEFAULT_UDP_V6_STUN_SERVERS),
            tcp_v6_servers: default_stun_servers(DEFAULT_TCP_V6_STUN_SERVERS),
        }
    }
}

#[async_trait]
#[auto_impl::auto_impl(&, Arc, Box)]
pub trait StunInfoProvider: Send + Sync {
    fn get_stun_info(&self) -> StunInfo;

    fn tcp_trial_history(&self) -> Option<(i64, [SocketAddr; 3])> {
        None
    }

    /// Subset of normal fallback addresses corroborated by a successful
    /// UDP observation in this generation. Older providers opt out.
    fn udp_prediction_egresses(&self, _observed_at: i64) -> Vec<Ipv4Addr> {
        Vec::new()
    }

    /// Optional proof for disambiguating a mixed UDP/TCP address list.
    /// Providers without the full, unfiltered observation set opt out.
    fn unique_udp_egress(&self, _stamp: i64) -> Option<Ipv4Addr> {
        None
    }

    /// Verified, local-only observations. Older providers have no seed.
    fn udp_pool_seed(&self, _at: i64) -> Vec<(SocketAddr, SocketAddr)> {
        Vec::new()
    }

    /// Responding UDP STUN destinations, with priority for distinct IPv4 egresses.
    fn udp_prediction_servers(&self) -> Vec<SocketAddr> {
        Vec::new()
    }

    async fn get_udp_port_mapping(&self, local_port: u16) -> anyhow::Result<SocketAddr>;

    async fn get_tcp_port_mapping(&self, local_port: u16) -> anyhow::Result<SocketAddr>;

    fn update_stun_info(&self);
}

#[async_trait]
#[auto_impl::auto_impl(&, Arc, Box)]
pub trait StunSocketMapper<S>: StunInfoProvider + Send + Sync
where
    S: VirtualUdpSocket,
{
    async fn get_udp_port_mapping_with_socket(&self, socket: Arc<S>) -> anyhow::Result<SocketAddr>;
}

// A pattern is evidence, not a destination. The first dial always uses a
// freshly measured address. A step must continue exactly through the new
// binding and be agreed by both peers before a silent retry can project it.
const TCP_RECHECK_SECS: u64 = 600;
const TCP_RECENT_SECS: i64 = 24;

pub(crate) fn revalidated_tcp_history(observed_at: i64) -> bool {
    unix_timestamp().saturating_sub(observed_at) > TCP_RECENT_SECS
}

fn tcp_step_evidence(
    observed_at: i64,
    now: i64,
    mappings: [SocketAddr; 3],
) -> Option<(i64, [SocketAddr; 3])> {
    let age = now.checked_sub(observed_at)?;
    if observed_at <= 0 || !(0..=TCP_RECHECK_SECS as i64).contains(&age) {
        return None;
    }
    if age > TCP_RECENT_SECS {
        let [a, b, c] = mappings;
        let delta = i32::from(b.port()) - i32::from(a.port());
        if !a.is_ipv4()
            || a.ip() != b.ip()
            || b.ip() != c.ip()
            || !matches!(delta, -8..=-1 | 1..=8)
            || i32::from(c.port()) - i32::from(b.port()) != delta
        {
            return None;
        }
    }
    Some((observed_at, mappings))
}

// Keep the result used by the scheduler and its display metadata under one
// lock. A failed request preserves the result, whereas a completed Unknown
// still replaces it, as before. Only the display retains a known classification.
#[derive(Clone, Default)]
struct ProbeSample {
    result: Option<StunNatTypeDetectResult>,
    status: NatProbe,
}

impl ProbeSample {
    fn record(&mut self, result: anyhow::Result<StunNatTypeDetectResult>, now: i64) {
        use crate::proto::common::nat_probe::State;
        self.status.observed_at = now;
        let state = match result {
            Ok(value) => {
                let kind = value.nat_type();
                self.result = Some(value);
                if kind == NatType::Unknown {
                    State::Unknown
                } else {
                    self.status.last_success_at = now;
                    self.status.last_success_type = kind as i32;
                    State::Success
                }
            }
            Err(error) if super::client::is_probe_timeout(&error) => State::Timeout,
            Err(_) => State::Failed,
        };
        self.status.state = state as i32;
    }
}

pub struct StunInfoCollector<R, D: ?Sized>
where
    R: StunSocketRuntime,
    D: StunDnsRuntime,
{
    runtime: Arc<R>,
    dns: Arc<D>,
    udp_socket_context: SocketContext,
    tcp_socket_context: SocketContext,
    stun_servers: Arc<RwLock<Vec<String>>>,
    tcp_stun_servers: Arc<RwLock<Vec<String>>>,
    stun_servers_v6: Arc<RwLock<Vec<String>>>,
    tcp_stun_servers_v6: Vec<String>,
    udp_nat_test_result: Arc<RwLock<ProbeSample>>,
    tcp_nat_test_result: Arc<RwLock<ProbeSample>>,
    public_ipv6: Arc<RwLock<Option<Ipv6Addr>>>,
    nat_test_result_time: Arc<RwLock<i64>>,
    redetect_notify: Arc<tokio::sync::Notify>,
    tasks: Mutex<JoinSet<()>>,
    started: AtomicBool,
}

impl<R, D> StunInfoCollector<R, D>
where
    R: StunSocketRuntime,
    D: StunDnsRuntime + ?Sized,
{
    pub fn new(
        runtime: Arc<R>,
        dns: Arc<D>,
        socket_context: SocketContext,
        udp_stun_servers: Vec<String>,
        tcp_stun_servers: Vec<String>,
        stun_servers_v6: Vec<String>,
    ) -> Self {
        Self::new_with_socket_contexts(
            runtime,
            dns,
            socket_context.clone(),
            socket_context,
            udp_stun_servers,
            tcp_stun_servers,
            stun_servers_v6,
        )
    }

    pub fn new_with_socket_contexts(
        runtime: Arc<R>,
        dns: Arc<D>,
        udp_socket_context: SocketContext,
        tcp_socket_context: SocketContext,
        udp_stun_servers: Vec<String>,
        tcp_stun_servers: Vec<String>,
        stun_servers_v6: Vec<String>,
    ) -> Self {
        Self::new_with_server_config(
            runtime,
            dns,
            udp_socket_context,
            tcp_socket_context,
            StunServerConfig {
                udp_servers: udp_stun_servers,
                tcp_servers: tcp_stun_servers,
                udp_v6_servers: stun_servers_v6,
                tcp_v6_servers: Vec::new(),
            },
        )
    }

    pub fn new_with_server_config(
        runtime: Arc<R>,
        dns: Arc<D>,
        udp_socket_context: SocketContext,
        tcp_socket_context: SocketContext,
        servers: StunServerConfig,
    ) -> Self {
        Self {
            runtime,
            dns,
            udp_socket_context,
            tcp_socket_context,
            stun_servers: Arc::new(RwLock::new(servers.udp_servers)),
            tcp_stun_servers: Arc::new(RwLock::new(servers.tcp_servers)),
            stun_servers_v6: Arc::new(RwLock::new(servers.udp_v6_servers)),
            tcp_stun_servers_v6: servers.tcp_v6_servers,
            udp_nat_test_result: Arc::default(),
            tcp_nat_test_result: Arc::default(),
            public_ipv6: Arc::new(RwLock::new(None)),
            nat_test_result_time: Arc::new(RwLock::new(unix_timestamp())),
            redetect_notify: Arc::new(tokio::sync::Notify::new()),
            tasks: Mutex::new(JoinSet::new()),
            started: AtomicBool::new(false),
        }
    }

    pub fn new_with_default_servers(
        runtime: Arc<R>,
        dns: Arc<D>,
        socket_context: SocketContext,
    ) -> Self {
        Self::new_with_default_servers_and_socket_contexts(
            runtime,
            dns,
            socket_context.clone(),
            socket_context,
        )
    }

    pub fn new_with_default_servers_and_socket_contexts(
        runtime: Arc<R>,
        dns: Arc<D>,
        udp_socket_context: SocketContext,
        tcp_socket_context: SocketContext,
    ) -> Self {
        Self::new_with_server_config(
            runtime,
            dns,
            udp_socket_context,
            tcp_socket_context,
            StunServerConfig::default(),
        )
    }

    pub fn set_stun_servers(&self, stun_servers: Vec<String>) {
        *self.stun_servers.write().unwrap() = stun_servers;
    }

    pub fn set_stun_servers_v6(&self, stun_servers_v6: Vec<String>) {
        *self.stun_servers_v6.write().unwrap() = stun_servers_v6;
    }

    pub fn set_tcp_stun_servers(&self, stun_servers: Vec<String>) {
        *self.tcp_stun_servers.write().unwrap() = stun_servers;
    }

    pub fn get_default_servers() -> Vec<String> {
        StunServerConfig::default().udp_servers
    }

    pub fn get_default_tcp_servers() -> Vec<String> {
        StunServerConfig::default().tcp_servers
    }

    pub fn get_default_servers_v6() -> Vec<String> {
        StunServerConfig::default().udp_v6_servers
    }

    async fn get_public_ipv6(
        runtime: Arc<R>,
        dns: Arc<D>,
        socket_context: SocketContext,
        servers: &[String],
    ) -> Option<Ipv6Addr> {
        let mut resolver = HostResolverIter::new(
            dns,
            socket_context.clone().with_ip_version(IpVersion::V6),
            servers.to_vec(),
            10,
            true,
        );
        while let Some(server) = resolver.next().await {
            let socket = runtime
                .bind_udp(stun_udp_bind_options(
                    socket_context.clone(),
                    IpVersion::V6,
                    SocketAddr::new(Ipv6Addr::UNSPECIFIED.into(), 0),
                ))
                .await
                .ok()?;
            let response = udp_bind_request(socket, server).await;
            tracing::debug!(?response, "finish ipv6 udp nat type detect");
            if let Ok(Some(IpAddr::V6(ip))) =
                response.map(|response| response.mapped_socket_addr.map(|addr| addr.ip()))
            {
                return Some(ip);
            }
        }
        None
    }

    async fn get_tcp_public_ipv6(
        runtime: Arc<R>,
        dns: Arc<D>,
        socket_context: SocketContext,
        servers: &[String],
    ) -> Option<Ipv6Addr> {
        let mut resolver = HostResolverIter::new(
            dns,
            socket_context.clone().with_ip_version(IpVersion::V6),
            servers.to_vec(),
            1,
            true,
        );
        while let Some(server) = resolver.next().await {
            let response =
                tcp_bind_request(runtime.clone(), socket_context.clone(), server, 0).await;
            tracing::debug!(?response, "finish ipv6 tcp stun probe");
            if let Ok(Some(SocketAddr::V6(addr))) =
                response.map(|response| response.mapped_socket_addr)
            {
                return Some(*addr.ip());
            }
        }
        None
    }

    fn start_stun_routine(&self) {
        if self.started.swap(true, Ordering::AcqRel) {
            return;
        }

        let runtime = self.runtime.clone();
        let dns = self.dns.clone();
        let socket_context = self.udp_socket_context.clone();
        let stun_servers = self.stun_servers.clone();
        let udp_nat_test_result = self.udp_nat_test_result.clone();
        let nat_test_time = self.nat_test_result_time.clone();
        let redetect_notify = self.redetect_notify.clone();
        self.tasks.lock().unwrap().spawn(async move {
            loop {
                let servers = sampled_servers(&stun_servers.read().unwrap());
                let detector = UdpNatTypeDetector::new(
                    runtime.clone(),
                    dns.clone(),
                    socket_context.clone(),
                    servers,
                    1,
                );
                let mut result = detector.detect_nat_type(0).await;
                tracing::debug!(?result, "finish udp nat type detect");

                let nat_type = result
                    .as_ref()
                    .map(StunNatTypeDetectResult::nat_type)
                    .unwrap_or(NatType::Unknown);
                if nat_type == NatType::Symmetric {
                    let old_result = result.as_mut().unwrap();
                    tracing::debug!(?old_result, "start get extra bind result");
                    for server in old_result.collect_available_stun_server() {
                        let extra = detector.get_extra_bind_result(0, server).await;
                        tracing::debug!(?extra, "finish udp nat type detect with another port");
                        if let Ok(response) = extra {
                            old_result.extra_bind_test = Some(response);
                            break;
                        }
                    }
                }

                let mut sleep_sec = 10;
                let now = unix_timestamp();
                if let Ok(sample) = &result {
                    *nat_test_time.write().unwrap() = now;
                    let completed_extra_test = sample.extra_bind_test.is_some();
                    if nat_type != NatType::Unknown
                        && (nat_type != NatType::Symmetric || completed_extra_test)
                    {
                        sleep_sec = 600;
                    }
                }
                udp_nat_test_result.write().unwrap().record(result, now);

                tokio::select! {
                    _ = redetect_notify.notified() => {}
                    _ = crate::foundation::time::sleep(Duration::from_secs(sleep_sec)) => {}
                }
            }
        });

        let runtime = self.runtime.clone();
        let dns = self.dns.clone();
        let socket_context = self.tcp_socket_context.clone();
        let tcp_stun_servers = self.tcp_stun_servers.clone();
        let tcp_nat_test_result = self.tcp_nat_test_result.clone();
        let nat_test_time = self.nat_test_result_time.clone();
        let redetect_notify = self.redetect_notify.clone();
        self.tasks.lock().unwrap().spawn(async move {
            loop {
                let servers = sampled_servers(&tcp_stun_servers.read().unwrap());
                let detector = TcpNatTypeDetector::new(
                    runtime.clone(),
                    dns.clone(),
                    socket_context.clone(),
                    servers,
                    1,
                );
                let result = detector.detect_nat_type(0).await;
                tracing::debug!(?result, "finish tcp nat type detect");

                let mut sleep_sec = 10;
                let now = unix_timestamp();
                if let Ok(sample) = &result {
                    *nat_test_time.write().unwrap() = now;
                    let nat_type = sample.nat_type();
                    if nat_type != NatType::Unknown {
                        sleep_sec = TCP_RECHECK_SECS;
                    }
                }
                tcp_nat_test_result.write().unwrap().record(result, now);

                tokio::select! {
                    _ = redetect_notify.notified() => {}
                    _ = crate::foundation::time::sleep(Duration::from_secs(sleep_sec)) => {}
                }
            }
        });

        let runtime = self.runtime.clone();
        let dns = self.dns.clone();
        let udp_socket_context = self.udp_socket_context.clone();
        let tcp_socket_context = self.tcp_socket_context.clone();
        let stun_servers_v6 = self.stun_servers_v6.clone();
        let tcp_stun_servers_v6 = self.tcp_stun_servers_v6.clone();
        let public_ipv6 = self.public_ipv6.clone();
        let redetect_notify = self.redetect_notify.clone();
        self.tasks.lock().unwrap().spawn(async move {
            loop {
                let servers = stun_servers_v6.read().unwrap().clone();
                let mut ip = Self::get_public_ipv6(
                    runtime.clone(),
                    dns.clone(),
                    udp_socket_context.clone(),
                    &servers,
                )
                .await;
                if ip.is_none() && !tcp_stun_servers_v6.is_empty() {
                    ip = Self::get_tcp_public_ipv6(
                        runtime.clone(),
                        dns.clone(),
                        tcp_socket_context.clone(),
                        &tcp_stun_servers_v6,
                    )
                    .await;
                }
                if let Some(ip) = ip {
                    *public_ipv6.write().unwrap() = Some(ip);
                }

                let sleep_sec = if public_ipv6.read().unwrap().is_none() {
                    60
                } else {
                    360
                };
                tokio::select! {
                    _ = redetect_notify.notified() => {}
                    _ = crate::foundation::time::sleep(Duration::from_secs(sleep_sec)) => {}
                }
            }
        });
    }
}

// STUN responders sharing an egress can still map into disjoint port
// pools. Pick one responder per egress first, then use the remaining slots
// for distinct mappings. The same responses in another order give the same
// sample plan. Keep the existing four-server ceiling.
fn prediction_destinations(
    observations: impl IntoIterator<Item = (SocketAddr, std::net::SocketAddrV4)>,
) -> Vec<SocketAddr> {
    const MAX_SERVERS: usize = 4;
    let ordered: BTreeSet<_> = observations.into_iter().collect();
    let mut hosts = BTreeSet::new();
    let mut mappings = BTreeSet::new();
    let mut egresses = BTreeSet::new();
    let mut first = Vec::new();
    let mut secondary = Vec::new();
    for (server, mapped) in ordered {
        if !hosts.insert(server) || !mappings.insert(mapped) {
            continue;
        }
        if egresses.insert(*mapped.ip()) {
            first.push(server);
        } else {
            secondary.push(server);
        }
    }
    first
        .into_iter()
        .chain(secondary)
        .take(MAX_SERVERS)
        .collect()
}

#[async_trait]
impl<R, D> StunInfoProvider for StunInfoCollector<R, D>
where
    R: StunSocketRuntime,
    D: StunDnsRuntime + ?Sized,
{
    fn tcp_trial_history(&self) -> Option<(i64, [SocketAddr; 3])> {
        use crate::proto::common::nat_probe::State;

        let guard = self.tcp_nat_test_result.read().unwrap();
        let when = guard.status.observed_at;
        if guard.status.state() != State::Success || guard.status.last_success_at != when {
            return None;
        }
        let [a, b, c] = guard.result.as_ref()?.stun_resps.as_slice() else {
            return None;
        };
        let mut servers = BTreeSet::new();
        for r in [a, b, c] {
            if r.local_addr != a.local_addr
                || r.local_addr.port() == 0
                || r.recv_from_addr != r.stun_server_addr
                || !servers.insert(r.stun_server_addr.ip())
            {
                return None;
            }
        }
        tcp_step_evidence(
            when,
            unix_timestamp(),
            [
                a.mapped_socket_addr?,
                b.mapped_socket_addr?,
                c.mapped_socket_addr?,
            ],
        )
    }

    fn unique_udp_egress(&self, stamp: i64) -> Option<Ipv4Addr> {
        use crate::proto::common::nat_probe::State;
        let sample = self.udp_nat_test_result.read().ok()?;
        let status = &sample.status;
        if stamp <= 0
            || status.state() != State::Success
            || status.observed_at != stamp
            || status.last_success_at != stamp
            || !(0..=90).contains(&unix_timestamp().saturating_sub(stamp))
        {
            return None;
        }
        // Do not derive uniqueness from the filtered, capped prediction list.
        // A contradictory or unauthenticated observation prevents narrowing.
        let mut only = None;
        for r in &sample.result.as_ref()?.stun_resps {
            let SocketAddr::V4(addr) = r.mapped_socket_addr? else {
                return None;
            };
            let ip = *addr.ip();
            if r.recv_from_addr != r.stun_server_addr
                || addr.port() < 1024
                || ip.is_private()
                || ip.is_loopback()
                || ip.is_multicast()
                || ip.is_unspecified()
                || ip.is_broadcast()
                || ip.is_link_local()
                || only.is_some_and(|old| old != ip)
            {
                return None;
            }
            only = Some(ip);
        }
        only
    }

    fn udp_pool_seed(&self, at: i64) -> Vec<(SocketAddr, SocketAddr)> {
        let allowed = self.udp_prediction_egresses(at);
        let now = unix_timestamp();
        if allowed.is_empty() || now < at || now.saturating_sub(at) > 20 {
            return Vec::new();
        }
        let guard = self.udp_nat_test_result.read().unwrap();
        if guard.status.observed_at != at
            || guard.status.last_success_at != at
            || guard.status.state() != crate::proto::common::nat_probe::State::Success
        {
            return Vec::new();
        }
        let Some(result) = guard.result.as_ref() else {
            return Vec::new();
        };
        result
            .stun_resps
            .iter()
            .filter_map(|r| {
                let SocketAddr::V4(mapped) = r.mapped_socket_addr? else {
                    return None;
                };
                (r.recv_from_addr == r.stun_server_addr
                    && allowed.contains(mapped.ip())
                    && mapped.port() >= 1024
                    && mapped.port() != r.local_addr.port())
                .then_some((r.stun_server_addr, SocketAddr::V4(mapped)))
            })
            .take(16)
            .collect()
    }

    fn udp_prediction_egresses(&self, observed_at: i64) -> Vec<Ipv4Addr> {
        use crate::proto::common::nat_probe::State;
        let guard = self.udp_nat_test_result.read().unwrap();
        if observed_at <= 0
            || guard.status.state() != State::Success
            || guard.status.observed_at != observed_at
            || guard.status.last_success_at != observed_at
            || !(0..=90).contains(&unix_timestamp().saturating_sub(observed_at))
        {
            return Vec::new();
        }
        let Some(result) = guard.result.as_ref() else {
            return Vec::new();
        };
        result
            .stun_resps
            .iter()
            .filter_map(|response| {
                let SocketAddr::V4(v4) = response.mapped_socket_addr? else {
                    return None;
                };
                let ip = *v4.ip();
                (response.recv_from_addr == response.stun_server_addr
                    && v4.port() >= 1024
                    && !ip.is_unspecified()
                    && !ip.is_multicast()
                    && !ip.is_loopback()
                    && !ip.is_broadcast()
                    && !ip.is_private()
                    && !ip.is_link_local())
                .then_some(ip)
            })
            .collect::<BTreeSet<_>>()
            .into_iter()
            .take(4)
            .collect()
    }
    fn udp_prediction_servers(&self) -> Vec<SocketAddr> {
        let guard = self.udp_nat_test_result.read().unwrap();
        let Some(result) = guard.result.as_ref() else {
            return Vec::new();
        };
        prediction_destinations(result.stun_resps.iter().filter_map(|response| {
            let SocketAddr::V4(mapped) = response.mapped_socket_addr? else {
                return None;
            };
            (response.recv_from_addr == response.stun_server_addr)
                .then_some((response.stun_server_addr, mapped))
        }))
    }

    fn get_stun_info(&self) -> StunInfo {
        self.start_stun_routine();
        let ProbeSample {
            result: udp_result,
            status: udp,
        } = self.udp_nat_test_result.read().unwrap().clone();
        let ProbeSample {
            result: tcp_result,
            status: tcp,
        } = self.tcp_nat_test_result.read().unwrap().clone();
        let public_ipv6 = *self.public_ipv6.read().unwrap();
        if udp_result.is_none() && tcp_result.is_none() && public_ipv6.is_none() {
            return StunInfo {
                udp_probe: Some(udp),
                tcp_probe: Some(tcp),
                ..Default::default()
            };
        }

        let mut public_ip = BTreeSet::<String>::new();
        if let Some(result) = &udp_result {
            public_ip.extend(result.public_ips().into_iter().map(|ip| ip.to_string()));
        }
        if let Some(result) = &tcp_result {
            public_ip.extend(result.public_ips().into_iter().map(|ip| ip.to_string()));
        }
        if let Some(ip) = public_ipv6 {
            public_ip.insert(ip.to_string());
        }

        StunInfo {
            udp_probe: Some(udp),
            tcp_probe: Some(tcp),
            udp_nat_type: udp_result
                .as_ref()
                .map(|result| result.nat_type() as i32)
                .unwrap_or(NatType::Unknown as i32),
            tcp_nat_type: tcp_result
                .as_ref()
                .map(|result| result.nat_type() as i32)
                .unwrap_or(NatType::Unknown as i32),
            last_update_time: *self.nat_test_result_time.read().unwrap(),
            public_ip: public_ip.into_iter().collect(),
            min_port: udp_result
                .as_ref()
                .map(|result| result.min_port() as u32)
                .or_else(|| tcp_result.as_ref().map(|result| result.min_port() as u32))
                .unwrap_or(0),
            max_port: udp_result
                .as_ref()
                .map(|result| result.max_port() as u32)
                .or_else(|| tcp_result.as_ref().map(|result| result.max_port() as u32))
                .unwrap_or(0),
        }
    }

    async fn get_udp_port_mapping(&self, local_port: u16) -> anyhow::Result<SocketAddr> {
        let socket = self
            .runtime
            .bind_udp(stun_udp_bind_options(
                self.udp_socket_context.clone(),
                IpVersion::V4,
                SocketAddr::new(Ipv4Addr::UNSPECIFIED.into(), local_port),
            ))
            .await?;
        StunSocketMapper::get_udp_port_mapping_with_socket(self, socket).await
    }

    async fn get_tcp_port_mapping(&self, local_port: u16) -> anyhow::Result<SocketAddr> {
        self.start_stun_routine();
        let mut servers = self
            .tcp_nat_test_result
            .read()
            .unwrap()
            .result
            .as_ref()
            .map(|result| result.collect_available_stun_server())
            .unwrap_or_default();
        if servers.is_empty() {
            let mut resolver = HostResolverIter::new(
                self.dns.clone(),
                self.tcp_socket_context
                    .clone()
                    .with_ip_version(IpVersion::V4),
                self.tcp_stun_servers.read().unwrap().clone(),
                2,
                false,
            );
            while let Some(addr) = resolver.next().await {
                servers.push(addr);
                if servers.len() >= 2 {
                    break;
                }
            }
        }

        for server in servers {
            match tcp_bind_request(
                self.runtime.clone(),
                self.tcp_socket_context.clone(),
                server,
                local_port,
            )
            .await
            {
                Ok(response) => {
                    if let Some(mapped_addr) = response.mapped_socket_addr {
                        return Ok(mapped_addr);
                    }
                }
                Err(error) => tracing::warn!(?server, ?error, "tcp stun bind request failed"),
            }
        }
        anyhow::bail!("no TCP STUN mapping found")
    }

    fn update_stun_info(&self) {
        self.redetect_notify.notify_waiters();
    }
}

#[async_trait]
impl<R, D> StunSocketMapper<<R as VirtualUdpSocketFactory>::Socket> for StunInfoCollector<R, D>
where
    R: StunSocketRuntime,
    D: StunDnsRuntime + ?Sized,
{
    async fn get_udp_port_mapping_with_socket(
        &self,
        socket: Arc<<R as VirtualUdpSocketFactory>::Socket>,
    ) -> anyhow::Result<SocketAddr> {
        self.start_stun_routine();
        let mut servers = self
            .udp_nat_test_result
            .read()
            .unwrap()
            .result
            .as_ref()
            .map(|result| result.collect_available_stun_server())
            .unwrap_or_default();
        if servers.is_empty() {
            let mut resolver = HostResolverIter::new(
                self.dns.clone(),
                self.udp_socket_context
                    .clone()
                    .with_ip_version(IpVersion::V4),
                self.stun_servers.read().unwrap().clone(),
                2,
                false,
            );
            while let Some(addr) = resolver.next().await {
                servers.push(addr);
                if servers.len() >= 2 {
                    break;
                }
            }
        }

        for server in servers {
            match udp_bind_request(socket.clone(), server).await {
                Ok(response) => {
                    if let Some(mapped_addr) = response.mapped_socket_addr {
                        return Ok(mapped_addr);
                    }
                }
                Err(error) => tracing::warn!(?server, ?error, "stun bind request failed"),
            }
        }
        anyhow::bail!("no UDP STUN mapping found")
    }
}

fn sampled_servers(servers: &[String]) -> Vec<String> {
    servers
        .iter()
        .take(2)
        .chain(servers.iter().skip(2).choose(&mut rand::thread_rng()))
        .cloned()
        .collect()
}

fn unix_timestamp() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_secs() as i64
}

#[cfg(test)]
mod tests {
    use std::{
        collections::VecDeque,
        io,
        pin::Pin,
        task::{Context, Poll},
    };

    use bytecodec::{DecodeExt as _, EncodeExt as _};
    use tokio::io::{AsyncRead, AsyncWrite, ReadBuf};

    use crate::host::dns::{DnsQuery, DnsRecordResolver, DnsResolver, DnsSrvRecord};
    use crate::socket::{
        NetNamespace,
        tcp::{TcpConnectOptions, VirtualTcpSocket, VirtualTcpSocketFactory},
        udp::{UdpBindOptions, UdpSocketPurpose},
    };

    use crate::packet::stun::Attribute;
    use stun_codec::rfc5389::{attributes::XorMappedAddress, methods::BINDING};
    use stun_codec::{Message, MessageClass, MessageDecoder, MessageEncoder};

    use super::*;

    struct MockUdpSocket {
        local_addr: SocketAddr,
        mapped_addr: SocketAddr,
        responses: Mutex<VecDeque<(Vec<u8>, SocketAddr)>>,
        response_ready: tokio::sync::Notify,
    }

    #[async_trait]
    impl VirtualUdpSocket for MockUdpSocket {
        fn local_addr(&self) -> io::Result<SocketAddr> {
            Ok(self.local_addr)
        }

        async fn send_to(&self, data: &[u8], addr: SocketAddr) -> io::Result<usize> {
            let request = MessageDecoder::<Attribute>::new()
                .decode_from_bytes(data)
                .map_err(|error| io::Error::other(format!("{error:?}")))?
                .map_err(|error| io::Error::other(format!("{error:?}")))?;
            let mut response = Message::<Attribute>::new(
                MessageClass::SuccessResponse,
                BINDING,
                request.transaction_id(),
            );
            response.add_attribute(Attribute::XorMappedAddress(XorMappedAddress::new(
                self.mapped_addr,
            )));
            let bytes = MessageEncoder::new()
                .encode_into_bytes(response)
                .map_err(io::Error::other)?;
            self.responses.lock().unwrap().push_back((bytes, addr));
            self.response_ready.notify_one();
            Ok(data.len())
        }

        async fn recv_from(&self, buf: &mut [u8]) -> io::Result<(usize, SocketAddr)> {
            loop {
                if let Some((bytes, addr)) = self.responses.lock().unwrap().pop_front() {
                    buf[..bytes.len()].copy_from_slice(&bytes);
                    return Ok((bytes.len(), addr));
                }
                self.response_ready.notified().await;
            }
        }
    }

    struct MockTcpSocket(tokio::io::DuplexStream);

    impl AsyncRead for MockTcpSocket {
        fn poll_read(
            mut self: Pin<&mut Self>,
            cx: &mut Context<'_>,
            buf: &mut ReadBuf<'_>,
        ) -> Poll<io::Result<()>> {
            Pin::new(&mut self.0).poll_read(cx, buf)
        }
    }

    impl AsyncWrite for MockTcpSocket {
        fn poll_write(
            mut self: Pin<&mut Self>,
            cx: &mut Context<'_>,
            buf: &[u8],
        ) -> Poll<io::Result<usize>> {
            Pin::new(&mut self.0).poll_write(cx, buf)
        }

        fn poll_flush(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
            Pin::new(&mut self.0).poll_flush(cx)
        }

        fn poll_shutdown(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
            Pin::new(&mut self.0).poll_shutdown(cx)
        }
    }

    impl VirtualTcpSocket for MockTcpSocket {
        fn local_addr(&self) -> io::Result<SocketAddr> {
            Ok("127.0.0.1:40000".parse().unwrap())
        }

        fn peer_addr(&self) -> io::Result<SocketAddr> {
            Ok("127.0.0.1:3478".parse().unwrap())
        }
    }

    #[derive(Default)]
    struct MockRuntime {
        udp_binds: Mutex<Vec<UdpBindOptions>>,
    }

    #[async_trait]
    impl VirtualUdpSocketFactory for MockRuntime {
        type Socket = MockUdpSocket;

        async fn bind_udp(&self, options: UdpBindOptions) -> anyhow::Result<Arc<Self::Socket>> {
            self.udp_binds.lock().unwrap().push(options);
            Ok(Arc::new(MockUdpSocket {
                local_addr: "0.0.0.0:40000".parse().unwrap(),
                mapped_addr: "198.51.100.10:40123".parse().unwrap(),
                responses: Mutex::new(VecDeque::new()),
                response_ready: tokio::sync::Notify::new(),
            }))
        }
    }

    #[async_trait]
    impl VirtualTcpSocketFactory for MockRuntime {
        type Socket = MockTcpSocket;

        async fn connect_tcp(&self, _options: TcpConnectOptions) -> anyhow::Result<Self::Socket> {
            anyhow::bail!("TCP is not used by this test")
        }
    }

    struct MockDns;

    #[async_trait]
    impl DnsResolver for MockDns {
        async fn resolve(&self, _query: DnsQuery) -> anyhow::Result<Vec<IpAddr>> {
            Ok(vec!["192.0.2.1".parse().unwrap()])
        }
    }

    #[async_trait]
    impl DnsRecordResolver for MockDns {
        async fn resolve_txt(&self, _query: DnsQuery) -> anyhow::Result<String> {
            Ok(String::new())
        }

        async fn resolve_srv(&self, _query: DnsQuery) -> anyhow::Result<Vec<DnsSrvRecord>> {
            Ok(Vec::new())
        }
    }

    #[test]
    fn prediction_keeps_distinct_mapping_pools_per_ip_and_prioritizes_egress_diversity() {
        let server = |i| SocketAddr::from(([198, 18, 0, i], 3478));
        let mapped = |i, port| std::net::SocketAddrV4::new(Ipv4Addr::new(198, 18, 1, i), port);
        let observed = [
            (server(12), mapped(2, 44010)),
            (server(11), mapped(3, 42410)),
            (server(10), mapped(2, 41010)),
            (server(13), mapped(2, 41010)),
            (server(10), mapped(2, 41010)),
        ];
        let selected = prediction_destinations(observed);
        assert_eq!(selected, [server(10), server(11), server(12)]);
        assert_eq!(
            prediction_destinations(observed.into_iter().rev()),
            selected
        );
        let large = (1..12).map(|i| {
            (
                server(i),
                mapped(if i == 11 { 3 } else { 2 }, 31000 + u16::from(i)),
            )
        });
        assert_eq!(
            prediction_destinations(large),
            [server(1), server(11), server(2), server(3)]
        );
    }

    #[test]
    fn sampled_servers_keep_first_two_and_at_most_one_extra() {
        let servers = ["a", "b", "c", "d"]
            .into_iter()
            .map(str::to_owned)
            .collect::<Vec<_>>();
        let sampled = sampled_servers(&servers);
        assert_eq!(&sampled[..2], &["a", "b"]);
        assert_eq!(sampled.len(), 3);
        assert!(matches!(sampled[2].as_str(), "c" | "d"));
    }

    #[test]
    fn default_tcp_servers_are_separate_by_address_family() {
        let defaults = StunServerConfig::default();
        assert_eq!(defaults.tcp_servers[0], "txt:stun-tcp.easytier.cn");
        assert_eq!(defaults.tcp_v6_servers, ["txt:stun-tcp-v6.easytier.cn"]);
        assert!(!defaults.tcp_servers.contains(&defaults.tcp_v6_servers[0]));
    }

    #[test]
    fn collector_keeps_udp_and_tcp_socket_contexts_separate() {
        let udp_context = SocketContext::default()
            .with_socket_mark(Some(11))
            .with_netns(Some(NetNamespace::new("udp-instance")));
        let tcp_context = SocketContext::default()
            .with_socket_mark(Some(22))
            .with_netns(Some(NetNamespace::new("tcp-instance")));
        let collector = StunInfoCollector::new_with_socket_contexts(
            Arc::new(MockRuntime::default()),
            Arc::new(MockDns),
            udp_context.clone(),
            tcp_context.clone(),
            Vec::new(),
            Vec::new(),
            Vec::new(),
        );

        assert_eq!(collector.udp_socket_context, udp_context);
        assert_eq!(collector.tcp_socket_context, tcp_context);
    }

    // G4 fixture. Exercise the real UDP/TCP collector, not a constructed union.
    #[tokio::test]
    async fn gl_protocol_split_g4() {
        use crate::connectivity::hole_punch::udp::mapped_ipv4;
        let collector = StunInfoCollector::new(
            Arc::new(MockRuntime::default()),
            Arc::new(MockDns),
            SocketContext::default(),
            vec!["192.0.2.1:3478".into(), "192.0.2.2:3478".into()],
            vec!["192.0.2.3:3478".into()],
            Vec::new(),
        );
        let snap = tokio::time::timeout(Duration::from_secs(3), async {
            loop {
                let s = collector.get_stun_info();
                if s.udp_probe.unwrap().observed_at > 0 && s.tcp_probe.unwrap().observed_at > 0 {
                    break s;
                }
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap();
        let a = Ipv4Addr::new(198, 51, 100, 10);
        let b = Ipv4Addr::new(198, 51, 100, 20);
        let at = snap.udp_probe.unwrap().observed_at;
        let update = |ip| {
            // The host's TCP transport is mocked. Put a different observed
            // mapping into the real TCP result slot; leave UDP untouched.
            let mut tcp = collector.udp_nat_test_result.read().unwrap().clone();
            for row in &mut tcp.result.as_mut().unwrap().stun_resps {
                row.mapped_socket_addr = Some(SocketAddr::from((ip, 41002)));
            }
            *collector.tcp_nat_test_result.write().unwrap() = tcp;
        };
        update(a);
        let together = collector.get_stun_info();
        assert_eq!(mapped_ipv4(&together), Some(a));
        update(b);
        let split = collector.get_stun_info();
        assert_eq!(mapped_ipv4(&split), None);
        assert_eq!(collector.udp_prediction_egresses(at), vec![a]);
        assert!(
            split.public_ip.contains(&a.to_string()) && split.public_ip.contains(&b.to_string())
        );
        println!(
            "G4 mixed UDP=A TCP=B paired(old)={:?}, UDP-only=A, same-source accepted=true",
            mapped_ipv4(&split)
        );
        use crate::connectivity::hole_punch::udp::paired_egress;
        assert_eq!(paired_egress(&split, &collector), Some(a));
        assert_eq!(paired_egress(&together, &collector), Some(a));
        let mut stale = split.clone();
        stale.udp_probe.as_mut().unwrap().observed_at -= 1;
        assert_eq!(paired_egress(&stale, &collector), None);
        stale.udp_probe = None;
        assert_eq!(paired_egress(&stale, &collector), None);
        stale = split.clone();
        stale.public_ip = vec!["198.51.100.25".into(), "198.51.100.26".into()];
        assert_eq!(paired_egress(&stale, &collector), None);
        let original = collector.udp_nat_test_result.read().unwrap().clone();
        for mode in 0..8 {
            let mut sim = original.clone();
            let responses = &mut sim.result.as_mut().unwrap().stun_resps;
            match mode {
                0 => responses[0].recv_from_addr = ([198, 51, 100, 33], 3500).into(),
                1 => responses[0].mapped_socket_addr = None,
                2 => responses[0].mapped_socket_addr = Some(SocketAddr::from((a, 53))),
                3 => sim.status.last_success_at -= 1,
                4 => sim.status.state = crate::proto::common::nat_probe::State::Failed as i32,
                5 => {
                    // Put the conflicting result well beyond the ordinary cap.
                    for _ in 0..9 {
                        responses.push(responses[0].clone());
                    }
                    responses.last_mut().unwrap().mapped_socket_addr = Some((b, 42123).into());
                }
                6 => responses.clear(),
                _ => responses[0].mapped_socket_addr = Some("[2001:db8::1]:42000".parse().unwrap()),
            }
            *collector.udp_nat_test_result.write().unwrap() = sim;
            assert_eq!(paired_egress(&split, &collector), None, "{mode}");
        }
        let mut expired = original.clone();
        expired.status.observed_at = at - 91;
        expired.status.last_success_at = at - 91;
        *collector.udp_nat_test_result.write().unwrap() = expired;
        assert_eq!(collector.unique_udp_egress(at - 91), None);
        *collector.udp_nat_test_result.write().unwrap() = original;
        assert_eq!(paired_egress(&split, &collector), Some(a));
        println!("H1 scoped mixed address admitted, invalid/expired/ambiguous evidence rejected");

        {
            let mut udp = collector.udp_nat_test_result.write().unwrap();
            let result = udp.result.as_mut().unwrap();
            let mut row = result.stun_resps[0].clone();
            row.mapped_socket_addr = Some(SocketAddr::from((b, 40138)));
            result.stun_resps.push(row);
        }
        let dual = collector.get_stun_info();
        assert_eq!(mapped_ipv4(&dual), None);
        assert_eq!(collector.udp_prediction_egresses(at).len(), 2);
        assert_eq!(
            crate::connectivity::hole_punch::udp::paired_egress(&dual, &collector),
            None
        );
        println!("G4 dual UDP=A+B original gate declined");
    }

    #[tokio::test]
    async fn only_current_and_successful_udp_sources_qualify_as_egresses() {
        let collector = StunInfoCollector::new(
            Arc::new(MockRuntime::default()),
            Arc::new(MockDns),
            SocketContext::default(),
            vec!["192.0.2.1:3478".into(), "192.0.2.2:3478".into()],
            vec!["192.0.2.3:3478".into()],
            Vec::new(),
        );
        let initial = collector.get_stun_info();
        assert_eq!(initial.tcp_probe.unwrap().observed_at, 0);
        let snapshot = tokio::time::timeout(Duration::from_secs(3), async {
            loop {
                let status = collector.get_stun_info();
                if status.udp_probe.unwrap().observed_at > 0
                    && status.tcp_probe.unwrap().observed_at > 0
                {
                    break status;
                }
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap();
        use crate::proto::common::nat_probe::State;
        let at = snapshot.udp_probe.unwrap().observed_at;
        assert_eq!(
            collector.udp_prediction_egresses(at),
            vec![Ipv4Addr::new(198, 51, 100, 10)]
        );
        assert!(collector.udp_pool_seed(at + 1).is_empty());
        assert!(collector.udp_pool_seed(0).is_empty());
        assert!(collector.udp_prediction_egresses(at + 1).is_empty());
        assert!(collector.udp_prediction_egresses(0).is_empty());
        {
            let mut g = collector.udp_nat_test_result.write().unwrap();
            let result = g.result.as_mut().unwrap();
            for resp in &mut result.stun_resps {
                resp.recv_from_addr = ([192, 0, 2, 199], 3478).into();
            }
        }
        assert!(collector.udp_prediction_egresses(at).is_empty());
        {
            let mut g = collector.udp_nat_test_result.write().unwrap();
            for resp in &mut g.result.as_mut().unwrap().stun_resps {
                resp.recv_from_addr = resp.stun_server_addr;
            }
            g.status.state = State::Failed as i32;
        }
        assert!(collector.udp_prediction_egresses(at).is_empty());
        {
            let mut g = collector.udp_nat_test_result.write().unwrap();
            g.status.state = State::Success as i32;
            g.status.observed_at = at - 91;
            g.status.last_success_at = at - 91;
        }
        assert!(collector.udp_prediction_egresses(at - 91).is_empty());
    }

    #[tokio::test]
    async fn probe_snapshot_reports_failure_even_on_first_attempt() {
        let collector = StunInfoCollector::new(
            Arc::new(MockRuntime::default()),
            Arc::new(MockDns),
            SocketContext::default(),
            vec!["192.0.2.1:3478".into(), "192.0.2.2:3478".into()],
            vec!["192.0.2.3:3478".into()],
            Vec::new(),
        );
        let initial = collector.get_stun_info();
        assert_eq!(initial.tcp_probe.unwrap().observed_at, 0);
        let snapshot = tokio::time::timeout(Duration::from_secs(3), async {
            loop {
                let status = collector.get_stun_info();
                if status.udp_probe.unwrap().observed_at > 0
                    && status.tcp_probe.unwrap().observed_at > 0
                {
                    break status;
                }
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap();
        use crate::proto::common::nat_probe::State;
        let tcp = snapshot.tcp_probe.unwrap();
        assert_eq!(tcp.state(), State::Failed);
        assert_eq!(tcp.last_success_at, 0);
        let udp = snapshot.udp_probe.unwrap();
        assert_eq!(udp.state(), State::Success);
        assert_eq!(udp.last_success_at, udp.observed_at);
        assert_eq!(udp.last_success_type, snapshot.udp_nat_type);
        assert_eq!(snapshot.tcp_nat_type(), NatType::Unknown);
    }

    #[tokio::test]
    async fn udp_mapping_uses_portable_runtime_and_instance_context() {
        let runtime = Arc::new(MockRuntime::default());
        let context = SocketContext::default()
            .with_socket_mark(Some(0))
            .with_netns(Some(NetNamespace::new("instance-a")));
        let collector = StunInfoCollector::new(
            runtime.clone(),
            Arc::new(MockDns),
            context,
            vec!["stun.example".to_owned()],
            Vec::new(),
            Vec::new(),
        );

        let mapped = collector.get_udp_port_mapping(0).await.unwrap();

        assert_eq!(mapped, "198.51.100.10:40123".parse().unwrap());
        let binds = runtime.udp_binds.lock().unwrap();
        assert!(!binds.is_empty());
        assert_eq!(binds[0].purpose, UdpSocketPurpose::StunProbe);
        assert_eq!(binds[0].local_addr, Some("0.0.0.0:0".parse().unwrap()));
        assert_eq!(binds[0].context.ip_version, IpVersion::V4);
        assert_eq!(binds[0].context.socket_mark, Some(0));
        assert_eq!(
            binds[0].context.netns.as_ref().map(|netns| netns.token()),
            Some("instance-a")
        );
    }

    #[test]
    fn held_tcp_evidence_is_bounded_and_rejects_mixed_patterns() {
        let addr = |i, p| SocketAddr::from(([198, 18, i, 2], p));
        let steady = [addr(1, 20006), addr(1, 20003), addr(1, 20000)];
        for age in [0, 24, 25, 120, 599, 600] {
            assert_eq!(
                tcp_step_evidence(1000, 1000 + age, steady),
                Some((1000, steady))
            );
        }
        for age in [-1, 601, 1000] {
            assert!(tcp_step_evidence(1000, 1000 + age, steady).is_none());
        }
        assert!(tcp_step_evidence(0, 0, steady).is_none());
        for invalid in [
            [addr(1, 20000), addr(1, 20003), addr(2, 20006)],
            [addr(1, 20000), addr(1, 20003), addr(1, 20005)],
            [addr(1, 20000), addr(1, 20009), addr(1, 20018)],
            [addr(1, 20000); 3],
        ] {
            assert!(tcp_step_evidence(1000, 1025, invalid).is_none());
        }
    }
}
