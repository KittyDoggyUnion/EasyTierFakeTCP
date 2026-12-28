#![cfg_attr(not(feature = "tcp-hole-punch"), allow(dead_code))]

#[cfg(test)] // CDE-LAB
pub(crate) mod lab;

use std::{
    net::{IpAddr, Ipv4Addr, Ipv6Addr, SocketAddr},
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, Ordering},
    },
    time::Duration,
};

use anyhow::Context as _;
use async_trait::async_trait;
use dashmap::DashMap;
use quanta::Instant;
use rand::Rng as _;
use tokio::task::JoinSet;
use tokio_util::task::AbortOnDropHandle;

use crate::{
    config::{P2pPolicyFlags, PeerId},
    connectivity::{
        hole_punch::{
            HolePunchRpcRegistry, HolePunchTunnelSink,
            policy::{BackOff, should_background_p2p_with_peer, should_try_p2p_with_peer},
        },
        protocol::{ClientProtocolUpgrader, ServerProtocolUpgrade, ServerProtocolUpgrader},
        stun::StunInfoProvider,
        transport::ConnectedTransport,
    },
    foundation::task::{
        ExternalTaskSignal, PeerTaskLauncher, PeerTaskManager, reap_joinset_background,
    },
    peers::PeerConnectionOrigin,
    proto::{
        common::{NatType, PeerFeatureFlag},
        peer_rpc::{
            FakeTcpHolePunchRpc, FakeTcpHolePunchRpcServer, TcpHolePunchRequest,
            TcpHolePunchResponse, TcpHolePunchRpc, TcpHolePunchRpcServer,
        },
        rpc_types::{self, controller::BaseController},
    },
    socket::{
        IpVersion, SocketContext,
        tcp::{
            TcpBindOptions, TcpConnectOptions, TcpListenOptions, TcpListenPurpose,
            TcpSocketPurpose, VirtualTcpListener, VirtualTcpListenerFactory,
            VirtualTcpSocketFactory,
        },
    },
};

pub trait TcpHolePunchHost: VirtualTcpListenerFactory + VirtualTcpSocketFactory {}

impl<T> TcpHolePunchHost for T where T: VirtualTcpListenerFactory + VirtualTcpSocketFactory {}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TcpHolePunchAdmission {
    Client,
    Server,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TcpPunchTransport {
    Tcp,
    FakeTcp,
}

use super::diagnostics::Reason;

impl TcpPunchTransport {
    fn name(self) -> &'static str {
        match self {
            Self::Tcp => "tcp",
            Self::FakeTcp => "faketcp",
        }
    }

    fn connect_purpose(self) -> TcpSocketPurpose {
        match self {
            Self::Tcp => TcpSocketPurpose::HolePunch,
            Self::FakeTcp => TcpSocketPurpose::FakeTcp,
        }
    }

    fn listen_purpose(self, peer_addr: SocketAddr) -> TcpListenPurpose {
        match self {
            Self::Tcp => TcpListenPurpose::HolePunch,
            Self::FakeTcp => TcpListenPurpose::FakeTcpHolePunch { peer_addr },
        }
    }

    fn url(self, addr: SocketAddr) -> url::Url {
        let scheme = match self {
            Self::Tcp => "tcp",
            Self::FakeTcp => "faketcp",
        };
        format!("{scheme}://{addr}").parse().unwrap()
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TcpPunchCandidate {
    pub peer_id: PeerId,
    pub tcp_nat_type: NatType,
    pub feature_flag: Option<PeerFeatureFlag>,
    pub has_direct_connection: bool,
    pub has_recent_traffic: bool,
}

/// Narrow peer-graph view required by the TCP hole-punch engine.
///
/// Implemented only by the sealed peer adapter in `super::peer_adapters`.
#[async_trait]
pub trait TcpHolePunchPeerSource: super::diagnostics::PunchSource + Send + Sync + 'static {
    fn local_peer_id(&self) -> PeerId;

    fn p2p_policy_flags(&self) -> P2pPolicyFlags;

    fn tcp_hole_punching_disabled(&self) -> bool;

    fn p2p_demand_notify(&self) -> Arc<ExternalTaskSignal>;

    async fn candidates(&self) -> Vec<TcpPunchCandidate>;

    fn rpc_stub(
        &self,
        dst_peer_id: PeerId,
    ) -> Box<dyn TcpHolePunchRpc<Controller = BaseController> + Send + Sync + 'static>;

    fn fake_tcp_rpc_stub(
        &self,
        dst_peer_id: PeerId,
    ) -> Box<dyn FakeTcpHolePunchRpc<Controller = BaseController> + Send + Sync + 'static>;
}

#[derive(Debug, thiserror::Error)]
pub enum TcpHolePunchTransportError {
    #[error("TCP hole-punch protocol upgrade failed")]
    Upgrade(#[source] anyhow::Error),
    #[error("TCP hole-punch tunnel admission failed")]
    Admission(#[source] anyhow::Error),
}

#[async_trait]
pub trait TcpHolePunchTransportSink: Send + Sync + 'static {
    type ConnectedSocket;
    type AcceptedSocket;

    async fn add_connected_transport(
        &self,
        socket: Self::ConnectedSocket,
        requested_url: url::Url,
        admission: TcpHolePunchAdmission,
    ) -> Result<(), TcpHolePunchTransportError>;

    async fn add_accepted_transport(
        &self,
        socket: Self::AcceptedSocket,
        local_url: url::Url,
    ) -> Result<(), TcpHolePunchTransportError>;
}

pub struct ProtocolTcpHolePunchTransportSink<ConnectedSocket, AcceptedSocket, T> {
    client_protocol: Arc<dyn ClientProtocolUpgrader<ConnectedSocket>>,
    server_protocol: Arc<dyn ServerProtocolUpgrader<AcceptedSocket>>,
    tunnel_sink: Arc<T>,
}

impl<ConnectedSocket, AcceptedSocket, T>
    ProtocolTcpHolePunchTransportSink<ConnectedSocket, AcceptedSocket, T>
{
    pub fn new(
        client_protocol: Arc<dyn ClientProtocolUpgrader<ConnectedSocket>>,
        server_protocol: Arc<dyn ServerProtocolUpgrader<AcceptedSocket>>,
        tunnel_sink: Arc<T>,
    ) -> Self {
        Self {
            client_protocol,
            server_protocol,
            tunnel_sink,
        }
    }
}

#[async_trait]
impl<ConnectedSocket, AcceptedSocket, T> TcpHolePunchTransportSink
    for ProtocolTcpHolePunchTransportSink<ConnectedSocket, AcceptedSocket, T>
where
    ConnectedSocket: Send + 'static,
    AcceptedSocket: Send + 'static,
    T: HolePunchTunnelSink,
{
    type ConnectedSocket = ConnectedSocket;
    type AcceptedSocket = AcceptedSocket;

    async fn add_connected_transport(
        &self,
        socket: ConnectedSocket,
        requested_url: url::Url,
        admission: TcpHolePunchAdmission,
    ) -> Result<(), TcpHolePunchTransportError> {
        let tunnel = self
            .client_protocol
            .upgrade_client(ConnectedTransport::Tcp(socket), requested_url)
            .await
            .map_err(TcpHolePunchTransportError::Upgrade)?;
        #[cfg(test)] // CDE-LAB
        let tunnel = lab::initial_frame::protect(tunnel, admission);
        match admission {
            TcpHolePunchAdmission::Client => {
                self.tunnel_sink
                    .add_client_tunnel(tunnel, PeerConnectionOrigin::TcpHolePunch)
                    .await
            }
            TcpHolePunchAdmission::Server => {
                self.tunnel_sink
                    .add_server_tunnel(tunnel, PeerConnectionOrigin::TcpHolePunch)
                    .await
            }
        }
        .map_err(TcpHolePunchTransportError::Admission)
    }

    async fn add_accepted_transport(
        &self,
        socket: AcceptedSocket,
        local_url: url::Url,
    ) -> Result<(), TcpHolePunchTransportError> {
        let upgrade = self
            .server_protocol
            .upgrade_tcp(socket, local_url)
            .await
            .map_err(TcpHolePunchTransportError::Upgrade)?;
        let ServerProtocolUpgrade::Tunnel(tunnel) = upgrade else {
            return Err(TcpHolePunchTransportError::Upgrade(anyhow::anyhow!(
                "TCP hole-punch protocol returned a tunnel acceptor"
            )));
        };
        #[cfg(test)] // CDE-LAB
        let tunnel = lab::initial_frame::protect(tunnel, TcpHolePunchAdmission::Server);
        self.tunnel_sink
            .add_server_tunnel(tunnel, PeerConnectionOrigin::TcpHolePunch)
            .await
            .map_err(TcpHolePunchTransportError::Admission)
    }
}

type ConnectedTcpSocket<H> = <H as VirtualTcpSocketFactory>::Socket;
type AcceptedTcpSocket<H> =
    <<H as VirtualTcpListenerFactory>::Listener as VirtualTcpListener>::Socket;

pub(super) type TcpHolePunchTransportSinkFor<H> = dyn TcpHolePunchTransportSink<
        ConnectedSocket = ConnectedTcpSocket<H>,
        AcceptedSocket = AcceptedTcpSocket<H>,
    >;

fn bind_addr_for_port(port: u16, is_v6: bool) -> SocketAddr {
    if is_v6 {
        SocketAddr::new(IpAddr::V6(Ipv6Addr::UNSPECIFIED), port)
    } else {
        SocketAddr::new(IpAddr::V4(Ipv4Addr::UNSPECIFIED), port)
    }
}

pub async fn select_local_port<H>(
    host: &H,
    context: SocketContext,
    is_v6: bool,
) -> anyhow::Result<u16>
where
    H: VirtualTcpListenerFactory,
{
    let bind_addr = bind_addr_for_port(0, is_v6);
    tracing::trace!(?bind_addr, is_v6, "tcp hole punch select local port");
    let context = context.with_ip_version(if is_v6 { IpVersion::V6 } else { IpVersion::V4 });
    let listener = host
        .bind_tcp(
            TcpListenOptions::hole_punch(bind_addr).with_bind(
                TcpBindOptions::default()
                    .with_context(context)
                    .with_local_addr(Some(bind_addr)),
            ),
        )
        .await?;
    let port = listener.local_addr()?.port();
    tracing::debug!(?bind_addr, port, "tcp hole punch selected local port");
    Ok(port)
}

// TCP supports simultaneous connect, so both peers may dial from the mapped port.
#[allow(clippy::too_many_arguments)]
pub async fn try_connect_to_remote<H, AcceptedSocket>(
    host: Arc<H>,
    transport_sink: Arc<
        dyn TcpHolePunchTransportSink<
                ConnectedSocket = <H as VirtualTcpSocketFactory>::Socket,
                AcceptedSocket = AcceptedSocket,
            >,
    >,
    remote_mapped_addr: SocketAddr,
    local_port: u16,
    context: SocketContext,
    transport: TcpPunchTransport,
    admission: TcpHolePunchAdmission,
    max_attempts: u32,
    #[cfg(test)] // CDE-LAB
    observation: Option<&lab::Round>,
) -> anyhow::Result<()>
where
    H: VirtualTcpSocketFactory,
    AcceptedSocket: 'static,
{
    tracing::info!(
        ?remote_mapped_addr,
        local_port,
        ?transport,
        "tcp hole punch server start connect loop"
    );

    let bind_addr = bind_addr_for_port(local_port, remote_mapped_addr.is_ipv6());
    let context = context.with_ip_version(if remote_mapped_addr.is_ipv6() {
        IpVersion::V6
    } else {
        IpVersion::V4
    });
    let requested_url = transport.url(remote_mapped_addr);

    let start = crate::foundation::time::Instant::now();
    let mut attempts = 0_u32;
    while start.elapsed() < Duration::from_secs(10) && attempts < max_attempts {
        attempts = attempts.wrapping_add(1);
        let bind = TcpBindOptions::default()
            .with_context(context.clone())
            .with_local_addr(Some(bind_addr))
            .with_only_v6(true);
        let options = TcpConnectOptions::hole_punch(remote_mapped_addr, Some(bind_addr))
            .with_purpose(transport.connect_purpose())
            .with_bind(bind);
        let connection =
            crate::foundation::time::timeout(Duration::from_secs(3), host.connect_tcp(options))
                .await;
        #[cfg(test)] // CDE-LAB
        if let Some(observer) = observation {
            observer.dial(attempts, &connection)?;
        }
        if let Ok(Ok(socket)) = connection {
            let admission_result = transport_sink
                .add_connected_transport(socket, requested_url.clone(), admission)
                .await;
            match admission_result {
                Ok(()) => {}
                Err(TcpHolePunchTransportError::Upgrade(error)) => return Err(error),
                Err(TcpHolePunchTransportError::Admission(error)) => {
                    tracing::error!(
                        ?remote_mapped_addr,
                        local_port,
                        attempts,
                        ?error,
                        "tcp hole punch server connected and added client tunnel failed"
                    );
                    #[cfg(test)] // CDE-LAB
                    if observation.is_some() {
                        return Err(error);
                    }
                    continue;
                }
            }

            tracing::info!(
                ?remote_mapped_addr,
                local_port,
                attempts,
                ?admission,
                "tcp hole punch server connected and added tunnel"
            );
            return Ok(());
        }
        tracing::trace!(
            ?remote_mapped_addr,
            local_port,
            attempts,
            "tcp hole punch server connect attempt failed"
        );
        let sleep_ms = rand::thread_rng().gen_range(10..100);
        crate::foundation::time::sleep(Duration::from_millis(sleep_ms)).await;
    }

    tracing::warn!(
        ?remote_mapped_addr,
        local_port,
        attempts,
        "tcp hole punch server connect loop timeout"
    );

    Err(anyhow::anyhow!(
        "tcp hole punch server connect loop timeout"
    ))
}

pub async fn accept_connections<L, ConnectedSocket>(
    listener: Arc<L>,
    transport_sink: Arc<
        dyn TcpHolePunchTransportSink<ConnectedSocket = ConnectedSocket, AcceptedSocket = L::Socket>,
    >,
    transport: TcpPunchTransport,
    dst_peer_id: PeerId,
    #[cfg(test)] // CDE-LAB
    observation: Option<&lab::Round>,
) -> anyhow::Result<()>
where
    L: VirtualTcpListener,
    ConnectedSocket: 'static,
{
    loop {
        match listener.accept().await {
            Ok((socket, _)) => {
                #[cfg(test)] // CDE-LAB
                if let Some(observer) = observation {
                    observer.connected(&socket, "accept")?;
                }
                let local_url =
                    transport.url(bind_addr_for_port(listener.local_addr()?.port(), false));
                if let Err(error) = transport_sink
                    .add_accepted_transport(socket, local_url)
                    .await
                {
                    tracing::error!(?error, "tcp hole punch transport admission error");
                    #[cfg(test)] // CDE-LAB
                    if observation.is_some() {
                        return Err(error.into());
                    }
                    continue;
                }

                tracing::info!(
                    dst_peer_id,
                    "tcp hole punch initiator accepted and added server tunnel"
                );
                return Ok(());
            }
            Err(error) => {
                tracing::error!(?error, "tcp hole punch accept error");
                #[cfg(test)] // CDE-LAB
                if observation.is_some() {
                    return Err(error.into());
                }
            }
        }
    }
}

const BLACKLIST_TIMEOUT: Duration = Duration::from_secs(3600);

fn fallback_listener_options(
    socket_context: SocketContext,
    bind_addr: std::net::SocketAddr,
    purpose: TcpListenPurpose,
) -> TcpListenOptions {
    let bind = TcpBindOptions::default()
        .with_context(socket_context.with_ip_version(IpVersion::V4))
        .with_local_addr(Some(bind_addr))
        .with_only_v6(true);
    TcpListenOptions { bind, purpose }
}

struct TcpHolePunchBlacklist {
    entries: DashMap<PeerId, Instant>,
}

impl TcpHolePunchBlacklist {
    fn new() -> Self {
        Self {
            entries: DashMap::new(),
        }
    }

    fn insert(&self, peer_id: PeerId) {
        self.entries.insert(peer_id, Instant::now());
    }

    fn contains(&self, peer_id: PeerId) -> bool {
        let active = self
            .entries
            .get(&peer_id)
            .is_some_and(|inserted_at| inserted_at.elapsed() < BLACKLIST_TIMEOUT);
        if !active {
            self.entries.remove(&peer_id);
        }
        active
    }

    fn cleanup(&self) {
        self.entries
            .retain(|_, inserted_at| inserted_at.elapsed() < BLACKLIST_TIMEOUT);
    }
}

fn handle_rpc_result<T>(
    result: Result<T, rpc_types::error::Error>,
    dst_peer_id: PeerId,
    blacklist: &TcpHolePunchBlacklist,
) -> Result<T, rpc_types::error::Error> {
    match result {
        Ok(result) => Ok(result),
        Err(error) => {
            if matches!(error, rpc_types::error::Error::InvalidServiceKey(_, _)) {
                blacklist.insert(dst_peer_id);
            }
            Err(error)
        }
    }
}

fn is_symmetric_tcp_nat(nat_type: NatType) -> bool {
    matches!(
        nat_type,
        NatType::Symmetric | NatType::SymmetricEasyInc | NatType::SymmetricEasyDec
    )
}

struct TcpHolePunchServer<H>
where
    H: TcpHolePunchHost,
{
    host: Arc<H>,
    stun: Arc<dyn StunInfoProvider>,
    socket_context: SocketContext,
    transport_sink: Arc<TcpHolePunchTransportSinkFor<H>>,
    transport: TcpPunchTransport,
    punches: super::diagnostics::PunchBook,
    policies: Arc<dyn super::diagnostics::PunchPolicy>,
    tasks: Arc<Mutex<JoinSet<()>>>,
    reaper: Mutex<Option<AbortOnDropHandle<()>>>,
    stopping: AtomicBool,
    #[cfg(test)] // CDE-LAB
    lab: Arc<lab::Session>,
}

impl<H> TcpHolePunchServer<H>
where
    H: TcpHolePunchHost,
{
    fn new(
        host: Arc<H>,
        stun: Arc<dyn StunInfoProvider>,
        socket_context: SocketContext,
        transport_sink: Arc<TcpHolePunchTransportSinkFor<H>>,
        transport: TcpPunchTransport,
        punches: super::diagnostics::PunchBook,
        policies: Arc<dyn super::diagnostics::PunchPolicy>,
        #[cfg(test)] // CDE-LAB
        lab: Arc<lab::Session>,
    ) -> Arc<Self> {
        Arc::new(Self {
            punches,
            policies,
            host,
            stun,
            socket_context,
            transport_sink,
            transport,
            tasks: Arc::new(Mutex::new(JoinSet::new())),
            reaper: Mutex::new(None),
            stopping: AtomicBool::new(true),
            #[cfg(test)] // CDE-LAB
            lab,
        })
    }

    fn start(&self) {
        let mut reaper = self.reaper.lock().unwrap();
        if reaper.as_ref().is_some_and(|task| !task.is_finished()) {
            return;
        }
        {
            let _tasks = self.tasks.lock().unwrap();
            self.stopping.store(false, Ordering::Release);
        }
        reaper.replace(AbortOnDropHandle::new(tokio::spawn(
            reap_joinset_background(Arc::downgrade(&self.tasks), "tcp hole punch"),
        )));
    }

    fn begin_stop(&self) {
        self.stopping.store(true, Ordering::Release);
    }

    async fn stop(&self) {
        let reaper = self.reaper.lock().unwrap().take();
        if let Some(reaper) = reaper {
            reaper.abort();
            let _ = reaper.await;
        }
        let mut tasks = {
            let mut task_slot = self.tasks.lock().unwrap();
            std::mem::replace(&mut *task_slot, JoinSet::new())
        };
        tasks.abort_all();
        while tasks.join_next().await.is_some() {}
    }

    #[tracing::instrument(skip(self), fields(a_mapped_addr = ?input.connector_mapped_addr, transport = ?self.transport), err)]
    async fn handle_exchange_mapped_addr(
        &self,
        caller: Option<PeerId>,
        input: TcpHolePunchRequest,
    ) -> rpc_types::error::Result<TcpHolePunchResponse> {
        let transport = self.transport;
        if let Some(id) = caller {
            if !self.policies.mode(id).permits(Some(transport.name())) {
                self.punches
                    .decision(id, transport.name(), Reason::Excluded);
                return Err(anyhow::anyhow!("direct protocol excluded by this pair").into());
            }
            self.punches
                .decision(id, transport.name(), Reason::Responding);
        }
        let local_nat_type =
            NatType::try_from(self.stun.get_stun_info().tcp_nat_type).unwrap_or(NatType::Unknown);
        tracing::debug!(?local_nat_type, "tcp hole punch rpc received");
        if local_nat_type == NatType::Unknown {
            tracing::warn!(?local_nat_type, "tcp hole punch rpc rejected (unknown)");
            return Err(anyhow::anyhow!("tcp nat type unknown not supported").into());
        }

        let remote_mapped_addr = input
            .connector_mapped_addr
            .ok_or_else(|| anyhow::anyhow!("connector_mapped_addr is required"))?;
        let remote_mapped_addr: std::net::SocketAddr = remote_mapped_addr.into();
        let remote_ip = remote_mapped_addr.ip();
        if remote_ip.is_unspecified() || remote_ip.is_multicast() {
            tracing::warn!(
                ?remote_mapped_addr,
                "tcp hole punch rpc invalid connector addr"
            );
            return Err(anyhow::anyhow!("connector_mapped_addr is malformed").into());
        }

        #[cfg(test)] // CDE-LAB
        let mut round = self
            .lab
            .reserve(
                caller,
                local_nat_type,
                lab::Role::Responder,
                self.stun.as_ref(),
            )
            .await?;
        let local_port = select_local_port(
            self.host.as_ref(),
            self.socket_context.clone(),
            remote_mapped_addr.is_ipv6(),
        )
        .await?;
        let local_mapped_addr = self
            .stun
            .get_tcp_port_mapping(local_port)
            .await
            .context("failed to get tcp port mapping")?;

        tracing::info!(
            ?remote_mapped_addr,
            local_port,
            ?local_mapped_addr,
            ?transport,
            "tcp hole punch rpc responding with listener mapped addr and start connecting"
        );

        #[cfg(test)] // CDE-LAB
        if let Some(r) = round.take_if(lab::paired::front_loaded) {
            let pair = lab::paired::measure(r, local_port, local_mapped_addr, remote_mapped_addr)?;
            let mut tasks = self.tasks.lock().unwrap();
            if self.stopping.load(Ordering::Acquire) {
                return Err(rpc_types::error::Error::Shutdown);
            }
            if let Some(pair) = pair {
                let host = self.host.clone();
                let sink = self.transport_sink.clone();
                let context = self.socket_context.clone();
                let policies = self.policies.clone();
                let stun = self.stun.clone();
                let attempt =
                    caller.map(|id| self.punches.attempt(id, transport.name(), "responder"));
                tasks.spawn(async move {
                    let outcome = pair
                        .run(host, sink, context, policies.as_ref(), stun.as_ref())
                        .await;
                    if let Some(attempt) = attempt {
                        attempt.finish(if outcome.is_ok() {
                            Reason::Admitted
                        } else {
                            Reason::Failed
                        });
                    }
                });
            }
            return Ok(TcpHolePunchResponse {
                listener_mapped_addr: Some(local_mapped_addr.into()),
            });
        }
        #[cfg(test)] // CDE-LAB
        let remote_mapped_addr = lab::choose(
            &mut round,
            local_port,
            local_mapped_addr,
            remote_mapped_addr,
        )?;
        #[cfg(test)] // CDE-LAB
        let policies = self.policies.clone();
        #[cfg(test)] // CDE-LAB
        let stun = self.stun.clone();
        let host = self.host.clone();
        let socket_context = self.socket_context.clone();
        let transport_sink = self.transport_sink.clone();
        let mut tasks = self.tasks.lock().unwrap();
        if self.stopping.load(Ordering::Acquire) {
            return Err(rpc_types::error::Error::Shutdown);
        }
        let attempt = caller.map(|id| self.punches.attempt(id, transport.name(), "responder"));
        tasks.spawn(async move {
            #[cfg(test)] // CDE-LAB
            if let Some(r) = round.take_if(lab::hybrid::enabled) {
                let ok = lab::hybrid::run(
                    r,
                    host,
                    transport_sink,
                    socket_context,
                    policies.as_ref(),
                    stun.as_ref(),
                )
                .await
                    == Reason::Admitted;
                if let Some(attempt) = attempt {
                    attempt.finish(if ok { Reason::Admitted } else { Reason::Failed });
                }
                return;
            }
            let connect = try_connect_to_remote(
                host,
                transport_sink,
                remote_mapped_addr,
                local_port,
                socket_context,
                transport,
                TcpHolePunchAdmission::Client,
                5,
                #[cfg(test)] // CDE-LAB
                round.as_ref(),
            );
            #[cfg(test)] // CDE-LAB
            let connect = lab::guarded(
                &round,
                policies.as_ref(),
                lab::scoped(round.as_ref(), connect),
            );
            let result = connect.await;
            #[cfg(test)] // CDE-LAB
            if let Some(round) = round {
                round.complete(result.is_ok());
            }
            if let Some(attempt) = attempt {
                attempt.finish(if result.is_ok() {
                    Reason::Admitted
                } else {
                    Reason::Failed
                });
            }
        });

        Ok(TcpHolePunchResponse {
            listener_mapped_addr: Some(local_mapped_addr.into()),
        })
    }
}

#[async_trait]
impl<H> TcpHolePunchRpc for TcpHolePunchServer<H>
where
    H: TcpHolePunchHost,
{
    type Controller = BaseController;

    async fn exchange_mapped_addr(
        &self,
        controller: Self::Controller,
        input: TcpHolePunchRequest,
    ) -> rpc_types::error::Result<TcpHolePunchResponse> {
        self.handle_exchange_mapped_addr(controller.source_peer_id(), input)
            .await
    }
}

#[async_trait]
impl<H> FakeTcpHolePunchRpc for TcpHolePunchServer<H>
where
    H: TcpHolePunchHost,
{
    type Controller = BaseController;

    async fn exchange_mapped_addr(
        &self,
        controller: Self::Controller,
        input: TcpHolePunchRequest,
    ) -> rpc_types::error::Result<TcpHolePunchResponse> {
        self.handle_exchange_mapped_addr(controller.source_peer_id(), input)
            .await
    }
}

struct TcpHolePunchConnectorData<H, P>
where
    H: TcpHolePunchHost,
    P: TcpHolePunchPeerSource,
{
    host: Arc<H>,
    stun: Arc<dyn StunInfoProvider>,
    socket_context: SocketContext,
    peer_source: Arc<P>,
    transport_sink: Arc<TcpHolePunchTransportSinkFor<H>>,
    transport: TcpPunchTransport,
    blacklist: TcpHolePunchBlacklist,
    #[cfg(test)] // CDE-LAB
    lab: Arc<lab::Session>,
}

impl<H, P> TcpHolePunchConnectorData<H, P>
where
    H: TcpHolePunchHost,
    P: TcpHolePunchPeerSource,
{
    async fn punch_as_initiator(self: Arc<Self>, task: TcpPunchTask) -> anyhow::Result<()> {
        let mut backoff = BackOff::new(vec![1000, 1000, 4000, 8000]);
        let dst_peer_id = task.destination;
        loop {
            if !backoff
                .wait_for_punch(
                    self.peer_source.as_ref(),
                    dst_peer_id,
                    self.transport.name(),
                    task.other_first,
                )
                .await
            {
                break;
            }
            let mut changes = super::diagnostics::PunchPolicy::changes(self.peer_source.policies());
            if !self
                .peer_source
                .allow_punch(dst_peer_id, self.transport.name())
            {
                break;
            }
            let attempt =
                self.peer_source
                    .punches()
                    .attempt(dst_peer_id, self.transport.name(), "initiator");
            let operation = self.do_punch_as_initiator(dst_peer_id);
            tokio::pin!(operation);
            let outcome = loop {
                tokio::select! {
                    biased;
                    result = changes.changed() => {
                        if result.is_err() || !self.peer_source.allow_punch(dst_peer_id, self.transport.name()) {
                            return Ok(());
                        }
                    }
                    result = &mut operation => break result,
                }
            };
            match outcome {
                Ok(reason) => {
                    attempt.finish(reason);
                    #[cfg(test)] // CDE-LAB
                    if reason == Reason::Retry {
                        continue;
                    }
                    break;
                }
                Err(error) => match error.downcast_ref::<rpc_types::error::Error>() {
                    Some(rpc_types::error::Error::InvalidServiceKey(_, _)) => {
                        attempt.unavailable(BLACKLIST_TIMEOUT.as_secs() as i64)
                    }
                    Some(rpc_types::error::Error::Timeout(_)) => attempt.finish(Reason::RpcTimeout),
                    Some(_) => attempt.finish(Reason::RpcError),
                    None => attempt.finish(Reason::Failed),
                },
            }

            if self.blacklist.contains(dst_peer_id) {
                tracing::warn!(
                    dst_peer_id,
                    "tcp hole punch initiator skipped (blacklisted)"
                );
                break;
            }
        }

        Ok(())
    }

    #[tracing::instrument(skip(self), fields(dst_peer_id, transport = ?self.transport), err)]
    async fn do_punch_as_initiator(&self, dst_peer_id: PeerId) -> anyhow::Result<Reason> {
        let local_nat_type =
            NatType::try_from(self.stun.get_stun_info().tcp_nat_type).unwrap_or(NatType::Unknown);
        tracing::debug!(?local_nat_type, "tcp hole punch initiator start");
        let skip = is_symmetric_tcp_nat(local_nat_type) || local_nat_type == NatType::Unknown;
        #[cfg(test)] // CDE-LAB
        let mut round = self
            .lab
            .reserve(
                Some(dst_peer_id),
                local_nat_type,
                lab::Role::Initiator,
                self.stun.as_ref(),
            )
            .await?;
        #[cfg(test)] // CDE-LAB
        let skip = skip && round.is_none();
        if skip {
            return Ok(if local_nat_type == NatType::Unknown {
                Reason::LocalUnknown
            } else {
                Reason::Waiting
            });
        }

        let local_port =
            select_local_port(self.host.as_ref(), self.socket_context.clone(), false).await?;
        let local_mapped_addr = self
            .stun
            .get_tcp_port_mapping(local_port)
            .await
            .context("failed to get tcp port mapping")?;

        tracing::info!(
            dst_peer_id,
            local_port,
            ?local_mapped_addr,
            "tcp hole punch initiator got mapped addr, start rpc exchange"
        );

        let ctrl = BaseController {
            timeout_ms: 6000,
            ..Default::default()
        };
        let req = TcpHolePunchRequest {
            connector_mapped_addr: Some(local_mapped_addr.into()),
        };
        let response = match self.transport {
            TcpPunchTransport::Tcp => {
                self.peer_source
                    .rpc_stub(dst_peer_id)
                    .exchange_mapped_addr(ctrl, req)
                    .await
            }
            TcpPunchTransport::FakeTcp => {
                self.peer_source
                    .fake_tcp_rpc_stub(dst_peer_id)
                    .exchange_mapped_addr(ctrl, req)
                    .await
            }
        };
        let response = handle_rpc_result(response, dst_peer_id, &self.blacklist)?;
        let remote_mapped_addr = response
            .listener_mapped_addr
            .ok_or_else(|| anyhow::anyhow!("listener_mapped_addr is required"))?;
        let remote_mapped_addr = remote_mapped_addr.into();
        let transport = self.transport;
        tracing::info!(
            dst_peer_id,
            ?remote_mapped_addr,
            ?transport,
            "tcp hole punch initiator rpc returned"
        );

        #[cfg(test)] // CDE-LAB
        if let Some(r) = round.take_if(lab::paired::front_loaded) {
            let Some(pair) =
                lab::paired::measure(r, local_port, local_mapped_addr, remote_mapped_addr)?
            else {
                return Ok(Reason::Retry);
            };
            pair.run(
                self.host.clone(),
                self.transport_sink.clone(),
                self.socket_context.clone(),
                self.peer_source.policies(),
                self.stun.as_ref(),
            )
            .await?;
            return Ok(Reason::Admitted);
        }
        #[cfg(test)] // CDE-LAB
        let remote_mapped_addr = lab::choose(
            &mut round,
            local_port,
            local_mapped_addr,
            remote_mapped_addr,
        )?;
        #[cfg(test)] // CDE-LAB
        if let Some(r) = round.take_if(lab::hybrid::enabled) {
            return Ok(lab::hybrid::run(
                r,
                self.host.clone(),
                self.transport_sink.clone(),
                self.socket_context.clone(),
                self.peer_source.policies(),
                self.stun.as_ref(),
            )
            .await);
        }
        let connect = try_connect_to_remote(
            self.host.clone(),
            self.transport_sink.clone(),
            remote_mapped_addr,
            local_port,
            self.socket_context.clone(),
            transport,
            TcpHolePunchAdmission::Server,
            1,
            #[cfg(test)] // CDE-LAB
            round.as_ref(),
        );
        #[cfg(test)] // CDE-LAB
        let connect = lab::scoped(round.as_ref(), connect);
        if connect.await.is_ok() {
            #[cfg(test)] // CDE-LAB
            if let Some(round) = round {
                round.complete(true);
            }
            tracing::info!(
                dst_peer_id,
                local_port,
                ?remote_mapped_addr,
                ?transport,
                "tcp hole punch initiator connected to remote mapped addr with simultaneous connection"
            );
            return Ok(Reason::Admitted);
        }

        #[cfg(test)] // CDE-LAB
        if let Some(terminal) = round.take_if(|r| !r.empty_timeout()) {
            terminal.complete(false);
            return Ok(Reason::Failed);
        }
        tracing::debug!(
            dst_peer_id,
            local_port,
            ?remote_mapped_addr,
            "tcp hole punch initiator sent syn to remote mapped addr"
        );

        let bind_addr =
            std::net::SocketAddr::new(std::net::Ipv4Addr::UNSPECIFIED.into(), local_port);
        let listener = self
            .host
            .bind_tcp(fallback_listener_options(
                self.socket_context.clone(),
                bind_addr,
                transport.listen_purpose(remote_mapped_addr),
            ))
            .await?;
        tracing::info!(
            dst_peer_id,
            local_port,
            local_addr = ?listener.local_addr()?,
            "tcp hole punch initiator listening"
        );

        let accepted = crate::foundation::time::timeout(
            Duration::from_secs(10),
            accept_connections(
                listener,
                self.transport_sink.clone(),
                transport,
                dst_peer_id,
                #[cfg(test)] // CDE-LAB
                round.as_ref(),
            ),
        );
        #[cfg(test)] // CDE-LAB
        let accepted = lab::scoped(round.as_ref(), accepted);
        let accepted = accepted.await;
        #[cfg(test)] // CDE-LAB
        if let Some(round) = round {
            if accepted.is_err() {
                round.complete(false);
            } else if matches!(&accepted, Ok(Ok(()))) {
                round.complete(true);
            }
        }
        accepted??;

        tracing::info!(
            dst_peer_id,
            "tcp hole punch initiator accepted and added server tunnel"
        );
        Ok(Reason::Admitted)
    }

    async fn collect_peers_need_task(&self) -> Vec<TcpPunchTask> {
        let local_nat_type =
            NatType::try_from(self.stun.get_stun_info().tcp_nat_type).unwrap_or(NatType::Unknown);
        let book = self.peer_source.punches();

        self.blacklist.cleanup();
        let policy = self.peer_source.p2p_policy_flags();
        let local_peer_id = self.peer_source.local_peer_id();
        let mut peers_to_connect = Vec::new();
        let candidates = self.peer_source.candidates().await;
        book.retain(candidates.iter().map(|c| c.peer_id));
        for candidate in candidates {
            let peer_id = candidate.peer_id;
            if peer_id == local_peer_id
                || !self.peer_source.allow_punch(peer_id, self.transport.name())
            {
                continue;
            }
            let static_allowed = should_background_p2p_with_peer(
                candidate.feature_flag.as_ref(),
                false,
                policy.lazy_p2p,
                policy.disable_p2p,
                policy.need_p2p,
            );
            let dynamic_allowed = should_try_p2p_with_peer(
                candidate.feature_flag.as_ref(),
                false,
                policy.disable_p2p,
                policy.need_p2p,
            ) && candidate.has_recent_traffic;
            let peer_nat_type = candidate.tcp_nat_type;
            let reason = if !static_allowed && !dynamic_allowed {
                Reason::Policy
            } else if self.blacklist.contains(peer_id) {
                Reason::Retry
            } else if self.peer_source.already_direct(
                peer_id,
                self.transport.name(),
                candidate.has_direct_connection,
            ) {
                Reason::Connected
            } else if local_nat_type == NatType::Unknown {
                Reason::LocalUnknown
            } else if peer_nat_type == NatType::Unknown {
                Reason::RemoteUnknown
            } else if is_symmetric_tcp_nat(local_nat_type) {
                if is_symmetric_tcp_nat(peer_nat_type) {
                    Reason::Symmetric
                } else {
                    Reason::Waiting
                }
            } else {
                Reason::Scheduled
            };
            #[cfg(test)] // CDE-LAB
            let reason = if reason == Reason::Symmetric
                && self
                    .lab
                    .schedule(local_peer_id, &candidate, policy, self.stun.as_ref())
            {
                Reason::Scheduled
            } else {
                reason
            };
            book.decision(peer_id, self.transport.name(), reason);
            if reason != Reason::Scheduled {
                continue;
            }

            tracing::info!(
                peer_id,
                local_peer_id,
                ?local_nat_type,
                ?peer_nat_type,
                "tcp hole punch task collect add peer"
            );
            peers_to_connect.push(TcpPunchTask {
                destination: peer_id,
                other_first: local_peer_id > peer_id
                    && !is_symmetric_tcp_nat(peer_nat_type)
                    && super::diagnostics::PunchPolicy::mode(self.peer_source.policies(), peer_id)
                        .target()
                        .is_some(),
            });
        }
        peers_to_connect
    }
}

#[derive(Debug, Clone, Copy, Eq, PartialEq, Hash)]
struct TcpPunchTask {
    destination: PeerId,
    other_first: bool,
}

struct TcpHolePunchPeerTaskLauncher<H, P>(Arc<TcpHolePunchConnectorData<H, P>>)
where
    H: TcpHolePunchHost,
    P: TcpHolePunchPeerSource;

impl<H, P> Clone for TcpHolePunchPeerTaskLauncher<H, P>
where
    H: TcpHolePunchHost,
    P: TcpHolePunchPeerSource,
{
    fn clone(&self) -> Self {
        Self(self.0.clone())
    }
}

#[async_trait]
impl<H, P> PeerTaskLauncher for TcpHolePunchPeerTaskLauncher<H, P>
where
    H: TcpHolePunchHost,
    P: TcpHolePunchPeerSource,
{
    type CollectPeerItem = TcpPunchTask;
    type TaskRet = ();

    async fn collect_peers_need_task(&self) -> Vec<TcpPunchTask> {
        self.0.collect_peers_need_task().await
    }

    async fn launch_task(&self, task: TcpPunchTask) -> tokio::task::JoinHandle<anyhow::Result<()>> {
        let data = self.0.clone();
        tokio::spawn(async move { data.punch_as_initiator(task).await })
    }

    fn loop_interval_ms(&self) -> u64 {
        5000
    }
}

struct TcpHolePunchEntry<H, P>
where
    H: TcpHolePunchHost,
    P: TcpHolePunchPeerSource,
{
    server: Arc<TcpHolePunchServer<H>>,
    client: PeerTaskManager<TcpHolePunchPeerTaskLauncher<H, P>>,
}

pub struct TcpHolePunchConnector<H, P>
where
    H: TcpHolePunchHost,
    P: TcpHolePunchPeerSource + HolePunchTunnelSink + HolePunchRpcRegistry,
{
    entries: Vec<TcpHolePunchEntry<H, P>>,
    peer_source: Arc<P>,
}

impl<H, P> TcpHolePunchConnector<H, P>
where
    H: TcpHolePunchHost,
    P: TcpHolePunchPeerSource + HolePunchTunnelSink + HolePunchRpcRegistry,
{
    pub(crate) fn has_transport(&self, name: &str) -> bool {
        self.entries
            .iter()
            .any(|entry| entry.server.transport.name() == name)
    }

    pub fn new(
        peer_source: Arc<P>,
        host: Arc<H>,
        stun: Arc<dyn StunInfoProvider>,
        socket_context: SocketContext,
        client_protocol: Arc<dyn ClientProtocolUpgrader<ConnectedTcpSocket<H>>>,
        server_protocol: Arc<dyn ServerProtocolUpgrader<AcceptedTcpSocket<H>>>,
    ) -> Self {
        let mut enabled = Vec::new();
        if !peer_source.tcp_hole_punching_disabled() {
            enabled.push(TcpPunchTransport::Tcp);
        }
        if !peer_source.p2p_policy_flags().disable_faketcp_hole_punching
            && client_protocol.supports_scheme("faketcp")
        {
            enabled.push(TcpPunchTransport::FakeTcp);
        }
        let transport_sink: Arc<TcpHolePunchTransportSinkFor<H>> =
            Arc::new(ProtocolTcpHolePunchTransportSink::new(
                client_protocol,
                server_protocol,
                peer_source.clone(),
            ));
        let entries = enabled
            .into_iter()
            .map(|transport| {
                #[cfg(test)] // CDE-LAB
                let lab = lab::Session::new(&peer_source, transport);
                let server = TcpHolePunchServer::new(
                    host.clone(),
                    stun.clone(),
                    socket_context.clone(),
                    transport_sink.clone(),
                    transport,
                    peer_source.punches().clone(),
                    Arc::new(peer_source.policies().clone()),
                    #[cfg(test)] // CDE-LAB
                    lab.clone(),
                );
                let data = Arc::new(TcpHolePunchConnectorData {
                    host: host.clone(),
                    stun: stun.clone(),
                    socket_context: socket_context.clone(),
                    peer_source: peer_source.clone(),
                    transport_sink: transport_sink.clone(),
                    transport,
                    blacklist: TcpHolePunchBlacklist::new(),
                    #[cfg(test)] // CDE-LAB
                    lab,
                });
                let client = PeerTaskManager::new_with_external_signal(
                    TcpHolePunchPeerTaskLauncher(data),
                    Some(peer_source.p2p_demand_notify()),
                );
                TcpHolePunchEntry { server, client }
            })
            .collect();
        Self {
            entries,
            peer_source,
        }
    }

    pub fn run(&self) {
        if self.entries.is_empty() {
            tracing::debug!("tcp and faketcp hole punch disabled by runtime configuration");
            return;
        }
        for entry in &self.entries {
            entry.server.start();
            match entry.server.transport {
                TcpPunchTransport::Tcp => {
                    self.peer_source
                        .register_rpc_service(TcpHolePunchRpcServer::new_arc(entry.server.clone()));
                }
                TcpPunchTransport::FakeTcp => {
                    self.peer_source
                        .register_rpc_service(FakeTcpHolePunchRpcServer::new_arc(
                            entry.server.clone(),
                        ));
                }
            }
            entry.client.start();
        }
    }

    pub async fn stop(&self) {
        for entry in &self.entries {
            entry.client.stop().await;
            entry.server.begin_stop();
            match entry.server.transport {
                TcpPunchTransport::Tcp => {
                    self.peer_source
                        .unregister_rpc_service(TcpHolePunchRpcServer::new_arc(
                            entry.server.clone(),
                        ));
                }
                TcpPunchTransport::FakeTcp => {
                    self.peer_source
                        .unregister_rpc_service(FakeTcpHolePunchRpcServer::new_arc(
                            entry.server.clone(),
                        ));
                }
            }
            entry.server.stop().await;
        }
    }
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};

    use super::*;
    use crate::tunnel::Tunnel;

    #[derive(Default)]
    struct MockProtocols {
        client_upgrades: AtomicUsize,
        server_upgrades: AtomicUsize,
        fail_client_upgrade: AtomicBool,
    }

    #[async_trait]
    impl ClientProtocolUpgrader<()> for MockProtocols {
        fn supports_scheme(&self, scheme: &str) -> bool {
            scheme == "tcp"
        }

        async fn upgrade_client(
            &self,
            connected: ConnectedTransport<()>,
            _requested_url: url::Url,
        ) -> anyhow::Result<Box<dyn Tunnel>> {
            let ConnectedTransport::Tcp(()) = connected else {
                anyhow::bail!("expected TCP transport");
            };
            if self.fail_client_upgrade.load(Ordering::Relaxed) {
                anyhow::bail!("mock client upgrade failure");
            }
            self.client_upgrades.fetch_add(1, Ordering::Relaxed);
            Ok(crate::tunnel::ring::create_ring_tunnel_pair().0)
        }
    }

    #[async_trait]
    impl ServerProtocolUpgrader<()> for MockProtocols {
        fn supports_scheme(&self, scheme: &str) -> bool {
            scheme == "tcp"
        }

        async fn upgrade_tcp(
            &self,
            _socket: (),
            _local_url: url::Url,
        ) -> anyhow::Result<ServerProtocolUpgrade> {
            self.server_upgrades.fetch_add(1, Ordering::Relaxed);
            Ok(ServerProtocolUpgrade::Tunnel(
                crate::tunnel::ring::create_ring_tunnel_pair().0,
            ))
        }

        async fn upgrade_udp(
            &self,
            _session: crate::socket::udp::UdpSession,
            _local_url: url::Url,
            _admission: Option<crate::connectivity::protocol::ServerProtocolAdmission>,
        ) -> anyhow::Result<ServerProtocolUpgrade> {
            anyhow::bail!("unexpected UDP transport")
        }

        async fn upgrade_byte_stream(
            &self,
            _socket: (),
            _local_url: url::Url,
            _remote_url: Option<url::Url>,
        ) -> anyhow::Result<ServerProtocolUpgrade> {
            anyhow::bail!("unexpected byte stream")
        }
    }

    #[derive(Default)]
    struct MockTunnelSink {
        clients: AtomicUsize,
        servers: AtomicUsize,
        fail_client_admission: AtomicBool,
    }

    #[async_trait]
    impl HolePunchTunnelSink for MockTunnelSink {
        async fn add_client_tunnel(
            &self,
            _tunnel: Box<dyn Tunnel>,
            origin: PeerConnectionOrigin,
        ) -> anyhow::Result<()> {
            assert_eq!(origin, PeerConnectionOrigin::TcpHolePunch);
            if self.fail_client_admission.load(Ordering::Relaxed) {
                anyhow::bail!("mock client admission failure");
            }
            self.clients.fetch_add(1, Ordering::Relaxed);
            Ok(())
        }

        async fn add_server_tunnel(
            &self,
            _tunnel: Box<dyn Tunnel>,
            origin: PeerConnectionOrigin,
        ) -> anyhow::Result<()> {
            assert_eq!(origin, PeerConnectionOrigin::TcpHolePunch);
            self.servers.fetch_add(1, Ordering::Relaxed);
            Ok(())
        }
    }

    #[tokio::test]
    async fn protocol_sink_upgrades_before_tcp_hole_punch_admission() {
        let protocols = Arc::new(MockProtocols::default());
        let tunnel_sink = Arc::new(MockTunnelSink::default());
        let sink = ProtocolTcpHolePunchTransportSink::new(
            protocols.clone(),
            protocols.clone(),
            tunnel_sink.clone(),
        );
        let url = url::Url::parse("tcp://198.51.100.1:11010").unwrap();

        sink.add_connected_transport((), url.clone(), TcpHolePunchAdmission::Client)
            .await
            .unwrap();
        sink.add_connected_transport((), url.clone(), TcpHolePunchAdmission::Server)
            .await
            .unwrap();
        sink.add_accepted_transport((), url).await.unwrap();

        assert_eq!(protocols.client_upgrades.load(Ordering::Relaxed), 2);
        assert_eq!(protocols.server_upgrades.load(Ordering::Relaxed), 1);
        assert_eq!(tunnel_sink.clients.load(Ordering::Relaxed), 1);
        assert_eq!(tunnel_sink.servers.load(Ordering::Relaxed), 2);

        protocols.fail_client_upgrade.store(true, Ordering::Relaxed);
        assert!(matches!(
            sink.add_connected_transport(
                (),
                url::Url::parse("tcp://198.51.100.1:11010").unwrap(),
                TcpHolePunchAdmission::Client,
            )
            .await,
            Err(TcpHolePunchTransportError::Upgrade(_))
        ));
        protocols
            .fail_client_upgrade
            .store(false, Ordering::Relaxed);
        tunnel_sink
            .fail_client_admission
            .store(true, Ordering::Relaxed);
        assert!(matches!(
            sink.add_connected_transport(
                (),
                url::Url::parse("tcp://198.51.100.1:11010").unwrap(),
                TcpHolePunchAdmission::Client,
            )
            .await,
            Err(TcpHolePunchTransportError::Admission(_))
        ));
    }

    #[derive(Default)]
    struct RecordingHost {
        dials: Mutex<Vec<TcpConnectOptions>>,
    }

    #[async_trait]
    impl VirtualTcpSocketFactory for RecordingHost {
        type Socket = crate::host::testkit::TestTcpSocket;

        async fn connect_tcp(&self, options: TcpConnectOptions) -> anyhow::Result<Self::Socket> {
            self.dials.lock().unwrap().push(options);
            Ok(crate::host::testkit::TestTcpSocket(tokio::io::duplex(64).0))
        }
    }

    #[derive(Default)]
    struct RecordingSink {
        connected: Mutex<Vec<url::Url>>,
    }

    #[async_trait]
    impl TcpHolePunchTransportSink for RecordingSink {
        type ConnectedSocket = crate::host::testkit::TestTcpSocket;
        type AcceptedSocket = ();

        async fn add_connected_transport(
            &self,
            _socket: Self::ConnectedSocket,
            requested_url: url::Url,
            _admission: TcpHolePunchAdmission,
        ) -> Result<(), TcpHolePunchTransportError> {
            self.connected.lock().unwrap().push(requested_url);
            Ok(())
        }

        async fn add_accepted_transport(
            &self,
            _socket: (),
            _local_url: url::Url,
        ) -> Result<(), TcpHolePunchTransportError> {
            unreachable!("a punch dial never accepts")
        }
    }

    #[tokio::test]
    async fn punch_dials_selected_transport_from_mapped_port() {
        let remote_mapped_addr: SocketAddr = "198.51.100.7:40000".parse().unwrap();
        for (transport, purpose, url) in [
            (
                TcpPunchTransport::Tcp,
                TcpSocketPurpose::HolePunch,
                "tcp://198.51.100.7:40000",
            ),
            (
                TcpPunchTransport::FakeTcp,
                TcpSocketPurpose::FakeTcp,
                "faketcp://198.51.100.7:40000",
            ),
        ] {
            let host = Arc::new(RecordingHost::default());
            let sink = Arc::new(RecordingSink::default());

            try_connect_to_remote(
                host.clone(),
                sink.clone(),
                remote_mapped_addr,
                23456,
                SocketContext::default(),
                transport,
                TcpHolePunchAdmission::Client,
                1,
                #[cfg(test)] // CDE-LAB
                None,
            )
            .await
            .unwrap();

            let dials = host.dials.lock().unwrap();
            let dials: Vec<_> = dials
                .iter()
                .map(|dial| (dial.purpose, dial.remote_addr, dial.bind.local_addr))
                .collect();
            let local_addr = Some("0.0.0.0:23456".parse().unwrap());
            assert_eq!(dials, vec![(purpose, remote_mapped_addr, local_addr)]);
            assert_eq!(*sink.connected.lock().unwrap(), vec![url.parse().unwrap()]);
        }
    }

    #[test]
    fn bind_address_tracks_requested_family_and_port() {
        assert_eq!(
            bind_addr_for_port(1234, false),
            "0.0.0.0:1234".parse().unwrap()
        );
        assert_eq!(bind_addr_for_port(4321, true), "[::]:4321".parse().unwrap());
    }

    #[test]
    fn symmetric_tcp_nat_variants_are_ineligible_initiators() {
        assert!(is_symmetric_tcp_nat(NatType::Symmetric));
        assert!(is_symmetric_tcp_nat(NatType::SymmetricEasyInc));
        assert!(is_symmetric_tcp_nat(NatType::SymmetricEasyDec));
        assert!(!is_symmetric_tcp_nat(NatType::PortRestricted));
        assert!(!is_symmetric_tcp_nat(NatType::Unknown));
    }

    #[test]
    fn blacklist_tracks_and_cleans_entries() {
        let blacklist = TcpHolePunchBlacklist::new();
        assert!(!blacklist.contains(7));
        blacklist.insert(7);
        assert!(blacklist.contains(7));
        blacklist.cleanup();
        assert!(blacklist.contains(7));
    }

    #[test]
    fn fallback_listener_normalizes_context_to_ipv4() {
        let bind_addr = "0.0.0.0:23333".parse().unwrap();
        let context = SocketContext::default()
            .with_socket_mark(Some(0))
            .with_netns(Some(crate::socket::NetNamespace::new("test-netns")));

        let options = fallback_listener_options(context, bind_addr, TcpListenPurpose::HolePunch);

        assert_eq!(options.bind.local_addr, Some(bind_addr));
        assert_eq!(options.bind.context.ip_version, IpVersion::V4);
        assert_eq!(options.bind.context.socket_mark, Some(0));
        assert_eq!(
            options
                .bind
                .context
                .netns
                .as_ref()
                .map(|netns| netns.token()),
            Some("test-netns")
        );
        assert!(options.bind.only_v6);
        assert_eq!(options.bind.reuse_addr, None);
        assert!(!options.bind.reuse_port);
    }

    #[test]
    fn fake_tcp_fallback_listener_captures_the_punched_peer() {
        let peer_addr = "198.51.100.7:40000".parse().unwrap();
        assert_eq!(
            TcpPunchTransport::FakeTcp.listen_purpose(peer_addr),
            TcpListenPurpose::FakeTcpHolePunch { peer_addr }
        );
    }
}
