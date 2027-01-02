#[cfg(test)] // CDE-LAB
pub(super) mod paired;

use std::{
    net::{IpAddr, Ipv4Addr, SocketAddr},
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
    time::Duration,
};

use super::super::diagnostics::{observe, stage, strategy};
use guarden::defer;
use quanta::Instant;
use rand::Rng;
use tokio::sync::RwLock;
use tokio_util::task::AbortOnDropHandle;

use crate::{
    config::PeerId,
    connectivity::stun::{StunInfoProvider, sample_udp_mappings},
    foundation::time::{sleep, timeout},
    packet::{HOLE_PUNCH_PACKET_BODY_LEN, new_hole_punch_packet},
    socket::{
        IpVersion,
        udp::{UdpBindOptions, VirtualUdpSocket},
    },
};

use super::{
    SelectPunchListener, SendPunchPacketBothEasySym, SendPunchPacketCone, SendPunchPacketEasySym,
    SendPunchPacketHardSym, UdpHolePunchRuntime, UdpHolePunchSignalError, UdpHolePunchSignaling,
    UdpNatType, UdpPunchSocket, UdpSocketArray,
    prediction::{PortWindow, SAMPLE_BATCHES},
};

#[derive(Debug, PartialEq, Eq)]
pub(super) enum PairedResult {
    Cancelled,
    Admitted,
    Retry,
    Stop,
}

#[derive(Debug, thiserror::Error)]
pub enum UdpHolePunchClientError {
    #[error("signaling: {0}")]
    Signaling(#[from] UdpHolePunchSignalError),
    #[error(transparent)]
    Other(#[from] anyhow::Error),
}

pub type UdpHolePunchClientResult<T> = Result<T, UdpHolePunchClientError>;

const UDP_ARRAY_SIZE_FOR_HARD_SYM: usize = 84;
// Bound the extra time before random punching, including all window RPCs.
const PORT_PREDICTION_TIMEOUT: Duration = Duration::from_secs(5);
const PORT_WINDOW_PRIMING_GRACE: Duration = Duration::from_secs(1);
pub(super) const UDP_ARRAY_SIZE_FOR_BOTH_EASY_SYM: usize = 25;
const DST_PORT_OFFSET: u16 = 20;
pub(super) const REMOTE_WAIT_TIME_MS: u64 = 5000;

pub fn apply_peer_easy_sym_port_offset(base_port: u16, peer_is_incremental: bool) -> u16 {
    if peer_is_incremental {
        base_port.saturating_add(DST_PORT_OFFSET)
    } else {
        base_port.saturating_sub(DST_PORT_OFFSET).max(1)
    }
}

#[tracing::instrument(skip(runtime, signaling), fields(dst_peer_id), err)]
pub async fn punch_cone_to_cone<R, S>(
    runtime: Arc<R>,
    signaling: Arc<S>,
    dst_peer_id: PeerId,
) -> UdpHolePunchClientResult<Option<UdpPunchSocket>>
where
    R: UdpHolePunchRuntime,
    S: UdpHolePunchSignaling + 'static,
{
    tracing::info!(?dst_peer_id, "start hole punching");
    let tid = rand::random();

    let resp = signaling
        .select_punch_listener(
            dst_peer_id,
            SelectPunchListener {
                force_new: false,
                prefer_port_mapping: true,
                transaction_id: Some(tid),
            },
        )
        .await?;
    if resp
        .transaction_id
        .is_some_and(|registered| registered != tid)
    {
        return Err(UdpHolePunchSignalError::RemoteRejected(
            "listener registered a different hole-punch transaction".into(),
        )
        .into());
    }
    tracing::debug!(
        source_observation_registered = resp.transaction_id == Some(tid),
        "selected hole-punch listener"
    );
    let remote_mapped_addr = resp.listener_mapped_addr;

    let local_socket = UdpHolePunchRuntime::bind_udp(
        runtime.as_ref(),
        UdpBindOptions::hole_punch_control().with_context(
            runtime
                .socket_context()
                .with_ip_version(crate::socket::IpVersion::V4),
        ),
    )
    .await?;
    stage("local_mapping");
    let resolved = runtime
        .resolve_udp_public_addr(local_socket.clone())
        .await?;
    let local_mapped_addr = resolved.mapped_addr;
    let _local_port_mapping_lease = resolved.port_mapping_lease;

    tracing::debug!(
        ?local_mapped_addr,
        ?remote_mapped_addr,
        "hole punch got remote listener"
    );

    let punch_packet = new_hole_punch_packet(tid, HOLE_PUNCH_PACKET_BODY_LEN).into_bytes();

    send_from_local(local_socket.as_ref(), &punch_packet, remote_mapped_addr).await?;

    let signaling_for_task = signaling.clone();
    let _punch_task = AbortOnDropHandle::new(tokio::spawn(async move {
        if let Err(e) = signaling_for_task
            .send_punch_packet_cone(
                dst_peer_id,
                SendPunchPacketCone {
                    listener_mapped_addr: remote_mapped_addr,
                    dest_addr: local_mapped_addr,
                    transaction_id: tid,
                    packet_count_per_batch: 2,
                    packet_batch_count: 5,
                    packet_interval_ms: 400,
                },
            )
            .await
        {
            tracing::error!(?e, "failed to call remote send punch packet");
        }
    }));

    stage("udp_handshake");
    // The session layer owns receive while connecting. A reachable listener can
    // reply to SYN's actual source even when the STUN candidate differs.
    for _ in 0..2 {
        let connect = runtime.connect_with_socket(local_socket.clone(), remote_mapped_addr);
        tokio::pin!(connect);
        loop {
            tokio::select! {
                result = &mut connect => {
                    match result {
                        Ok(socket) => {
                            tracing::info!(?socket, "hole punched");
                            return Ok(Some(socket));
                        }
                        Err(e) => {
                            tracing::error!(?e, "failed to connect with socket");
                            break;
                        }
                    }
                }
                _ = crate::foundation::time::sleep(std::time::Duration::from_millis(200)) => {
                    send_from_local(local_socket.as_ref(), &punch_packet, remote_mapped_addr).await?;
                }
            }
        }
    }

    Ok(None)
}

fn candidate_hit() {
    observe(|trace| {
        trace.candidate_hits = trace.candidate_hits.saturating_add(1);
        trace.stage = "udp_handshake".into();
    });
}

async fn send_from_local<S>(
    socket: &S,
    punch_packet: &[u8],
    remote_mapped_addr: SocketAddr,
) -> UdpHolePunchClientResult<()>
where
    S: VirtualUdpSocket,
{
    for _ in 0..3 {
        socket
            .send_to(punch_packet, remote_mapped_addr)
            .await
            .map_err(anyhow::Error::from)?;
    }
    Ok(())
}

#[derive(Clone, Copy)]
struct PeerAdmission<'a> {
    peer: PeerId,
    sink: &'a dyn super::UdpHolePunchTransportSink,
}

impl PeerAdmission<'_> {
    async fn admit(self, socket: UdpPunchSocket) -> anyhow::Result<()> {
        let (session, url) = socket.into_connected();
        self.sink
            .add_client_transport(Some(self.peer), session, url)
            .await
    }
}

#[derive(Clone, Copy, Debug)]
enum WindowPhase {
    FirstPass,
    Primed,
    Finished(Instant),
}

// Recheck the live policy at async boundaries. Generation checks on the
// history ticket alone cannot detect a peer-specific rule or a new session.
fn prediction_active<R: UdpHolePunchRuntime>(runtime: &R, peer: PeerId) -> bool {
    runtime.enhanced_punch(peer) && !runtime.paired_connected(peer)
}

// Use the same successful UDP measurement as the history ticket. No
// extra STUN request or timer: read the local collector at work boundaries.
fn probe_stamp(stun: &dyn StunInfoProvider) -> Option<i64> {
    let probe = stun.get_stun_info().udp_probe?;
    (probe.observed_at > 0
        && probe.last_success_at == probe.observed_at
        && probe.state() == crate::proto::common::nat_probe::State::Success)
        .then_some(probe.observed_at)
}

#[derive(Clone)]
struct ProbeGuard {
    stun: Arc<dyn StunInfoProvider>,
    at: i64,
}

impl ProbeGuard {
    fn stale(&self) -> bool {
        probe_stamp(self.stun.as_ref()) != Some(self.at)
    }
}

enum Priming {
    Standard(Option<ProbeGuard>),
    KeepAlive,
    Predicted {
        progress: tokio::sync::watch::Receiver<WindowPhase>,
        arrival: Arc<tokio::sync::Notify>,
        remaining_copies: u8,
        guard: Option<ProbeGuard>,
    },
}

// Keep the UDP session layer as the sole reader on each selected socket.
// A matching raw punch is a candidate, not a completed connection. Poll two
// sockets at a time, within the array and the current transaction's deadline.
async fn confirm_candidates<R: UdpHolePunchRuntime>(
    runtime: &Arc<R>,
    array: &UdpSocketArray<R>,
    packet: &[u8],
    tid: u32,
    remote: SocketAddr,
    mut probing: impl FnMut() -> bool,
    mode: Priming,
    admission: PeerAdmission<'_>,
) -> anyhow::Result<SymPunchResult> {
    use futures::{FutureExt as _, StreamExt as _, stream::FuturesUnordered};

    let mut pending = FuturesUnordered::new();
    let mut validating = FuturesUnordered::new();
    let mut ready = None;
    let (keep_priming, mut progress, arrival, mut copies, guard) = match mode {
        // An ordinary or random response can arrive just after the polling
        // tick. Reuse the existing interest and queue, including hits that
        // predate subscription. A wake-up cannot reset the send deadline.
        Priming::Standard(guard) => (
            false,
            None,
            Some(array.observe_predicted_tid(tid)),
            3,
            guard,
        ),
        Priming::KeepAlive => (true, None, None, 3, None),
        Priming::Predicted {
            progress,
            arrival,
            remaining_copies,
            guard,
        } => (
            false,
            Some(progress),
            Some(arrival),
            remaining_copies,
            guard,
        ),
    };
    let interval = Duration::from_millis(if keep_priming { 100 } else { 200 });
    let mut next_send = Instant::now();
    loop {
        // Do not drop a transport handoff that has already started. A new
        // admission, however, still needs the original permission.
        if arrival.is_some()
            && (!prediction_active(runtime.as_ref(), admission.peer)
                || guard.as_ref().is_some_and(ProbeGuard::stale))
        {
            // Drain the one admission already handed to the transport.
            // Never send more probes while it finishes on the old route.
            return Ok(match validating.next().await {
                Some(Ok(())) => SymPunchResult::Admitted,
                _ => SymPunchResult::Pending(None),
            });
        }
        let phase = progress.as_mut().map(|p| *p.borrow_and_update());
        let priming = matches!(phase, Some(WindowPhase::FirstPass));
        // The one-second tail starts when the final RPC finishes, not when
        // the receiver next wakes up. A rejection must not extend this budget.
        let end = match phase {
            Some(WindowPhase::Finished(t)) => Some(t + Duration::from_secs(1)),
            _ => None,
        };
        let active = end.map_or_else(&mut probing, |deadline| Instant::now() < deadline);
        if active && !priming && Instant::now() >= next_send {
            array.send_copies(packet, remote, copies).await?;
            copies = 3;
            next_send = Instant::now() + interval;
        }
        if validating.is_empty()
            && let Some(socket) = ready.take()
        {
            stage("admission");
            validating.push(admission.admit(socket));
        }
        // Admission and an in-flight UDP handshake share the same two slots.
        // The receive task stays registered while the first peer is checked.
        while active && pending.len() + validating.len() + usize::from(ready.is_some()) < 2 {
            let candidate = if arrival.is_some() {
                array.take_predicted(tid, remote)
            } else {
                array.try_fetch_punched_socket(tid)
            };
            let Some(hit) = candidate else { break };
            candidate_hit();
            // Only a validated transaction from the expected address may
            // refine its port. Cross-address changes still require the
            // existing session acknowledgement to the advertised endpoint.
            let addr = if hit.remote_addr.ip() == remote.ip() && hit.remote_addr.port() != 0 {
                hit.remote_addr
            } else {
                remote
            };
            let runtime = runtime.clone();
            let packet = packet.to_vec();
            pending.push(
                async move {
                    if keep_priming {
                        send_from_local(hit.socket.as_ref(), &packet, addr).await?;
                    }
                    let connect = runtime.connect_with_socket(hit.socket.clone(), addr);
                    tokio::pin!(connect);
                    loop {
                        tokio::select! {
                            result = &mut connect => return result,
                            _ = sleep(Duration::from_millis(200)), if keep_priming => {
                                send_from_local(hit.socket.as_ref(), &packet, addr).await?;
                            }
                        }
                    }
                }
                .boxed(),
            );
        }
        if !active && pending.is_empty() && validating.is_empty() {
            return Ok(SymPunchResult::Pending(None));
        }
        // Early candidate notifications must not keep restarting the
        // current probe interval. Other punch methods retain their timers.
        let wait = if arrival.is_some() {
            end.map_or(next_send, |deadline| deadline.min(next_send))
                .saturating_duration_since(Instant::now())
        } else {
            interval
        };
        tokio::select! {
            Some(result) = validating.next(), if !validating.is_empty() => match result {
                Ok(()) => return Ok(SymPunchResult::Admitted),
                Err(error) => tracing::debug!(?error, "UDP candidate admission failed"),
            },
            Some(result) = pending.next(), if !pending.is_empty() => {
                if let Ok(socket) = result { ready = Some(socket); }
            }
            // Only wake early to check received candidates. No additional
            // local probes until the previous priming point, even on rejection.
            changed = async {
                if let Some(rx)=progress.as_mut() { rx.changed().await.is_ok() } else { false }
            }, if progress.is_some() && end.is_none() => {
                if !changed { progress=None; }
            }
            _ = async { if let Some(signal) = &arrival { signal.notified().await; } },
                if active && arrival.is_some()
                    && pending.len() + validating.len() + usize::from(ready.is_some()) < 2 => {}
            _ = sleep(wait), if active && !priming => {}
        }
    }
}

#[derive(Debug)]
pub(super) enum SymPunchResult {
    Admitted,
    Pending(Option<UdpPunchSocket>),
}

pub struct UdpSymToConePunchClient<R, S>
where
    R: UdpHolePunchRuntime,
    S: UdpHolePunchSignaling + 'static,
{
    runtime: Arc<R>,
    signaling: Arc<S>,
    stun: Arc<dyn StunInfoProvider>,
    udp_array: RwLock<Option<Arc<UdpSocketArray<R>>>>,
    try_direct_connect: AtomicBool,
    punch_predictably: AtomicBool,
    history: super::history::History,
    origin: Instant,
}

impl<R, S> UdpSymToConePunchClient<R, S>
where
    R: UdpHolePunchRuntime,
    S: UdpHolePunchSignaling + 'static,
{
    pub fn new(runtime: Arc<R>, signaling: Arc<S>, stun: Arc<dyn StunInfoProvider>) -> Self {
        Self {
            runtime,
            signaling,
            stun,
            udp_array: RwLock::new(None),
            try_direct_connect: AtomicBool::new(true),
            punch_predictably: AtomicBool::new(true),
            history: Default::default(),
            origin: Instant::now(),
        }
    }

    pub async fn clear_udp_array(&self) {
        let mut wlocked = self.udp_array.write().await;
        wlocked.take();
    }

    async fn prepare_udp_array(&self) -> anyhow::Result<Arc<UdpSocketArray<R>>> {
        let mut wlocked = self.udp_array.write().await;
        let udp_array = wlocked
            .get_or_insert_with(|| {
                Arc::new(UdpSocketArray::new_with_context(
                    UDP_ARRAY_SIZE_FOR_HARD_SYM,
                    self.runtime.clone(),
                    self.runtime.socket_context(),
                ))
            })
            .clone();
        // Successful candidates leave the array even if transport admission fails.
        // Refill only those slots so other candidates retain their NAT mappings.
        udp_array.start().await?;
        Ok(udp_array)
    }

    fn now_ms(&self) -> u64 {
        self.origin.elapsed().as_millis() as u64
    }

    pub(super) fn clear_history(&self) {
        self.history.clear()
    }

    async fn network_key(&self, servers: &[SocketAddr]) -> Option<super::history::Network> {
        // Do not combine measurements from different physical uplinks.
        if servers.is_empty() || servers.len() > 4 {
            return None;
        }
        let routes = timeout(
            Duration::from_millis(50),
            futures::future::join_all(
                servers
                    .iter()
                    .map(|addr| self.runtime.prediction_source(*addr)),
            ),
        )
        .await
        .ok()?;
        let source = routes.first().copied().flatten()?;
        if source.is_unspecified() || routes.iter().any(|addr| *addr != Some(source)) {
            return None;
        }
        let mut servers = servers.to_vec();
        servers.sort_unstable();
        servers.dedup();
        Some(super::history::Network {
            source,
            servers,
            context: self.runtime.socket_context(),
            probe_at: probe_stamp(self.stun.as_ref())?,
        })
    }

    // Keep each receiver under one owner. The sampled sockets are handed to the
    // puncher only after every STUN client has stopped; warm-only sockets drop here.
    async fn sample(
        &self,
        servers: &[SocketAddr],
    ) -> anyhow::Result<(Vec<Arc<R::Socket>>, super::adaptive::Frame)> {
        let context = self.runtime.socket_context().with_ip_version(IpVersion::V4);
        let mut frame = super::adaptive::Frame {
            start: self.now_ms(),
            ..Default::default()
        };
        let mut sockets = Vec::new();
        for _ in 0..SAMPLE_BATCHES.iter().sum::<usize>() {
            sockets.push(
                self.runtime
                    .bind_udp(UdpBindOptions::hole_punch_candidate().with_context(context.clone()))
                    .await?,
            );
        }
        let mut offset = 0;
        for (batch, n) in SAMPLE_BATCHES.into_iter().enumerate() {
            let sent = self.now_ms();
            let group = &sockets[offset..offset + n];
            let replies = futures::future::join_all(
                group
                    .iter()
                    .map(|sock| sample_udp_mappings(sock.clone(), servers)),
            )
            .await;
            for (index, results) in replies.into_iter().enumerate() {
                let local = group[index].local_addr()?.port();
                for (target, mapped) in results {
                    if let SocketAddr::V4(v4) = mapped
                        && v4.port() >= 1024
                    {
                        frame.data.push(super::adaptive::Sample {
                            batch,
                            slot: offset + index,
                            local,
                            target,
                            ip: *v4.ip(),
                            port: v4.port(),
                            sent,
                        });
                    }
                }
            }
            offset += n;
        }
        frame.end = self.now_ms();
        Ok((sockets, frame))
    }

    // Called only during an existing backoff after a failed enhanced attempt.
    // No independent periodic task. The caller cancels this future when due.
    pub(super) async fn supplement(&self, peer: PeerId) {
        if !self.runtime.enhanced_punch(peer)
            || !self.runtime.paired_allowed(peer)
            || self.runtime.paired_connected(peer)
            || !self.punch_predictably.load(Ordering::Relaxed)
        {
            return;
        }
        let servers = self.stun.udp_prediction_servers();
        if !(2..=4).contains(&servers.len()) {
            return;
        }
        let Some(key) = self.network_key(&servers).await else {
            return;
        };
        let Some(mut ticket) = self.history.begin(key, self.now_ms(), true) else {
            return;
        };
        let measurement = tokio::select! {
            biased;
            _ = ticket.preempted() => return,
            value = timeout(Duration::from_millis(1900), self.sample(&servers)) => value,
        };
        if let Ok(Ok((sockets, frame))) = measurement {
            drop(sockets);
            if !self.runtime.enhanced_punch(peer)
                || !self.runtime.paired_allowed(peer)
                || self.runtime.paired_connected(peer)
            {
                return;
            }
            let current = self.network_key(&servers).await;
            if self.runtime.paired_allowed(peer)
                && prediction_active(self.runtime.as_ref(), peer)
                && ticket.finish(current.as_ref(), &frame).is_some()
            {
                tracing::debug!(samples = frame.data.len(), "UDP backoff sampling finished");
            }
        }
    }

    async fn punch_predicted_ports(
        &self,
        dst_peer_id: PeerId,
        remote: SocketAddr,
        servers: &[SocketAddr],
        pooled: bool,
        admission: PeerAdmission<'_>,
    ) -> anyhow::Result<SymPunchResult> {
        let context = self.runtime.socket_context().with_ip_version(IpVersion::V4);
        let before = self.network_key(servers).await;
        let ticket = before.and_then(|key| self.history.begin(key, self.now_ms(), false));
        let (mut samples, frame) = self.sample(servers).await?;
        if !self.runtime.enhanced_punch(dst_peer_id) {
            self.clear_history();
            return Ok(SymPunchResult::Pending(None));
        }
        let (prior, probe_at) = if let Some(ticket) = ticket {
            let current = self.network_key(servers).await;
            if !prediction_active(self.runtime.as_ref(), dst_peer_id) {
                return Ok(SymPunchResult::Pending(None));
            }
            let Some(history) = ticket.finish(current.as_ref(), &frame) else {
                // A route or config change invalidates even this round's measurements.
                return Ok(SymPunchResult::Pending(None));
            };
            (history, current.map(|n| n.probe_at))
        } else {
            self.clear_history();
            (Vec::new(), None)
        };
        let original = frame.baseline();
        // A separate socket keeps its first mapping for the peer. Binding it
        // is optional, bounded and must not replace the measured candidates.
        let fresh = if original.len() + frame.persistent().len() < 7
            && !frame.fresh_exits().is_empty()
        {
            timeout(
                Duration::from_millis(50),
                self.runtime
                    .bind_udp(UdpBindOptions::hole_punch_candidate().with_context(context.clone())),
            )
            .await
            .ok()
            .and_then(Result::ok)
            .and_then(|socket| {
                let local = socket.local_addr().ok()?.port();
                (local >= 1024
                    && !samples
                        .iter()
                        .any(|s| s.local_addr().ok().is_some_and(|a| a.port() == local)))
                .then_some((local, socket))
            })
        } else {
            None
        };
        if !prediction_active(self.runtime.as_ref(), dst_peer_id) {
            return Ok(SymPunchResult::Pending(None));
        }
        let allowed = probe_at
            .filter(|_| !prior.is_empty())
            .map(|stamp| self.stun.udp_prediction_egresses(stamp))
            .unwrap_or_default();
        let windows =
            super::adaptive::select(&frame, &prior, fresh.as_ref().map(|(p, _)| *p), &allowed);
        if let Some((local, socket)) = fresh
            && windows.iter().any(|w| {
                let distance = if w.incremental {
                    local.checked_sub(w.base)
                } else {
                    w.base.checked_sub(local)
                };
                distance.is_some_and(|d| (1..=w.count).contains(&d))
            })
        {
            samples.push(socket);
        }
        observe(|trace| trace.predicted_windows = windows.len() as u32);
        tracing::debug!(
            samples = frame.data.len(),
            backup = windows.len() - original.len(),
            history = prior.len(),
            "UDP prediction summary"
        );
        if windows.is_empty() {
            return Ok(SymPunchResult::Pending(None));
        }
        let array = UdpSocketArray::new_with_context(samples.len(), self.runtime.clone(), context);
        for socket in samples {
            array.add_new_socket(socket).await?;
        }
        strategy("udp_predicted_window");
        let hint = probe_at.filter(|_| pooled).and_then(|stamp| {
            if prior.is_empty() {
                let mut seeds = self.stun.udp_pool_seed(stamp);
                seeds.retain(|(peer, _)| servers.contains(peer));
                super::adaptive::campus::cold(&frame, &seeds, &windows)
                    .or_else(|| super::adaptive::reserve::cold(&frame, &seeds, &windows))
            } else {
                super::adaptive::campus::advise(&frame, &prior, &allowed, &windows, true)
                    .or_else(|| super::adaptive::reserve::select(&frame, &prior, &windows))
            }
        });
        if let Some(h) = hint {
            tracing::debug!(
                slot = h.index,
                drift = h.drift,
                cold = prior.is_empty(),
                "UDP pool reserve available"
            );
        }
        self.run_windows(
            admission,
            &array,
            remote,
            windows,
            original.len(),
            probe_at,
            hint,
        )
        .await
    }

    #[cfg(test)]
    async fn punch_port_windows(
        &self,
        admission: PeerAdmission<'_>,
        array: &UdpSocketArray<R>,
        remote: SocketAddr,
        windows: Vec<PortWindow>,
        original: usize,
        probe_at: Option<i64>,
    ) -> anyhow::Result<SymPunchResult> {
        self.run_windows(admission, array, remote, windows, original, probe_at, None)
            .await
    }

    #[allow(clippy::too_many_arguments)]
    async fn run_windows(
        &self,
        admission: PeerAdmission<'_>,
        array: &UdpSocketArray<R>,
        remote: SocketAddr,
        windows: Vec<PortWindow>,
        original: usize,
        probe_at: Option<i64>,
        hint: Option<super::adaptive::campus::Hint>,
    ) -> anyhow::Result<SymPunchResult> {
        let dst_peer_id = admission.peer;
        if windows.is_empty() {
            return Ok(SymPunchResult::Pending(None));
        }
        let tid = rand::random();
        let guard = probe_at.map(|at| ProbeGuard {
            stun: self.stun.clone(),
            at,
        });
        if !prediction_active(self.runtime.as_ref(), dst_peer_id)
            || guard.as_ref().is_some_and(ProbeGuard::stale)
        {
            return Ok(SymPunchResult::Pending(None));
        }
        let arrival = array.observe_predicted_tid(tid);
        defer! { array.remove_interest_tid(tid); }
        // A lost reply must not use up another uplink's turn or delay local probes.
        let window_timeout = PORT_WINDOW_PRIMING_GRACE / original.max(1) as u32;
        let send_windows = {
            let guard = guard.clone();
            let signaling = self.signaling.clone();
            let runtime = self.runtime.clone();
            async move |windows: &[PortWindow], repeat: bool| {
                let mut acknowledged = true;
                let pass_start = Instant::now();
                for (
                    index,
                    &PortWindow {
                        ip,
                        base,
                        count,
                        incremental,
                    },
                ) in windows.iter().enumerate()
                {
                    if !prediction_active(runtime.as_ref(), dst_peer_id)
                        || guard.as_ref().is_some_and(ProbeGuard::stale)
                    {
                        return false;
                    }
                    // New windows share only the unused part of the previous budget.
                    let window_timeout = if index < original {
                        window_timeout
                    } else {
                        let remaining =
                            PORT_WINDOW_PRIMING_GRACE.saturating_sub(pass_start.elapsed());
                        if remaining.is_zero() {
                            return false;
                        }
                        remaining / (windows.len() - index) as u32
                    };
                    let request = SendPunchPacketEasySym {
                        kdu_pool_start_v1: hint
                            .filter(|h| repeat && h.index == index)
                            .map(|h| u32::from(h.lower())),
                        listener_mapped_addr: remote,
                        public_ips: vec![ip],
                        transaction_id: tid,
                        base_port_num: base.into(),
                        max_port_num: count.into(),
                        is_incremental: incremental,
                    };
                    let rpc = signaling.send_punch_packet_easy_sym(dst_peer_id, request);
                    match timeout(window_timeout, rpc).await {
                        Ok(Ok(())) => continue,
                        Ok(Err(error)) => tracing::debug!(?error, "predicted port window rejected"),
                        Err(_) => tracing::debug!("predicted port window timed out"),
                    }
                    acknowledged = false;
                }
                acknowledged
            }
        };
        let packet = new_hole_punch_packet(tid, HOLE_PUNCH_PACKET_BODY_LEN).into_bytes();
        // Moving ranges can advance during the remote RPCs. Allocate each
        // mapping with the first of the three scheduled copies, then retain
        // the other two for the ordinary post-RPC opening.
        // A validated primary-only round used to wait for all of its
        // first-pass RPCs before creating any mapping to the listener.
        // The sockets are already bound and the transaction is registered.
        // Borrow one copy from the original three; retain the second pass.
        // With no measurement generation, keep the original fallback order.
        let remaining_copies = if windows.len() > original || guard.is_some() {
            array.send_copies(&packet, remote, 1).await?;
            2
        } else {
            3
        };
        let (ready, progress) = tokio::sync::watch::channel(WindowPhase::FirstPass);
        let mode = Priming::Predicted {
            progress,
            arrival,
            remaining_copies,
            guard,
        };
        let punch_task = AbortOnDropHandle::new(tokio::spawn(async move {
            let complete = send_windows(&windows, false).await;
            if ready.send(WindowPhase::Primed).is_err() {
                return;
            }
            sleep(Duration::from_millis(200)).await;
            // Prefer the actual reply. The alternate only spends an otherwise
            // redundant third copy after a completely acknowledged primary pass.
            send_windows(&windows, complete).await;
            let _ = ready.send(WindowPhase::Finished(Instant::now()));
        }));
        self.check_hole_punch_result(
            array,
            &packet,
            tid,
            remote,
            &punch_task,
            Some((admission, mode)),
        )
        .await
    }

    async fn get_base_port_for_easy_sym(&self, my_nat_info: UdpNatType) -> Option<u16> {
        if my_nat_info.is_easy_sym() {
            match self.stun.get_udp_port_mapping(0).await {
                Ok(addr) => Some(addr.port()),
                ret => {
                    tracing::warn!(?ret, "failed to get udp port mapping for easy sym");
                    None
                }
            }
        } else {
            None
        }
    }

    async fn remote_send_hole_punch_packet_predictable(
        signaling: Arc<S>,
        dst_peer_id: PeerId,
        base_port_for_easy_sym: Option<u16>,
        my_nat_info: UdpNatType,
        remote_mapped_addr: SocketAddr,
        public_ips: Vec<Ipv4Addr>,
        tid: u32,
    ) {
        let Some(inc) = my_nat_info.get_inc_of_easy_sym() else {
            return;
        };
        let req = SendPunchPacketEasySym {
            kdu_pool_start_v1: None,
            listener_mapped_addr: remote_mapped_addr,
            public_ips,
            transaction_id: tid,
            base_port_num: base_port_for_easy_sym.unwrap() as u32,
            max_port_num: 50,
            is_incremental: inc,
        };
        tracing::debug!(?req, "send punch packet for easy sym start");
        let ret = signaling.send_punch_packet_easy_sym(dst_peer_id, req).await;
        tracing::debug!(?ret, "send punch packet for easy sym return");
    }

    async fn remote_send_hole_punch_packet_random(
        signaling: Arc<S>,
        dst_peer_id: PeerId,
        remote_mapped_addr: SocketAddr,
        public_ips: Vec<Ipv4Addr>,
        tid: u32,
        round: u32,
        port_index: u32,
        retry_busy: impl Fn() -> bool,
    ) -> Option<u32> {
        let req = SendPunchPacketHardSym {
            listener_mapped_addr: remote_mapped_addr,
            public_ips,
            transaction_id: tid,
            round,
            port_index,
        };
        tracing::debug!(?req, "send punch packet for hard sym start");
        let mut result = signaling
            .send_punch_packet_hard_sym(dst_peer_id, req.clone())
            .await;
        if matches!(&result, Err(UdpHolePunchSignalError::RemoteRejected(reason))
            if reason.lines().next() == Some(super::runtime::SYM_PUNCH_BUSY))
            && retry_busy()
        {
            // A timed-out window RPC can still hold the listener lock on the peer.
            sleep(Duration::from_millis(200)).await;
            if !retry_busy() {
                return None;
            }
            result = signaling.send_punch_packet_hard_sym(dst_peer_id, req).await;
        }
        match result {
            Err(e) => {
                tracing::error!(?e, "failed to send punch packet for hard sym");
                None
            }
            Ok(resp) => Some(resp.next_port_index),
        }
    }

    async fn check_hole_punch_result<T>(
        &self,
        udp_array: &UdpSocketArray<R>,
        packet: &[u8],
        tid: u32,
        remote_mapped_addr: SocketAddr,
        punch_task: &AbortOnDropHandle<T>,
        admission: Option<(PeerAdmission<'_>, Priming)>,
    ) -> anyhow::Result<SymPunchResult> {
        if let Some((admission, mode)) = admission {
            let mut finished = None;
            return confirm_candidates(
                &self.runtime,
                udp_array,
                packet,
                tid,
                remote_mapped_addr,
                || {
                    !punch_task.is_finished()
                        || finished.get_or_insert_with(Instant::now).elapsed()
                            < Duration::from_secs(1)
                },
                mode,
                admission,
            )
            .await;
        }
        let mut ret_socket = None;
        let mut finish_time: Option<Instant> = None;
        while finish_time.is_none() || finish_time.as_ref().unwrap().elapsed().as_millis() < 1000 {
            udp_array.send_with_all(packet, remote_mapped_addr).await?;

            crate::foundation::time::sleep(std::time::Duration::from_millis(200)).await;

            if finish_time.is_none() && punch_task.is_finished() {
                finish_time = Some(Instant::now());
            }

            let Some(socket) = udp_array.try_fetch_punched_socket(tid) else {
                tracing::debug!("no punched socket found, wait for more time");
                continue;
            };

            candidate_hit();
            match self
                .runtime
                .connect_with_socket(socket.socket.clone(), remote_mapped_addr)
                .await
            {
                Ok(socket) => {
                    ret_socket.replace(socket);
                    break;
                }
                Err(e) => {
                    tracing::error!(?e, "failed to connect with socket");
                    udp_array.add_new_socket(socket.socket).await?;
                    continue;
                }
            }
        }

        Ok(SymPunchResult::Pending(ret_socket))
    }

    #[tracing::instrument(err(level = tracing::Level::ERROR), skip(self, sink))]
    pub(super) async fn punch_and_admit(
        &self,
        dst_peer_id: PeerId,
        round: u32,
        last_port_idx: &mut usize,
        my_nat_info: UdpNatType,
        sink: &impl super::UdpHolePunchTransportSink,
    ) -> UdpHolePunchClientResult<SymPunchResult> {
        let enhanced = self.runtime.enhanced_punch(dst_peer_id);
        if !enhanced || !my_nat_info.is_hard_sym() {
            self.clear_history();
        }
        // Recheck decisions after waits, without adding a timer or a new
        // attempt. Do not change the common path when enhancement is off.
        let checked = enhanced && my_nat_info.is_hard_sym();
        let measured_at = checked.then(|| probe_stamp(self.stun.as_ref())).flatten();
        let standard = || {
            Priming::Standard(measured_at.map(|at| ProbeGuard {
                stun: self.stun.clone(),
                at,
            }))
        };
        let eligible = || {
            !enhanced
                || (prediction_active(self.runtime.as_ref(), dst_peer_id)
                    && measured_at.is_none_or(|at| probe_stamp(self.stun.as_ref()) == Some(at)))
        };
        if !eligible() {
            return Ok(SymPunchResult::Pending(None));
        }
        // Preserve the original bind and RPC ordering with the switch off.
        let prepared = if enhanced && my_nat_info.is_hard_sym() {
            None
        } else {
            Some(self.prepare_udp_array().await?)
        };
        let resp = self
            .signaling
            .select_punch_listener(
                dst_peer_id,
                SelectPunchListener {
                    force_new: false,
                    prefer_port_mapping: true,
                    transaction_id: None,
                },
            )
            .await?;

        let remote_mapped_addr = resp.listener_mapped_addr;

        if !eligible() {
            return Ok(SymPunchResult::Pending(None));
        }
        if self.try_direct_connect.load(Ordering::Relaxed) {
            strategy("udp_direct_probe");
            let socket = self.runtime.bind_direct_connect_udp().await?;
            if let Ok(socket) = self
                .runtime
                .connect_with_socket(socket, remote_mapped_addr)
                .await
            {
                return Ok(SymPunchResult::Pending(Some(socket)));
            }
        }

        if !eligible() {
            return Ok(SymPunchResult::Pending(None));
        }
        let servers = if enhanced
            && remote_mapped_addr.is_ipv4()
            && my_nat_info.is_hard_sym()
            && self.punch_predictably.load(Ordering::Relaxed)
        {
            self.stun.udp_prediction_servers()
        } else {
            Vec::new()
        };
        let admission = PeerAdmission {
            peer: dst_peer_id,
            sink,
        };
        if !servers.is_empty() {
            stage("sample_mappings");
            let stamp = probe_stamp(self.stun.as_ref());
            let attempt = self.punch_predicted_ports(
                dst_peer_id,
                remote_mapped_addr,
                &servers,
                resp.kdu_pool_v1 == Some(true),
                admission,
            );
            match timeout(PORT_PREDICTION_TIMEOUT, attempt).await {
                Ok(Ok(SymPunchResult::Admitted)) => {
                    tracing::info!(
                        ?dst_peer_id,
                        ?remote_mapped_addr,
                        "sampled hard symmetric UDP punch connected"
                    );
                    return Ok(SymPunchResult::Admitted);
                }
                Ok(Ok(SymPunchResult::Pending(_))) => {}
                Ok(Err(error)) => tracing::debug!(?error, "sampled UDP punch unavailable"),
                Err(_) => tracing::debug!("sampled UDP punch timed out"),
            }
            // A changed path needs its own listener and transaction. A
            // normal miss on the same path retains the old random fallback.
            if stamp.is_some() && stamp != probe_stamp(self.stun.as_ref()) {
                return Ok(SymPunchResult::Pending(None));
            }
        }
        // A normal prediction miss still falls through to the existing
        // random attempt. A cancelled round must not start another array.
        if !eligible() {
            return Ok(SymPunchResult::Pending(None));
        }
        // The fallback cannot send a useful request without an existing IPv4
        // egress. Do not reserve the entire array simply to discover that.
        if checked
            && !self.stun.get_stun_info().public_ip.iter().any(|s| s.parse::<Ipv4Addr>().is_ok())
        {
            return Ok(SymPunchResult::Pending(None));
        }
        let udp_array = match prepared {
            Some(array) => array,
            None => self.prepare_udp_array().await?,
        };
        if !eligible() {
            return Ok(SymPunchResult::Pending(None));
        }
        let stun_info = self.stun.get_stun_info();
        let mut public_ips = Vec::new();
        for ip in stun_info.public_ip.iter().filter_map(|s| s.parse::<Ipv4Addr>().ok()) {
            if !enhanced || !public_ips.contains(&ip) {
                public_ips.push(ip);
            }
        }
        if public_ips.is_empty() {
            return Err(anyhow::anyhow!("failed to get public ips").into());
        }

        let tid = rand::thread_rng().r#gen();
        let packet = new_hole_punch_packet(tid, HOLE_PUNCH_PACKET_BODY_LEN).into_bytes();
        udp_array.add_intreast_tid(tid);
        defer! { udp_array.remove_intreast_tid(tid); }

        let port_index = *last_port_idx as u32;
        let base_port_for_easy_sym = self.get_base_port_for_easy_sym(my_nat_info).await;
        if !eligible() {
            return Ok(SymPunchResult::Pending(None));
        }
        udp_array.send_with_all(&packet, remote_mapped_addr).await?;

        let regular =
            self.punch_predictably.load(Ordering::Relaxed) && base_port_for_easy_sym.is_some();
        if regular {
            strategy("udp_regular");
            let signaling = self.signaling.clone();
            let punch_task = AbortOnDropHandle::new(tokio::spawn(
                Self::remote_send_hole_punch_packet_predictable(
                    signaling,
                    dst_peer_id,
                    base_port_for_easy_sym,
                    my_nat_info,
                    remote_mapped_addr,
                    public_ips.clone(),
                    tid,
                ),
            ));
            let ret_socket = self
                .check_hole_punch_result(
                    &udp_array,
                    &packet,
                    tid,
                    remote_mapped_addr,
                    &punch_task,
                    enhanced.then(|| (admission, standard())),
                )
                .await?;

            if matches!(ret_socket, SymPunchResult::Admitted) || !eligible() {
                // Admission has taken ownership, or the stale attempt has
                // no work left. Drop the local RPC future in either case.
                return Ok(ret_socket);
            }
            let task_ret = punch_task.await;
            tracing::debug!(?ret_socket, ?task_ret, "predictable punch task got result");
            if !matches!(ret_socket, SymPunchResult::Pending(None)) {
                return Ok(ret_socket);
            }
            if enhanced {
                if !eligible() {
                    return Ok(SymPunchResult::Pending(None));
                }
                udp_array.start().await?;
            }
        }

        if !eligible() {
            return Ok(SymPunchResult::Pending(None));
        }
        let runtime = self.runtime.clone();
        let stun = self.stun.clone();
        let retry_busy = !servers.is_empty();
        let signaling = self.signaling.clone();
        // The regular and random sends share a transaction. A late reply
        // cannot be distinguished from a random hit in that case.
        strategy(if regular {
            "udp_regular_or_random"
        } else {
            "udp_random"
        });
        let punch_task =
            AbortOnDropHandle::new(tokio::spawn(Self::remote_send_hole_punch_packet_random(
                signaling,
                dst_peer_id,
                remote_mapped_addr,
                public_ips.clone(),
                tid,
                round,
                port_index,
                move || {
                    retry_busy
                        && prediction_active(runtime.as_ref(), dst_peer_id)
                        && measured_at.is_none_or(|at| probe_stamp(stun.as_ref()) == Some(at))
                },
            )));
        let ret_socket = self
            .check_hole_punch_result(
                &udp_array,
                &packet,
                tid,
                remote_mapped_addr,
                &punch_task,
                enhanced.then(|| (admission, standard())),
            )
            .await?;

        if matches!(ret_socket, SymPunchResult::Pending(None)) && !eligible() {
            // Drop only the local, no-longer-authorized request. A reply
            // from this generation cannot update the next path's cursor.
            return Ok(ret_socket);
        }
        // Unlike a regular RPC, the random response owns the fallback
        // cursor. Preserve it even when admission finished first.
        let punch_task_result = punch_task.await;
        tracing::debug!(?punch_task_result, ?ret_socket, "punch task got result");

        if let Ok(Some(next_port_idx)) = punch_task_result {
            *last_port_idx = next_port_idx as usize;
        } else {
            *last_port_idx = rand::random();
        }

        Ok(ret_socket)
    }
}

// Local to a single peer task. A miss is eligible for exactly the next
// attempt, never reused after a busy response, RPC error or task restart.
#[derive(Default)]
pub(super) struct EasySymRound {
    pub(super) busy: bool,
    miss: Option<MissedBases>,
}

#[derive(Clone, Copy)]
struct MissedBases {
    local: SocketAddr,
    remote: SocketAddr,
    at: Instant,
}

fn easy_sym_target(base: SocketAddr, increasing: bool, prior: Option<SocketAddr>) -> u16 {
    if let Some(previous) = prior
        && let Some(port) = super::prediction::retry_port(
            previous,
            base,
            increasing,
            UDP_ARRAY_SIZE_FOR_BOTH_EASY_SYM as u16,
            DST_PORT_OFFSET,
        )
    {
        tracing::debug!(
            offset = port.abs_diff(base.port()),
            "using easy symmetric retry offset"
        );
        return port;
    }
    apply_peer_easy_sym_port_offset(base.port(), increasing)
}

pub struct UdpBothEasySymPunchClient<R, S>
where
    R: UdpHolePunchRuntime,
    S: UdpHolePunchSignaling + 'static,
{
    runtime: Arc<R>,
    signaling: Arc<S>,
    stun: Arc<dyn StunInfoProvider>,
}

impl<R, S> UdpBothEasySymPunchClient<R, S>
where
    R: UdpHolePunchRuntime,
    S: UdpHolePunchSignaling + 'static,
{
    pub fn new(runtime: Arc<R>, signaling: Arc<S>, stun: Arc<dyn StunInfoProvider>) -> Self {
        Self {
            runtime,
            signaling,
            stun,
        }
    }

    pub(super) async fn punch_paired(
        &self,
        route: super::paired::Route,
        sink: &impl super::UdpHolePunchTransportSink,
    ) -> UdpHolePunchClientResult<PairedResult> {
        use super::paired;
        let peer = route.peer;
        if !route.initiator {
            return Ok(PairedResult::Stop);
        }
        let stamp = probe_stamp(self.stun.as_ref());
        let active = || self.runtime.paired_allowed(peer)
            && !self.runtime.paired_connected(peer)
            && stamp.is_none_or(|v| probe_stamp(self.stun.as_ref()) == Some(v));
        let measured = paired::measured_target(
            &self.runtime,
            self.stun.as_ref(),
            route,
            PORT_PREDICTION_TIMEOUT,
        )
        .await?;
        if !active() {
            return Ok(PairedResult::Cancelled);
        }
        if matches!(measured, paired::Measurement::Stop) {
            tracing::debug!(peer, "paired UDP no stable sequence");
            return Ok(PairedResult::Stop);
        }
        if self.runtime.paired_route(peer).await != Some(route) || !active() {
            return Ok(PairedResult::Cancelled);
        }
        let paired::Measurement::Target(base, local_port) = measured else {
            return Ok(PairedResult::Retry);
        };
        let array = UdpSocketArray::new_with_context(
            UDP_ARRAY_SIZE_FOR_BOTH_EASY_SYM,
            self.runtime.clone(),
            self.runtime.socket_context(),
        );
        array.start().await?;
        let tid = rand::random();
        array.add_interest_tid(tid);
        defer! { array.remove_interest_tid(tid); }
        if !active() {
            return Ok(PairedResult::Cancelled);
        }
        tracing::debug!(peer, tid, ?base, local_port, "paired UDP request");
        let answer = self
            .signaling
            .send_punch_packet_both_easy_sym(
                peer,
                SendPunchPacketBothEasySym {
                    paired_peer: Some(peer),
                    transaction_id: tid,
                    public_ip: route.local_ip,
                    dst_port_num: u32::from(local_port),
                    udp_socket_count: UDP_ARRAY_SIZE_FOR_BOTH_EASY_SYM as u32,
                    wait_time_ms: REMOTE_WAIT_TIME_MS as u32,
                },
            )
            .await?;
        if !active() {
            return Ok(PairedResult::Cancelled);
        }
        if answer.is_busy {
            stage("paired_remote_busy");
            return Ok(PairedResult::Retry);
        }
        let Some(remote) = answer.base_mapped_addr else {
            return Ok(PairedResult::Stop);
        };
        let Some(target) = route.response_target(remote, answer.interleaved_port) else {
            return Ok(PairedResult::Stop);
        };
        if self.runtime.paired_route(peer).await != Some(route) || !active() {
            return Ok(PairedResult::Cancelled);
        }
        tracing::debug!(peer, tid, ?remote, ?target, "paired UDP exchange");
        let packet = new_hole_punch_packet(tid, HOLE_PUNCH_PACKET_BODY_LEN).into_bytes();
        let now = Instant::now();
        let budget = Duration::from_millis(REMOTE_WAIT_TIME_MS + 1000);
        let result = timeout(
            budget,
            confirm_candidates(
                &self.runtime,
                &array,
                &packet,
                tid,
                target,
                || now.elapsed() < budget && active(),
                Priming::KeepAlive,
                PeerAdmission { peer, sink },
            ),
        )
        .await
        .unwrap_or(Ok(SymPunchResult::Pending(None)))?;
        let decision = if matches!(result, SymPunchResult::Admitted) {
            PairedResult::Admitted
        } else if !active() {
            PairedResult::Cancelled
        } else if matches!(result, SymPunchResult::Pending(None))
            && array.all_receivers_pending()
        {
            PairedResult::Retry
        } else {
            PairedResult::Stop
        };
        tracing::info!(peer, tid, ?decision, "paired UDP finish");
        Ok(decision)
    }

    #[tracing::instrument(ret, skip(self, sink, round))]
    pub(super) async fn do_hole_punching(
        &self,
        dst_peer_id: PeerId,
        my_nat_info: UdpNatType,
        peer_nat_info: UdpNatType,
        round: &mut EasySymRound,
        sink: &impl super::UdpHolePunchTransportSink,
    ) -> UdpHolePunchClientResult<SymPunchResult> {
        round.busy = false;
        let previous = round.miss.take();

        let udp_array = UdpSocketArray::new_with_context(
            UDP_ARRAY_SIZE_FOR_BOTH_EASY_SYM,
            self.runtime.clone(),
            self.runtime.socket_context(),
        );
        udp_array.start().await?;

        let cur_mapped_addr = self.stun.get_udp_port_mapping(0).await?;
        let my_public_ip = match cur_mapped_addr.ip() {
            IpAddr::V4(v4) => v4,
            _ => {
                return Err(anyhow::anyhow!("ipv6 is not supported").into());
            }
        };
        let enhanced = self.runtime.enhanced_punch(dst_peer_id);
        let previous = previous.filter(|old| {
            enhanced
                && old.at.elapsed() <= Duration::from_millis(u64::from(REMOTE_WAIT_TIME_MS) * 4)
        });
        let me_is_incremental = my_nat_info
            .get_inc_of_easy_sym()
            .ok_or(anyhow::anyhow!("me_is_incremental is required"))?;
        let peer_is_incremental = peer_nat_info
            .get_inc_of_easy_sym()
            .ok_or(anyhow::anyhow!("peer_is_incremental is required"))?;

        let tid = rand::random();
        udp_array.add_intreast_tid(tid);

        let remote_ret = self
            .signaling
            .send_punch_packet_both_easy_sym(
                dst_peer_id,
                SendPunchPacketBothEasySym {
                    paired_peer: None,
                    transaction_id: tid,
                    public_ip: my_public_ip,
                    dst_port_num: easy_sym_target(
                        cur_mapped_addr,
                        me_is_incremental,
                        previous.map(|m| m.local),
                    ) as u32,
                    udp_socket_count: UDP_ARRAY_SIZE_FOR_BOTH_EASY_SYM as u32,
                    wait_time_ms: REMOTE_WAIT_TIME_MS as u32,
                },
            )
            .await?;

        if remote_ret.is_busy {
            round.busy = true;
            return Err(anyhow::anyhow!("remote is busy").into());
        }

        let mut remote_mapped_addr = remote_ret
            .base_mapped_addr
            .ok_or(anyhow::anyhow!("remote_mapped_addr is required"))?;

        let now = Instant::now();
        let punch_packet = new_hole_punch_packet(tid, HOLE_PUNCH_PACKET_BODY_LEN).into_bytes();
        let remote_base = remote_mapped_addr;
        remote_mapped_addr.set_port(easy_sym_target(
            remote_base,
            peer_is_incremental,
            previous.map(|m| m.remote),
        ));
        tracing::debug!(
            ?remote_mapped_addr,
            ?remote_ret,
            "start send hole punch packet for both easy sym"
        );

        if enhanced {
            defer! { udp_array.remove_interest_tid(tid); }
            let budget = Duration::from_millis((REMOTE_WAIT_TIME_MS + 1000).into());
            let attempt = confirm_candidates(
                &self.runtime,
                &udp_array,
                &punch_packet,
                tid,
                remote_mapped_addr,
                || now.elapsed() < budget,
                Priming::KeepAlive,
                PeerAdmission {
                    peer: dst_peer_id,
                    sink,
                },
            );
            let result = timeout(budget, attempt)
                .await
                .unwrap_or(Ok(SymPunchResult::Pending(None)))?;
            // This array is never refilled during a both-easy round. Any hit
            // or receive error removes a socket, even if admission later fails.
            if matches!(&result, SymPunchResult::Pending(None))
                && previous.is_none()
                && udp_array.all_receivers_pending()
                && self.runtime.enhanced_punch(dst_peer_id)
            {
                round.miss = Some(MissedBases {
                    local: cur_mapped_addr,
                    remote: remote_base,
                    at: now,
                });
            }
            return Ok(result);
        }

        while now.elapsed().as_millis() < (REMOTE_WAIT_TIME_MS + 1000).into() {
            udp_array
                .send_with_all(&punch_packet, remote_mapped_addr)
                .await?;

            crate::foundation::time::sleep(std::time::Duration::from_millis(100)).await;

            let Some(socket) = udp_array.try_fetch_punched_socket(tid) else {
                tracing::trace!(
                    ?remote_mapped_addr,
                    ?tid,
                    "no punched socket found, send some more hole punch packets"
                );
                continue;
            };

            candidate_hit();
            tracing::info!(
                ?socket,
                ?remote_mapped_addr,
                ?tid,
                "got punched socket in both easy sym"
            );

            for _ in 0..2 {
                // The peer may still be receiving raw HolePunch packets. Keep
                // probing this candidate until it switches to a session listener.
                send_from_local(socket.socket.as_ref(), &punch_packet, remote_mapped_addr).await?;
                let connect = self
                    .runtime
                    .connect_with_socket(socket.socket.clone(), remote_mapped_addr);
                tokio::pin!(connect);
                loop {
                    tokio::select! {
                        result = &mut connect => {
                            match result {
                                Ok(socket) => return Ok(SymPunchResult::Pending(Some(socket))),
                                Err(e) => tracing::error!(?e, "failed to connect with socket"),
                            }
                            break;
                        }
                        _ = crate::foundation::time::sleep(std::time::Duration::from_millis(200)) => {
                            send_from_local(socket.socket.as_ref(), &punch_packet, remote_mapped_addr).await?;
                        }
                    }
                }
            }
            udp_array.add_new_socket(socket.socket).await?;
        }

        Ok(SymPunchResult::Pending(None))
    }
}

#[cfg(test)]
mod tests {
    use std::{
        io,
        sync::{
            Arc,
            atomic::{AtomicUsize, Ordering},
        },
    };

    use async_trait::async_trait;

    use super::*;
    use crate::{
        proto::common::{NatType, StunInfo},
        socket::udp::VirtualUdpSocket,
    };

    impl<R, S> UdpSymToConePunchClient<R, S>
    where
        R: UdpHolePunchRuntime,
        S: UdpHolePunchSignaling + 'static,
    {
        async fn do_hole_punching(
            &self,
            peer: PeerId,
            round: u32,
            index: &mut usize,
            nat: UdpNatType,
        ) -> UdpHolePunchClientResult<Option<UdpPunchSocket>> {
            match self
                .punch_and_admit(peer, round, index, nat, &Admission::default())
                .await?
            {
                SymPunchResult::Pending(socket) => Ok(socket),
                SymPunchResult::Admitted => {
                    panic!("unexpected predicted session in original-path test")
                }
            }
        }

        fn set_try_direct_connect(&self, enabled: bool) {
            self.try_direct_connect.store(enabled, Ordering::Relaxed);
        }
    }

    struct MockSocket {
        local_addr: SocketAddr,
        incoming: std::sync::Mutex<std::collections::VecDeque<(Vec<u8>, SocketAddr)>>,
        incoming_notify: tokio::sync::Notify,
        sent: std::sync::Mutex<Vec<(Vec<u8>, SocketAddr)>>,
        drop_syn_packets: AtomicUsize,
        required_punch_packets: AtomicUsize,
    }

    #[async_trait]
    impl VirtualUdpSocket for MockSocket {
        fn local_addr(&self) -> io::Result<SocketAddr> {
            Ok(self.local_addr)
        }

        async fn send_to(&self, data: &[u8], addr: SocketAddr) -> io::Result<usize> {
            self.sent.lock().unwrap().push((data.to_vec(), addr));
            if crate::socket::udp::is_stun_packet(data) {
                let reply =
                    crate::connectivity::stun::build_stun_response(self.local_addr, data).unwrap();
                self.incoming.lock().unwrap().push_back((reply.bytes, addr));
                self.incoming_notify.notify_one();
                return Ok(data.len());
            }
            if crate::packet::hole_punch_packet_tid(data, HOLE_PUNCH_PACKET_BODY_LEN).is_some()
                && self.required_punch_packets.load(Ordering::Relaxed) != 0
            {
                self.required_punch_packets.fetch_sub(1, Ordering::Relaxed);
                self.incoming
                    .lock()
                    .unwrap()
                    .push_back((data.to_vec(), addr));
                self.incoming_notify.notify_one();
            }
            if data.len() == 16 && data[4] == crate::packet::UdpPacketType::Syn as u8 {
                if self.required_punch_packets.load(Ordering::Relaxed) != 0 {
                    return Ok(data.len());
                }
                if self.drop_syn_packets.load(Ordering::Relaxed) != 0 {
                    self.drop_syn_packets.fetch_sub(1, Ordering::Relaxed);
                    return Ok(data.len());
                }
                let conn_id = u32::from_le_bytes(data[..4].try_into().unwrap());
                let magic = u64::from_le_bytes(data[8..].try_into().unwrap());
                self.incoming.lock().unwrap().push_back((
                    crate::socket::udp::new_sack_packet(conn_id, magic)
                        .into_bytes()
                        .to_vec(),
                    addr,
                ));
                self.incoming_notify.notify_one();
            }
            Ok(data.len())
        }

        async fn recv_from(&self, buf: &mut [u8]) -> io::Result<(usize, SocketAddr)> {
            loop {
                if let Some((data, addr)) = self.incoming.lock().unwrap().pop_front() {
                    let len = data.len().min(buf.len());
                    buf[..len].copy_from_slice(&data[..len]);
                    return Ok((len, addr));
                }
                self.incoming_notify.notified().await;
            }
        }
    }

    struct MockRuntime {
        revoke_on_recheck: bool,
        revoked: AtomicBool,
        connected: AtomicBool,
        fresh_port: Option<u16>,
        legacy: bool,
        bind_count: AtomicUsize,
        resolve_count: AtomicUsize,
        bind_options: tokio::sync::Mutex<Vec<UdpBindOptions>>,
        sockets: std::sync::Mutex<Vec<std::sync::Weak<MockSocket>>>,
        drop_syn_packets: usize,
        required_punch_packets: usize,
    }

    impl MockRuntime {
        fn new() -> Self {
            Self {
                legacy: false,
                revoke_on_recheck: false,
                revoked: AtomicBool::new(false),
                connected: AtomicBool::new(false),
                fresh_port: None,
                bind_count: AtomicUsize::new(0),
                resolve_count: AtomicUsize::new(0),
                bind_options: tokio::sync::Mutex::new(Vec::new()),
                sockets: std::sync::Mutex::new(Vec::new()),
                drop_syn_packets: 0,
                required_punch_packets: 0,
            }
        }
    }

    #[async_trait]
    impl UdpHolePunchRuntime for MockRuntime {
        fn paired_allowed(&self, peer: PeerId) -> bool {
            !self.revoked.load(Ordering::Relaxed) && !self.legacy && matches!(peer, 2 | 3)
        }
        fn paired_connected(&self, peer: PeerId) -> bool {
            self.connected.load(Ordering::Relaxed) || peer == 3
        }
        async fn prediction_source(&self, server: SocketAddr) -> Option<Ipv4Addr> {
            if self.revoke_on_recheck && self.bind_count.load(Ordering::Relaxed) >= 8 {
                // The route lookup itself is async. A policy update may land here.
                self.revoked.store(true, Ordering::Relaxed);
            }
            Some(
                if server.ip() == IpAddr::V4(Ipv4Addr::new(192, 0, 2, 250)) {
                    Ipv4Addr::new(10, 0, 0, 2)
                } else {
                    Ipv4Addr::new(10, 0, 0, 1)
                },
            )
        }
        fn enhanced_punch(&self, _: PeerId) -> bool {
            !self.legacy && !self.revoked.load(Ordering::Relaxed)
        }
        type Socket = MockSocket;

        async fn bind_udp(&self, options: UdpBindOptions) -> anyhow::Result<Arc<Self::Socket>> {
            self.bind_options.lock().await.push(options);
            let bind_idx = self.bind_count.fetch_add(1, Ordering::Relaxed);
            if bind_idx == 8 && self.fresh_port == Some(0) {
                anyhow::bail!("ninth bind denied");
            }
            let socket = Arc::new(MockSocket {
                local_addr: SocketAddr::from((
                    [127, 0, 0, 1],
                    if bind_idx == 8 {
                        self.fresh_port.unwrap_or(10008)
                    } else {
                        10000 + bind_idx as u16
                    },
                )),
                incoming: std::sync::Mutex::new(std::collections::VecDeque::new()),
                incoming_notify: tokio::sync::Notify::new(),
                sent: std::sync::Mutex::new(Vec::new()),
                drop_syn_packets: AtomicUsize::new(self.drop_syn_packets),
                required_punch_packets: AtomicUsize::new(
                    if self.fresh_port.is_some_and(|p| p > 0) && bind_idx != 8 {
                        0
                    } else {
                        self.required_punch_packets
                    },
                ),
            });
            self.sockets.lock().unwrap().push(Arc::downgrade(&socket));
            Ok(socket)
        }

        async fn resolve_udp_public_addr(
            &self,
            socket: Arc<Self::Socket>,
        ) -> anyhow::Result<super::super::UdpResolvedPublicAddr> {
            assert_eq!(socket.local_addr()?.port(), 10000);
            self.resolve_count.fetch_add(1, Ordering::Relaxed);
            Ok(super::super::UdpResolvedPublicAddr {
                mapped_addr: SocketAddr::from(([203, 0, 113, 1], 40000)),
                port_mapping_lease: None,
            })
        }

        async fn create_listener(
            &self,
            _prefer_port_mapping: bool,
        ) -> anyhow::Result<super::super::UdpPunchListener<Self::Socket>> {
            unimplemented!("not used by cone client tests")
        }

        async fn create_port_bound_listener(
            &self,
            _port: u16,
        ) -> anyhow::Result<super::super::UdpPunchListener<Self::Socket>> {
            unimplemented!("not used by cone client tests")
        }

        async fn connect_with_socket(
            &self,
            socket: Arc<Self::Socket>,
            remote: SocketAddr,
        ) -> anyhow::Result<UdpPunchSocket> {
            let layer = Arc::new(crate::socket::udp::UdpSessionLayer::new(socket));
            let session = layer.connect(remote).await?;
            Ok(UdpPunchSocket::new(session, remote, layer))
        }
    }

    #[derive(Default)]
    struct MockStunInfoProvider {
        public_override: Option<Vec<String>>,
        generation: AtomicUsize,
        port_mapping_count: AtomicUsize,
        prediction_server: Option<SocketAddr>,
        second: Option<SocketAddr>,
    }

    #[async_trait]
    impl StunInfoProvider for MockStunInfoProvider {
        fn udp_prediction_servers(&self) -> Vec<SocketAddr> {
            self.prediction_server
                .into_iter()
                .chain(self.second)
                .collect()
        }

        fn get_stun_info(&self) -> StunInfo {
            StunInfo {
                public_ip: self.public_override.clone().unwrap_or_else(|| vec!["127.0.0.1".to_string()]),
                udp_probe: self.second.map(|_| crate::proto::common::NatProbe {
                    observed_at: 42 + self.generation.load(Ordering::Relaxed) as i64,
                    last_success_at: 42 + self.generation.load(Ordering::Relaxed) as i64,
                    state: crate::proto::common::nat_probe::State::Success as i32,
                    ..Default::default()
                }),
                ..Default::default()
            }
        }

        async fn get_udp_port_mapping(&self, _port: u16) -> anyhow::Result<SocketAddr> {
            self.port_mapping_count.fetch_add(1, Ordering::Relaxed);
            Ok(SocketAddr::from(([203, 0, 113, 1], 10000)))
        }

        async fn get_tcp_port_mapping(&self, _port: u16) -> anyhow::Result<SocketAddr> {
            unreachable!("TCP mapping is not used by UDP hole-punch tests")
        }

        fn update_stun_info(&self) {}
    }

    struct RejectingSignaling;

    #[async_trait]
    impl UdpHolePunchSignaling for RejectingSignaling {
        async fn select_punch_listener(
            &self,
            _dst_peer_id: PeerId,
            _request: SelectPunchListener,
        ) -> Result<super::super::SelectPunchListenerResponse, UdpHolePunchSignalError> {
            Err(UdpHolePunchSignalError::InvalidServiceKey)
        }

        async fn send_punch_packet_cone(
            &self,
            _dst_peer_id: PeerId,
            _request: SendPunchPacketCone,
        ) -> Result<(), UdpHolePunchSignalError> {
            Ok(())
        }

        async fn send_punch_packet_hard_sym(
            &self,
            _dst_peer_id: PeerId,
            _request: super::super::SendPunchPacketHardSym,
        ) -> Result<super::super::SendPunchPacketHardSymResponse, UdpHolePunchSignalError> {
            unimplemented!("not used by cone client tests")
        }

        async fn send_punch_packet_easy_sym(
            &self,
            _dst_peer_id: PeerId,
            _request: super::super::SendPunchPacketEasySym,
        ) -> Result<(), UdpHolePunchSignalError> {
            unimplemented!("not used by cone client tests")
        }

        async fn send_punch_packet_both_easy_sym(
            &self,
            _dst_peer_id: PeerId,
            _request: super::super::SendPunchPacketBothEasySym,
        ) -> Result<super::super::SendPunchPacketBothEasySymResponse, UdpHolePunchSignalError>
        {
            unimplemented!("not used by cone client tests")
        }
    }

    #[tokio::test]
    async fn cone_punch_does_not_bind_or_resolve_before_listener_rpc_succeeds() {
        let runtime = Arc::new(MockRuntime::new());
        let signaling = Arc::new(RejectingSignaling);

        let err = punch_cone_to_cone(runtime.clone(), signaling, 2)
            .await
            .unwrap_err();

        assert!(matches!(
            err,
            UdpHolePunchClientError::Signaling(UdpHolePunchSignalError::InvalidServiceKey)
        ));
        assert_eq!(runtime.bind_count.load(Ordering::Relaxed), 0);
        assert_eq!(runtime.resolve_count.load(Ordering::Relaxed), 0);
    }

    #[tokio::test]
    async fn default_direct_connect_bind_uses_direct_connect_purpose() {
        let runtime = MockRuntime::new();

        let socket = runtime.bind_direct_connect_udp().await.unwrap();

        assert_eq!(socket.local_addr().unwrap().port(), 10000);
        let bind_options = runtime.bind_options.lock().await;
        assert_eq!(
            bind_options.as_slice(),
            &[UdpBindOptions::direct_connect().with_ip_version(crate::socket::IpVersion::V4)]
        );
    }

    struct RecordingSignaling {
        listener_requests: tokio::sync::Mutex<Vec<SelectPunchListener>>,
        confirm_transaction_id: bool,
        easy_requests: tokio::sync::Mutex<Vec<SendPunchPacketEasySym>>,
        rejected_base_port: Option<u32>,
        stalled_ports: Vec<u32>,
        busy_once: bool,
        stall_random: bool,
        hard_requests: tokio::sync::Mutex<Vec<SendPunchPacketHardSym>>,
        both_requests: tokio::sync::Mutex<Vec<SendPunchPacketBothEasySym>>,
        both_response: super::super::SendPunchPacketBothEasySymResponse,
        next_port_index: u32,
    }

    #[tokio::test]
    async fn cone_connects_without_reverse_hole_punch_and_retries_dropped_syn() {
        for (drop_syn_packets, confirm_transaction_id) in
            [(0, true), (1, true), (0, false), (1, false)]
        {
            let mut runtime = MockRuntime::new();
            runtime.drop_syn_packets = drop_syn_packets;
            let runtime = Arc::new(runtime);
            let mut signaling = RecordingSignaling::new(0);
            signaling.confirm_transaction_id = confirm_transaction_id;
            let signaling = Arc::new(signaling);
            let result = tokio::time::timeout(
                std::time::Duration::from_secs(1),
                punch_cone_to_cone(runtime.clone(), signaling.clone(), 2),
            )
            .await
            .unwrap()
            .unwrap()
            .unwrap();
            assert_eq!(runtime.bind_count.load(Ordering::Relaxed), 1);
            assert_eq!(runtime.resolve_count.load(Ordering::Relaxed), 1);
            let tid = signaling.listener_requests.lock().await[0]
                .transaction_id
                .unwrap();
            let socket = runtime.sockets.lock().unwrap()[0].upgrade().unwrap();
            let sent = socket.sent.lock().unwrap();
            let syns = sent
                .iter()
                .filter(|(packet, _)| packet[4] == crate::packet::UdpPacketType::Syn as u8)
                .count();
            assert_eq!(syns, drop_syn_packets + 1);
            assert!(sent.iter().any(|(packet, _)| {
                crate::packet::hole_punch_packet_tid(packet, HOLE_PUNCH_PACKET_BODY_LEN)
                    == Some(tid)
            }));
            assert!(
                sent.iter()
                    .all(|(_, addr)| *addr == SocketAddr::from(([127, 0, 0, 1], 30000)))
            );
            drop(sent);
            drop(result);
        }
    }

    #[tokio::test]
    async fn cancelling_cone_connect_releases_socket_and_receive_task() {
        let mut runtime = MockRuntime::new();
        runtime.drop_syn_packets = usize::MAX;
        let runtime = Arc::new(runtime);
        let task_runtime = runtime.clone();
        let task = tokio::spawn(async move {
            punch_cone_to_cone(task_runtime, Arc::new(RecordingSignaling::new(0)), 2).await
        });
        let socket = tokio::time::timeout(std::time::Duration::from_secs(1), async {
            loop {
                let socket = runtime
                    .sockets
                    .lock()
                    .unwrap()
                    .first()
                    .and_then(std::sync::Weak::upgrade);
                if let Some(socket) = socket
                    && socket
                        .sent
                        .lock()
                        .unwrap()
                        .iter()
                        .any(|(packet, _)| packet[4] == crate::packet::UdpPacketType::Syn as u8)
                {
                    break socket;
                }
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap();
        let weak = Arc::downgrade(&socket);
        drop(socket);
        task.abort();
        assert!(task.await.unwrap_err().is_cancelled());
        tokio::time::timeout(std::time::Duration::from_secs(1), async {
            while weak.upgrade().is_some() {
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap();
    }

    impl RecordingSignaling {
        fn new(next_port_index: u32) -> Self {
            Self {
                listener_requests: tokio::sync::Mutex::new(Vec::new()),
                confirm_transaction_id: true,
                easy_requests: tokio::sync::Mutex::new(Vec::new()),
                rejected_base_port: None,
                stalled_ports: Vec::new(),
                busy_once: false,
                stall_random: false,
                hard_requests: tokio::sync::Mutex::new(Vec::new()),
                both_requests: tokio::sync::Mutex::new(Vec::new()),
                both_response: super::super::SendPunchPacketBothEasySymResponse {
                    interleaved_port: None,
                    is_busy: false,
                    base_mapped_addr: Some(SocketAddr::from(([127, 0, 0, 1], 40144))),
                },
                next_port_index,
            }
        }

        fn with_both_response(
            mut self,
            both_response: super::super::SendPunchPacketBothEasySymResponse,
        ) -> Self {
            self.both_response = both_response;
            self
        }
    }

    #[async_trait]
    impl UdpHolePunchSignaling for RecordingSignaling {
        async fn select_punch_listener(
            &self,
            _dst_peer_id: PeerId,
            request: SelectPunchListener,
        ) -> Result<super::super::SelectPunchListenerResponse, UdpHolePunchSignalError> {
            let transaction_id = self
                .confirm_transaction_id
                .then_some(request.transaction_id)
                .flatten();
            self.listener_requests.lock().await.push(request);
            Ok(super::super::SelectPunchListenerResponse {
                kdu_pool_v1: None,
                listener_mapped_addr: SocketAddr::from(([127, 0, 0, 1], 30000)),
                transaction_id,
            })
        }

        async fn send_punch_packet_cone(
            &self,
            _dst_peer_id: PeerId,
            _request: SendPunchPacketCone,
        ) -> Result<(), UdpHolePunchSignalError> {
            Ok(())
        }

        async fn send_punch_packet_hard_sym(
            &self,
            _dst_peer_id: PeerId,
            request: SendPunchPacketHardSym,
        ) -> Result<super::super::SendPunchPacketHardSymResponse, UdpHolePunchSignalError> {
            let mut requests = self.hard_requests.lock().await;
            requests.push(request);
            if self.stall_random {
                drop(requests);
                return std::future::pending().await;
            }
            if self.busy_once && requests.len() == 1 {
                return Err(UdpHolePunchSignalError::RemoteRejected(format!(
                    "{}\n\nStack backtrace:\n   0: example",
                    super::super::runtime::SYM_PUNCH_BUSY
                )));
            }
            Ok(super::super::SendPunchPacketHardSymResponse {
                next_port_index: self.next_port_index,
            })
        }

        async fn send_punch_packet_easy_sym(
            &self,
            _dst_peer_id: PeerId,
            request: SendPunchPacketEasySym,
        ) -> Result<(), UdpHolePunchSignalError> {
            let rejected = Some(request.base_port_num) == self.rejected_base_port;
            let stalled = self.stalled_ports.contains(&request.base_port_num);
            self.easy_requests.lock().await.push(request);
            if stalled {
                return std::future::pending().await;
            }
            if rejected {
                return Err(UdpHolePunchSignalError::RemoteRejected("busy".into()));
            }
            Ok(())
        }

        async fn send_punch_packet_both_easy_sym(
            &self,
            _dst_peer_id: PeerId,
            request: SendPunchPacketBothEasySym,
        ) -> Result<super::super::SendPunchPacketBothEasySymResponse, UdpHolePunchSignalError>
        {
            self.both_requests.lock().await.push(request);
            Ok(self.both_response.clone())
        }
    }

    #[tokio::test]
    async fn predicted_windows_probe_locally_and_reach_later_ports_after_stalls() {
        let mut runtime = MockRuntime::new();
        runtime.required_punch_packets = 1;
        runtime.drop_syn_packets = 1;
        let runtime = Arc::new(runtime);
        let mut signaling = RecordingSignaling::new(0);
        signaling.rejected_base_port = Some(20000);
        signaling.stalled_ports = vec![10000, 30000];
        let signaling = Arc::new(signaling);
        let client = UdpSymToConePunchClient::new(
            runtime.clone(),
            signaling.clone(),
            Arc::new(MockStunInfoProvider::default()),
        );
        let array = UdpSocketArray::new_with_context(1, runtime.clone(), runtime.socket_context());
        array.start().await.unwrap();
        let remote = SocketAddr::from(([127, 0, 0, 1], 30000));
        let windows = [10000, 20000, 30000, 40000]
            .into_iter()
            .map(|base| PortWindow {
                ip: Ipv4Addr::new(192, 0, 2, 1),
                base,
                count: 16,
                incremental: base != 40000,
            })
            .collect();

        let result = timeout(
            PORT_PREDICTION_TIMEOUT,
            client.punch_port_windows(
                PeerAdmission {
                    peer: 2,
                    sink: &Admission::default(),
                },
                &array,
                remote,
                windows,
                4,
                None,
            ),
        )
        .await
        .expect("slow windows must leave time for local probes")
        .unwrap();

        assert!(matches!(result, SymPunchResult::Admitted));
        let requests = signaling.easy_requests.lock().await;
        assert_eq!(requests[0].base_port_num, 10000);
        assert_eq!(requests[1].base_port_num, 20000);
        assert_eq!(requests[3].base_port_num, 40000);
        assert!(requests[0].is_incremental);
        assert!(!requests[3].is_incremental);
    }

    #[tokio::test]
    async fn stale_random_control_does_not_hold_sockets_or_advance_cursor() {
        let runtime = Arc::new(MockRuntime::new());
        let mut signal = RecordingSignaling::new(42);
        signal.stall_random = true;
        let signal = Arc::new(signal);
        let stun = Arc::new(MockStunInfoProvider {
            second: Some(routes()[1]),
            ..Default::default()
        });
        let client = UdpSymToConePunchClient::new(runtime.clone(), signal.clone(), stun.clone());
        client.set_try_direct_connect(false);
        client.punch_predictably.store(false, Ordering::Relaxed);
        let sink = Admission::default();
        let mut cursor = 17;
        let run = client.punch_and_admit(2, 1, &mut cursor, NatType::Symmetric.into(), &sink);
        let change = async {
            while signal.hard_requests.lock().await.is_empty() {
                tokio::task::yield_now().await;
            }
            stun.generation.fetch_add(1, Ordering::Relaxed);
        };
        let (ret, _) = tokio::time::timeout(Duration::from_secs(1), async {
            tokio::join!(run, change)
        }).await.expect("a changed generation must release the stalled local request");
        assert!(matches!(ret, Ok(SymPunchResult::Pending(None))));
        assert_eq!(signal.hard_requests.lock().await.len(), 1);
        assert_eq!(cursor, 17);
        assert_eq!(sink.attempts.load(Ordering::Relaxed), 0);
        client.clear_udp_array().await;
        assert_candidates_released(&runtime).await;
    }

    #[tokio::test]
    async fn revoked_regular_listener_cancels_stalled_control_before_fallback() {
        let runtime = Arc::new(MockRuntime::new());
        let mut signal = RecordingSignaling::new(42);
        signal.stalled_ports = vec![10000];
        let signal = Arc::new(signal);
        let client = UdpSymToConePunchClient::new(
            runtime.clone(), signal.clone(), Arc::new(MockStunInfoProvider::default()),
        );
        client.set_try_direct_connect(false);
        let sink = Admission::default();
        let mut cursor = 19;
        let run = client.punch_and_admit(2, 0, &mut cursor, NatType::SymmetricEasyInc.into(), &sink);
        let revoke = async {
            while signal.easy_requests.lock().await.is_empty() {
                tokio::task::yield_now().await;
            }
            runtime.revoked.store(true, Ordering::Relaxed);
        };
        let (ret, _) = tokio::time::timeout(Duration::from_secs(1), async {
            tokio::join!(run, revoke)
        }).await.expect("revocation must cancel the stalled regular request");
        assert!(matches!(ret, Ok(SymPunchResult::Pending(None))));
        assert!(signal.hard_requests.lock().await.is_empty());
        assert_eq!(cursor, 19);
        client.clear_udp_array().await;
        assert_candidates_released(&runtime).await;
    }


    #[tokio::test]
    async fn no_ipv4_does_not_reserve_a_random_array() {
        for egress in [vec![], vec!["::1".into()], vec!["unavailable".into()]] {
            let rt = Arc::new(MockRuntime::new());
            let signal = Arc::new(RecordingSignaling::new(42));
            let client = UdpSymToConePunchClient::new(
                rt.clone(),
                signal.clone(),
                Arc::new(MockStunInfoProvider {
                    public_override: Some(egress),
                    ..Default::default()
                }),
            );
            client.set_try_direct_connect(false);
            let mut cursor = 17;
            let result = client.punch_and_admit(2, 1, &mut cursor, NatType::Symmetric.into(), &Admission::default()).await;
            assert!(matches!(result, Ok(SymPunchResult::Pending(None))));
            assert_eq!(rt.bind_count.load(Ordering::Relaxed), 0);
            assert_eq!(cursor, 17);
            assert!(signal.hard_requests.lock().await.is_empty());
        }
    }

    #[tokio::test]
    async fn busy_retry_rechecks_its_permission_at_wakeup() {
        let mut signaling = RecordingSignaling::new(42);
        signaling.busy_once = true;
        let signaling = Arc::new(signaling);
        let checks = AtomicUsize::new(0);
        let result = UdpSymToConePunchClient::<MockRuntime, _>::remote_send_hole_punch_packet_random(
            signaling.clone(),
            2,
            ([127,0,0,1],30000).into(),
            vec![Ipv4Addr::LOCALHOST],
            7,
            1,
            19,
            || checks.fetch_add(1, Ordering::Relaxed) == 0,
        ).await;
        assert_eq!(result, None);
        assert_eq!(checks.load(Ordering::Relaxed), 2);
        assert_eq!(signaling.hard_requests.lock().await.len(), 1);
    }

    #[tokio::test]
    async fn established_connection_does_not_start_a_new_listener() {
        let rt = Arc::new(MockRuntime::new());
        rt.connected.store(true, Ordering::Relaxed);
        let signal = Arc::new(RecordingSignaling::new(42));
        let client = UdpSymToConePunchClient::new(rt.clone(),signal.clone(),Arc::new(MockStunInfoProvider::default()));
        let result = client.punch_and_admit(2, 1, &mut 19, NatType::Symmetric.into(), &Admission::default()).await;
        assert!(matches!(result,Ok(SymPunchResult::Pending(None))));
        assert!(signal.listener_requests.lock().await.is_empty());
        assert_eq!(rt.bind_count.load(Ordering::Relaxed),0);
    }

    #[tokio::test]
    async fn fallback_deduplicates_valid_destinations_in_first_seen_order() {
        let rt = Arc::new(MockRuntime::new());
        let signal = Arc::new(RecordingSignaling::new(42));
        let client = UdpSymToConePunchClient::new(rt,signal.clone(),Arc::new(MockStunInfoProvider {
            public_override:Some(vec!["192.0.2.9".into(),"::1".into(),"192.0.2.9".into(),"192.0.2.7".into()]),
            ..Default::default()
        }));
        client.set_try_direct_connect(false);
        let result=client.punch_and_admit(2, 1, &mut 19,NatType::Symmetric.into(),&Admission::default()).await;
        assert!(matches!(result,Ok(SymPunchResult::Pending(None))));
        let calls=signal.hard_requests.lock().await;
        assert_eq!(calls.len(),1);
        assert_eq!(calls[0].public_ips,vec![Ipv4Addr::new(192,0,2,9),Ipv4Addr::new(192,0,2,7)]);
    }


    #[tokio::test]
    async fn random_punch_retries_busy_peer_with_same_cursor() {
        let mut signaling = RecordingSignaling::new(42);
        signaling.busy_once = true;
        let signaling = Arc::new(signaling);
        let cursor =
            UdpSymToConePunchClient::<MockRuntime, _>::remote_send_hole_punch_packet_random(
                signaling.clone(),
                2,
                SocketAddr::from(([127, 0, 0, 1], 30000)),
                vec![Ipv4Addr::LOCALHOST],
                7,
                1,
                19,
                || true,
            )
            .await;
        assert_eq!(cursor, Some(42));
        let requests = signaling.hard_requests.lock().await;
        assert_eq!(requests.len(), 2);
        assert_eq!(requests[0], requests[1]);
    }

    #[tokio::test]
    async fn sym_to_cone_easy_sym_uses_port_mapping_in_predictable_request() {
        let runtime = Arc::new(MockRuntime::new());
        let signaling = Arc::new(RecordingSignaling::new(42));
        let stun = Arc::new(MockStunInfoProvider::default());
        let client = UdpSymToConePunchClient::new(runtime.clone(), signaling.clone(), stun.clone());
        client.set_try_direct_connect(false);

        let mut last_port_idx = 7;
        let ret = client
            .do_hole_punching(2, 3, &mut last_port_idx, NatType::SymmetricEasyInc.into())
            .await
            .unwrap();

        assert!(ret.is_none());
        assert_eq!(stun.port_mapping_count.load(Ordering::Relaxed), 1);

        let easy_requests = signaling.easy_requests.lock().await;
        assert_eq!(easy_requests.len(), 1);
        let req = &easy_requests[0];
        assert_eq!(
            req.listener_mapped_addr,
            SocketAddr::from(([127, 0, 0, 1], 30000))
        );
        assert_eq!(req.public_ips, vec![Ipv4Addr::new(127, 0, 0, 1)]);
        assert_eq!(req.base_port_num, 10000);
        assert_eq!(req.max_port_num, 50);
        assert!(req.is_incremental);

        let hard_requests = signaling.hard_requests.lock().await;
        assert_eq!(hard_requests.len(), 1);
        assert_eq!(last_port_idx, 42);
        drop(hard_requests);
        drop(easy_requests);

        client
            .do_hole_punching(2, 4, &mut last_port_idx, NatType::SymmetricEasyInc.into())
            .await
            .unwrap();
        assert_eq!(stun.port_mapping_count.load(Ordering::Relaxed), 2);
        assert_eq!(
            runtime.bind_count.load(Ordering::Relaxed),
            UDP_ARRAY_SIZE_FOR_HARD_SYM
        );
    }

    #[tokio::test]
    async fn explicit_off_skips_sampling_and_uses_the_original_random_path() {
        let signaling = Arc::new(RecordingSignaling::new(42));
        let runtime = Arc::new(MockRuntime {
            legacy: true,
            ..MockRuntime::new()
        });
        let stun = MockStunInfoProvider {
            prediction_server: Some(SocketAddr::from(([192, 0, 2, 1], 3478))),
            ..Default::default()
        };
        let client =
            UdpSymToConePunchClient::new(runtime.clone(), signaling.clone(), Arc::new(stun));
        client.set_try_direct_connect(false);
        let mut cursor = 19;
        let result = client
            .do_hole_punching(2, 1, &mut cursor, NatType::Symmetric.into())
            .await
            .unwrap();
        assert!(result.is_none());
        assert!(signaling.easy_requests.lock().await.is_empty());
        assert_eq!(signaling.hard_requests.lock().await.len(), 1);
        assert_eq!(
            runtime.bind_count.load(Ordering::Relaxed),
            UDP_ARRAY_SIZE_FOR_HARD_SYM
        );
        assert_eq!(cursor, 42);
    }

    #[tokio::test]
    async fn same_random_phase_hit_is_accepted_with_prediction_on_or_off() {
        // Both arms receive exactly one synthetic response on the original
        // random phase. The predicted windows intentionally receive nothing.
        for legacy in [false, true] {
            let runtime = Arc::new(MockRuntime {
                legacy,
                ..MockRuntime::new()
            });
            let signaling = Arc::new(RecordingSignaling::new(42));
            let client = UdpSymToConePunchClient::new(
                runtime.clone(),
                signaling.clone(),
                Arc::new(MockStunInfoProvider {
                    prediction_server: Some(SocketAddr::from(([192, 0, 2, 1], 3478))),
                    ..Default::default()
                }),
            );
            client.set_try_direct_connect(false);
            let sink = Admission::default();
            let mut cursor = 19;
            let test = async {
                let punch =
                    client.punch_and_admit(2, 1, &mut cursor, NatType::Symmetric.into(), &sink);
                let inject = async {
                    let request = loop {
                        if let Some(req) = signaling.hard_requests.lock().await.first().cloned() {
                            break req;
                        }
                        tokio::task::yield_now().await;
                    };
                    assert_eq!((request.port_index, request.round), (19, 1));
                    let socket = runtime
                        .sockets
                        .lock()
                        .unwrap()
                        .last()
                        .unwrap()
                        .upgrade()
                        .unwrap();
                    let hit =
                        new_hole_punch_packet(request.transaction_id, HOLE_PUNCH_PACKET_BODY_LEN);
                    socket
                        .incoming
                        .lock()
                        .unwrap()
                        .push_back((hit.into_bytes().to_vec(), request.listener_mapped_addr));
                    socket.incoming_notify.notify_one();
                };
                let (result, _) = tokio::join!(punch, inject);
                match result.unwrap() {
                    SymPunchResult::Admitted => assert!(!legacy),
                    SymPunchResult::Pending(Some(socket)) => {
                        assert!(legacy);
                        PeerAdmission {
                            peer: 2,
                            sink: &sink,
                        }
                        .admit(socket)
                        .await
                        .unwrap();
                    }
                    SymPunchResult::Pending(None) => {
                        panic!("original random candidate not admitted")
                    }
                }
            };
            let attempt = sink.book.attempt(2, "udp", "initiator");
            tokio::time::timeout(
                Duration::from_secs(7),
                attempt.track("udp_sym_to_cone", 2, test),
            )
            .await
            .unwrap();
            let trace = sink.book.snapshot(&[2]).remove(0).trace.unwrap();
            assert_eq!(trace.admitted_strategy, "udp_random");
            assert_eq!(trace.predicted_windows > 0, !legacy);
            assert_eq!(
                trace.strategies.iter().any(|s| s == "udp_predicted_window"),
                !legacy
            );
            assert!(trace.candidate_hits > 0);
            assert_eq!(cursor, 42);
            assert_eq!(sink.attempts.load(Ordering::Relaxed), 1);
            assert_eq!(signaling.hard_requests.lock().await.len(), 1);
            assert_eq!(signaling.easy_requests.lock().await.is_empty(), legacy);
            client.clear_udp_array().await;
            assert_candidates_released(&runtime).await;
        }
    }

    #[tokio::test]
    async fn hard_sym_falls_back_to_random_after_sampled_window_misses() {
        let signaling = Arc::new(RecordingSignaling::new(42));
        let stun = MockStunInfoProvider {
            prediction_server: Some(SocketAddr::from(([192, 0, 2, 1], 3478))),
            ..Default::default()
        };
        let client = UdpSymToConePunchClient::new(
            Arc::new(MockRuntime::new()),
            signaling.clone(),
            Arc::new(stun),
        );
        client.set_try_direct_connect(false);
        let mut cursor = 19;
        let result = client
            .do_hole_punching(2, 1, &mut cursor, NatType::Symmetric.into())
            .await
            .unwrap();

        assert!(result.is_none());
        let windows = signaling.easy_requests.lock().await;
        assert_eq!(windows.len(), 2);
        assert_eq!(windows[0], windows[1]);
        assert_eq!(windows[0].base_port_num, 10007);
        assert_eq!(windows[0].public_ips, [Ipv4Addr::LOCALHOST]);
        let random = signaling.hard_requests.lock().await;
        assert_eq!(random.len(), 1);
        assert_eq!(random[0].port_index, 19);
        assert_eq!(cursor, 42);
    }

    #[tokio::test]
    async fn sym_to_cone_hard_sym_sends_random_request_and_updates_port_index() {
        let runtime = Arc::new(MockRuntime::new());
        let signaling = Arc::new(RecordingSignaling::new(321));
        let stun = Arc::new(MockStunInfoProvider::default());
        let client = UdpSymToConePunchClient::new(runtime.clone(), signaling.clone(), stun.clone());
        client.set_try_direct_connect(false);

        let mut last_port_idx = 123;
        let ret = client
            .do_hole_punching(2, 4, &mut last_port_idx, NatType::Symmetric.into())
            .await
            .unwrap();

        assert!(ret.is_none());
        assert_eq!(stun.port_mapping_count.load(Ordering::Relaxed), 0);
        assert!(signaling.easy_requests.lock().await.is_empty());

        let hard_requests = signaling.hard_requests.lock().await;
        assert_eq!(hard_requests.len(), 1);
        let req = &hard_requests[0];
        assert_eq!(
            req.listener_mapped_addr,
            SocketAddr::from(([127, 0, 0, 1], 30000))
        );
        assert_eq!(req.public_ips, vec![Ipv4Addr::new(127, 0, 0, 1)]);
        assert_eq!(req.round, 4);
        assert_eq!(req.port_index, 123);
        assert_eq!(last_port_idx, 321);
    }

    #[test]
    fn both_easy_sym_port_offset_stays_in_valid_port_range() {
        for (base, incremental, expected) in [
            (10000, true, 10020),
            (10000, false, 9980),
            (65516, true, 65535),
            (65530, true, 65535),
            (65535, true, 65535),
            (20, false, 1),
            (10, false, 1),
            (1, false, 1),
        ] {
            assert_eq!(apply_peer_easy_sym_port_offset(base, incremental), expected);
        }
    }

    #[tokio::test]
    async fn sym_to_cone_replenishes_candidates_after_connected_socket_is_dropped() {
        let runtime = Arc::new(MockRuntime::new());
        let client = UdpSymToConePunchClient::new(
            runtime.clone(),
            Arc::new(RecordingSignaling::new(0)),
            Arc::new(MockStunInfoProvider::default()),
        );
        let array = client.prepare_udp_array().await.unwrap();
        let remote = SocketAddr::from(([203, 0, 113, 1], 30000));

        for tid in 0..=UDP_ARRAY_SIZE_FOR_HARD_SYM as u32 {
            array.add_interest_tid(tid);
            let socket = runtime
                .sockets
                .lock()
                .unwrap()
                .last()
                .unwrap()
                .upgrade()
                .unwrap();
            socket.incoming.lock().unwrap().push_back((
                new_hole_punch_packet(tid, HOLE_PUNCH_PACKET_BODY_LEN)
                    .into_bytes()
                    .to_vec(),
                remote,
            ));
            socket.incoming_notify.notify_one();
            drop(socket);
            let punched = tokio::time::timeout(std::time::Duration::from_secs(1), async {
                loop {
                    if let Some(socket) = array.try_fetch_punched_socket(tid) {
                        break socket;
                    }
                    tokio::task::yield_now().await;
                }
            })
            .await
            .unwrap();
            array.remove_interest_tid(tid);
            let connected = runtime
                .connect_with_socket(punched.socket, remote)
                .await
                .unwrap();
            // Model a successful UDP handshake followed by failed peer admission.
            drop(connected);

            assert!(Arc::ptr_eq(
                &array,
                &client.prepare_udp_array().await.unwrap()
            ));
            assert_eq!(
                runtime.bind_count.load(Ordering::Relaxed),
                UDP_ARRAY_SIZE_FOR_HARD_SYM + tid as usize + 1,
            );
        }
    }

    // Two actual session handshakes over the test socket implementation.
    // First hit receives raw traffic only. A later candidate answers SYN at
    // its observed port. A wrong transaction must not displace either.
    #[tokio::test]
    async fn enhanced_reaches_later_bidirectional_candidate_without_waiting_for_dead_first() {
        let runtime = Arc::new(MockRuntime::new());
        let client = UdpBothEasySymPunchClient::new(
            runtime.clone(),
            Arc::new(RecordingSignaling::new(0)),
            Arc::new(MockStunInfoProvider::default()),
        );
        let scenario = async {
            let mut round = EasySymRound::default();
            let sink = Admission::default();
            let session = client.do_hole_punching(
                2,
                NatType::SymmetricEasyInc.into(),
                NatType::SymmetricEasyInc.into(),
                &mut round,
                &sink,
            );
            let inject = async {
                let (first, next, packet, guessed) = loop {
                    let active: Vec<_> = runtime
                        .sockets
                        .lock()
                        .unwrap()
                        .iter()
                        .filter_map(|s| s.upgrade())
                        .collect();
                    if active.len() >= 2 {
                        let sent = active[0].sent.lock().unwrap().first().cloned();
                        if let Some((data, remote)) = sent {
                            break (active[0].clone(), active[1].clone(), data, remote);
                        }
                    }
                    tokio::task::yield_now().await;
                };
                let tid = crate::packet::hole_punch_packet_tid(&packet, HOLE_PUNCH_PACKET_BODY_LEN)
                    .unwrap();
                first.drop_syn_packets.store(100, Ordering::Relaxed);
                first
                    .incoming
                    .lock()
                    .unwrap()
                    .push_back((packet.clone(), guessed));
                first.incoming_notify.notify_one();
                next.incoming.lock().unwrap().push_back((
                    new_hole_punch_packet(tid.wrapping_add(1), HOLE_PUNCH_PACKET_BODY_LEN)
                        .into_bytes()
                        .to_vec(),
                    guessed,
                ));
                next.incoming_notify.notify_one();
                while first.drop_syn_packets.load(Ordering::Relaxed) == 100 {
                    tokio::task::yield_now().await;
                }
                let observed = SocketAddr::new(guessed.ip(), 40121);
                next.incoming.lock().unwrap().push_back((packet, observed));
                next.incoming_notify.notify_one();
                observed
            };
            let (result, observed) = tokio::join!(session, inject);
            assert!(matches!(result.unwrap(), SymPunchResult::Admitted));
            assert_eq!(
                sink.accepted_port.load(Ordering::Relaxed),
                observed.port() as usize
            );
        };
        tokio::time::timeout(Duration::from_millis(1800), scenario)
            .await
            .expect("healthy candidate was starved");
        assert_candidates_released(&runtime).await;
    }

    #[derive(Default)]
    struct Admission {
        book: super::super::super::diagnostics::PunchBook,
        attempts: AtomicUsize,
        reject: usize,
        accepted_port: AtomicUsize,
        stall: bool,
    }

    #[async_trait]
    impl super::super::UdpHolePunchTransportSink for Admission {
        async fn add_client_transport(
            &self,
            expected: Option<PeerId>,
            _: crate::connectivity::transport::ConnectedUdpSession,
            url: url::Url,
        ) -> anyhow::Result<()> {
            assert_eq!(expected, Some(2));
            let n = self.attempts.fetch_add(1, Ordering::Relaxed);
            if self.stall && n == 0 {
                return std::future::pending().await;
            }
            if n < self.reject {
                sleep(Duration::from_millis(90)).await;
                anyhow::bail!("injected peer mismatch");
            }
            self.accepted_port
                .store(url.port().unwrap() as usize, Ordering::Relaxed);
            self.book.admitted(2, "udp", "mock-session");
            Ok(())
        }

        async fn add_server_transport(
            &self,
            _: crate::connectivity::transport::ConnectedUdpSession,
            _: url::Url,
        ) -> anyhow::Result<()> {
            unreachable!()
        }
    }

    fn sample_client() -> (
        Arc<MockRuntime>,
        Arc<RecordingSignaling>,
        UdpSymToConePunchClient<MockRuntime, RecordingSignaling>,
    ) {
        let runtime = Arc::new(MockRuntime {
            required_punch_packets: 1,
            ..MockRuntime::new()
        });
        let signaling = Arc::new(RecordingSignaling::new(42));
        let stun = MockStunInfoProvider {
            prediction_server: Some(SocketAddr::from(([192, 0, 2, 1], 3478))),
            ..Default::default()
        };
        let client =
            UdpSymToConePunchClient::new(runtime.clone(), signaling.clone(), Arc::new(stun));
        client.set_try_direct_connect(false);
        (runtime, signaling, client)
    }

    async fn assert_candidates_released(runtime: &MockRuntime) {
        tokio::time::timeout(Duration::from_secs(1), async {
            while runtime
                .sockets
                .lock()
                .unwrap()
                .iter()
                .any(|s| s.upgrade().is_some())
            {
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("candidate receive task outlived attempt");
    }

    #[tokio::test]
    async fn candidate_arriving_during_failed_admission_is_still_observed() {
        let runtime = Arc::new(MockRuntime::new());
        let sink = Admission {
            reject: 1,
            ..Default::default()
        };
        let client = UdpBothEasySymPunchClient::new(
            runtime.clone(),
            Arc::new(RecordingSignaling::new(0)),
            Arc::new(MockStunInfoProvider::default()),
        );
        let mut round = EasySymRound::default();
        let operation = client.do_hole_punching(
            2,
            NatType::SymmetricEasyInc.into(),
            NatType::SymmetricEasyInc.into(),
            &mut round,
            &sink,
        );
        let inject = async {
            let (first, second, packet, dest) = loop {
                let active: Vec<_> = runtime
                    .sockets
                    .lock()
                    .unwrap()
                    .iter()
                    .filter_map(|s| s.upgrade())
                    .collect();
                if active.len() >= 2
                    && let Some((packet, dest)) = active[0].sent.lock().unwrap().first().cloned()
                {
                    break (active[0].clone(), active[1].clone(), packet, dest);
                }
                tokio::task::yield_now().await;
            };
            first
                .incoming
                .lock()
                .unwrap()
                .push_back((packet.clone(), dest));
            first.incoming_notify.notify_one();
            while sink.attempts.load(Ordering::Relaxed) == 0 {
                tokio::task::yield_now().await;
            }
            second
                .incoming
                .lock()
                .unwrap()
                .push_back((packet, SocketAddr::new(dest.ip(), 40404)));
            second.incoming_notify.notify_one();
        };
        tokio::time::timeout(Duration::from_secs(3), async {
            let (result, _) = tokio::join!(operation, inject);
            assert!(matches!(result.unwrap(), SymPunchResult::Admitted));
        })
        .await
        .expect("second feedback was lost during admission");
        assert_eq!(sink.attempts.load(Ordering::Relaxed), 2);
        assert_eq!(sink.accepted_port.load(Ordering::Relaxed), 40404);
        assert_candidates_released(&runtime).await;
    }

    #[tokio::test]
    async fn simultaneous_sessions_admit_once_and_keep_a_backup_until_peer_validation() {
        for reject in [0, 1, 2] {
            let (runtime, signaling, client) = sample_client();
            let sink = Admission {
                reject,
                ..Default::default()
            };
            let mut cursor = 17;
            let attempt = sink.book.attempt(2, "udp", "initiator");
            let result = attempt
                .track(
                    "udp_sym_to_cone",
                    2,
                    client.punch_and_admit(2, 1, &mut cursor, NatType::Symmetric.into(), &sink),
                )
                .await
                .unwrap();
            assert!(matches!(result, SymPunchResult::Admitted));
            let trace = sink.book.snapshot(&[2]).remove(0).trace.unwrap();
            assert_eq!(trace.admitted_strategy, "udp_predicted_window");
            assert_eq!(trace.predicted_windows, 1);
            assert!(trace.candidate_hits > 0);
            assert_eq!(trace.connection_id, "mock-session");
            assert_eq!(sink.attempts.load(Ordering::Relaxed), 1 + reject);
            assert!(signaling.hard_requests.lock().await.is_empty());
            assert_eq!(cursor, 17);
            assert_candidates_released(&runtime).await;
        }
    }

    #[tokio::test]
    async fn stalled_peer_validation_uses_the_same_five_second_budget_before_fallback() {
        let (runtime, signaling, client) = sample_client();
        let sink = Admission {
            stall: true,
            ..Default::default()
        };
        let mut cursor = 17;
        let started = Instant::now();
        let result = tokio::time::timeout(
            Duration::from_secs(7),
            client.punch_and_admit(2, 1, &mut cursor, NatType::Symmetric.into(), &sink),
        )
        .await
        .unwrap()
        .unwrap();
        assert!(matches!(result, SymPunchResult::Admitted));
        assert!(started.elapsed() >= PORT_PREDICTION_TIMEOUT);
        assert_eq!(sink.attempts.load(Ordering::Relaxed), 2);
        assert_eq!(signaling.hard_requests.lock().await.len(), 1);
        assert_eq!(cursor, 42);
        drop(result);
        client.clear_udp_array().await;
        assert_candidates_released(&runtime).await;
    }

    #[tokio::test]
    async fn cancelled_prediction_releases_candidates_and_never_runs_the_fallback() {
        let (runtime, signaling, client) = sample_client();
        let sink = Admission {
            stall: true,
            ..Default::default()
        };
        let mut cursor = 17;
        {
            let operation =
                client.punch_and_admit(2, 1, &mut cursor, NatType::Symmetric.into(), &sink);
            tokio::pin!(operation);
            tokio::select! {
                _ = &mut operation => panic!("expected admission to be pending"),
                _ = tokio::time::timeout(Duration::from_secs(3), async {
                    while sink.attempts.load(Ordering::Relaxed) == 0 {
                        tokio::task::yield_now().await;
                    }
                }) => assert_eq!(sink.attempts.load(Ordering::Relaxed), 1),
            }
        }
        assert_candidates_released(&runtime).await;
        assert!(signaling.hard_requests.lock().await.is_empty());
        assert_eq!(cursor, 17);
    }

    #[tokio::test]
    async fn both_easy_sym_keeps_probing_hit_until_remote_listener_is_ready() {
        let mut runtime = MockRuntime::new();
        // Initial probes produce a reverse hit, but the remote raw receiver
        // needs more probes before it can accept SYN as a session listener.
        runtime.required_punch_packets = 6;
        let runtime = Arc::new(runtime);
        let client = UdpBothEasySymPunchClient::new(
            runtime,
            Arc::new(RecordingSignaling::new(0)),
            Arc::new(MockStunInfoProvider::default()),
        );
        let result = tokio::time::timeout(
            std::time::Duration::from_secs(2),
            client.do_hole_punching(
                2,
                NatType::SymmetricEasyInc.into(),
                NatType::SymmetricEasyInc.into(),
                &mut EasySymRound::default(),
                &Admission::default(),
            ),
        )
        .await
        .unwrap()
        .unwrap();
        assert!(matches!(result, SymPunchResult::Admitted));
    }

    #[test]
    fn retry_needs_consistent_direction_exit_and_unambiguous_spacing() {
        let addr = |port| SocketAddr::from(([192, 0, 2, 1], port));
        for (delta, offset) in [
            (28, 20),
            (56, 20),
            (84, 24),
            (112, 20),
            (140, 20),
            (168, 24),
            (196, 21),
            (224, 20),
            (0, 20),
            (1000, 20),
        ] {
            let base = addr(20000);
            assert_eq!(
                easy_sym_target(base, true, Some(addr(20000 - delta))),
                20000 + offset
            );
            assert_eq!(
                easy_sym_target(base, false, Some(addr(20000 + delta))),
                20000 - offset
            );
        }
        assert_eq!(easy_sym_target(addr(20000), true, Some(addr(20084))), 20020);
        assert_eq!(
            easy_sym_target(
                addr(20000),
                true,
                Some(SocketAddr::from(([192, 0, 2, 2], 19916)))
            ),
            20020
        );
        assert_eq!(easy_sym_target(addr(65520), true, Some(addr(65436))), 65535);
        assert_eq!(easy_sym_target(addr(1044), false, Some(addr(1128))), 1024);
        assert_eq!(easy_sym_target(addr(20000), true, None), 20020);
    }

    fn prior_miss() -> EasySymRound {
        EasySymRound {
            busy: false,
            miss: Some(MissedBases {
                local: SocketAddr::from(([203, 0, 113, 1], 9916)),
                remote: SocketAddr::from(([127, 0, 0, 1], 40312)),
                at: Instant::now(),
            }),
        }
    }

    #[tokio::test]
    async fn retry_keeps_packet_and_socket_budget_and_derives_each_direction_separately() {
        for legacy in [false, true] {
            let runtime = Arc::new(MockRuntime {
                legacy,
                ..MockRuntime::new()
            });
            let signaling = Arc::new(RecordingSignaling::new(0));
            let client = UdpBothEasySymPunchClient::new(
                runtime.clone(),
                signaling.clone(),
                Arc::new(MockStunInfoProvider::default()),
            );
            let mut state = prior_miss();
            let sink = Admission::default();
            let result = timeout(
                Duration::from_millis(350),
                client.do_hole_punching(
                    2,
                    NatType::SymmetricEasyInc.into(),
                    NatType::SymmetricEasyDec.into(),
                    &mut state,
                    &sink,
                ),
            );
            let inspect = async {
                loop {
                    let target = {
                        let sockets = runtime.sockets.lock().unwrap();
                        sockets
                            .iter()
                            .filter_map(|s| s.upgrade())
                            .find_map(|s| s.sent.lock().unwrap().first().map(|(_, a)| a.port()))
                    };
                    if let Some(port) = target {
                        assert_eq!(port, if legacy { 40124 } else { 40120 });
                        break;
                    }
                    tokio::task::yield_now().await;
                }
            };
            let (timed, seen) = tokio::join!(result, timeout(Duration::from_secs(1), inspect));
            assert!(timed.is_err());
            seen.expect("local sends");
            assert!(state.miss.is_none());
            assert_eq!(
                runtime.bind_count.load(Ordering::Relaxed),
                UDP_ARRAY_SIZE_FOR_BOTH_EASY_SYM
            );
            let requests = signaling.both_requests.lock().await;
            assert_eq!(requests.len(), 1);
            assert_eq!(requests[0].dst_port_num, if legacy { 10020 } else { 10024 });
            assert_eq!(requests[0].udp_socket_count, 25);
            assert_eq!(requests[0].wait_time_ms, 5000);
        }
    }

    #[tokio::test]
    async fn retry_hint_expires_and_is_consumed_even_when_the_peer_is_busy() {
        for expired in [false, true] {
            let signaling = Arc::new(RecordingSignaling::new(0).with_both_response(
                super::super::SendPunchPacketBothEasySymResponse {
                    interleaved_port: None,
                    is_busy: true,
                    base_mapped_addr: None,
                },
            ));
            let runtime = Arc::new(MockRuntime::new());
            let client = UdpBothEasySymPunchClient::new(
                runtime.clone(),
                signaling.clone(),
                Arc::new(MockStunInfoProvider::default()),
            );
            let mut round = prior_miss();
            if expired {
                let hint = round.miss.as_mut().unwrap();
                hint.at = hint.at.checked_sub(Duration::from_secs(21)).unwrap();
            }
            for _ in 0..2 {
                let ret = client
                    .do_hole_punching(
                        2,
                        NatType::SymmetricEasyInc.into(),
                        NatType::SymmetricEasyDec.into(),
                        &mut round,
                        &Admission::default(),
                    )
                    .await;
                assert!(ret.is_err() && round.busy);
                assert!(round.miss.is_none());
            }
            let calls = signaling.both_requests.lock().await;
            assert_eq!(calls.len(), 2);
            assert_eq!(calls[0].dst_port_num, if expired { 10020 } else { 10024 });
            assert_eq!(calls[1].dst_port_num, 10020);
            assert_candidates_released(&runtime).await;
        }
    }

    #[tokio::test]
    async fn rejected_peer_is_not_a_miss_and_does_not_train_the_next_retry() {
        let runtime = Arc::new(MockRuntime {
            required_punch_packets: 1,
            ..MockRuntime::new()
        });
        let client = UdpBothEasySymPunchClient::new(
            runtime.clone(),
            Arc::new(RecordingSignaling::new(0)),
            Arc::new(MockStunInfoProvider::default()),
        );
        let sink = Admission {
            reject: usize::MAX,
            ..Default::default()
        };
        let mut round = EasySymRound::default();
        let result = client
            .do_hole_punching(
                2,
                NatType::SymmetricEasyInc.into(),
                NatType::SymmetricEasyInc.into(),
                &mut round,
                &sink,
            )
            .await
            .unwrap();
        assert!(matches!(result, SymPunchResult::Pending(None)));
        assert!(sink.attempts.load(Ordering::Relaxed) > 0);
        assert_eq!(sink.accepted_port.load(Ordering::Relaxed), 0);
        assert!(!round.busy && round.miss.is_none());
        assert_candidates_released(&runtime).await;
    }

    #[tokio::test]
    async fn predicted_queue_uses_same_ip_before_two_unconfirmed_cross_ip_hits() {
        let rt = Arc::new(MockRuntime::new());
        let array = UdpSocketArray::new_with_context(3, rt.clone(), rt.socket_context());
        array.start().await.unwrap();
        let tid = 701;
        let arrived = array.observe_predicted_tid(tid);
        let remote = SocketAddr::from(([192, 0, 2, 1], 49001));
        let pkt = new_hole_punch_packet(tid, HOLE_PUNCH_PACKET_BODY_LEN).into_bytes();
        // All three arrive before the first handshake. Only the same-IP source
        // answers the mock handshake. The other two must never redirect it.
        for i in 0..3 {
            let socket = rt.sockets.lock().unwrap()[i].upgrade().unwrap();
            let addr = SocketAddr::from(([192, 0, 2, 1 + i as u8], 47000 + i as u16));
            if i > 0 {
                socket.drop_syn_packets.store(100, Ordering::Relaxed);
            }
            socket
                .incoming
                .lock()
                .unwrap()
                .push_back((pkt.to_vec(), addr));
            socket.incoming_notify.notify_one();
            timeout(Duration::from_secs(1), arrived.notified())
                .await
                .unwrap();
        }
        let (_tx, progress) = tokio::sync::watch::channel(WindowPhase::Primed);
        let sink = Admission::default();
        let result = timeout(
            Duration::from_millis(500),
            confirm_candidates(
                &rt,
                &array,
                &pkt,
                tid,
                remote,
                || true,
                Priming::Predicted {
                    progress,
                    arrival: arrived,
                    remaining_copies: 2,
                    guard: None,
                },
                PeerAdmission {
                    peer: 2,
                    sink: &sink,
                },
            ),
        )
        .await;
        assert!(matches!(result, Ok(Ok(SymPunchResult::Admitted))));
        assert_eq!(sink.accepted_port.load(Ordering::Relaxed), 47000);
        array.remove_interest_tid(tid);
        drop(array);
        assert_candidates_released(&rt).await;
    }

    #[tokio::test]
    async fn unexpected_source_ip_cannot_redirect_the_session_to_a_new_port() {
        let runtime = Arc::new(MockRuntime::new());
        let client = UdpBothEasySymPunchClient::new(
            runtime.clone(),
            Arc::new(RecordingSignaling::new(0)),
            Arc::new(MockStunInfoProvider::default()),
        );
        let mut round = EasySymRound::default();
        let sink = Admission::default();
        let connect = client.do_hole_punching(
            2,
            NatType::SymmetricEasyInc.into(),
            NatType::SymmetricEasyInc.into(),
            &mut round,
            &sink,
        );
        let inject = async {
            loop {
                let sent = runtime
                    .sockets
                    .lock()
                    .unwrap()
                    .iter()
                    .filter_map(|s| s.upgrade())
                    .find_map(|s| {
                        let packet = s.sent.lock().unwrap().first().cloned()?;
                        Some((s, packet))
                    });
                if let Some((socket, (packet, original))) = sent {
                    socket
                        .incoming
                        .lock()
                        .unwrap()
                        .push_back((packet, SocketAddr::from(([192, 0, 2, 17], 24680))));
                    socket.incoming_notify.notify_one();
                    return original;
                }
                tokio::task::yield_now().await;
            }
        };
        let (res, original) = timeout(Duration::from_secs(2), async {
            tokio::join!(connect, inject)
        })
        .await
        .unwrap();
        assert!(matches!(res.unwrap(), SymPunchResult::Admitted));
        assert_eq!(
            sink.accepted_port.load(Ordering::Relaxed),
            original.port() as usize
        );
        assert!(round.miss.is_none());
        assert_candidates_released(&runtime).await;
    }

    #[tokio::test]
    async fn empty_round_is_the_only_source_of_a_single_use_retry_hint() {
        let runtime = Arc::new(MockRuntime::new());
        let client = UdpBothEasySymPunchClient::new(
            runtime,
            Arc::new(RecordingSignaling::new(0)),
            Arc::new(MockStunInfoProvider::default()),
        );
        let mut state = EasySymRound::default();
        let sink = Admission::default();
        let result = client
            .do_hole_punching(
                2,
                NatType::SymmetricEasyInc.into(),
                NatType::SymmetricEasyDec.into(),
                &mut state,
                &sink,
            )
            .await
            .unwrap();
        assert!(matches!(result, SymPunchResult::Pending(None)));
        let hint = state.miss.as_ref().unwrap();
        assert_eq!(hint.local.port(), 10000);
        assert_eq!(hint.remote.port(), 40144);
    }

    #[tokio::test]
    async fn both_easy_sym_sends_remote_request_and_reports_busy() {
        let runtime = Arc::new(MockRuntime::new());
        let stun = Arc::new(MockStunInfoProvider::default());
        let signaling = Arc::new(RecordingSignaling::new(0).with_both_response(
            super::super::SendPunchPacketBothEasySymResponse {
                interleaved_port: None,
                is_busy: true,
                base_mapped_addr: None,
            },
        ));
        let client =
            UdpBothEasySymPunchClient::new(runtime.clone(), signaling.clone(), stun.clone());

        let mut round = EasySymRound::default();
        let err = client
            .do_hole_punching(
                2,
                NatType::SymmetricEasyInc.into(),
                NatType::SymmetricEasyDec.into(),
                &mut round,
                &Admission::default(),
            )
            .await
            .unwrap_err();

        assert!(round.busy);
        assert!(round.miss.is_none());
        assert!(err.to_string().contains("remote is busy"));
        assert_eq!(stun.port_mapping_count.load(Ordering::Relaxed), 1);
        assert_eq!(
            runtime.bind_count.load(Ordering::Relaxed),
            UDP_ARRAY_SIZE_FOR_BOTH_EASY_SYM
        );

        let both_requests = signaling.both_requests.lock().await;
        assert_eq!(both_requests.len(), 1);
        let req = &both_requests[0];
        assert_eq!(req.public_ip, Ipv4Addr::new(203, 0, 113, 1));
        assert_eq!(req.dst_port_num, 10020);
        assert_eq!(
            req.udp_socket_count,
            UDP_ARRAY_SIZE_FOR_BOTH_EASY_SYM as u32
        );
        assert_eq!(req.wait_time_ms, REMOTE_WAIT_TIME_MS as u32);
    }

    fn routes() -> Vec<SocketAddr> {
        vec![([192, 0, 2, 1], 3478).into(), ([192, 0, 2, 2], 3478).into()]
    }

    fn adaptive_client(
        rt: MockRuntime,
    ) -> (
        Arc<MockRuntime>,
        Arc<RecordingSignaling>,
        UdpSymToConePunchClient<MockRuntime, RecordingSignaling>,
    ) {
        let runtime = Arc::new(rt);
        let signaling = Arc::new(RecordingSignaling::new(81));
        let hosts = routes();
        let stun = Arc::new(MockStunInfoProvider {
            prediction_server: Some(hosts[0]),
            second: Some(hosts[1]),
            ..Default::default()
        });
        let client = UdpSymToConePunchClient::new(runtime.clone(), signaling.clone(), stun);
        client.set_try_direct_connect(false);
        (runtime, signaling, client)
    }

    #[tokio::test]
    async fn fresh_port_is_bound_before_prediction_and_optional_when_bind_fails() {
        for port in [14000, 10008, 0] {
            let (rt, signaling, client) = adaptive_client(MockRuntime {
                fresh_port: Some(port),
                required_punch_packets: 1,
                ..MockRuntime::new()
            });
            let sink = Admission::default();
            let response = client
                .punch_predicted_ports(
                    2,
                    ([127, 0, 0, 1], 42222).into(),
                    &routes(),
                    false,
                    PeerAdmission {
                        peer: 2,
                        sink: &sink,
                    },
                )
                .await
                .unwrap();
            assert_eq!(rt.bind_count.load(Ordering::Relaxed), 9);
            assert!(matches!(response, SymPunchResult::Admitted));
            let calls = signaling.easy_requests.lock().await;
            assert_eq!(calls.first().unwrap().base_port_num, 10007);
            // The ninth port may be covered by the ordinary contiguous
            // window. No duplicate RPC is required when that happens.
            if port == 14000 {
                assert!(calls.iter().any(|req| req.base_port_num < 14000
                    && req.base_port_num + req.max_port_num >= 14000));
            } else {
                assert!(calls.iter().all(|req| req.base_port_num < 13999));
            }
            assert_eq!(sink.attempts.load(Ordering::Relaxed), 1);
            assert_candidates_released(&rt).await;
        }
    }

    #[tokio::test]
    async fn no_background_binds_on_cold_start_policy_rejection_or_connection() {
        let (rt, _, client) = adaptive_client(MockRuntime::new());
        client.supplement(2).await;
        assert_eq!(rt.bind_count.load(Ordering::Relaxed), 0);
        let key = client.network_key(&routes()).await.unwrap();
        let mut reversed = routes();
        reversed.reverse();
        assert_eq!(client.network_key(&reversed).await, Some(key));
        assert!(client.network_key(&[]).await.is_none());
        let mut mixed = routes();
        mixed.push(([192, 0, 2, 250], 3478).into());
        assert!(client.network_key(&mixed).await.is_none());
        client.supplement(3).await;
        client.supplement(4).await;
        assert_eq!(rt.bind_count.load(Ordering::Relaxed), 0);
    }

    #[tokio::test]
    async fn revoke_during_warm_route_lookup_cannot_refresh_history() {
        let (rt, signal, mut client) = adaptive_client(MockRuntime {
            revoke_on_recheck: true,
            ..MockRuntime::new()
        });
        client.origin = Instant::now() - Duration::from_secs(4);
        let key = client.network_key(&routes()).await.unwrap();
        let first = super::super::adaptive::Frame {
            start: 0,
            end: 100,
            data: vec![super::super::adaptive::Sample {
                slot: 0,
                batch: 0,
                local: 15000,
                target: routes()[0],
                ip: Ipv4Addr::LOCALHOST,
                port: 55555,
                sent: 0,
            }],
        };
        client
            .history
            .begin(key.clone(), 0, false)
            .unwrap()
            .finish(Some(&key), &first)
            .unwrap();
        client.supplement(2).await;
        assert!(rt.revoked.load(Ordering::Relaxed));
        assert_candidates_released(&rt).await;
        assert!(signal.easy_requests.lock().await.is_empty());
        let start = client.now_ms() + 1;
        let history = client
            .history
            .begin(key.clone(), start, false)
            .unwrap()
            .finish(
                Some(&key),
                &super::super::adaptive::Frame {
                    start,
                    end: start + 1,
                    data: Vec::new(),
                },
            )
            .unwrap();
        assert_eq!(
            history.len(),
            1,
            "only the earlier valid frame should remain"
        );
    }

    #[tokio::test]
    async fn changed_udp_generation_during_first_rpc_does_not_emit_stale_windows() {
        let rt = Arc::new(MockRuntime::new());
        let mut signal = RecordingSignaling::new(1);
        signal.stalled_ports = vec![10007];
        let signal = Arc::new(signal);
        let stun = Arc::new(MockStunInfoProvider {
            prediction_server: Some(routes()[0]),
            second: Some(routes()[1]),
            ..Default::default()
        });
        let client = UdpSymToConePunchClient::new(rt.clone(), signal.clone(), stun.clone());
        client.set_try_direct_connect(false);
        let sink = Admission::default();
        let mut cursor = 0;
        let attempt = client.punch_and_admit(2, 1, &mut cursor, NatType::Symmetric.into(), &sink);
        let switch = async {
            while signal.easy_requests.lock().await.is_empty() {
                tokio::task::yield_now().await;
            }
            stun.generation.fetch_add(1, Ordering::Relaxed);
        };
        let _ = timeout(Duration::from_secs(8), async {
            tokio::join!(attempt, switch)
        })
        .await
        .unwrap();
        let predicted = signal.easy_requests.lock().await.len();
        let random = signal.hard_requests.lock().await.len();
        assert_eq!((predicted, random), (1, 0));
        assert_candidates_released(&rt).await;
    }

    #[tokio::test]
    async fn revoke_during_primary_route_lookup_blocks_stale_rpc_and_fallback() {
        let (rt, signal, client) = adaptive_client(MockRuntime {
            revoke_on_recheck: true,
            ..MockRuntime::new()
        });
        let sink = Admission::default();
        let _ = client
            .punch_and_admit(
                2,
                1,
                &mut 0,
                UdpNatType::HardSymmetric(crate::proto::common::NatType::Symmetric),
                &sink,
            )
            .await;
        assert!(rt.revoked.load(Ordering::Relaxed));
        let predicted = signal.easy_requests.lock().await.len();
        let random = signal.hard_requests.lock().await.len();
        assert_eq!((predicted, random), (0, 0));
        assert_eq!(rt.bind_count.load(Ordering::Relaxed), 8);
        assert_candidates_released(&rt).await;
    }

    #[tokio::test]
    async fn window_rechecks_policy_and_connected_peer_after_a_stalled_rpc() {
        for connected in [true, false] {
            let rt = Arc::new(MockRuntime::new());
            let mut signal = RecordingSignaling::new(1);
            signal.stalled_ports = vec![4000];
            let signal = Arc::new(signal);
            let client = UdpSymToConePunchClient::new(
                rt.clone(),
                signal.clone(),
                Arc::new(MockStunInfoProvider::default()),
            );
            let array = UdpSocketArray::new_with_context(1, rt.clone(), rt.socket_context());
            array.start().await.unwrap();
            let remote = SocketAddr::from(([127, 0, 0, 1], 50000));
            let windows = [4000, 5000]
                .into_iter()
                .map(|base| PortWindow {
                    ip: Ipv4Addr::LOCALHOST,
                    base,
                    count: 16,
                    incremental: true,
                })
                .collect();
            let sink = Admission::default();
            let attempt = client.punch_port_windows(
                PeerAdmission {
                    peer: 2,
                    sink: &sink,
                },
                &array,
                remote,
                windows,
                2,
                None,
            );
            let change = async {
                while signal.easy_requests.lock().await.is_empty() {
                    tokio::task::yield_now().await;
                }
                if connected {
                    rt.connected.store(true, Ordering::Relaxed);
                } else {
                    rt.revoked.store(true, Ordering::Relaxed);
                }
            };
            let (result, _) = timeout(Duration::from_secs(5), async {
                tokio::join!(attempt, change)
            })
            .await
            .unwrap();
            assert!(matches!(result, Ok(SymPunchResult::Pending(None))));
            assert_eq!(signal.easy_requests.lock().await.len(), 1);
            drop(array);
            assert_candidates_released(&rt).await;
        }
    }

    #[tokio::test]
    async fn warm_probes_drop_sockets_without_rpc_and_stop_on_preservation() {
        let (rt, signal, mut client) = adaptive_client(MockRuntime::new());
        client.origin = Instant::now() - Duration::from_secs(4);
        let key = client.network_key(&routes()).await.unwrap();
        let sample = super::super::adaptive::Sample {
            slot: 0,
            batch: 0,
            local: 15000,
            target: routes()[0],
            ip: Ipv4Addr::LOCALHOST,
            port: 55555,
            sent: 0,
        };
        let batch = super::super::adaptive::Frame {
            start: 0,
            end: 200,
            data: vec![sample],
        };
        client
            .history
            .begin(key.clone(), 0, false)
            .unwrap()
            .finish(Some(&key), &batch)
            .unwrap();
        for peer in [3, 4] {
            client.supplement(peer).await;
        }
        assert_eq!(rt.bind_count.load(Ordering::Relaxed), 0);
        tokio::join!(client.supplement(2), client.supplement(2));
        assert_candidates_released(&rt).await;
        assert_eq!(rt.bind_count.load(Ordering::Relaxed), 8);
        assert!(signal.easy_requests.lock().await.is_empty());
        assert!(signal.hard_requests.lock().await.is_empty());
        assert!(
            client
                .history
                .begin(key.clone(), client.now_ms() + 3000, true)
                .is_none()
        );
        let t = client.now_ms() + 3100;
        let prev = client
            .history
            .begin(key.clone(), t, false)
            .unwrap()
            .finish(
                Some(&key),
                &super::super::adaptive::Frame {
                    start: t,
                    end: t + 1,
                    data: Vec::new(),
                },
            )
            .unwrap();
        assert_eq!(prev.len(), 2);
        assert_eq!(prev.last().unwrap().data.len(), 16);
    }

    #[tokio::test]
    async fn stalled_backup_keeps_primary_timeout_and_split_packet_budget() {
        let rt = Arc::new(MockRuntime::new());
        let mut signal = RecordingSignaling::new(1);
        signal.stalled_ports = vec![4000, 6000];
        let signal = Arc::new(signal);
        let client = UdpSymToConePunchClient::new(
            rt.clone(),
            signal.clone(),
            Arc::new(MockStunInfoProvider::default()),
        );
        let array = UdpSocketArray::new_with_context(1, rt.clone(), rt.socket_context());
        array.start().await.unwrap();
        let socket = rt.sockets.lock().unwrap()[0].upgrade().unwrap();
        let remote = SocketAddr::from(([127, 0, 0, 1], 50000));
        let windows = [4000, 5000, 6000]
            .into_iter()
            .map(|base| PortWindow {
                ip: Ipv4Addr::LOCALHOST,
                base,
                count: 16,
                incremental: true,
            })
            .collect();
        let sink = Admission::default();
        let attempt = client.punch_port_windows(
            PeerAdmission {
                peer: 2,
                sink: &sink,
            },
            &array,
            remote,
            windows,
            2,
            None,
        );
        tokio::pin!(attempt);
        let observe = async {
            loop {
                if !signal.easy_requests.lock().await.is_empty() {
                    break;
                }
                tokio::task::yield_now().await;
            }
            assert_eq!(socket.sent.lock().unwrap().len(), 1);
            loop {
                if socket.sent.lock().unwrap().len() >= 3 {
                    break;
                }
                tokio::task::yield_now().await;
            }
            assert_eq!(socket.sent.lock().unwrap().len(), 3);
            let calls = signal.easy_requests.lock().await;
            assert_eq!(
                calls
                    .iter()
                    .take(3)
                    .map(|req| req.base_port_num)
                    .collect::<Vec<_>>(),
                vec![4000, 5000, 6000]
            );
        };
        tokio::select! {
            result=&mut attempt=>panic!("terminated before recording probe: {}",result.is_ok()),
            result=tokio::time::timeout(Duration::from_millis(1700),observe)=>result.unwrap(),
        }
    }

    #[tokio::test]
    async fn return_pool_keeps_primary_and_rolls_back_unacknowledged_repeat() {
        use super::super::adaptive::campus::Hint;
        for mode in 0..3 {
            let runtime = Arc::new(MockRuntime::new());
            let mut signal = RecordingSignaling::new(0);
            if mode == 1 {
                signal.rejected_base_port = Some(4100);
            }
            if mode == 2 {
                signal.stalled_ports = vec![4100];
            }
            let signal = Arc::new(signal);
            let stun = Arc::new(MockStunInfoProvider {
                second: Some(routes()[1]),
                ..Default::default()
            });
            let client = UdpSymToConePunchClient::new(runtime.clone(), signal.clone(), stun);
            let array =
                UdpSocketArray::new_with_context(1, runtime.clone(), runtime.socket_context());
            array.start().await.unwrap();
            let window = PortWindow {
                ip: Ipv4Addr::LOCALHOST,
                base: 4100,
                count: 16,
                incremental: true,
            };
            let hint = Hint {
                index: 0,
                replacement: PortWindow {
                    base: 6500,
                    ..window
                },
                drift: 0,
            };
            let sink = Admission::default();
            let _ = client
                .run_windows(
                    PeerAdmission {
                        peer: 2,
                        sink: &sink,
                    },
                    &array,
                    ([127, 0, 0, 1], 41323).into(),
                    vec![window],
                    1,
                    Some(42),
                    Some(hint),
                )
                .await
                .unwrap();
            let requests = signal.easy_requests.lock().await;
            assert_eq!(requests.len(), 2);
            assert_eq!(requests[0].base_port_num, 4100);
            assert_eq!(requests[1].base_port_num, 4100);
            assert_eq!(requests[0].kdu_pool_start_v1, None);
            assert_eq!(requests[1].kdu_pool_start_v1, (mode == 0).then_some(6501));
            assert_eq!(requests[0].transaction_id, requests[1].transaction_id);
            assert_eq!(requests[0].max_port_num, requests[1].max_port_num);
            drop(array);
            assert_candidates_released(&runtime).await;
        }
    }

    #[tokio::test]
    async fn d2_primary_borrows_one_copy_only_on_confirmed_path() {
        for (stamp, early) in [(None, 0), (Some(42), 1)] {
            let rt = Arc::new(MockRuntime::new());
            let mut signal = RecordingSignaling::new(0);
            signal.stalled_ports = vec![4000];
            let signal = Arc::new(signal);
            let stun = Arc::new(MockStunInfoProvider {
                prediction_server: Some(routes()[0]),
                second: Some(routes()[1]),
                ..Default::default()
            });
            let client = UdpSymToConePunchClient::new(rt.clone(), signal.clone(), stun);
            let array = UdpSocketArray::new_with_context(1, rt.clone(), rt.socket_context());
            array.start().await.unwrap();
            let sink = Admission::default();
            let socket = rt.sockets.lock().unwrap()[0].upgrade().unwrap();
            let target: SocketAddr = ([127, 0, 0, 1], 41323).into();
            let windows = vec![PortWindow {
                ip: Ipv4Addr::LOCALHOST,
                base: 4000,
                count: 16,
                incremental: true,
            }];
            {
                let run = client.punch_port_windows(
                    PeerAdmission { peer: 2, sink: &sink },
                    &array,
                    target,
                    windows,
                    1,
                    stamp,
                );
                let observe = async {
                    while signal.easy_requests.lock().await.is_empty() {
                        tokio::task::yield_now().await;
                    }
                    assert_eq!(socket.sent.lock().unwrap().len(), early);
                    while socket.sent.lock().unwrap().len() < 3 {
                        tokio::task::yield_now().await;
                    }
                    let packets = socket.sent.lock().unwrap();
                    assert_eq!(packets.len(), 3);
                    assert!(packets.iter().all(|p| p.1 == target && p.0 == packets[0].0));
                };
                tokio::select! {
                    _ = run => panic!("completed before first pass"),
                    result = tokio::time::timeout(Duration::from_secs(2), observe) => result.unwrap(),
                }
            }
            drop(socket);
            drop(array);
            assert_candidates_released(&rt).await;
        }
    }

    #[tokio::test]
    async fn d2_stale_generation_does_not_open_a_mapping() {
        let rt = Arc::new(MockRuntime::new());
        let signal = Arc::new(RecordingSignaling::new(0));
        let stun = Arc::new(MockStunInfoProvider {
            prediction_server: Some(routes()[0]),
            second: Some(routes()[1]),
            ..Default::default()
        });
        let client = UdpSymToConePunchClient::new(rt.clone(), signal.clone(), stun);
        let array = UdpSocketArray::new_with_context(1, rt.clone(), rt.socket_context());
        array.start().await.unwrap();
        let sink = Admission::default();
        let socket = rt.sockets.lock().unwrap()[0].upgrade().unwrap();
        let res = client.punch_port_windows(
            PeerAdmission { peer: 2, sink: &sink },
            &array,
            ([127, 0, 0, 1], 41323).into(),
            vec![PortWindow {
                ip: Ipv4Addr::LOCALHOST,
                base: 4000,
                count: 16,
                incremental: true,
            }],
            1,
            Some(41),
        ).await.unwrap();
        assert!(matches!(res, SymPunchResult::Pending(None)));
        assert!(signal.easy_requests.lock().await.is_empty());
        assert!(socket.sent.lock().unwrap().is_empty());
    }


    #[tokio::test]
    async fn accepted_regular_peer_outlives_stalled_control_without_random_retry() {
        let rt = Arc::new(MockRuntime::new());
        let mut signal = RecordingSignaling::new(42);
        signal.stalled_ports = vec![10000];
        let signal = Arc::new(signal);
        let client = UdpSymToConePunchClient::new(
            rt.clone(), signal.clone(), Arc::new(MockStunInfoProvider::default()),
        );
        client.set_try_direct_connect(false);
        let sink = Admission::default();
        let mut cursor = 17;
        let run = client.punch_and_admit(
            2, 0, &mut cursor, NatType::SymmetricEasyInc.into(), &sink,
        );
        let inject = async {
            while signal.easy_requests.lock().await.is_empty() {
                tokio::task::yield_now().await;
            }
            let socket = rt.sockets.lock().unwrap()[0].upgrade().unwrap();
            let (packet, target) = socket.sent.lock().unwrap()[0].clone();
            socket.incoming.lock().unwrap().push_back((packet, target));
            socket.incoming_notify.notify_one();
        };
        let (value, _) = tokio::time::timeout(Duration::from_secs(2), async {
            tokio::join!(run, inject)
        }).await.expect("admission must release the pending local RPC");
        assert!(matches!(value, Ok(SymPunchResult::Admitted)));
        assert_eq!(sink.attempts.load(Ordering::Relaxed), 1);
        assert_eq!(cursor, 17);
        assert!(signal.hard_requests.lock().await.is_empty());
        client.clear_udp_array().await;
        assert_candidates_released(&rt).await;
    }

    #[tokio::test]
    async fn ordinary_hits_wake_verification_without_resetting_the_send_tick() {
        let rt = Arc::new(MockRuntime::new());
        let arr = UdpSocketArray::new_with_context(3, rt.clone(), rt.socket_context());
        arr.start().await.unwrap();
        let sockets = rt.sockets.lock().unwrap().iter().map(|s| s.upgrade().unwrap()).collect::<Vec<_>>();
        let sink = Admission::default();
        let remote = SocketAddr::from(([127,0,0,1],41323));
        let tid = 743;
        arr.add_interest_tid(tid);
        let packet = new_hole_punch_packet(tid, HOLE_PUNCH_PACKET_BODY_LEN).into_bytes();
        let run = confirm_candidates(&rt, &arr, &packet, tid, remote, || true, Priming::Standard(None), PeerAdmission { peer:2, sink:&sink });
        let inject = async {
            while sockets[0].sent.lock().unwrap().is_empty() {
                tokio::task::yield_now().await;
            }
            sockets[0].incoming.lock().unwrap().push_back((packet.to_vec(),remote));
            sockets[0].incoming_notify.notify_one();
        };
        let (ret, _) = tokio::time::timeout(Duration::from_secs(2), async {
            tokio::join!(run, inject)
        }).await.unwrap();
        assert!(matches!(ret, Ok(SymPunchResult::Admitted)));
        // The idle remaining bindings must not have been polled for another burst.
        for s in &sockets[1..] {
            assert_eq!(s.sent.lock().unwrap().len(),3);
        }
        arr.remove_interest_tid(tid);
        drop(sockets);
        drop(arr);
        assert_candidates_released(&rt).await;
    }


    #[tokio::test]
    async fn early_candidate_does_not_wait_for_control_reply() {
        // The first RPC remains pending. The first candidate is rejected;
        // only the second is authorized to end the attempt.
        let rt = Arc::new(MockRuntime::new());
        let mut signaling = RecordingSignaling::new(0);
        signaling.stalled_ports = vec![12000];
        let signaling = Arc::new(signaling);
        let client = UdpSymToConePunchClient::new(
            rt.clone(),
            signaling.clone(),
            Arc::new(MockStunInfoProvider::default()),
        );
        let array = UdpSocketArray::new_with_context(2, rt.clone(), rt.socket_context());
        array.start().await.unwrap();
        let sockets = rt
            .sockets
            .lock()
            .unwrap()
            .iter()
            .map(|s| s.upgrade().unwrap())
            .collect::<Vec<_>>();
        let sink = Admission {
            reject: 1,
            ..Default::default()
        };
        let remote: SocketAddr = ([127, 0, 0, 1], 42000).into();
        let windows = [12000, 13000]
            .into_iter()
            .map(|base| PortWindow {
                ip: Ipv4Addr::LOCALHOST,
                base,
                count: 16,
                incremental: true,
            })
            .collect();
        let run = client.punch_port_windows(
            PeerAdmission {
                peer: 2,
                sink: &sink,
            },
            &array,
            remote,
            windows,
            1,
            None,
        );
        let inject = async {
            let tid = loop {
                if let Some(r) = signaling.easy_requests.lock().await.first() {
                    break r.transaction_id;
                }
                tokio::task::yield_now().await;
            };
            for (i, s) in sockets.iter().enumerate() {
                // Keep only one socket available for selection at a time.
                while sink.attempts.load(Ordering::Relaxed) < i {
                    tokio::task::yield_now().await;
                }
                s.incoming.lock().unwrap().push_back((
                    new_hole_punch_packet(tid, HOLE_PUNCH_PACKET_BODY_LEN)
                        .into_bytes()
                        .to_vec(),
                    remote,
                ));
                s.incoming_notify.notify_one();
            }
        };
        let (out, ()) = tokio::time::timeout(Duration::from_millis(800), async {
            tokio::join!(run, inject)
        })
        .await
        .expect("queued candidate waited for the stalled RPC");
        assert!(matches!(out.unwrap(), SymPunchResult::Admitted));
        assert_eq!(sink.attempts.load(Ordering::Relaxed), 2);
        assert_eq!(signaling.easy_requests.lock().await.len(), 1);
        for socket in &sockets {
            let data = socket.sent.lock().unwrap();
            assert_eq!(
                data.iter()
                    .filter(|(b, _)| crate::packet::hole_punch_packet_tid(
                        b,
                        HOLE_PUNCH_PACKET_BODY_LEN
                    )
                    .is_some())
                    .count(),
                1
            );
        }
        drop(sockets);
        drop(array);
        assert_candidates_released(&rt).await;
    }

    #[tokio::test]
    async fn cancellation_during_first_window_drops_its_observer_and_sender() {
        let rt = Arc::new(MockRuntime::new());
        let mut signaling = RecordingSignaling::new(0);
        signaling.stalled_ports = vec![12000];
        let signaling = Arc::new(signaling);
        let client = UdpSymToConePunchClient::new(
            rt.clone(),
            signaling.clone(),
            Arc::new(MockStunInfoProvider::default()),
        );
        let array = UdpSocketArray::new_with_context(1, rt.clone(), rt.socket_context());
        array.start().await.unwrap();
        let sink = Admission::default();
        let remote: SocketAddr = ([127, 0, 0, 1], 42000).into();
        let tid = {
            let windows = [12000, 13000]
                .into_iter()
                .map(|base| PortWindow {
                    ip: Ipv4Addr::LOCALHOST,
                    base,
                    count: 16,
                    incremental: true,
                })
                .collect();
            let run = client.punch_port_windows(
                PeerAdmission {
                    peer: 2,
                    sink: &sink,
                },
                &array,
                remote,
                windows,
                2,
                None,
            );
            tokio::pin!(run);
            tokio::time::timeout(Duration::from_secs(1), async {
                loop {
                    tokio::select! {
                        _=&mut run=>panic!("unexpected completion"),
                        _=tokio::task::yield_now()=>{}
                    }
                    if let Some(r) = signaling.easy_requests.lock().await.first() {
                        break r.transaction_id;
                    }
                }
            })
            .await
            .unwrap()
        };
        let socket = rt.sockets.lock().unwrap()[0].upgrade().unwrap();
        socket.incoming.lock().unwrap().push_back((
            new_hole_punch_packet(tid, HOLE_PUNCH_PACKET_BODY_LEN)
                .into_bytes()
                .to_vec(),
            remote,
        ));
        socket.incoming_notify.notify_one();
        tokio::time::timeout(Duration::from_secs(1), async {
            while !socket.incoming.lock().unwrap().is_empty() {
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap();
        assert!(array.all_receivers_pending());
        assert!(array.try_fetch_punched_socket(tid).is_none());
        assert_eq!(sink.attempts.load(Ordering::Relaxed), 0);
        assert_eq!(signaling.easy_requests.lock().await.len(), 1);
        drop(socket);
        drop(array);
        assert_candidates_released(&rt).await;
    }
}
