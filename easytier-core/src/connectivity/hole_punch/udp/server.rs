use std::{
    net::{Ipv4Addr, SocketAddr, SocketAddrV4},
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
    time::Duration,
};

use anyhow::Context;
use crossbeam_utils::atomic::AtomicCell;
use quanta::Instant;
use rand::{Rng, seq::SliceRandom as _};
use tokio::{
    sync::{Mutex, RwLock, RwLockReadGuard},
    task::JoinSet,
};
use tokio_util::task::AbortOnDropHandle;

use crate::{
    connectivity::{hole_punch::port_mapping::UdpPortMappingLease, stun::StunInfoProvider},
    packet::{HOLE_PUNCH_PACKET_BODY_LEN, new_hole_punch_packet},
    socket::{ListenerConnectionCounter, udp::VirtualUdpSocket},
};

use super::{
    MAX_PUBLIC_UDP_HOLE_PUNCH_LISTENERS, ReusableUdpPunchListener, SelectPunchListener,
    SelectPunchListenerResponse, SendPunchPacketBothEasySym, SendPunchPacketBothEasySymResponse,
    SendPunchPacketCone, SendPunchPacketEasySym, SendPunchPacketHardSym,
    SendPunchPacketHardSymResponse, UdpHolePunchInbound, UdpHolePunchRuntime,
    UdpHolePunchSignalError, UdpHolePunchTransportSink, UdpPunchListener, UdpSocketArray,
    UdpSymPunchLock, can_reuse_port_mapping_listener, can_reuse_public_listener,
    select_reusable_port_mapping_listener_idx, select_reusable_public_listener_idx,
    should_create_public_listener, should_retry_public_listener_selection,
};

const MAX_K1_FOR_RANDOM_HARD_SYM: u32 = 180;
// A predicted punch uses the same TID in two passes 200ms apart. One
// listener may retain at most one unspent registration, not a receive task.
const NEXT_WINDOW_GRACE: Duration = Duration::from_secs(1);

struct SymmetricSource {
    owner: crate::config::PeerId,
    tid: u32,
    updated: Instant,
    used: u8,
    // Scoped to the same owner, listener and transaction, with existing expiry.
    receipts: Vec<(Ipv4Addr, u16)>,
    observer: crate::socket::udp::UdpHolePunchObserver,
}

impl SymmetricSource {
    fn expire(slot: &mut Option<Self>) {
        if slot
            .as_ref()
            .is_some_and(|p| p.updated.elapsed() >= NEXT_WINDOW_GRACE)
        {
            *slot = None;
        }
    }
}

// Selection precedes local socket/STUN preparation. Match the listener's
// selection lifetime so abandoned preparations expire without per-RPC tasks.
const PREPARED_CONE_PUNCH_TIMEOUT: Duration = Duration::from_secs(30);

pub struct SelectedUdpPunchListener<S> {
    /// Kept for listener-selection side effects and tests; production callers
    /// only consume `mapped_addr`.
    #[allow(dead_code)]
    pub socket: Arc<S>,
    pub mapped_addr: SocketAddr,
}

pub struct UdpHolePunchServer<R, T>
where
    R: UdpHolePunchRuntime,
    T: UdpHolePunchTransportSink + 'static,
{
    sym_punch_lock: UdpSymPunchLock,
    common: Arc<UdpHolePunchServerCommon<R, T>>,
    both_easy_sym_server: UdpBothEasySymPunchServer<R, T>,
    shuffled_port_vec: Arc<Vec<u16>>,
    admission: RwLock<()>,
    stopping: AtomicBool,
}

impl<R, T> UdpHolePunchServer<R, T>
where
    R: UdpHolePunchRuntime,
    T: UdpHolePunchTransportSink + 'static,
{
    pub fn new(
        runtime: Arc<R>,
        stun: Arc<dyn StunInfoProvider>,
        transport_sink: Arc<T>,
        sym_punch_lock: UdpSymPunchLock,
    ) -> Self {
        let common = Arc::new(UdpHolePunchServerCommon::new(
            runtime.clone(),
            stun.clone(),
            transport_sink.clone(),
        ));
        let both_easy_sym_common =
            Arc::new(UdpHolePunchServerCommon::new(runtime, stun, transport_sink));
        let both_easy_sym_server = UdpBothEasySymPunchServer::new(both_easy_sym_common);
        let mut shuffled_port_vec: Vec<u16> = (1..=65535).collect();
        shuffled_port_vec.shuffle(&mut rand::thread_rng());

        Self {
            sym_punch_lock,
            common,
            both_easy_sym_server,
            shuffled_port_vec: Arc::new(shuffled_port_vec),
            admission: RwLock::new(()),
            stopping: AtomicBool::new(true),
        }
    }

    pub async fn start(&self) {
        let _admission = self.admission.write().await;
        if !self.stopping.load(Ordering::Acquire) {
            return;
        }
        self.stop_inner().await;
        self.common.start().await;
        self.both_easy_sym_server.common.start().await;
        self.stopping.store(false, Ordering::Release);
    }

    pub fn begin_stop(&self) {
        self.stopping.store(true, Ordering::Release);
    }

    pub async fn stop(&self) {
        self.begin_stop();
        let _admission = self.admission.write().await;
        self.stopping.store(true, Ordering::Release);
        self.stop_inner().await;
    }

    async fn stop_inner(&self) {
        self.both_easy_sym_server.stop().await;
        self.both_easy_sym_server.common.stop().await;
        self.common.stop().await;
    }

    async fn admit(&self) -> Result<RwLockReadGuard<'_, ()>, UdpHolePunchSignalError> {
        if self.stopping.load(Ordering::Acquire) {
            return Err(UdpHolePunchSignalError::Transport(
                "udp hole punch server is stopping".into(),
            ));
        }
        let guard = self.admission.read().await;
        if self.stopping.load(Ordering::Acquire) {
            return Err(UdpHolePunchSignalError::Transport(
                "udp hole punch server is stopping".into(),
            ));
        }
        Ok(guard)
    }

    fn busy_signal_error() -> UdpHolePunchSignalError {
        UdpHolePunchSignalError::RemoteRejected(super::runtime::SYM_PUNCH_BUSY.into())
    }

    fn anyhow_to_signal_error(error: anyhow::Error) -> UdpHolePunchSignalError {
        UdpHolePunchSignalError::RemoteRejected(error.to_string())
    }

    pub(super) async fn send_hard_for(
        &self,
        peer: Option<crate::config::PeerId>,
        request: SendPunchPacketHardSym,
    ) -> Result<SendPunchPacketHardSymResponse, UdpHolePunchSignalError> {
        let _admission = self.admit().await?;
        let _locked = self
            .sym_punch_lock
            .try_lock()
            .map_err(|_| Self::busy_signal_error())?;
        self.send_punch_packet_hard_sym_inner(peer, request)
            .await
            .map_err(Self::anyhow_to_signal_error)
    }

    pub(super) async fn send_easy_for(
        &self,
        peer: Option<crate::config::PeerId>,
        request: SendPunchPacketEasySym,
    ) -> Result<(), UdpHolePunchSignalError> {
        let _admission = self.admit().await?;
        let _locked = self
            .sym_punch_lock
            .try_lock()
            .map_err(|_| Self::busy_signal_error())?;
        self.send_punch_packet_easy_sym_inner(peer, request)
            .await
            .map_err(Self::anyhow_to_signal_error)
    }

    // No extra listener or background receiver. The untrusted observed source
    // can replace a redundant datagram per observation; it cannot establish a session.
    pub(super) fn pool_allowed(&self, peer: Option<crate::config::PeerId>) -> bool {
        self.reply_allowed(peer) && peer.is_some_and(|p| self.common.runtime.enhanced_punch(p))
    }

    fn reply_allowed(&self, peer: Option<crate::config::PeerId>) -> bool {
        peer.is_some_and(|id| {
            !self.stopping.load(Ordering::Acquire)
                && self.common.runtime.paired_allowed(id)
                && !self.common.runtime.paired_connected(id)
        })
    }

    async fn symmetric_listener(
        &self,
        peer: Option<crate::config::PeerId>,
        mapped: SocketAddr,
        tid: u32,
    ) -> anyhow::Result<(
        Arc<UdpPunchListenerRecord<R::Socket>>,
        Option<SymmetricSource>,
    )> {
        let listeners = self.common.listeners.lock().await;
        let listener = listeners
            .iter()
            .find(|l| l.mapped_addr == mapped && l.running.load())
            .cloned()
            .ok_or_else(|| anyhow::anyhow!("symmetric request failed to find listener"))?;
        let Some(owner) = peer.filter(|_| self.reply_allowed(peer)) else {
            return Ok((listener, None));
        };
        let source = {
            let mut paused = listener.next_window.lock().unwrap();
            SymmetricSource::expire(&mut paused);
            if paused
                .as_ref()
                .is_some_and(|p| p.owner == owner && p.tid == tid)
            {
                paused.take()
            } else {
                listener
                    .hole_punch_observers
                    .observe_fresh(tid)
                    .ok()
                    .map(|observer| SymmetricSource {
                        owner,
                        tid,
                        used: 0,
                        receipts: Vec::new(),
                        updated: Instant::now(),
                        observer,
                    })
            }
        };
        Ok((listener, source))
    }

    fn next_reply(&self, tracker: &mut Option<SymmetricSource>) -> Option<SocketAddr> {
        let state = tracker.as_mut()?;
        let (source, count) = state.observer.source_evidence()?;
        if state.used >= count {
            return None;
        }
        if !returnable(source) || !self.reply_allowed(Some(state.owner)) {
            tracker.take();
            return None;
        }
        state.used += 1;
        if state.used == 2 {
            tracker.take();
        }
        Some(source)
    }

    async fn send_punch_packet_easy_sym_inner(
        &self,
        peer: Option<crate::config::PeerId>,
        request: SendPunchPacketEasySym,
    ) -> anyhow::Result<()> {
        tracing::info!("send_punch_packet_easy_sym start");

        let (listener, mut reply) = self
            .symmetric_listener(peer, request.listener_mapped_addr, request.transaction_id)
            .await?;

        let epoch = listener.retry_epoch.load();
        listener.retry_band.lock().unwrap().take();
        if request.public_ips.is_empty() {
            tracing::warn!("send_punch_packet_easy_sym got zero len public ip");
            anyhow::bail!("send_punch_packet_easy_sym got zero len public ip");
        }

        let base_port_num = request.base_port_num;
        anyhow::ensure!(
            (1..=u16::MAX as u32).contains(&base_port_num),
            "send_punch_packet_easy_sym invalid base port"
        );
        let max_port_num = request.max_port_num.max(1);
        let port_start = if request.is_incremental {
            base_port_num.saturating_add(1)
        } else {
            base_port_num.saturating_sub(max_port_num).max(1)
        };
        let port_end = if request.is_incremental {
            base_port_num
                .saturating_add(max_port_num)
                .min(u16::MAX as u32)
        } else {
            base_port_num.saturating_sub(1)
        };

        if port_end < port_start {
            anyhow::bail!("send_punch_packet_easy_sym invalid port range");
        }

        let eligible = request.public_ips.len() == 1
            && request.max_port_num == 16
            && port_start >= 1024
            && port_end - port_start == 15
            && self.pool_allowed(peer);
        let key = (request.public_ips[0], port_start as u16);
        let repeated = eligible && reply.as_ref().is_some_and(|r| r.receipts.contains(&key));
        let pool = request
            .kdu_pool_start_v1
            .filter(|start| repeated && (1024..=65520).contains(start) && *start != port_start);
        let ports = (port_start..=port_end)
            .map(|port| port as u16)
            .collect::<Vec<_>>();
        tracing::debug!(
            ?ports,
            public_ips = ?request.public_ips,
            "send_punch_packet_easy_sym send to ports"
        );

        for _ in 0..2 {
            send_symmetric_hole_punch_packet(
                &ports,
                listener.punch_socket(),
                request.transaction_id,
                &request.public_ips,
                SymmetricPass::Window {
                    enhanced: self.reply_allowed(peer),
                },
                &mut |index, _| {
                    self.next_reply(&mut reply).or_else(|| {
                        let start = pool?;
                        self.pool_allowed(peer).then(|| {
                            SocketAddr::V4(SocketAddrV4::new(
                                request.public_ips[0],
                                (start + index as u32) as u16,
                            ))
                        })
                    })
                },
            )
            .await
            .with_context(|| "failed to send symmetric hole punch packet")?;
        }
        // Only successful, short window RPCs can leave a registration.
        // Errors, cancellation and long random punches drop their observer.
        if let Some(mut entry) = reply
            && entry.used == 0
            && self.reply_allowed(peer)
            && listener.running.load()
        {
            if repeated {
                entry.receipts.retain(|v| *v != key);
            } else if eligible && entry.receipts.len() < 7 && request.kdu_pool_start_v1.is_none() {
                entry.receipts.push(key);
            }
            if let Some(start) = pool.and_then(|s| u16::try_from(s).ok())
                && request.is_incremental
                && entry.receipts.is_empty()
                && self.pool_allowed(peer)
            {
                let mut pending = listener.retry_band.lock().unwrap();
                if epoch == listener.retry_epoch.load() {
                    *pending = RetryBand::new(entry.owner, entry.tid, key.0, start, key.1);
                }
            }
            entry.updated = Instant::now();
            *listener.next_window.lock().unwrap() = Some(entry);
        }

        Ok(())
    }

    async fn send_punch_packet_hard_sym_inner(
        &self,
        peer: Option<crate::config::PeerId>,
        request: SendPunchPacketHardSym,
    ) -> anyhow::Result<SendPunchPacketHardSymResponse> {
        tracing::info!("try_punch_symmetric start");

        let (listener, mut reply) = self
            .symmetric_listener(peer, request.listener_mapped_addr, request.transaction_id)
            .await?;

        // One-shot: a mismatched or cancelled fallback also consumes it.
        let epoch = listener.retry_epoch.load();
        let band = listener.retry_band.lock().unwrap().take();
        let band = band
            .filter(|b| b.eligible(peer, &request) && reply.is_some() && self.pool_allowed(peer));
        if request.public_ips.is_empty() {
            tracing::warn!("try_punch_symmetric got zero len public ip");
            anyhow::bail!("try_punch_symmetric got zero len public ip");
        }

        let last_port_index = request.port_index as usize;
        let round = request.round.max(1);
        let mut max_k2: u32 = rand::thread_rng().gen_range(600..800);
        if round > 2 {
            max_k2 = (max_k2 * 2 / round).max(MAX_K1_FOR_RANDOM_HARD_SYM);
        }

        let mut next_port_index = 0;
        for pass in 0..2 {
            next_port_index = send_symmetric_hole_punch_packet(
                &self.shuffled_port_vec,
                listener.punch_socket(),
                request.transaction_id,
                &request.public_ips,
                SymmetricPass::Random {
                    offset: last_port_index,
                    count: max_k2 as usize,
                },
                &mut |index, ip| {
                    // Preserve pass one, every random destination and cursor,
                    // and all observed replies. Only the third duplicate in
                    // pass two may be reassigned, for at most 16 positions.
                    self.next_reply(&mut reply).or_else(|| {
                        let b = band.as_ref()?;
                        if pass != 1
                            || reply.is_none()
                            || !listener.running.load()
                            || listener.retry_epoch.load() != epoch
                        {
                            return None;
                        }
                        let addr = b.slot(ip, index.checked_sub(last_port_index)?)?;
                        self.pool_allowed(peer).then_some(addr)
                    })
                },
            )
            .await
            .with_context(|| "failed to send symmetric hole punch packet randomly")?;
        }

        Ok(SendPunchPacketHardSymResponse {
            next_port_index: next_port_index as u32,
        })
    }
}

#[async_trait::async_trait]
impl<R, T> UdpHolePunchInbound for UdpHolePunchServer<R, T>
where
    R: UdpHolePunchRuntime,
    T: UdpHolePunchTransportSink + 'static,
{
    async fn select_punch_listener(
        &self,
        request: SelectPunchListener,
    ) -> Result<SelectPunchListenerResponse, UdpHolePunchSignalError> {
        let _admission = self.admit().await?;
        let selected = self
            .common
            .select_listener(request.force_new, request.prefer_port_mapping)
            .await
            .ok_or_else(|| {
                UdpHolePunchSignalError::RemoteRejected("no listener available".into())
            })?;

        if let Some(transaction_id) = request.transaction_id {
            self.common
                .prepare_hole_punch(&selected.mapped_addr, transaction_id)
                .await
                .map_err(Self::anyhow_to_signal_error)?;
        }

        Ok(SelectPunchListenerResponse {
            kdu_pool_v1: None,
            listener_mapped_addr: selected.mapped_addr,
            transaction_id: request.transaction_id,
        })
    }

    async fn send_punch_packet_cone(
        &self,
        request: SendPunchPacketCone,
    ) -> Result<(), UdpHolePunchSignalError> {
        let _admission = self.admit().await?;
        let (listener, observer) = self
            .common
            .observe_hole_punch(&request.listener_mapped_addr, request.transaction_id)
            .await
            .map_err(Self::anyhow_to_signal_error)?;
        send_cone_hole_punch_packets(listener, &request, observer)
            .await
            .map_err(Self::anyhow_to_signal_error)
    }

    async fn send_punch_packet_hard_sym(
        &self,
        request: SendPunchPacketHardSym,
    ) -> Result<SendPunchPacketHardSymResponse, UdpHolePunchSignalError> {
        self.send_hard_for(None, request).await
    }

    async fn send_punch_packet_easy_sym(
        &self,
        request: SendPunchPacketEasySym,
    ) -> Result<(), UdpHolePunchSignalError> {
        self.send_easy_for(None, request).await
    }

    async fn send_punch_packet_both_easy_sym(
        &self,
        request: SendPunchPacketBothEasySym,
    ) -> Result<SendPunchPacketBothEasySymResponse, UdpHolePunchSignalError> {
        let _admission = self.admit().await?;
        let _locked = self
            .sym_punch_lock
            .try_lock()
            .map_err(|_| Self::busy_signal_error())?;
        self.both_easy_sym_server
            .send_punch_packet_both_easy_sym(request)
            .await
            .map_err(Self::anyhow_to_signal_error)
    }
}

type UdpPunchListenerRecords<S> = Arc<Mutex<Vec<Arc<UdpPunchListenerRecord<S>>>>>;

pub struct UdpHolePunchServerCommon<R, T>
where
    R: UdpHolePunchRuntime,
    T: UdpHolePunchTransportSink + 'static,
{
    runtime: Arc<R>,
    stun: Arc<dyn StunInfoProvider>,
    transport_sink: Arc<T>,
    listeners: UdpPunchListenerRecords<R::Socket>,
    pending: UdpPunchListenerRecords<R::Socket>,
    retiring: UdpPunchListenerRecords<R::Socket>,
    cleanup_task: Mutex<Option<AbortOnDropHandle<()>>>,
}

impl<R, T> UdpHolePunchServerCommon<R, T>
where
    R: UdpHolePunchRuntime,
    T: UdpHolePunchTransportSink + 'static,
{
    pub fn new(runtime: Arc<R>, stun: Arc<dyn StunInfoProvider>, transport_sink: Arc<T>) -> Self {
        let listeners = Arc::new(Mutex::new(Vec::new()));

        Self {
            runtime,
            stun,
            transport_sink,
            listeners,
            pending: Arc::new(Mutex::new(Vec::new())),
            retiring: Arc::new(Mutex::new(Vec::new())),
            cleanup_task: Mutex::new(None),
        }
    }

    pub async fn start(&self) {
        let mut task_slot = self.cleanup_task.lock().await;
        if task_slot.as_ref().is_some_and(|task| !task.is_finished()) {
            return;
        }
        let listeners = self.listeners.clone();
        let retiring = self.retiring.clone();
        task_slot.replace(AbortOnDropHandle::new(tokio::spawn(async move {
            loop {
                crate::foundation::time::sleep(Duration::from_secs(5)).await;
                {
                    let mut retiring = retiring.lock().await;
                    let mut listeners = listeners.lock().await;
                    let mut index = 0;
                    while index < listeners.len() {
                        let listener = &listeners[index];
                        listener.hole_punch_observers.expire_prepared();
                        SymmetricSource::expire(&mut listener.next_window.lock().unwrap());
                        listener.retry_band.lock().unwrap().take_if(|b| !b.fresh());
                        let active = listener.last_active_time.load().elapsed().as_secs() < 40
                            || listener.last_select_time.load().elapsed().as_secs() < 30;
                        if active {
                            index += 1;
                        } else {
                            retiring.push(listeners.remove(index));
                        }
                    }
                }
                drain_retiring_listeners(retiring.as_ref()).await;
            }
        })));
    }

    pub async fn stop(&self) {
        let mut cleanup_task = self.cleanup_task.lock().await;
        if let Some(cleanup_task) = cleanup_task.as_mut() {
            cleanup_task.abort();
            let _ = cleanup_task.await;
        }
        cleanup_task.take();
        drop(cleanup_task);

        {
            let mut pending = self.pending.lock().await;
            let mut retiring = self.retiring.lock().await;
            let mut listeners = self.listeners.lock().await;
            retiring.extend(std::mem::take(&mut *pending));
            retiring.extend(std::mem::take(&mut *listeners));
        }
        drain_retiring_listeners(self.retiring.as_ref()).await;
    }

    pub async fn add_listener(&self, listener: UdpPunchListener<R::Socket>) {
        let mut listeners = self.listeners.lock().await;
        listeners.push(Arc::new(UdpPunchListenerRecord::new(
            listener,
            self.transport_sink.clone(),
        )));
    }

    async fn track_pending_listener(
        &self,
        listener: UdpPunchListener<R::Socket>,
    ) -> Arc<UdpPunchListenerRecord<R::Socket>> {
        let mut pending = self.pending.lock().await;
        let listener = Arc::new(UdpPunchListenerRecord::new(
            listener,
            self.transport_sink.clone(),
        ));
        pending.push(listener.clone());
        listener
    }

    async fn promote_pending_listener(&self, listener: Arc<UdpPunchListenerRecord<R::Socket>>) {
        let mut pending = self.pending.lock().await;
        let mut listeners = self.listeners.lock().await;
        if let Some(index) = pending
            .iter()
            .position(|candidate| Arc::ptr_eq(candidate, &listener))
        {
            pending.remove(index);
            listeners.push(listener);
        }
    }

    async fn retire_pending_listener(&self, listener: Arc<UdpPunchListenerRecord<R::Socket>>) {
        let mut pending = self.pending.lock().await;
        let mut retiring = self.retiring.lock().await;
        if let Some(index) = pending
            .iter()
            .position(|candidate| Arc::ptr_eq(candidate, &listener))
        {
            retiring.push(pending.remove(index));
        }
    }

    #[cfg(test)]
    pub async fn find_listener(&self, addr: &SocketAddr) -> Option<Arc<R::Socket>> {
        let listeners = self.listeners.lock().await;

        let listener = listeners
            .iter()
            .find(|listener| listener.mapped_addr == *addr && listener.running.load())?;

        Some(listener.get_socket())
    }

    async fn prepare_hole_punch(
        &self,
        addr: &SocketAddr,
        transaction_id: u32,
    ) -> anyhow::Result<()> {
        let listeners = self.listeners.lock().await;
        let listener = listeners
            .iter()
            .find(|listener| listener.mapped_addr == *addr && listener.running.load())
            .ok_or_else(|| anyhow::anyhow!("failed to find hole-punch listener"))?;
        listener
            .hole_punch_observers
            .prepare(transaction_id, PREPARED_CONE_PUNCH_TIMEOUT)?;
        Ok(())
    }

    async fn observe_hole_punch(
        &self,
        addr: &SocketAddr,
        transaction_id: u32,
    ) -> anyhow::Result<(Arc<R::Socket>, crate::socket::udp::UdpHolePunchObserver)> {
        let listeners = self.listeners.lock().await;
        let listener = listeners
            .iter()
            .find(|listener| listener.mapped_addr == *addr && listener.running.load())
            .ok_or_else(|| anyhow::anyhow!("send_punch_packet_for_cone failed to find listener"))?;
        let observer = listener.hole_punch_observers.observe(transaction_id)?;
        Ok((listener.get_socket(), observer))
    }

    pub async fn select_listener(
        &self,
        force_new_listener: bool,
        prefer_port_mapping: bool,
    ) -> Option<SelectedUdpPunchListener<R::Socket>> {
        let mut force_new_listener = force_new_listener;

        loop {
            let (listener_count, has_reusable_listener, has_port_mapping_listener) = {
                let listeners = self.listeners.lock().await;
                let states = listener_reuse_states(listeners.as_slice());
                (
                    states.len(),
                    states.iter().any(can_reuse_public_listener),
                    states.iter().any(can_reuse_port_mapping_listener),
                )
            };
            let should_create = should_create_public_listener(
                listener_count,
                has_reusable_listener,
                has_port_mapping_listener,
                force_new_listener,
                prefer_port_mapping,
            );

            if should_create {
                tracing::warn!(
                    max_listeners = MAX_PUBLIC_UDP_HOLE_PUNCH_LISTENERS,
                    "creating udp hole punching listener"
                );
                match self.runtime.create_listener(prefer_port_mapping).await {
                    Ok(listener) => self.add_listener(listener).await,
                    Err(err) => {
                        tracing::warn!(?err, "failed to create udp hole punching listener");
                    }
                }
            }

            let mut listeners = self.listeners.lock().await;
            let listener_count = listeners.len();
            let states = listener_reuse_states(listeners.as_slice());
            let listener_idx = if prefer_port_mapping {
                select_reusable_port_mapping_listener_idx(&states)
                    .or_else(|| {
                        if should_create && states.last().is_some_and(can_reuse_public_listener) {
                            Some(states.len() - 1)
                        } else {
                            None
                        }
                    })
                    .or_else(|| select_reusable_public_listener_idx(&states))
            } else if should_create {
                listeners.len().checked_sub(1)
            } else {
                select_reusable_public_listener_idx(&states)
            };

            let Some(listener_idx) = listener_idx else {
                tracing::warn!(
                    ?force_new_listener,
                    ?prefer_port_mapping,
                    listener_count,
                    max_listeners = MAX_PUBLIC_UDP_HOLE_PUNCH_LISTENERS,
                    "no available udp hole punching listener with mapped address"
                );
                if should_retry_public_listener_selection(
                    force_new_listener,
                    listener_count,
                    prefer_port_mapping,
                    has_port_mapping_listener,
                ) {
                    force_new_listener = true;
                    continue;
                }
                return None;
            };

            let listener = &mut listeners[listener_idx];
            if !can_reuse_public_listener(&listener.reuse_state()) {
                tracing::warn!(
                    ?force_new_listener,
                    ?prefer_port_mapping,
                    listener_count,
                    max_listeners = MAX_PUBLIC_UDP_HOLE_PUNCH_LISTENERS,
                    "selected udp hole punching listener is not reusable"
                );
                return None;
            }

            return Some(SelectedUdpPunchListener {
                socket: listener.get_socket(),
                mapped_addr: listener.mapped_addr,
            });
        }
    }
}

// A successfully negotiated lower pool may have advanced again by the
// time the peer binds its larger fallback array. No observer, socket,
// identity proof or received packet is transferred across transactions.
#[derive(Clone, Copy)]
struct RetryBand {
    owner: crate::config::PeerId,
    tid: u32,
    ip: Ipv4Addr,
    low: u16,
    at: Instant,
}

impl RetryBand {
    fn new(
        owner: crate::config::PeerId,
        tid: u32,
        ip: Ipv4Addr,
        low: u16,
        high: u16,
    ) -> Option<Self> {
        // Restrict the sparse samples to the gap between the two windows.
        (low >= 1024 && high.saturating_sub(low) >= 144).then(|| Self {
            owner,
            tid,
            ip,
            low,
            at: Instant::now(),
        })
    }

    fn eligible(&self, peer: Option<crate::config::PeerId>, req: &SendPunchPacketHardSym) -> bool {
        Some(self.owner) == peer
            && req.transaction_id != self.tid
            && req.public_ips.len() == 2
            && req.public_ips[0] != req.public_ips[1]
            && req.public_ips.contains(&self.ip)
            && self.fresh()
    }

    fn fresh(&self) -> bool {
        self.at.elapsed() < Duration::from_secs(3)
    }

    fn slot(&self, ip: Ipv4Addr, offset: usize) -> Option<SocketAddr> {
        if ip != self.ip || offset >= 16 || !self.fresh() {
            return None;
        }
        // One point per eight positions, with a stagger so both parities
        // and all residues modulo 4, 8 and 16 get equal representation.
        let i = offset as u16;
        let port = self.low.checked_add(16 + 8 * i + i / 2)?;
        Some(SocketAddr::V4(SocketAddrV4::new(ip, port)))
    }
}

struct UdpPunchListenerRecord<S> {
    // A new listener selection invalidates both an armed band and work
    // suspended in an earlier RPC. No socket lock is held across an await.
    retry_epoch: AtomicCell<u64>,
    retry_band: std::sync::Mutex<Option<RetryBand>>,
    socket: Arc<S>,
    hole_punch_observers: crate::socket::udp::UdpHolePunchObserverRegistry,
    next_window: std::sync::Mutex<Option<SymmetricSource>>,
    tasks: Mutex<JoinSet<()>>,
    connection_tasks: Arc<Mutex<JoinSet<()>>>,
    running: Arc<AtomicCell<bool>>,
    mapped_addr: SocketAddr,
    has_port_mapping_lease: bool,
    _port_mapping_lease: Option<Box<dyn UdpPortMappingLease>>,
    conn_counter: Arc<dyn ListenerConnectionCounter>,

    _listen_time: Instant,
    last_select_time: AtomicCell<Instant>,
    last_active_time: Arc<AtomicCell<Instant>>,
}

impl<S> UdpPunchListenerRecord<S>
where
    S: VirtualUdpSocket + 'static,
{
    fn new<T>(listener: UdpPunchListener<S>, transport_sink: Arc<T>) -> Self
    where
        T: UdpHolePunchTransportSink + 'static,
    {
        let UdpPunchListener {
            socket,
            hole_punch_observers,
            mapped_addr,
            conn_counter,
            mut acceptor,
            port_mapping_lease,
        } = listener;

        let running = Arc::new(AtomicCell::new(true));
        let running_clone = running.clone();
        let mut tasks = JoinSet::new();
        let connection_tasks = Arc::new(Mutex::new(JoinSet::new()));
        let accept_connection_tasks = connection_tasks.clone();

        tasks.spawn(async move {
            while let Ok(socket) = acceptor.accept().await {
                tracing::warn!(?socket, "udp hole punching listener got peer connection");
                let (connected, requested_url) = socket.into_connected();
                let transport_sink = transport_sink.clone();
                let mut connection_tasks = accept_connection_tasks.lock().await;
                while connection_tasks.try_join_next().is_some() {}
                connection_tasks.spawn(async move {
                    if let Err(err) = transport_sink
                        .add_server_transport(connected, requested_url)
                        .await
                    {
                        tracing::error!(
                            ?err,
                            "failed to upgrade or add server UDP hole-punch transport"
                        );
                    }
                });
            }

            running_clone.store(false);
        });

        let last_active_time = Arc::new(AtomicCell::new(Instant::now()));
        let conn_counter_clone = conn_counter.clone();
        let last_active_time_clone = last_active_time.clone();
        tasks.spawn(async move {
            loop {
                crate::foundation::time::sleep(Duration::from_secs(5)).await;
                if conn_counter_clone.get().unwrap_or(0) != 0 {
                    last_active_time_clone.store(Instant::now());
                }
            }
        });

        tracing::warn!(?mapped_addr, "udp hole punching listener started");

        Self {
            socket,
            hole_punch_observers,
            retry_epoch: Default::default(),
            retry_band: Default::default(),
            next_window: Default::default(),
            tasks: Mutex::new(tasks),
            connection_tasks,
            running,
            mapped_addr,
            has_port_mapping_lease: port_mapping_lease.is_some(),
            _port_mapping_lease: port_mapping_lease,
            conn_counter,

            _listen_time: Instant::now(),
            last_select_time: AtomicCell::new(Instant::now()),
            last_active_time,
        }
    }

    fn get_socket(&self) -> Arc<S> {
        self.invalidate_retry_band();
        self.punch_socket()
    }

    fn invalidate_retry_band(&self) {
        let mut pending = self.retry_band.lock().unwrap();
        self.retry_epoch.fetch_add(1);
        *pending = None;
    }

    fn punch_socket(&self) -> Arc<S> {
        self.last_select_time.store(Instant::now());
        self.socket.clone()
    }

    fn conn_count(&self) -> usize {
        self.conn_counter.get().unwrap_or(0) as usize
    }

    fn reuse_state(&self) -> ReusableUdpPunchListener {
        ReusableUdpPunchListener {
            running: self.running.load(),
            mapped_addr: self.mapped_addr,
            has_port_mapping_lease: self.has_port_mapping_lease,
            last_active_time: self.last_active_time.load(),
        }
    }

    async fn stop(&self) {
        self.invalidate_retry_band();
        self.next_window.lock().unwrap().take();
        let mut tasks = self.tasks.lock().await;
        tasks.abort_all();
        while tasks.join_next().await.is_some() {}
        drop(tasks);

        let mut connection_tasks = self.connection_tasks.lock().await;
        connection_tasks.abort_all();
        while connection_tasks.join_next().await.is_some() {}
        self.running.store(false);
    }
}

async fn drain_retiring_listeners<S>(retiring: &Mutex<Vec<Arc<UdpPunchListenerRecord<S>>>>)
where
    S: VirtualUdpSocket + 'static,
{
    loop {
        let listener = retiring.lock().await.first().cloned();
        let Some(listener) = listener else {
            return;
        };
        listener.stop().await;
        let mut retiring = retiring.lock().await;
        if let Some(index) = retiring
            .iter()
            .position(|candidate| Arc::ptr_eq(candidate, &listener))
        {
            retiring.remove(index);
        }
    }
}

fn listener_reuse_states<S>(
    listeners: &[Arc<UdpPunchListenerRecord<S>>],
) -> Vec<ReusableUdpPunchListener>
where
    S: VirtualUdpSocket + 'static,
{
    listeners
        .iter()
        .map(|listener| listener.reuse_state())
        .collect()
}

pub async fn send_cone_hole_punch_packets<S>(
    udp: Arc<S>,
    request: &SendPunchPacketCone,
    mut observer: crate::socket::udp::UdpHolePunchObserver,
) -> anyhow::Result<()>
where
    S: VirtualUdpSocket + 'static,
{
    let dest_ip = request.dest_addr.ip();
    if dest_ip.is_unspecified() || dest_ip.is_multicast() {
        anyhow::bail!(
            "send_punch_packet_for_cone dest_ip is malformed: {:?}",
            request
        );
    }

    let udp = udp.as_ref();
    let send_batch = |dest_addr| async move {
        for _ in 0..request.packet_count_per_batch {
            let udp_packet =
                new_hole_punch_packet(request.transaction_id, HOLE_PUNCH_PACKET_BODY_LEN);
            if let Err(err) = udp.send_to(&udp_packet.into_bytes(), dest_addr).await {
                tracing::error!(
                    ?err,
                    ?dest_addr,
                    "failed to send hole punch packet to dest addr"
                );
            }
        }
    };
    let mut observed_addr = observer.source_addr();
    for _ in 0..request.packet_batch_count {
        tracing::info!(?request, "sending hole punching packet");

        send_batch(request.dest_addr).await;
        if let Some(addr) = observed_addr.filter(|addr| *addr != request.dest_addr) {
            send_batch(addr).await;
        }
        let interval = crate::foundation::time::sleep(Duration::from_millis(
            request.packet_interval_ms as u64,
        ));
        tokio::pin!(interval);
        if observed_addr.is_none() {
            tokio::select! {
                _ = &mut interval => {}
                addr = observer.wait_for_source_addr() => {
                    let addr = addr?;
                    observed_addr = Some(addr);
                    if addr != request.dest_addr {
                        send_batch(addr).await;
                    }
                    interval.await;
                }
            }
        } else {
            interval.await;
        }
    }

    Ok(())
}

// A raw packet can be spoofed. Never redirect to special-use addresses,
// privileged ports, or anything except the fresh IPv4 source on this socket.
fn returnable(source: SocketAddr) -> bool {
    let SocketAddr::V4(v4) = source else {
        return false;
    };
    let ip = v4.ip();
    let [a, b, c, _] = ip.octets();
    v4.port() >= 1024
        && (1..224).contains(&a)
        && !ip.is_private()
        && !ip.is_loopback()
        && !ip.is_link_local()
        && !ip.is_documentation()
        && !matches!(
            (a, b, c),
            (100, 64..=127, _) | (198, 18..=19, _) | (192, 0, 0) | (192, 88, 99)
        )
}

#[derive(Clone, Copy, Debug)]
enum SymmetricPass {
    Window { enhanced: bool },
    Random { offset: usize, count: usize },
}

#[tracing::instrument(err, ret(level = tracing::Level::DEBUG), skip(ports, udp, reply))]
async fn send_symmetric_hole_punch_packet<S>(
    ports: &[u16],
    udp: Arc<S>,
    transaction_id: u32,
    public_ips: &[Ipv4Addr],
    pass: SymmetricPass,
    reply: &mut (impl FnMut(usize, Ipv4Addr) -> Option<SocketAddr> + Send),
) -> anyhow::Result<usize>
where
    S: VirtualUdpSocket + 'static,
{
    tracing::debug!("sending hard symmetric hole punching packet");
    let mut sent_packets = 0;
    let (mut cur_port_idx, max_packets, compensate) = match pass {
        SymmetricPass::Random { offset, count } => (offset, count, false),
        SymmetricPass::Window { enhanced } => (
            0,
            ports.len(),
            enhanced && ports.len() <= 16 && public_ips.len() == 1,
        ),
    };
    let mut group = Instant::now();
    while sent_packets < max_packets {
        let port = ports[cur_port_idx % ports.len()];
        for pub_ip in public_ips {
            let addr = SocketAddr::V4(SocketAddrV4::new(*pub_ip, port));
            for copy in 0..3 {
                let packet =
                    new_hole_punch_packet(transaction_id, HOLE_PUNCH_PACKET_BODY_LEN).into_bytes();
                if copy == 2
                    && let Some(source) = reply(cur_port_idx, *pub_ip).filter(|s| *s != addr)
                {
                    // The credit is consumed even on error. A failed refinement
                    // must not reject the original request or add another retry.
                    let sent = udp.send_to(&packet, source).await.is_ok();
                    tracing::debug!(sent, "UDP symmetric directed reply");
                } else {
                    udp.send_to(&packet, addr).await?;
                }
            }
            sent_packets += 1;
        }
        cur_port_idx = cur_port_idx.wrapping_add(1);
        // A 1ms wait may wake much later on a coarse host timer. Charge that
        // delay against just four positions. Never accumulate a whole-window
        // burst, and retain the original cadence on the random path.
        if compensate {
            let tick = ((cur_port_idx - 1) % 4 + 1) as u64;
            let delay = Duration::from_millis(tick).saturating_sub(group.elapsed());
            if delay.is_zero() {
                tokio::task::yield_now().await;
            } else {
                crate::foundation::time::sleep(delay).await;
            }
            if tick == 4 {
                group = Instant::now();
            }
        } else {
            crate::foundation::time::sleep(Duration::from_millis(1)).await;
        }
    }
    Ok(cur_port_idx % ports.len())
}

pub struct UdpBothEasySymPunchServer<R, T>
where
    R: UdpHolePunchRuntime,
    T: UdpHolePunchTransportSink + 'static,
{
    common: Arc<UdpHolePunchServerCommon<R, T>>,
    task: Mutex<Option<AbortOnDropHandle<()>>>,
}

impl<R, T> UdpBothEasySymPunchServer<R, T>
where
    R: UdpHolePunchRuntime,
    T: UdpHolePunchTransportSink + 'static,
{
    pub fn new(common: Arc<UdpHolePunchServerCommon<R, T>>) -> Self {
        Self {
            common,
            task: Mutex::new(None),
        }
    }

    pub async fn stop(&self) {
        let mut task = self.task.lock().await;
        if let Some(task) = task.as_mut() {
            task.abort();
            let _ = task.await;
        }
        task.take();
    }

    #[tracing::instrument(skip(self), ret, err)]
    pub async fn send_punch_packet_both_easy_sym(
        &self,
        request: SendPunchPacketBothEasySym,
    ) -> anyhow::Result<SendPunchPacketBothEasySymResponse> {
        tracing::info!("send_punch_packet_both_easy_sym start");
        #[cfg(test)] // CDE-LAB
        let permit = super::lab::CALLER.try_with(Clone::clone).ok();
        #[cfg(test)] // CDE-LAB
        if let Some(p) = &permit {
            anyhow::ensure!(
                p.enabled(self.common.runtime.as_ref()),
                "inactive trial caller"
            );
        }
        let busy_resp = Ok(SendPunchPacketBothEasySymResponse {
            interleaved_port: None,
            is_busy: true,
            base_mapped_addr: None,
        });
        let Ok(mut locked_task) = self.task.try_lock() else {
            return busy_resp;
        };
        if locked_task.is_some() && !locked_task.as_ref().unwrap().is_finished() {
            return busy_resp;
        }

        let paired = if let Some(peer) = request.paired_peer {
            let route = self
                .common
                .runtime
                .paired_route(peer)
                .await
                .context("paired UDP requires a current, mutually enabled route")?;
            anyhow::ensure!(
                route.accepts(
                    request.public_ip,
                    request.dst_port_num,
                    request.udp_socket_count,
                    request.wait_time_ms
                ),
                "paired UDP caller, destination or budget mismatch"
            );
            Some(route)
        } else {
            None
        };
        let (cur_mapped_addr, interleaved_port) = if let Some(route) = paired
            && route.kind == super::paired::Kind::Interleaved
        {
            // Leave room for the reply in the original two-second RPC.
            let super::paired::Measurement::Target(anchor, choice) =
                super::paired::measured_target(
                    &self.common.runtime,
                    self.common.stun.as_ref(),
                    route,
                    Duration::from_millis(1500),
                )
                .await?
            else {
                anyhow::bail!("no matching responder sequence");
            };
            (anchor, Some(u32::from(choice)))
        } else {
            (
                self.common
                    .stun
                    .get_udp_port_mapping(0)
                    .await
                    .context("failed to get udp port mapping")?,
                None,
            )
        };
        if let Some(route) = paired {
            anyhow::ensure!(
                cur_mapped_addr.ip() == std::net::IpAddr::V4(route.local_ip)
                    && cur_mapped_addr.port() >= 1024
                    && self.common.runtime.paired_route(route.peer).await == Some(route),
                "paired UDP route changed"
            );
            if let super::paired::Kind::Mixed(increasing) = route.kind {
                anyhow::ensure!(
                    super::sequence::regular(cur_mapped_addr, increasing).is_some(),
                    "paired UDP port boundary"
                );
            }
            tracing::debug!(
                peer = route.peer,
                tid = request.transaction_id,
                ?cur_mapped_addr,
                ?interleaved_port,
                "paired UDP responder ready"
            );
        }
        tracing::info!("send_punch_packet_hard_sym start");
        let socket_count = request.udp_socket_count as usize;
        let transaction_id = request.transaction_id;

        let udp_array = UdpSocketArray::new_with_context(
            socket_count,
            self.common.runtime.clone(),
            self.common.runtime.socket_context(),
        );
        udp_array.start().await?;
        udp_array.add_intreast_tid(transaction_id);

        let punch_packet =
            new_hole_punch_packet(transaction_id, HOLE_PUNCH_PACKET_BODY_LEN).into_bytes();
        let common = self.common.clone();

        let task = tokio::spawn(async move {
            let mut listeners = Vec::new();
            let mut punched = Vec::new();
            let start_time = Instant::now();
            let wait_time_ms = request.wait_time_ms.min(8000);
            'transmit: while start_time.elapsed() < Duration::from_millis(wait_time_ms as u64) {
                if let Some(route) = paired
                    && !common.runtime.paired_allowed(route.peer)
                {
                    tracing::debug!(
                        peer = route.peer,
                        transaction_id,
                        "paired UDP responder cancelled"
                    );
                    break;
                }
                #[cfg(test)] // CDE-LAB
                if let Some(p) = &permit
                    && !p.enabled(common.runtime.as_ref())
                {
                    tracing::info!("CDE_U responder cancelled");
                    break;
                }
                if let Err(e) = udp_array
                    .send_with_all(
                        &punch_packet,
                        SocketAddr::V4(SocketAddrV4::new(
                            request.public_ip,
                            request.dst_port_num as u16,
                        )),
                    )
                    .await
                {
                    tracing::error!(?e, "failed to send hole punch packet");
                    break;
                }

                crate::foundation::time::sleep(Duration::from_millis(100)).await;

                if let Some(s) = udp_array.try_fetch_punched_socket(transaction_id) {
                    tracing::info!(?s, ?transaction_id, "got punched socket in both easy sym");
                    let Some(port) = s.socket.local_addr().ok().map(|addr| addr.port()) else {
                        tracing::warn!("failed to get local addr from punched socket");
                        continue;
                    };
                    let remote_addr = s.remote_addr;
                    drop(s);

                    let listener = match common.runtime.create_port_bound_listener(port).await {
                        Ok(listener) => listener,
                        Err(e) => {
                            tracing::warn!(?e, "failed to create listener");
                            continue;
                        }
                    };
                    let socket = listener.socket.clone();
                    let record = common.track_pending_listener(listener).await;
                    punched.push((socket, remote_addr));
                    listeners.push(record);
                }

                for listener in &listeners {
                    if listener.conn_count() > 0 {
                        tracing::info!(?listener.mapped_addr, "got punched listener");
                        // Stop only the new paired sender, and only once a
                        // live UDP connection exists for this exact peer.
                        // Fall through to listener promotion and cleanup.
                        if let Some(route) = paired
                            && common.runtime.paired_connected(route.peer)
                        {
                            tracing::debug!(
                                peer = route.peer,
                                tid = transaction_id,
                                "paired UDP responder complete"
                            );
                            break 'transmit;
                        }
                        break;
                    }
                }

                if !punched.is_empty() {
                    tracing::debug!(
                        punched_count = punched.len(),
                        "got punched socket and keep sending punch packet"
                    );
                }

                for p in &punched {
                    let (socket, remote_addr) = p;
                    let send_remote_ret = socket.send_to(&punch_packet, *remote_addr).await;
                    tracing::debug!(
                        ?send_remote_ret,
                        ?remote_addr,
                        "send hole punch packet to punched remote"
                    );
                }
            }

            for listener in listeners {
                if listener.conn_count() > 0 {
                    common.promote_pending_listener(listener).await;
                } else {
                    common.retire_pending_listener(listener).await;
                }
            }
            drain_retiring_listeners(common.retiring.as_ref()).await;
        });

        *locked_task = Some(AbortOnDropHandle::new(task));
        Ok(SendPunchPacketBothEasySymResponse {
            interleaved_port,
            is_busy: false,
            base_mapped_addr: Some(cur_mapped_addr),
        })
    }
}

#[cfg(test)]
mod tests {
    use std::{
        collections::VecDeque,
        io,
        sync::{
            Mutex as StdMutex,
            atomic::{AtomicUsize, Ordering},
        },
    };

    use async_trait::async_trait;

    use super::*;
    use crate::{
        connectivity::hole_punch::udp::{UdpPunchAcceptor, UdpPunchSocket, UdpResolvedPublicAddr},
        proto::common::StunInfo,
        socket::udp::{UdpBindOptions, UdpSession, UdpSessionKind},
    };

    struct MockSocket {
        local_addr: SocketAddr,
        sent: tokio::sync::Mutex<Vec<(Vec<u8>, SocketAddr)>>,
        fail_next_send: AtomicUsize,
        incoming: StdMutex<VecDeque<(Vec<u8>, SocketAddr)>>,
        incoming_notify: tokio::sync::Notify,
    }

    #[async_trait]
    impl VirtualUdpSocket for MockSocket {
        fn local_addr(&self) -> io::Result<SocketAddr> {
            Ok(self.local_addr)
        }

        async fn send_to(&self, data: &[u8], _addr: SocketAddr) -> io::Result<usize> {
            if self.fail_next_send.load(Ordering::Relaxed) != 0 {
                self.fail_next_send.fetch_sub(1, Ordering::Relaxed);
                return Err(io::Error::other("mock send failure"));
            }
            self.sent.lock().await.push((data.to_vec(), _addr));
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

    #[derive(Debug, Default)]
    struct MockCounter {
        count: AtomicCell<u32>,
    }

    impl ListenerConnectionCounter for MockCounter {
        fn get(&self) -> Option<u32> {
            Some(self.count.load())
        }
    }

    struct MockAcceptor {
        sockets: VecDeque<UdpPunchSocket>,
        _layer: Arc<crate::socket::udp::UdpSessionLayer<MockSocket>>,
    }

    #[async_trait]
    impl UdpPunchAcceptor for MockAcceptor {
        async fn accept(&mut self) -> anyhow::Result<UdpPunchSocket> {
            let Some(socket) = self.sockets.pop_front() else {
                return std::future::pending().await;
            };
            Ok(socket)
        }
    }

    struct MockRuntime {
        listeners: StdMutex<VecDeque<UdpPunchListener<MockSocket>>>,
    }

    impl MockRuntime {
        fn new(listeners: Vec<UdpPunchListener<MockSocket>>) -> Self {
            Self {
                listeners: StdMutex::new(listeners.into()),
            }
        }
    }

    #[async_trait]
    impl UdpHolePunchRuntime for MockRuntime {
        fn paired_allowed(&self, peer: crate::config::PeerId) -> bool {
            matches!(peer, 42 | 44 | 45)
        }
        fn paired_connected(&self, peer: crate::config::PeerId) -> bool {
            peer == 44
        }

        type Socket = MockSocket;

        async fn bind_udp(&self, _options: UdpBindOptions) -> anyhow::Result<Arc<Self::Socket>> {
            Ok(Arc::new(MockSocket {
                local_addr: SocketAddr::from(([127, 0, 0, 1], 0)),
                sent: tokio::sync::Mutex::new(Vec::new()),
                fail_next_send: AtomicUsize::new(0),
                incoming: StdMutex::new(VecDeque::new()),
                incoming_notify: tokio::sync::Notify::new(),
            }))
        }

        async fn resolve_udp_public_addr(
            &self,
            socket: Arc<Self::Socket>,
        ) -> anyhow::Result<UdpResolvedPublicAddr> {
            Ok(UdpResolvedPublicAddr {
                mapped_addr: socket.local_addr()?,
                port_mapping_lease: None,
            })
        }

        async fn create_listener(
            &self,
            _prefer_port_mapping: bool,
        ) -> anyhow::Result<UdpPunchListener<Self::Socket>> {
            self.listeners
                .lock()
                .unwrap()
                .pop_front()
                .ok_or_else(|| anyhow::anyhow!("no listener"))
        }

        async fn create_port_bound_listener(
            &self,
            _port: u16,
        ) -> anyhow::Result<UdpPunchListener<Self::Socket>> {
            self.create_listener(false).await
        }

        async fn connect_with_socket(
            &self,
            socket: Arc<Self::Socket>,
            remote: SocketAddr,
        ) -> anyhow::Result<UdpPunchSocket> {
            let session =
                UdpSession::identity_standalone(socket, remote, UdpSessionKind::EasyTierMux)?;
            Ok(UdpPunchSocket::new(session, remote, ()))
        }
    }

    struct MockStunInfoProvider;

    #[async_trait]
    impl StunInfoProvider for MockStunInfoProvider {
        fn get_stun_info(&self) -> StunInfo {
            StunInfo::default()
        }

        async fn get_udp_port_mapping(&self, _port: u16) -> anyhow::Result<SocketAddr> {
            Ok(SocketAddr::from(([203, 0, 113, 1], 10000)))
        }

        async fn get_tcp_port_mapping(&self, _port: u16) -> anyhow::Result<SocketAddr> {
            unreachable!("TCP mapping is not used by UDP hole-punch tests")
        }

        fn update_stun_info(&self) {}
    }

    fn mock_stun() -> Arc<dyn StunInfoProvider> {
        Arc::new(MockStunInfoProvider)
    }

    #[derive(Default)]
    struct MockSink {
        server_tunnels: AtomicUsize,
    }

    #[async_trait]
    impl UdpHolePunchTransportSink for MockSink {
        async fn add_client_transport(
            &self,
            _expected: Option<crate::config::PeerId>,
            _connected: crate::connectivity::transport::ConnectedUdpSession,
            _requested_url: url::Url,
        ) -> anyhow::Result<()> {
            Ok(())
        }

        async fn add_server_transport(
            &self,
            _connected: crate::connectivity::transport::ConnectedUdpSession,
            _requested_url: url::Url,
        ) -> anyhow::Result<()> {
            self.server_tunnels.fetch_add(1, Ordering::Relaxed);
            Ok(())
        }
    }

    fn listener(port: u16, sockets: Vec<UdpPunchSocket>) -> UdpPunchListener<MockSocket> {
        let socket = Arc::new(MockSocket {
            local_addr: SocketAddr::from(([127, 0, 0, 1], port)),
            sent: tokio::sync::Mutex::new(Vec::new()),
            fail_next_send: AtomicUsize::new(0),
            incoming: StdMutex::new(VecDeque::new()),
            incoming_notify: tokio::sync::Notify::new(),
        });
        let layer = Arc::new(crate::socket::udp::UdpSessionLayer::new(socket.clone()));
        UdpPunchListener {
            socket,
            hole_punch_observers: layer.hole_punch_observers(),
            mapped_addr: SocketAddr::from(([203, 0, 113, 1], port)),
            conn_counter: Arc::new(MockCounter::default()),
            acceptor: Box::new(MockAcceptor {
                sockets: sockets.into(),
                _layer: layer,
            }),
            port_mapping_lease: None,
        }
    }

    #[tokio::test]
    async fn server_keeps_both_easy_sym_listener_pool_separate() {
        let runtime = Arc::new(MockRuntime::new(Vec::new()));
        let sink = Arc::new(MockSink::default());
        let server =
            UdpHolePunchServer::new(runtime, mock_stun(), sink, UdpSymPunchLock::default());

        assert!(!Arc::ptr_eq(
            &server.common,
            &server.both_easy_sym_server.common
        ));
    }

    #[test]
    fn server_constructor_is_cold() {
        let runtime = Arc::new(MockRuntime::new(Vec::new()));
        let sink = Arc::new(MockSink::default());

        let _server =
            UdpHolePunchServer::new(runtime, mock_stun(), sink, UdpSymPunchLock::default());
    }

    #[tokio::test]
    async fn common_lifecycle_joins_cleanup_and_listener_tasks() {
        let runtime = Arc::new(MockRuntime::new(vec![listener(10003, Vec::new())]));
        let sink = Arc::new(MockSink::default());
        let common = Arc::new(UdpHolePunchServerCommon::new(runtime, mock_stun(), sink));

        common.start().await;
        common.select_listener(false, false).await.unwrap();
        common.stop().await;

        assert!(common.cleanup_task.lock().await.is_none());
        assert!(common.listeners.lock().await.is_empty());
    }

    #[tokio::test]
    async fn select_listener_creates_and_finds_listener() {
        let runtime = Arc::new(MockRuntime::new(vec![listener(10000, Vec::new())]));
        let sink = Arc::new(MockSink::default());
        let common = UdpHolePunchServerCommon::new(runtime, mock_stun(), sink);

        let selected = common.select_listener(false, true).await.unwrap();

        assert_eq!(
            selected.mapped_addr,
            SocketAddr::from(([203, 0, 113, 1], 10000))
        );
        assert_eq!(
            selected.socket.local_addr().unwrap(),
            SocketAddr::from(([127, 0, 0, 1], 10000))
        );
        assert!(common.find_listener(&selected.mapped_addr).await.is_some());
    }

    #[tokio::test]
    async fn accepted_tunnel_is_forwarded_to_sink() {
        let socket = Arc::new(MockSocket {
            local_addr: SocketAddr::from(([127, 0, 0, 1], 10001)),
            sent: tokio::sync::Mutex::new(Vec::new()),
            fail_next_send: AtomicUsize::new(0),
            incoming: StdMutex::new(VecDeque::new()),
            incoming_notify: tokio::sync::Notify::new(),
        });
        let remote_addr = SocketAddr::from(([127, 0, 0, 1], 20001));
        let session =
            UdpSession::identity_standalone(socket, remote_addr, UdpSessionKind::EasyTierMux)
                .unwrap();
        let punched_socket = UdpPunchSocket::new(session, remote_addr, ());
        let runtime = Arc::new(MockRuntime::new(vec![listener(
            10001,
            vec![punched_socket],
        )]));
        let sink = Arc::new(MockSink::default());
        let common = UdpHolePunchServerCommon::new(runtime, mock_stun(), sink.clone());

        common.select_listener(false, false).await.unwrap();

        for _ in 0..10 {
            if sink.server_tunnels.load(Ordering::Relaxed) == 1 {
                return;
            }
            tokio::task::yield_now().await;
        }

        assert_eq!(sink.server_tunnels.load(Ordering::Relaxed), 1);
    }

    #[tokio::test]
    async fn selected_listener_observes_first_packet_before_cone_rpc_arrives() {
        let runtime = Arc::new(MockRuntime::new(vec![listener(10002, Vec::new())]));
        let server = UdpHolePunchServer::new(
            runtime,
            mock_stun(),
            Arc::new(MockSink::default()),
            UdpSymPunchLock::default(),
        );
        server.start().await;
        let selected = server
            .select_punch_listener(SelectPunchListener {
                force_new: false,
                prefer_port_mapping: false,
                transaction_id: Some(0),
            })
            .await
            .unwrap();
        assert_eq!(selected.transaction_id, Some(0));
        let socket = server
            .common
            .find_listener(&selected.listener_mapped_addr)
            .await
            .unwrap();
        let source = SocketAddr::from(([198, 51, 100, 1], 33140));
        socket.incoming.lock().unwrap().push_back((
            new_hole_punch_packet(0, HOLE_PUNCH_PACKET_BODY_LEN)
                .into_bytes()
                .to_vec(),
            source,
        ));
        socket.incoming_notify.notify_one();
        tokio::time::timeout(Duration::from_secs(1), async {
            while !socket.incoming.lock().unwrap().is_empty() {
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap();
        let dest_addr = SocketAddr::from(([198, 51, 100, 1], 33105));
        server
            .send_punch_packet_cone(SendPunchPacketCone {
                listener_mapped_addr: selected.listener_mapped_addr,
                dest_addr,
                transaction_id: 0,
                packet_count_per_batch: 2,
                packet_batch_count: 1,
                packet_interval_ms: 0,
            })
            .await
            .unwrap();
        let sent = socket.sent.lock().await;
        assert_eq!(sent.len(), 4);
        assert_eq!(
            sent.iter().filter(|(_, addr)| *addr == dest_addr).count(),
            2
        );
        assert_eq!(sent.iter().filter(|(_, addr)| *addr == source).count(), 2);
        drop(sent);
        server.stop().await;
    }

    #[tokio::test(start_paused = true)]
    async fn cleanup_expires_abandoned_listener_registration() {
        let runtime = Arc::new(MockRuntime::new(vec![listener(10002, Vec::new())]));
        let server = UdpHolePunchServer::new(
            runtime,
            mock_stun(),
            Arc::new(MockSink::default()),
            UdpSymPunchLock::default(),
        );
        server.start().await;
        let selected = server
            .select_punch_listener(SelectPunchListener {
                force_new: false,
                prefer_port_mapping: false,
                transaction_id: Some(9),
            })
            .await
            .unwrap();
        assert!(
            server
                .common
                .prepare_hole_punch(&selected.listener_mapped_addr, 9)
                .await
                .is_err()
        );
        // Let the existing periodic cleanup run as the paused clock advances.
        crate::foundation::time::sleep(PREPARED_CONE_PUNCH_TIMEOUT + Duration::from_secs(5)).await;
        server
            .common
            .prepare_hole_punch(&selected.listener_mapped_addr, 9)
            .await
            .unwrap();
        server.stop().await;
    }

    #[tokio::test]
    async fn cone_sender_adds_observed_source_during_last_batch_and_deduplicates() {
        let runtime = Arc::new(MockRuntime::new(vec![listener(10002, Vec::new())]));
        let server = UdpHolePunchServer::new(
            runtime,
            mock_stun(),
            Arc::new(MockSink::default()),
            UdpSymPunchLock::default(),
        );
        server.start().await;
        let selected = server
            .select_punch_listener(SelectPunchListener {
                force_new: false,
                prefer_port_mapping: false,
                transaction_id: None,
            })
            .await
            .unwrap();
        let socket = server
            .common
            .find_listener(&selected.listener_mapped_addr)
            .await
            .unwrap();
        let request = SendPunchPacketCone {
            listener_mapped_addr: selected.listener_mapped_addr,
            dest_addr: SocketAddr::from(([198, 51, 100, 1], 33105)),
            transaction_id: 9,
            packet_count_per_batch: 2,
            packet_batch_count: 1,
            packet_interval_ms: 100,
        };
        for observed_addr in [
            SocketAddr::from(([198, 51, 100, 1], 33140)),
            request.dest_addr,
        ] {
            socket.sent.lock().await.clear();
            let send = server.send_punch_packet_cone(request.clone());
            let observe = async {
                loop {
                    if socket.sent.lock().await.len() == 2 {
                        break;
                    }
                    tokio::task::yield_now().await;
                }
                socket.incoming.lock().unwrap().push_back((
                    new_hole_punch_packet(request.transaction_id, HOLE_PUNCH_PACKET_BODY_LEN)
                        .into_bytes()
                        .to_vec(),
                    observed_addr,
                ));
                socket.incoming_notify.notify_one();
            };
            let (result, _) = tokio::time::timeout(Duration::from_secs(2), async {
                tokio::join!(send, observe)
            })
            .await
            .unwrap();
            result.unwrap();
            let sent = socket.sent.lock().await;
            let expected_count = if observed_addr == request.dest_addr {
                2
            } else {
                4
            };
            assert_eq!(sent.len(), expected_count);
            assert_eq!(
                sent.iter()
                    .filter(|(_, addr)| *addr == request.dest_addr)
                    .count(),
                2
            );
            for (packet, _) in sent.iter() {
                assert_eq!(
                    crate::packet::hole_punch_packet_tid(packet, HOLE_PUNCH_PACKET_BODY_LEN),
                    Some(request.transaction_id)
                );
            }
            if observed_addr != request.dest_addr {
                assert_eq!(
                    sent.iter()
                        .filter(|(_, addr)| *addr == observed_addr)
                        .count(),
                    2
                );
            }
        }
        let (_, observer) = server
            .common
            .observe_hole_punch(&request.listener_mapped_addr, request.transaction_id)
            .await
            .unwrap();
        assert_eq!(observer.source_addr(), None);
        drop(observer);
        server.stop().await;
    }

    #[tokio::test]
    async fn cancelling_cone_sender_unregisters_observed_source() {
        let socket = Arc::new(MockSocket {
            local_addr: SocketAddr::from(([127, 0, 0, 1], 10002)),
            sent: tokio::sync::Mutex::new(Vec::new()),
            fail_next_send: AtomicUsize::new(0),
            incoming: StdMutex::new(VecDeque::new()),
            incoming_notify: tokio::sync::Notify::new(),
        });
        let layer = crate::socket::udp::UdpSessionLayer::new(socket.clone());
        let request = SendPunchPacketCone {
            listener_mapped_addr: SocketAddr::from(([203, 0, 113, 1], 10002)),
            dest_addr: SocketAddr::from(([198, 51, 100, 1], 33105)),
            transaction_id: 9,
            packet_count_per_batch: 2,
            packet_batch_count: 5,
            packet_interval_ms: 400,
        };
        let observer = layer
            .hole_punch_observers()
            .observe(request.transaction_id)
            .unwrap();
        let send_socket = socket.clone();
        let task = tokio::spawn(async move {
            send_cone_hole_punch_packets(send_socket, &request, observer).await
        });
        while socket.sent.lock().await.is_empty() {
            tokio::task::yield_now().await;
        }
        task.abort();
        assert!(task.await.unwrap_err().is_cancelled());
        assert_eq!(
            layer
                .hole_punch_observers()
                .observe(9)
                .unwrap()
                .source_addr(),
            None
        );
    }

    #[tokio::test]
    async fn cone_packet_sender_keeps_old_batch_shape() {
        let socket = Arc::new(MockSocket {
            local_addr: SocketAddr::from(([127, 0, 0, 1], 10002)),
            sent: tokio::sync::Mutex::new(Vec::new()),
            fail_next_send: AtomicUsize::new(0),
            incoming: StdMutex::new(VecDeque::new()),
            incoming_notify: tokio::sync::Notify::new(),
        });
        let request = SendPunchPacketCone {
            listener_mapped_addr: SocketAddr::from(([203, 0, 113, 1], 10002)),
            dest_addr: SocketAddr::from(([198, 51, 100, 1], 20000)),
            transaction_id: 9,
            packet_count_per_batch: 2,
            packet_batch_count: 3,
            packet_interval_ms: 0,
        };

        let layer = crate::socket::udp::UdpSessionLayer::new(socket.clone());
        let observer = layer
            .hole_punch_observers()
            .observe(request.transaction_id)
            .unwrap();
        send_cone_hole_punch_packets(socket.clone(), &request, observer)
            .await
            .unwrap();

        let sent = socket.sent.lock().await;
        assert_eq!(sent.len(), 6);
        assert!(sent.iter().all(|(_, addr)| *addr == request.dest_addr));
    }

    #[tokio::test]
    async fn cone_packet_sender_rejects_malformed_dest_ip() {
        let socket = Arc::new(MockSocket {
            local_addr: SocketAddr::from(([127, 0, 0, 1], 10004)),
            sent: tokio::sync::Mutex::new(Vec::new()),
            fail_next_send: AtomicUsize::new(0),
            incoming: StdMutex::new(VecDeque::new()),
            incoming_notify: tokio::sync::Notify::new(),
        });
        let request = SendPunchPacketCone {
            listener_mapped_addr: SocketAddr::from(([203, 0, 113, 1], 10004)),
            dest_addr: SocketAddr::from(([0, 0, 0, 0], 20000)),
            transaction_id: 9,
            packet_count_per_batch: 2,
            packet_batch_count: 3,
            packet_interval_ms: 0,
        };

        let layer = crate::socket::udp::UdpSessionLayer::new(socket.clone());
        let observer = layer
            .hole_punch_observers()
            .observe(request.transaction_id)
            .unwrap();
        let err = send_cone_hole_punch_packets(socket.clone(), &request, observer)
            .await
            .unwrap_err();

        assert!(err.to_string().contains("dest_ip is malformed"));
        assert!(socket.sent.lock().await.is_empty());
    }

    #[tokio::test]
    async fn cone_packet_sender_continues_after_send_error() {
        let socket = Arc::new(MockSocket {
            local_addr: SocketAddr::from(([127, 0, 0, 1], 10005)),
            sent: tokio::sync::Mutex::new(Vec::new()),
            fail_next_send: AtomicUsize::new(1),
            incoming: StdMutex::new(VecDeque::new()),
            incoming_notify: tokio::sync::Notify::new(),
        });
        let request = SendPunchPacketCone {
            listener_mapped_addr: SocketAddr::from(([203, 0, 113, 1], 10005)),
            dest_addr: SocketAddr::from(([198, 51, 100, 1], 20000)),
            transaction_id: 9,
            packet_count_per_batch: 2,
            packet_batch_count: 1,
            packet_interval_ms: 0,
        };

        let layer = crate::socket::udp::UdpSessionLayer::new(socket.clone());
        let observer = layer
            .hole_punch_observers()
            .observe(request.transaction_id)
            .unwrap();
        send_cone_hole_punch_packets(socket.clone(), &request, observer)
            .await
            .unwrap();

        let sent = socket.sent.lock().await;
        assert_eq!(sent.len(), 1);
    }

    #[tokio::test]
    async fn predictable_sender_uses_valid_boundary_ports() {
        for (base_port_num, max_port_num, is_incremental, expected_ports) in [
            (10000, 4, true, vec![10001, 10002, 10003, 10004]),
            (10000, 4, false, vec![9996, 9997, 9998, 9999]),
            (65534, 50, true, vec![65535]),
            (2, 50, false, vec![1]),
            (65535, 50, true, vec![]),
            (1, 50, false, vec![]),
        ] {
            let public_ips = vec![Ipv4Addr::new(198, 51, 100, 1)];
            let listener = listener(10007, Vec::new());
            let socket = listener.socket.clone();
            let listener_mapped_addr = listener.mapped_addr;
            let server = UdpHolePunchServer::new(
                Arc::new(MockRuntime::new(vec![listener])),
                mock_stun(),
                Arc::new(MockSink::default()),
                UdpSymPunchLock::default(),
            );
            server.common.select_listener(false, false).await.unwrap();
            let result = server
                .send_punch_packet_easy_sym_inner(
                    None,
                    SendPunchPacketEasySym {
                        kdu_pool_start_v1: None,
                        listener_mapped_addr,
                        public_ips: public_ips.clone(),
                        transaction_id: 9,
                        base_port_num,
                        max_port_num,
                        is_incremental,
                    },
                )
                .await;
            assert_eq!(result.is_ok(), !expected_ports.is_empty());
            let sent = socket.sent.lock().await;
            assert_eq!(sent.len(), expected_ports.len() * public_ips.len() * 3 * 2);
            for ip in &public_ips {
                for port in &expected_ports {
                    assert_eq!(
                        sent.iter()
                            .filter(|(_, addr)| *addr == SocketAddr::from((*ip, *port)))
                            .count(),
                        6
                    );
                }
            }
        }
    }

    #[tokio::test]
    async fn predictable_sender_keeps_packet_budget_with_multiple_public_ips() {
        let listener = listener(10007, Vec::new());
        let socket = listener.socket.clone();
        let listener_mapped_addr = listener.mapped_addr;
        let server = UdpHolePunchServer::new(
            Arc::new(MockRuntime::new(vec![listener])),
            mock_stun(),
            Arc::new(MockSink::default()),
            UdpSymPunchLock::default(),
        );
        server.common.select_listener(false, false).await.unwrap();
        let public_ips = vec![
            Ipv4Addr::new(198, 51, 100, 1),
            Ipv4Addr::new(198, 51, 100, 2),
        ];
        server
            .send_punch_packet_easy_sym_inner(
                None,
                SendPunchPacketEasySym {
                    kdu_pool_start_v1: None,
                    listener_mapped_addr,
                    public_ips: public_ips.clone(),
                    transaction_id: 9,
                    base_port_num: 10000,
                    max_port_num: 50,
                    is_incremental: true,
                },
            )
            .await
            .unwrap();

        let sent = socket.sent.lock().await;
        assert_eq!(sent.len(), 300);
        for ip in public_ips {
            assert!(sent.iter().any(|(_, addr)| addr.ip() == ip));
        }
    }

    #[tokio::test]
    async fn symmetric_packet_sender_returns_next_port_index() {
        let socket = Arc::new(MockSocket {
            local_addr: SocketAddr::from(([127, 0, 0, 1], 10003)),
            sent: tokio::sync::Mutex::new(Vec::new()),
            fail_next_send: AtomicUsize::new(0),
            incoming: StdMutex::new(VecDeque::new()),
            incoming_notify: tokio::sync::Notify::new(),
        });
        let next_idx = send_symmetric_hole_punch_packet(
            &[10, 11, 12],
            socket.clone(),
            9,
            &[Ipv4Addr::new(198, 51, 100, 1)],
            SymmetricPass::Random {
                offset: 1,
                count: 2,
            },
            &mut |_, _| None,
        )
        .await
        .unwrap();

        assert_eq!(next_idx, 0);
        let sent = socket.sent.lock().await;
        assert_eq!(sent.len(), 6);
        assert_eq!(sent[0].1, SocketAddr::from(([198, 51, 100, 1], 11)));
        assert_eq!(sent[3].1, SocketAddr::from(([198, 51, 100, 1], 12)));
    }

    #[tokio::test]
    async fn symmetric_packet_sender_returns_send_error() {
        let socket = Arc::new(MockSocket {
            local_addr: SocketAddr::from(([127, 0, 0, 1], 10006)),
            sent: tokio::sync::Mutex::new(Vec::new()),
            fail_next_send: AtomicUsize::new(1),
            incoming: StdMutex::new(VecDeque::new()),
            incoming_notify: tokio::sync::Notify::new(),
        });

        let err = send_symmetric_hole_punch_packet(
            &[10],
            socket.clone(),
            9,
            &[Ipv4Addr::new(198, 51, 100, 1)],
            SymmetricPass::Random {
                offset: 0,
                count: 1,
            },
            &mut |_, _| None,
        )
        .await
        .unwrap_err();

        assert!(err.to_string().contains("mock send failure"));
        assert!(socket.sent.lock().await.is_empty());
    }

    #[tokio::test]
    async fn both_easy_sym_server_reports_busy_while_task_running() {
        let runtime = Arc::new(MockRuntime::new(Vec::new()));
        let sink = Arc::new(MockSink::default());
        let common = Arc::new(UdpHolePunchServerCommon::new(runtime, mock_stun(), sink));
        let server = UdpBothEasySymPunchServer::new(common);
        let request = SendPunchPacketBothEasySym {
            paired_peer: None,
            udp_socket_count: 1,
            public_ip: Ipv4Addr::new(198, 51, 100, 1),
            transaction_id: 9,
            dst_port_num: 20000,
            wait_time_ms: 500,
        };

        let first_response = server
            .send_punch_packet_both_easy_sym(request.clone())
            .await
            .unwrap();
        assert!(!first_response.is_busy);
        assert_eq!(
            first_response.base_mapped_addr,
            Some(SocketAddr::from(([203, 0, 113, 1], 10000)))
        );

        let busy_response = server
            .send_punch_packet_both_easy_sym(request)
            .await
            .unwrap();
        assert!(busy_response.is_busy);
        assert!(busy_response.base_mapped_addr.is_none());
    }

    #[test]
    fn observed_return_excludes_special_addresses_and_services() {
        for addr in [
            "0.1.2.3:40000",
            "10.0.0.1:40000",
            "100.64.1.1:40000",
            "100.127.255.255:40000",
            "127.0.0.1:40000",
            "169.254.1.2:40000",
            "172.16.1.1:40000",
            "192.168.0.1:40000",
            "192.0.0.1:40000",
            "192.0.2.1:40000",
            "192.88.99.1:40000",
            "198.18.0.1:40000",
            "198.19.0.1:40000",
            "224.0.0.1:40000",
            "254.1.2.3:40000",
            "255.255.255.255:5000",
            "[::1]:40000",
            "[::ffff:1.2.3.4]:40000",
            "1.2.3.4:0",
            "1.2.3.4:1023",
        ] {
            assert!(!returnable(addr.parse().unwrap()), "{addr}");
        }
        assert!(returnable("1.2.3.4:1024".parse().unwrap()));
    }

    #[tokio::test]
    async fn symmetric_rpc_only_spends_one_copy_on_a_fresh_source() {
        for (peer, correct, eligible) in [
            (Some(42), true, true),
            (Some(42), false, false),
            (None, true, false),
            (Some(43), true, false),
            (Some(44), true, false),
        ] {
            let l = listener(10101, Vec::new());
            let socket = l.socket.clone();
            let mapped = l.mapped_addr;
            let registry = l.hole_punch_observers.clone();
            let server = UdpHolePunchServer::new(
                Arc::new(MockRuntime::new(vec![l])),
                mock_stun(),
                Arc::new(MockSink::default()),
                UdpSymPunchLock::default(),
            );
            server.start().await;
            server.common.select_listener(false, false).await.unwrap();
            let req = SendPunchPacketEasySym {
                kdu_pool_start_v1: None,
                listener_mapped_addr: mapped,
                public_ips: vec![Ipv4Addr::new(198, 51, 100, 1)],
                transaction_id: 1234,
                base_port_num: 12000,
                max_port_num: 16,
                is_incremental: true,
            };
            // MockSocket stores datagrams in memory. No network addresses are dialed.
            let real = SocketAddr::from(([1, 2, 3, 4], 44112));
            let stray = SocketAddr::from(([1, 2, 3, 5], 44113));
            let inject = async {
                loop {
                    if !socket.sent.lock().await.is_empty() {
                        break;
                    }
                    tokio::task::yield_now().await;
                }
                let pkt = |tid| {
                    new_hole_punch_packet(tid, HOLE_PUNCH_PACKET_BODY_LEN)
                        .into_bytes()
                        .to_vec()
                };
                socket.incoming.lock().unwrap().extend([
                    (vec![0; 3], stray),
                    (pkt(1235), stray),
                    (pkt(if correct { 1234 } else { 88 }), real),
                ]);
                socket.incoming_notify.notify_one();
            };
            let (result, ()) = tokio::time::timeout(Duration::from_secs(2), async {
                tokio::join!(server.send_easy_for(peer, req), inject)
            })
            .await
            .unwrap();
            result.unwrap();
            let sent = socket.sent.lock().await;
            assert_eq!(sent.len(), 96);
            assert_eq!(
                sent.iter().filter(|v| v.1 == real).count(),
                usize::from(eligible)
            );
            assert!(!sent.iter().any(|v| v.1 == stray));
            for p in 12001..=12016 {
                assert!(sent.iter().filter(|v| v.1.port() == p).count() >= 5);
            }
            drop(sent);
            assert_eq!(
                registry.observe_fresh(1234).is_ok(),
                correct || peer != Some(42)
            );
            server.stop().await;
        }
    }

    #[tokio::test]
    async fn symmetric_observer_is_exclusive_stoppable_and_cancellation_safe() {
        let l = listener(10102, Vec::new());
        let registry = l.hole_punch_observers.clone();
        let mapped = l.mapped_addr;
        let socket = l.socket.clone();
        let server = UdpHolePunchServer::new(
            Arc::new(MockRuntime::new(vec![l])),
            mock_stun(),
            Arc::new(MockSink::default()),
            UdpSymPunchLock::default(),
        );
        server.start().await;
        server.common.select_listener(false, false).await.unwrap();
        registry.prepare(45, Duration::from_secs(1)).unwrap();
        assert!(registry.observe_fresh(45).is_err());
        let (_, mut collision) = server
            .symmetric_listener(Some(42), mapped, 45)
            .await
            .unwrap();
        assert!(server.next_reply(&mut collision).is_none());
        let cone = registry.observe(45).unwrap();
        assert!(registry.observe_fresh(45).is_err());
        drop(cone);
        let (_, mut one) = server
            .symmetric_listener(Some(42), mapped, 45)
            .await
            .unwrap();
        assert!(registry.observe_fresh(45).is_err());
        let source = SocketAddr::from(([1, 2, 3, 4], 45001));
        socket.incoming.lock().unwrap().push_back((
            new_hole_punch_packet(45, HOLE_PUNCH_PACKET_BODY_LEN)
                .into_bytes()
                .to_vec(),
            source,
        ));
        socket.incoming_notify.notify_one();
        server.begin_stop();
        tokio::time::timeout(Duration::from_secs(1), async {
            while !socket.incoming.lock().unwrap().is_empty() {
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap();
        assert!(server.next_reply(&mut one).is_none());
        drop(one);
        assert!(registry.observe_fresh(45).is_ok());
        server.stop().await;
    }

    #[tokio::test]
    async fn hard_symmetric_observer_drops_with_cancelled_request() {
        let l = listener(10103, Vec::new());
        let registry = l.hole_punch_observers.clone();
        let mapped = l.mapped_addr;
        let socket = l.socket.clone();
        let server = UdpHolePunchServer::new(
            Arc::new(MockRuntime::new(vec![l])),
            mock_stun(),
            Arc::new(MockSink::default()),
            UdpSymPunchLock::default(),
        );
        server.start().await;
        server.common.select_listener(false, false).await.unwrap();
        {
            let future = server.send_hard_for(
                Some(42),
                SendPunchPacketHardSym {
                    listener_mapped_addr: mapped,
                    public_ips: vec![Ipv4Addr::new(198, 51, 100, 2)],
                    transaction_id: 22,
                    round: 5,
                    port_index: 0,
                },
            );
            tokio::pin!(future);
            tokio::select! {
                biased;
                _=&mut future=>panic!("hard transaction unexpectedly ended"),
                _=async {while socket.sent.lock().await.is_empty(){tokio::task::yield_now().await;}}=>{}
            }
            assert!(registry.observe_fresh(22).is_err());
        }
        assert!(registry.observe_fresh(22).is_ok());
        assert!(server.sym_punch_lock.try_lock().is_ok());
        server.stop().await;
    }

    #[test]
    fn retry_band_bounds_and_expiry() {
        let ip = Ipv4Addr::new(198, 51, 100, 1);
        let other = Ipv4Addr::new(198, 51, 100, 2);
        assert!(RetryBand::new(42, 7, ip, 1023, 9000).is_none());
        assert!(RetryBand::new(42, 7, ip, 5000, 5143).is_none());
        assert!(RetryBand::new(42, 7, ip, 65535, 5111).is_none());
        let mut b = RetryBand::new(42, 7, ip, 65391, 65535).unwrap();
        assert_eq!(b.slot(ip, 0).unwrap().port(), 65407);
        assert_eq!(b.slot(ip, 15).unwrap().port(), 65534);
        for stride in [2u16, 4, 8, 16] {
            for residue in 0..stride {
                assert_eq!(
                    (0..16)
                        .filter(|&i| b.slot(ip, i).unwrap().port() % stride == residue)
                        .count(),
                    usize::from(16 / stride)
                );
            }
        }
        assert!(b.slot(ip, 16).is_none());
        assert!(b.slot(other, 0).is_none());
        let mut r = SendPunchPacketHardSym {
            listener_mapped_addr: SocketAddr::from((other, 10305)),
            public_ips: vec![other, ip],
            transaction_id: 8,
            round: 0,
            port_index: 0,
        };
        assert!(b.eligible(Some(42), &r));
        assert!(!b.eligible(None, &r));
        assert!(!b.eligible(Some(45), &r));
        r.transaction_id = 7;
        assert!(!b.eligible(Some(42), &r));
        r.transaction_id = 8;
        for ips in [vec![ip], vec![ip, ip], vec![other, Ipv4Addr::LOCALHOST]] {
            r.public_ips = ips;
            assert!(!b.eligible(Some(42), &r));
        }
        r.public_ips = vec![ip, other];
        b.at = Instant::now() - Duration::from_secs(4);
        assert!(!b.eligible(Some(42), &r));
        assert!(b.slot(ip, 0).is_none());
    }

    #[tokio::test(start_paused = true)]
    async fn retry_band_preserves_random_targets_and_consumes_once() {
        for mode in 0..7 {
            let l = listener(10305, Vec::new());
            let socket = l.socket.clone();
            let mapped = l.mapped_addr;
            let mut srv = UdpHolePunchServer::new(
                Arc::new(MockRuntime::new(vec![l])),
                mock_stun(),
                Arc::new(MockSink::default()),
                UdpSymPunchLock::default(),
            );
            srv.shuffled_port_vec = Arc::new((1..=65535).collect());
            srv.start().await;
            srv.common.select_listener(false, false).await.unwrap();
            let ip = Ipv4Addr::new(198, 51, 100, 1);
            let other = Ipv4Addr::new(198, 51, 100, 2);
            let mut request = SendPunchPacketEasySym {
                listener_mapped_addr: mapped,
                public_ips: vec![ip],
                transaction_id: 45,
                base_port_num: 30000,
                max_port_num: 16,
                is_incremental: true,
                kdu_pool_start_v1: None,
            };
            if mode != 3 {
                srv.send_easy_for(Some(42), request.clone()).await.unwrap();
            }
            if mode != 2 {
                request.kdu_pool_start_v1 = Some(20000);
            }
            srv.send_easy_for(Some(42), request).await.unwrap();
            let record = srv.common.listeners.lock().await[0].clone();
            if mode == 4 {
                let _ = record.get_socket();
            }
            socket.sent.lock().await.clear();
            let hard = SendPunchPacketHardSym {
                listener_mapped_addr: mapped,
                public_ips: vec![other, ip],
                transaction_id: if mode == 5 { 45 } else { 46 },
                round: 1,
                port_index: 65532,
            };
            let send = srv.send_hard_for(Some(if mode == 1 { 45 } else { 42 }), hard);
            tokio::pin!(send);
            if mode == 6 {
                // Re-select the listener after one substitution, during pass two.
                tokio::select! {
                    biased;
                    _ = &mut send => panic!("expected to interrupt an active retry"),
                    _ = async {
                        loop {
                            if socket.sent.lock().await.iter().any(|(_, a)| a.port() == 20016) {
                                let _ = record.get_socket();
                                break;
                            }
                            tokio::time::sleep(Duration::from_micros(100)).await;
                        }
                    } => {}
                }
            }
            let next = send.await.unwrap();
            assert!(record.retry_band.lock().unwrap().take().is_none());
            let packets = socket.sent.lock().await;
            let n = (next.next_port_index as usize + 3) * 2;
            assert!((600..=800).contains(&n));
            assert_eq!(packets.len(), n * 6);
            for (i, (_, addr)) in packets.iter().enumerate() {
                let j = (i / 3) % n;
                let special = (mode == 0 || (mode == 6 && j == 1))
                    && i >= n * 3
                    && i % 3 == 2
                    && j < 32
                    && j % 2 == 1;
                let port = if special {
                    20016 + 8 * (j / 2) + j / 4
                } else {
                    1 + (65532 + j / 2) % 65535
                };
                assert_eq!(
                    *addr,
                    SocketAddr::from((if j % 2 == 0 { other } else { ip }, port as u16))
                );
            }
            drop(packets);
            srv.stop().await;
        }
    }

    #[tokio::test]
    async fn reserve_reuses_a_single_copy_per_port_and_rechecks_permission() {
        for (peer, base, armed) in [
            (Some(42), Some(44000), true),
            (Some(44), Some(44000), false),
            (None, Some(44000), false),
            (Some(42), Some(65521), false),
            (Some(42), Some(0), false),
            (Some(42), None, false),
        ] {
            let l = listener(10201, Vec::new());
            let socket = l.socket.clone();
            let mapped = l.mapped_addr;
            let srv = UdpHolePunchServer::new(
                Arc::new(MockRuntime::new(vec![l])),
                mock_stun(),
                Arc::new(MockSink::default()),
                UdpSymPunchLock::default(),
            );
            srv.start().await;
            srv.common.select_listener(false, false).await.unwrap();
            let ip = Ipv4Addr::new(198, 51, 100, 1);
            let request = SendPunchPacketEasySym {
                listener_mapped_addr: mapped,
                public_ips: vec![ip],
                transaction_id: 45,
                base_port_num: 17400,
                max_port_num: 16,
                is_incremental: true,
                kdu_pool_start_v1: base,
            };
            // An unsolicited extension on a first pass cannot use a third copy.
            srv.send_easy_for(peer, request.clone()).await.unwrap();
            {
                let mut packets = socket.sent.lock().await;
                assert_eq!(packets.len(), 96);
                assert!(
                    packets
                        .iter()
                        .all(|(_, a)| (17401..=17416).contains(&a.port()))
                );
                packets.clear();
            }
            let mut first = request.clone();
            first.kdu_pool_start_v1 = None;
            srv.send_easy_for(peer, first).await.unwrap();
            socket.sent.lock().await.clear();
            srv.send_easy_for(peer, request).await.unwrap();
            {
                let packets = socket.sent.lock().await;
                assert_eq!(packets.len(), 96);
                assert!(packets.iter().all(|(_, a)| a.ip() == ip));
                for offset in 0..16 {
                    let count = |port| packets.iter().filter(|(_, a)| a.port() == port).count();
                    assert_eq!(count(17401 + offset), if armed { 4 } else { 6 });
                    assert_eq!(count(44000 + offset), if armed { 2 } else { 0 });
                }
            }
            srv.stop().await;
        }
    }

    #[tokio::test]
    async fn pool_needs_a_fresh_receipt_for_the_exact_window_and_member() {
        for mode in 0..9 {
            let l = listener(10805, Vec::new());
            let socket = l.socket.clone();
            let mapped = l.mapped_addr;
            let srv = UdpHolePunchServer::new(
                Arc::new(MockRuntime::new(vec![l])),
                mock_stun(),
                Arc::new(MockSink::default()),
                UdpSymPunchLock::default(),
            );
            srv.start().await;
            srv.common.select_listener(false, false).await.unwrap();
            let mut r = SendPunchPacketEasySym {
                listener_mapped_addr: mapped,
                public_ips: vec![Ipv4Addr::new(198, 51, 100, 1)],
                transaction_id: 43,
                base_port_num: 20000,
                max_port_num: 16,
                is_incremental: false,
                kdu_pool_start_v1: None,
            };
            srv.send_easy_for(Some(42), r.clone()).await.unwrap();
            socket.sent.lock().await.clear();
            let mut owner = Some(42);
            match mode {
                0 => r.transaction_id += 1,
                1 => r.public_ips[0] = Ipv4Addr::new(198, 51, 100, 2),
                2 => r.base_port_num += 1,
                3 => owner = Some(45),
                4 => {
                    let l = srv.common.listeners.lock().await[0].clone();
                    l.next_window.lock().unwrap().as_mut().unwrap().updated =
                        Instant::now() - Duration::from_secs(2);
                }
                5 => r.max_port_num = 15,
                6 => r.is_incremental = true,
                7 => r.public_ips.push(Ipv4Addr::new(198, 51, 100, 3)),
                _ => {}
            }
            r.kdu_pool_start_v1 = Some(65520);
            srv.send_easy_for(owner, r.clone()).await.unwrap();
            {
                let mut packets = socket.sent.lock().await;
                let changed = packets.iter().filter(|(_, a)| a.port() >= 65520).count();
                assert_eq!(changed, if mode == 8 { 32 } else { 0 });
                assert!(
                    packets
                        .iter()
                        .all(|(_, a)| r.public_ips.contains(&match a.ip() {
                            std::net::IpAddr::V4(ip) => ip,
                            _ => panic!("unexpected address family"),
                        }))
                );
                packets.clear();
            }
            if mode == 8 {
                srv.send_easy_for(owner, r).await.unwrap();
                let spent = socket.sent.lock().await;
                assert_eq!(spent.len(), 96);
                assert!(spent.iter().all(|(_, dest)| dest.port() < 65520));
            }
            srv.stop().await;
        }
    }

    #[tokio::test]
    async fn next_window_matches_the_same_peer_listener_and_tid_only() {
        let l = listener(10104, Vec::new());
        let mapped = l.mapped_addr;
        let registry = l.hole_punch_observers.clone();
        let socket = l.socket.clone();
        let srv = UdpHolePunchServer::new(
            Arc::new(MockRuntime::new(vec![l])),
            mock_stun(),
            Arc::new(MockSink::default()),
            UdpSymPunchLock::default(),
        );
        srv.start().await;
        srv.common.select_listener(false, false).await.unwrap();
        let request = SendPunchPacketEasySym {
            kdu_pool_start_v1: None,
            listener_mapped_addr: mapped,
            public_ips: vec![Ipv4Addr::new(198, 51, 100, 1)],
            transaction_id: 50,
            base_port_num: 11000,
            max_port_num: 2,
            is_incremental: true,
        };
        srv.send_easy_for(Some(42), request.clone()).await.unwrap();
        assert!(registry.observe_fresh(50).is_err());
        let a = SocketAddr::from(([1, 2, 3, 4], 45111));
        let mut barrier = registry.observe(51).unwrap();
        for tid in [50, 51] {
            socket.incoming.lock().unwrap().push_back((
                new_hole_punch_packet(tid, HOLE_PUNCH_PACKET_BODY_LEN)
                    .into_bytes()
                    .to_vec(),
                a,
            ));
        }
        socket.incoming_notify.notify_one();
        tokio::time::timeout(Duration::from_secs(1), barrier.wait_for_source_addr())
            .await
            .unwrap()
            .unwrap();
        let (_, mut other) = srv.symmetric_listener(Some(45), mapped, 50).await.unwrap();
        assert!(srv.next_reply(&mut other).is_none());
        let (_, mut changed) = srv.symmetric_listener(Some(42), mapped, 52).await.unwrap();
        assert!(srv.next_reply(&mut changed).is_none());
        assert!(
            srv.symmetric_listener(Some(42), ([192, 0, 2, 1], 30000).into(), 50)
                .await
                .is_err()
        );
        srv.send_easy_for(Some(42), request.clone()).await.unwrap();
        let sent = socket.sent.lock().await;
        assert_eq!(sent.len(), 24);
        assert_eq!(sent.iter().filter(|r| r.1 == a).count(), 1);
        drop(sent);
        assert!(registry.observe_fresh(50).is_ok());
        // A registration with no reply must be unclaimable after the grace
        // interval even when the periodic listener sweep has not fired yet.
        srv.send_easy_for(Some(42), request).await.unwrap();
        let record = srv.common.listeners.lock().await[0].clone();
        record.next_window.lock().unwrap().as_mut().unwrap().updated =
            Instant::now() - Duration::from_secs(2);
        let (_, mut expired) = srv.symmetric_listener(Some(42), mapped, 55).await.unwrap();
        assert!(srv.next_reply(&mut expired).is_none());
        assert!(registry.observe_fresh(50).is_ok());
        assert!(record.next_window.lock().unwrap().is_none());
        srv.stop().await;
    }
}
