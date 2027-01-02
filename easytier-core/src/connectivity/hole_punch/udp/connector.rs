use std::sync::{
    Arc,
    atomic::{AtomicBool, Ordering},
};

use anyhow::Error;
use dashmap::DashMap;
use quanta::Instant;
use tokio::{
    sync::{Mutex, OwnedMutexGuard, TryLockError},
    task::JoinHandle,
};

use crate::{
    config::PeerId,
    connectivity::stun::StunInfoProvider,
    foundation::task::{ExternalTaskSignal, PeerTaskLauncher, PeerTaskManager},
    proto::common::NatType,
};

use crate::connectivity::hole_punch::diagnostics::{Attempt, Reason};
use crate::connectivity::hole_punch::policy::BackOff;

use super::{
    BLACKLIST_TIMEOUT_SEC, UdpBothEasySymPunchClient, UdpHolePunchClientError,
    UdpHolePunchPeerSource, UdpHolePunchRuntime, UdpHolePunchSignaling, UdpHolePunchTransportSink,
    UdpNatType, UdpPunchClientMethod, UdpPunchSocket, UdpPunchTaskInfo, UdpSymToConePunchClient,
    punch_cone_to_cone, should_blacklist_signal_error,
};

fn finish_signal_error(attempt: Attempt, err: &super::UdpHolePunchSignalError) {
    use super::UdpHolePunchSignalError;
    match err {
        UdpHolePunchSignalError::InvalidServiceKey => {
            attempt.unavailable(BLACKLIST_TIMEOUT_SEC as i64)
        }
        UdpHolePunchSignalError::Timeout => attempt.finish(Reason::RpcTimeout),
        UdpHolePunchSignalError::RemoteRejected(msg)
            if msg.lines().next() == Some(super::runtime::SYM_PUNCH_BUSY) =>
        {
            attempt.finish(Reason::Retry)
        }
        UdpHolePunchSignalError::RemoteRejected(_) | UdpHolePunchSignalError::Transport(_) => {
            attempt.finish(Reason::RpcError)
        }
    }
}

#[derive(Clone, Default)]
pub struct UdpSymPunchLock {
    inner: Arc<Mutex<()>>,
}

impl UdpSymPunchLock {
    pub(crate) async fn lock(&self) -> OwnedMutexGuard<()> {
        self.inner.clone().lock_owned().await
    }

    pub(crate) fn try_lock(&self) -> Result<OwnedMutexGuard<()>, TryLockError> {
        self.inner.clone().try_lock_owned()
    }
}

struct UdpHolePunchBlacklist {
    items: DashMap<PeerId, Instant>,
}

impl UdpHolePunchBlacklist {
    fn new() -> Self {
        Self {
            items: DashMap::new(),
        }
    }

    fn contains(&self, peer_id: PeerId) -> bool {
        let Some(insert_time) = self.items.get(&peer_id) else {
            return false;
        };
        let expired = insert_time.elapsed().as_secs() >= BLACKLIST_TIMEOUT_SEC;
        drop(insert_time);

        if expired {
            self.items.remove(&peer_id);
            false
        } else {
            true
        }
    }

    fn insert(&self, peer_id: PeerId) {
        self.items.insert(peer_id, Instant::now());
    }

    fn cleanup(&self) {
        self.items
            .retain(|_, insert_time| insert_time.elapsed().as_secs() < BLACKLIST_TIMEOUT_SEC);
    }
}

struct UdpHolePunchConnectorParts<P, S, T, R>
where
    P: UdpHolePunchPeerSource + 'static,
    S: UdpHolePunchSignaling + 'static,
    T: UdpHolePunchTransportSink + 'static,
    R: UdpHolePunchRuntime,
{
    peer_source: Arc<P>,
    signaling: Arc<S>,
    transport_sink: Arc<T>,
    runtime: Arc<R>,
    stun: Arc<dyn StunInfoProvider>,
    sym_punch_lock: UdpSymPunchLock,
    try_cone_before_sym: AtomicBool,
}

pub struct UdpHolePunchConnectorData<P, S, T, R>
where
    P: UdpHolePunchPeerSource + 'static,
    S: UdpHolePunchSignaling + 'static,
    T: UdpHolePunchTransportSink + 'static,
    R: UdpHolePunchRuntime,
{
    peer_source: Arc<P>,
    signaling: Arc<S>,
    transport_sink: Arc<T>,
    runtime: Arc<R>,
    stun: Arc<dyn StunInfoProvider>,
    sym_punch_lock: UdpSymPunchLock,
    blacklist: UdpHolePunchBlacklist,
    try_cone_before_sym: Arc<AtomicBool>,
    pub sym_to_cone_client: UdpSymToConePunchClient<R, S>,
    pub both_easy_sym_client: UdpBothEasySymPunchClient<R, S>,
}

impl<P, S, T, R> UdpHolePunchConnectorData<P, S, T, R>
where
    P: UdpHolePunchPeerSource + 'static,
    S: UdpHolePunchSignaling + 'static,
    T: UdpHolePunchTransportSink + 'static,
    R: UdpHolePunchRuntime,
{
    fn new(parts: Arc<UdpHolePunchConnectorParts<P, S, T, R>>) -> Arc<Self> {
        Arc::new(Self {
            peer_source: parts.peer_source.clone(),
            signaling: parts.signaling.clone(),
            transport_sink: parts.transport_sink.clone(),
            runtime: parts.runtime.clone(),
            stun: parts.stun.clone(),
            sym_punch_lock: parts.sym_punch_lock.clone(),
            blacklist: UdpHolePunchBlacklist::new(),
            try_cone_before_sym: Arc::new(AtomicBool::new(
                parts.try_cone_before_sym.load(Ordering::Relaxed),
            )),
            sym_to_cone_client: UdpSymToConePunchClient::new(
                parts.runtime.clone(),
                parts.signaling.clone(),
                parts.stun.clone(),
            ),
            both_easy_sym_client: UdpBothEasySymPunchClient::new(
                parts.runtime.clone(),
                parts.signaling.clone(),
                parts.stun.clone(),
            ),
        })
    }

    async fn wait_for_turn(&self, backoff: &mut BackOff, task: UdpPunchTaskInfo) -> bool {
        let local = self.peer_source.local_peer_id();
        let other_first = local > task.dst_peer_id
            && task.dst_nat_type.can_punch_hole_as_client(
                task.my_nat_type,
                task.dst_peer_id,
                local,
                self.peer_source
                    .p2p_policy_flags()
                    .disable_sym_hole_punching,
            );
        backoff
            .wait_for_punch(
                self.peer_source.as_ref(),
                task.dst_peer_id,
                "udp",
                other_first,
            )
            .await
            && !self.should_skip_blacklisted(task.dst_peer_id)
    }

    fn should_skip_blacklisted(&self, peer_id: PeerId) -> bool {
        if self
            .peer_source
            .p2p_policy_flags()
            .disable_udp_hole_punching
            || !self.peer_source.allow_punch(peer_id, "udp")
        {
            return true;
        }
        if self.blacklist.contains(peer_id) {
            tracing::debug!(
                dst_peer_id = peer_id,
                "peer is blacklisted, skipping hole punching"
            );
            true
        } else {
            false
        }
    }

    fn map_client_result(
        &self,
        dst_peer_id: PeerId,
        ret: Result<Option<UdpPunchSocket>, UdpHolePunchClientError>,
    ) -> Result<Option<UdpPunchSocket>, Error> {
        match ret {
            Ok(ret) => Ok(ret),
            Err(UdpHolePunchClientError::Signaling(err)) => {
                if should_blacklist_signal_error(&err) {
                    self.blacklist.insert(dst_peer_id);
                }
                Err(err.into())
            }
            Err(err) => Err(err.into()),
        }
    }

    #[tracing::instrument(skip(self, attempt))]
    async fn handle_punch_result(
        &self,
        attempt: Attempt,
        ret: Result<Option<UdpPunchSocket>, Error>,
        backoff: Option<&mut BackOff>,
        round: Option<&mut u32>,
    ) -> bool {
        let op = |rollback: bool| {
            if rollback {
                if let Some(backoff) = backoff {
                    backoff.rollback();
                }
                if let Some(round) = round {
                    *round = round.saturating_sub(1);
                }
            } else if let Some(round) = round {
                *round += 1;
            }
        };

        match ret {
            Ok(Some(socket)) => {
                let target = attempt.peer();
                let expected = self.runtime.enhanced_punch(target).then_some(target);
                let (session, url) = socket.into_connected();
                match attempt
                    .resume(async {
                        super::super::diagnostics::stage("admission");
                        self.transport_sink
                            .add_client_transport(expected, session, url)
                            .await
                    })
                    .await
                {
                    Ok(()) => {
                        attempt.finish(Reason::Admitted);
                        return true;
                    }
                    Err(err) => tracing::warn!(?err, "UDP candidate admission failed"),
                }
                attempt.finish(Reason::Failed);
                op(true);
                false
            }
            Ok(None) => {
                attempt.finish(Reason::Failed);
                tracing::info!("hole punching failed, no punched socket");
                op(false);
                false
            }
            Err(err) => {
                match err.downcast_ref::<super::UdpHolePunchSignalError>() {
                    Some(sig) => finish_signal_error(attempt, sig),
                    None => attempt.finish(Reason::Failed),
                }
                tracing::info!(?err, "hole punching failed");
                op(true);
                false
            }
        }
    }

    #[tracing::instrument(skip(self))]
    async fn cone_to_cone(self: Arc<Self>, task_info: UdpPunchTaskInfo) -> Result<(), Error> {
        let mut backoff = BackOff::new(vec![1000, 1000, 2000, 4000, 4000, 8000, 8000, 16000]);

        loop {
            if !self.wait_for_turn(&mut backoff, task_info).await {
                break;
            }

            let attempt =
                self.peer_source
                    .punches()
                    .attempt(task_info.dst_peer_id, "udp", "initiator");
            let ret = attempt
                .track(
                    "udp_cone",
                    0,
                    punch_cone_to_cone(
                        self.runtime.clone(),
                        self.signaling.clone(),
                        task_info.dst_peer_id,
                    ),
                )
                .await;
            let ret = self.map_client_result(task_info.dst_peer_id, ret);

            if self
                .handle_punch_result(attempt, ret, Some(&mut backoff), None)
                .await
            {
                break;
            }
        }

        Ok(())
    }

    #[tracing::instrument(skip(self))]
    async fn sym_to_cone(self: Arc<Self>, task_info: UdpPunchTaskInfo) -> Result<(), Error> {
        let mut backoff =
            BackOff::new(vec![1000, 1000, 2000, 4000, 4000, 8000, 8000, 16000, 64000]);
        let mut round = 0u32;
        let mut port_idx = rand::random();

        loop {
            let may_warm = round > 0
                && task_info.my_nat_type.is_hard_sym()
                && backoff.next_delay_ms() >= 2000
                && !self.should_skip_blacklisted(task_info.dst_peer_id);
            let proceed = {
                let turn = self.wait_for_turn(&mut backoff, task_info);
                tokio::pin!(turn);
                tokio::select! {
                    biased;
                    ready = &mut turn => ready,
                    _ = self.sym_to_cone_client.supplement(task_info.dst_peer_id), if may_warm => turn.await,
                }
            };
            if !proceed {
                break;
            }

            if self.try_cone_before_sym.load(Ordering::Relaxed) {
                let attempt =
                    self.peer_source
                        .punches()
                        .attempt(task_info.dst_peer_id, "udp", "initiator");
                let ret = attempt
                    .track(
                        "udp_cone",
                        0,
                        punch_cone_to_cone(
                            self.runtime.clone(),
                            self.signaling.clone(),
                            task_info.dst_peer_id,
                        ),
                    )
                    .await;
                let ret = self.map_client_result(task_info.dst_peer_id, ret);
                if self.handle_punch_result(attempt, ret, None, None).await {
                    break;
                }
                if self.should_skip_blacklisted(task_info.dst_peer_id) {
                    break;
                }
            }

            let (attempt, ret) = {
                let _lock = self.sym_punch_lock.lock().await;
                // The queue can outlive a policy update or a successful dial.
                if self.should_skip_blacklisted(task_info.dst_peer_id)
                    || !self
                        .peer_source
                        .launch_allowed(task_info.dst_peer_id, "udp")
                    || self.runtime.paired_connected(task_info.dst_peer_id)
                {
                    return Ok(());
                }
                let attempt =
                    self.peer_source
                        .punches()
                        .attempt(task_info.dst_peer_id, "udp", "initiator");
                let ret = attempt
                    .track(
                        "udp_sym_to_cone",
                        round.saturating_add(1),
                        self.sym_to_cone_client.punch_and_admit(
                            task_info.dst_peer_id,
                            round,
                            &mut port_idx,
                            task_info.my_nat_type,
                            self.transport_sink.as_ref(),
                        ),
                    )
                    .await;
                (attempt, ret)
            };
            let ret = match ret {
                Ok(super::client::SymPunchResult::Admitted) => {
                    attempt.finish(Reason::Admitted);
                    break;
                }
                Ok(super::client::SymPunchResult::Pending(socket)) => Ok(socket),
                Err(err) => Err(err),
            };
            let ret = self.map_client_result(task_info.dst_peer_id, ret);

            if self
                .handle_punch_result(attempt, ret, Some(&mut backoff), Some(&mut round))
                .await
            {
                break;
            }
        }

        Ok(())
    }

    async fn paired_udp(
        self: Arc<Self>,
        task: UdpPunchTaskInfo,
        route: super::paired::Route,
    ) -> Result<(), Error> {
        // Two bounded opportunities on the existing symmetric lock. After
        // exhaustion keep the normal longest backoff, not a five-second
        // rediscovery loop. No candidate sockets survive a round.
        let mut wait = BackOff::new(vec![1000, 1000]);
        for round in 1..=2 {
            if !self.wait_for_turn(&mut wait, task).await
                || !self.runtime.paired_allowed(route.peer)
            {
                return Ok(());
            }
            let outcome = {
                let _lock = self.sym_punch_lock.lock().await;
                if self.runtime.paired_route(route.peer).await != Some(route)
                    || !self.peer_source.launch_allowed(route.peer, "udp")
                    || self.runtime.paired_connected(route.peer)
                {
                    return Ok(());
                }
                let attempt = self
                    .peer_source
                    .punches()
                    .attempt(route.peer, "udp", "initiator");
                tracing::info!(peer=route.peer,round,kind=?route.kind,"paired UDP begin");
                let method = match route.kind {
                    super::paired::Kind::Mixed(_) => "udp_paired_mixed",
                    super::paired::Kind::Interleaved => "udp_paired_interleaved",
                };
                let ret = attempt
                    .track(
                        method,
                        round,
                        self.both_easy_sym_client
                            .punch_paired(route, self.transport_sink.as_ref()),
                    )
                    .await;
                (attempt, ret)
            };
            let (attempt, result) = outcome;
            match result {
                Ok(super::client::PairedResult::Admitted) => {
                    attempt.finish(Reason::Admitted);
                    return Ok(());
                }
                Ok(super::client::PairedResult::Retry) => {
                    attempt.finish(Reason::Retry);
                }
                Ok(super::client::PairedResult::Cancelled) => {
                    attempt.finish(Reason::Cancelled);
                    break;
                }
                Ok(super::client::PairedResult::Stop) => {
                    attempt.finish(Reason::Failed);
                    break;
                }
                Err(error) => {
                    // A rejection or transport error is not a port observation.
                    tracing::debug!(peer = route.peer, ?error, "paired UDP unavailable");
                    match error {
                        UdpHolePunchClientError::Signaling(
                            super::UdpHolePunchSignalError::InvalidServiceKey,
                        ) => attempt.unavailable(64),
                        UdpHolePunchClientError::Signaling(err) => {
                            finish_signal_error(attempt, &err)
                        }
                        _ => attempt.finish(Reason::Failed),
                    }
                    break;
                }
            }
        }
        BackOff::new(vec![64_000]).sleep_for_next_backoff().await;
        Ok(())
    }

    #[cfg(test)] // CDE-LAB
    async fn lab_trial(self: Arc<Self>, task: UdpPunchTaskInfo) -> Result<(), Error> {
        use super::client::{SymPunchResult, paired::Feedback};
        use super::lab::Trial;
        let Some(plan) = Trial::active() else {
            return Ok(());
        };
        let peer = task.dst_peer_id;
        let mut backoff = BackOff::new(vec![1000, 1000]);
        let mut feedback = Feedback::default();
        for n in 1..=2 {
            if !self.wait_for_turn(&mut backoff, task).await {
                break;
            }
            let flags = self.peer_source.p2p_policy_flags();
            if flags.disable_p2p
                || flags.disable_sym_hole_punching
                || !self.peer_source.enhanced_udp_punch(peer)
                || !plan.initiates(
                    task.my_nat_type,
                    task.dst_nat_type,
                    self.peer_source.local_peer_id(),
                    peer,
                )
            {
                break;
            }
            let attempt = self.peer_source.punches().attempt(peer, "udp", "initiator");
            tracing::info!(
                ?plan,
                ?task,
                round = n,
                local_id = self.peer_source.local_peer_id(),
                "CDE_U begin"
            );
            let result = {
                let _lock = self.sym_punch_lock.lock().await;
                self.both_easy_sym_client
                    .paired_trial(plan, task, feedback, self.transport_sink.as_ref())
                    .await
            };
            match result {
                Ok((SymPunchResult::Admitted, _)) => {
                    attempt.finish(Reason::Admitted);
                    return Ok(());
                }
                Ok((SymPunchResult::Pending(None), after)) => {
                    feedback = after;
                    attempt.finish(Reason::Retry);
                }
                other => {
                    let ret = other.map(|_| None);
                    let mapped = self.map_client_result(peer, ret);
                    self.handle_punch_result(attempt, mapped, None, None).await;
                    break;
                }
            }
        }
        // Keep the exhausted task registered. A discovery tick must not
        // create a third round. Hold no socket or lock while waiting for
        // removal by the task manager, a policy change or guest teardown.
        tracing::info!(peer, "CDE_U stopped");
        std::future::pending::<Result<(), Error>>().await
    }

    #[tracing::instrument(skip(self))]
    async fn both_easy_sym(self: Arc<Self>, task_info: UdpPunchTaskInfo) -> Result<(), Error> {
        let mut backoff =
            BackOff::new(vec![1000, 1000, 2000, 4000, 4000, 8000, 8000, 16000, 64000]);

        let mut round = super::client::EasySymRound::default();
        loop {
            if !self.wait_for_turn(&mut backoff, task_info).await {
                break;
            }

            if self.try_cone_before_sym.load(Ordering::Relaxed) {
                let attempt =
                    self.peer_source
                        .punches()
                        .attempt(task_info.dst_peer_id, "udp", "initiator");
                let ret = attempt
                    .track(
                        "udp_cone",
                        0,
                        punch_cone_to_cone(
                            self.runtime.clone(),
                            self.signaling.clone(),
                            task_info.dst_peer_id,
                        ),
                    )
                    .await;
                let ret = self.map_client_result(task_info.dst_peer_id, ret);
                if self.handle_punch_result(attempt, ret, None, None).await {
                    break;
                }
                if self.should_skip_blacklisted(task_info.dst_peer_id) {
                    break;
                }
            }

            let (attempt, ret) = {
                let _lock = self.sym_punch_lock.lock().await;
                if self.should_skip_blacklisted(task_info.dst_peer_id)
                    || !self
                        .peer_source
                        .launch_allowed(task_info.dst_peer_id, "udp")
                    || self.runtime.paired_connected(task_info.dst_peer_id)
                {
                    return Ok(());
                }
                let attempt =
                    self.peer_source
                        .punches()
                        .attempt(task_info.dst_peer_id, "udp", "initiator");
                let ret = attempt
                    .track(
                        "udp_both_regular",
                        0,
                        self.both_easy_sym_client.do_hole_punching(
                            task_info.dst_peer_id,
                            task_info.my_nat_type,
                            task_info.dst_nat_type,
                            &mut round,
                            self.transport_sink.as_ref(),
                        ),
                    )
                    .await;
                (attempt, ret)
            };
            let ret = match ret {
                Ok(super::client::SymPunchResult::Admitted) => {
                    attempt.finish(Reason::Admitted);
                    break;
                }
                Ok(super::client::SymPunchResult::Pending(socket)) => Ok(socket),
                Err(err) => Err(err),
            };
            let ret = self.map_client_result(task_info.dst_peer_id, ret);

            if round.busy {
                attempt.finish(Reason::Retry);
                backoff.rollback();
            } else if self
                .handle_punch_result(attempt, ret, Some(&mut backoff), None)
                .await
            {
                break;
            }
        }

        Ok(())
    }
}

struct UdpHolePunchPeerTaskLauncher<P, S, T, R>(Arc<UdpHolePunchConnectorData<P, S, T, R>>)
where
    P: UdpHolePunchPeerSource + 'static,
    S: UdpHolePunchSignaling + 'static,
    T: UdpHolePunchTransportSink + 'static,
    R: UdpHolePunchRuntime;

impl<P, S, T, R> Clone for UdpHolePunchPeerTaskLauncher<P, S, T, R>
where
    P: UdpHolePunchPeerSource + 'static,
    S: UdpHolePunchSignaling + 'static,
    T: UdpHolePunchTransportSink + 'static,
    R: UdpHolePunchRuntime,
{
    fn clone(&self) -> Self {
        Self(self.0.clone())
    }
}

#[async_trait::async_trait]
impl<P, S, T, R> PeerTaskLauncher for UdpHolePunchPeerTaskLauncher<P, S, T, R>
where
    P: UdpHolePunchPeerSource + 'static,
    S: UdpHolePunchSignaling + 'static,
    T: UdpHolePunchTransportSink + 'static,
    R: UdpHolePunchRuntime,
{
    type CollectPeerItem = UdpPunchTaskInfo;
    type TaskRet = ();

    async fn collect_peers_need_task(&self) -> Vec<Self::CollectPeerItem> {
        let data = &self.0;
        let stun_info = data.stun.get_stun_info();
        let my_nat_type = stun_info.udp_nat_type;
        let my_nat_type: UdpNatType = NatType::try_from(my_nat_type)
            .unwrap_or(NatType::Unknown)
            .into();
        if !my_nat_type.is_sym() {
            data.sym_to_cone_client.clear_udp_array().await;
        }

        data.blacklist.cleanup();

        let my_peer_id = data.peer_source.local_peer_id();
        let policy = data.peer_source.p2p_policy_flags();
        if !my_nat_type.is_hard_sym()
            || policy.disable_udp_hole_punching
            || policy.disable_sym_hole_punching
            || policy.disable_p2p
        {
            data.sym_to_cone_client.clear_history();
        }
        let mut candidates = data.peer_source.candidates().await;
        let book = data.peer_source.punches();
        book.retain(candidates.iter().map(|c| c.peer_id));
        candidates.retain_mut(|candidate| {
            let id = candidate.peer_id;
            if policy.disable_udp_hole_punching || !data.peer_source.allow_punch(id, "udp") {
                return false;
            }
            if !data.peer_source.enhanced_udp_punch(id)
                && let Some(flags) = candidate.feature_flag.as_mut()
            {
                // Mask only the extension on this local candidate snapshot.
                flags.kdu_paired_udp_version = None;
            }
            candidate.has_direct_connection =
                data.peer_source
                    .already_direct(id, "udp", candidate.has_direct_connection);
            true
        });
        let peers_to_connect = super::task::collect_with_observations(
            my_peer_id,
            my_nat_type,
            policy,
            candidates,
            |peer_id| data.blacklist.contains(peer_id),
            book,
            super::paired_egress(&stun_info, data.stun.as_ref()),
        );
        for task in &peers_to_connect {
            tracing::info!(
                peer_id = task.dst_peer_id,
                peer_nat_type = ?task.dst_nat_type,
                ?my_nat_type,
                "found peer to do hole punching"
            );
        }

        peers_to_connect
    }

    async fn launch_task(
        &self,
        item: Self::CollectPeerItem,
    ) -> JoinHandle<Result<Self::TaskRet, Error>> {
        let data = self.0.clone();
        let disable_sym_hole_punching = data
            .peer_source
            .p2p_policy_flags()
            .disable_sym_hole_punching;
        let punch_method = item
            .my_nat_type
            .get_punch_hole_method(item.dst_nat_type, disable_sym_hole_punching);
        let source = data.peer_source.clone();
        let mut changed = super::super::diagnostics::PunchPolicy::changes(source.policies());
        let id = item.dst_peer_id;
        let before = source.enhanced_udp_punch(id);
        let reset = data.clone();
        tokio::spawn(async move {
            let work = async move {
                #[cfg(test)] // CDE-LAB
                if punch_method == UdpPunchClientMethod::None
                    && super::lab::Trial::active().is_some()
                {
                    return data.lab_trial(item).await;
                }
                match punch_method {
                    UdpPunchClientMethod::ConeToCone => data.cone_to_cone(item).await,
                    UdpPunchClientMethod::SymToCone => data.sym_to_cone(item).await,
                    UdpPunchClientMethod::EasySymToEasySym => data.both_easy_sym(item).await,
                    UdpPunchClientMethod::None => match item.paired {
                        Some(route) => data.paired_udp(item, route).await,
                        None => Ok(()),
                    },
                }
            };
            tokio::pin!(work);
            loop {
                tokio::select! {
                    biased;
                    event = changed.changed() => {
                        let flags = source.p2p_policy_flags();
                        if event.is_err() || !source.allow_punch(id, "udp") || flags.disable_udp_hole_punching
                            || (item.paired.is_some() && flags.disable_p2p)
                            || before != source.enhanced_udp_punch(id)
                            || flags.disable_sym_hole_punching != disable_sym_hole_punching {
                            if event.is_err() || flags.disable_p2p || flags.disable_udp_hole_punching
                                || flags.disable_sym_hole_punching || (source.allow_punch(id, "udp") && before != source.enhanced_udp_punch(id)) {
                                reset.sym_to_cone_client.clear_history();
                            }
                            return Ok(());
                        }
                    }
                    result = &mut work => return result,
                }
            }
        })
    }

    async fn all_task_done(&self) {
        self.0.sym_to_cone_client.clear_udp_array().await;
    }

    fn loop_interval_ms(&self) -> u64 {
        5000
    }
}

pub struct UdpHolePunchConnector<P, S, T, R>
where
    P: UdpHolePunchPeerSource + 'static,
    S: UdpHolePunchSignaling + 'static,
    T: UdpHolePunchTransportSink + 'static,
    R: UdpHolePunchRuntime,
{
    client: PeerTaskManager<UdpHolePunchPeerTaskLauncher<P, S, T, R>>,
}

impl<P, S, T, R> UdpHolePunchConnector<P, S, T, R>
where
    P: UdpHolePunchPeerSource + 'static,
    S: UdpHolePunchSignaling + 'static,
    T: UdpHolePunchTransportSink + 'static,
    R: UdpHolePunchRuntime,
{
    pub fn new(
        peer_source: Arc<P>,
        signaling: Arc<S>,
        transport_sink: Arc<T>,
        runtime: Arc<R>,
        stun: Arc<dyn StunInfoProvider>,
        sym_punch_lock: UdpSymPunchLock,
        external_signal: Option<Arc<ExternalTaskSignal>>,
    ) -> Self {
        let parts = Arc::new(UdpHolePunchConnectorParts {
            peer_source,
            signaling,
            transport_sink,
            runtime,
            stun,
            sym_punch_lock,
            try_cone_before_sym: AtomicBool::new(true),
        });
        let data = UdpHolePunchConnectorData::new(parts);
        Self {
            client: PeerTaskManager::new_with_external_signal(
                UdpHolePunchPeerTaskLauncher(data),
                external_signal,
            ),
        }
    }

    pub fn run_as_client(&self) {
        self.client.start();
    }

    pub async fn stop(&self) {
        self.client.stop().await;
    }
}

#[cfg(test)]
mod tests {
    use super::UdpSymPunchLock;

    #[test]
    fn symmetric_punch_locks_are_scoped_per_instance() {
        let first = UdpSymPunchLock::default();
        let first_clone = first.clone();
        let second = UdpSymPunchLock::default();

        let _first_guard = first.try_lock().unwrap();
        assert!(first_clone.try_lock().is_err());
        assert!(second.try_lock().is_ok());
    }
    #[test]
    fn signal_errors_distinguish_no_service_busy_timeout_rpc_error_and_cancel() {
        use crate::connectivity::hole_punch::{
            diagnostics::{PunchBook, Reason},
            udp::{BLACKLIST_TIMEOUT_SEC, UdpHolePunchSignalError, runtime::SYM_PUNCH_BUSY},
        };
        let book = PunchBook::default();
        let cases = [
            (
                1,
                UdpHolePunchSignalError::InvalidServiceKey,
                "no_service",
                true,
            ),
            (
                2,
                UdpHolePunchSignalError::RemoteRejected(SYM_PUNCH_BUSY.into()),
                "retry",
                false,
            ),
            (3, UdpHolePunchSignalError::Timeout, "rpc_timeout", false),
            (
                4,
                UdpHolePunchSignalError::RemoteRejected("denied".into()),
                "rpc_error",
                false,
            ),
            (
                5,
                UdpHolePunchSignalError::Transport("broken pipe".into()),
                "rpc_error",
                false,
            ),
        ];
        for (peer, err, expected, cooled) in cases {
            let attempt = book.attempt(peer, "udp", "initiator");
            super::finish_signal_error(attempt, &err);
            let row = book.snapshot(&[peer]).remove(0);
            assert_eq!(row.outcome, expected);
            if cooled {
                assert_eq!(row.decision, "retry");
                assert_eq!(row.retry_at - row.attempt_at, BLACKLIST_TIMEOUT_SEC as i64);
            } else {
                assert_eq!(row.retry_at, 0);
            }
        }
        // 已直连状态下，先前的挂起尝试被取消不得覆盖 admitted。
        let pending = book.attempt(6, "udp", "initiator");
        book.admitted(6, "udp", "direct-1");
        drop(pending);
        let row = book.snapshot(&[6]).remove(0);
        assert_eq!(row.outcome, "admitted");
        // 未直连时的真实在途取消仍记为 cancelled。
        let in_flight = book.attempt(7, "udp", "initiator");
        drop(in_flight);
        assert_eq!(book.snapshot(&[7])[0].outcome, "cancelled");
        // 普通无回包仍记为 failed（与中继兜底区分，不混入 rpc_error）。
        book.attempt(8, "udp", "initiator").finish(Reason::Failed);
        assert_eq!(book.snapshot(&[8])[0].outcome, "failed");
    }
}
