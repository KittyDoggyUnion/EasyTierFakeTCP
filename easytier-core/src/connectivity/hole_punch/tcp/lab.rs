//! Test-only, two-member experiment. No peer capability is inferred from
//! ordinary route flags. The isolated launcher must first check both binaries
//! and explicitly opt BOTH processes into the same comparison. Mixed versions,
//! unknown capability and normal builds all keep the existing scheduler.
use super::*;
use crate::socket::tcp::VirtualTcpSocket;
use std::sync::Weak;

#[path = "hybrid.rs"]
pub(super) mod hybrid;
#[path = "initial_frame.rs"]
pub(super) mod initial_frame;
#[path = "paired.rs"]
pub(super) mod paired;
#[path = "schedule.rs"]
mod schedule;
#[path = "trial.rs"]
mod trial;
use trial::{Budget, Mode, Sample};

// Only the explicit detached exporter changes this together with both RPC
// types. An ordinary lab export has no step-aware transport.
const STEP_WIRE: bool = false;

#[derive(Clone, Copy, PartialEq, Eq)]
pub(super) enum Role {
    Initiator,
    Responder,
}

impl Role {
    fn name(self) -> &'static str {
        match self {
            Self::Initiator => "initiator",
            Self::Responder => "responder",
        }
    }
}

fn permitted(flags: P2pPolicyFlags, candidate: &TcpPunchCandidate) -> bool {
    !flags.disable_p2p
        && !flags.disable_sym_hole_punching
        && candidate.feature_flag.as_ref().is_some_and(|f| {
            !f.disable_p2p && !f.is_public_server && f.overlay_owner_peer_id.is_none()
        })
}

fn isolated(stun: &dyn StunInfoProvider) -> bool {
    stun.get_stun_info()
        .public_ip
        .iter()
        .any(|ip| matches!(ip.as_str(), "198.18.1.2" | "198.18.2.2"))
}

// Recheck at execution time, including on the RPC side. A one-sided
// symmetric pair must still use the original responder.
#[async_trait]
trait Observer: Send + Sync {
    async fn paired(
        &self,
        peer: PeerId,
        protocol: TcpPunchTransport,
        role: Role,
    ) -> anyhow::Result<bool>;
}

#[async_trait]
impl<P: TcpHolePunchPeerSource> Observer for Weak<P> {
    async fn paired(
        &self,
        peer: PeerId,
        protocol: TcpPunchTransport,
        role: Role,
    ) -> anyhow::Result<bool> {
        let source = self.upgrade().context("airlab peer source stopped")?;
        let remote = source
            .candidates()
            .await
            .into_iter()
            .find(|c| c.peer_id == peer)
            .context("airlab peer missing")?;
        anyhow::ensure!(
            remote.tcp_nat_type != NatType::Unknown,
            "missing peer TCP observation"
        );
        if !is_symmetric_tcp_nat(remote.tcp_nat_type) {
            return Ok(false);
        }
        let local = source.local_peer_id();
        let flags = source.p2p_policy_flags();
        let enabled = match protocol {
            TcpPunchTransport::Tcp => !source.tcp_hole_punching_disabled(),
            TcpPunchTransport::FakeTcp => !flags.disable_faketcp_hole_punching,
        };
        anyhow::ensure!(
            enabled
                && permitted(flags, &remote)
                && local != peer
                && (local < peer) == (role == Role::Initiator)
                && source.allow_punch(peer, protocol.name())
                && !source.already_direct(peer, protocol.name(), remote.has_direct_connection),
            "airlab TCP pair or role no longer eligible"
        );
        Ok(true)
    }
}

#[derive(Default)]
struct State {
    budget: Budget,
    previous: Option<(Sample, Instant)>,
    classification: Option<(i64, [SocketAddr; 3])>,
    agreed: Option<schedule::Steps>,
}

pub(super) struct Session {
    mode: Option<Mode>,
    peers: Box<dyn Observer>,
    protocol: TcpPunchTransport,
    state: Mutex<State>,
}

impl Session {
    pub(super) fn new<P: TcpHolePunchPeerSource>(
        source: &Arc<P>,
        protocol: TcpPunchTransport,
    ) -> Arc<Self> {
        Arc::new(Self {
            mode: std::env::var("KDU_E_LAB")
                .ok()
                .as_deref()
                .and_then(Mode::parse)
                .filter(|mode| !mode.uses_steps() || STEP_WIRE)
                .filter(|mode| {
                    !mode.combined()
                        || match protocol {
                            TcpPunchTransport::Tcp => {
                                source.p2p_policy_flags().disable_faketcp_hole_punching
                            }
                            TcpPunchTransport::FakeTcp => source.tcp_hole_punching_disabled(),
                        }
                }),
            peers: Box::new(Arc::downgrade(source)),
            protocol,
            state: Mutex::default(),
        })
    }

    pub(super) fn schedule(
        &self,
        local: PeerId,
        candidate: &TcpPunchCandidate,
        flags: P2pPolicyFlags,
        stun: &dyn StunInfoProvider,
    ) -> bool {
        self.mode.is_some()
            && local < candidate.peer_id
            && permitted(flags, candidate)
            && isolated(stun)
            && self
                .state
                .lock()
                .unwrap()
                .budget
                .eligible(candidate.peer_id)
    }

    pub(super) async fn reserve(
        self: &Arc<Self>,
        peer: Option<PeerId>,
        local_nat: NatType,
        role: Role,
        stun: &dyn StunInfoProvider,
    ) -> anyhow::Result<Option<Round>> {
        let Some(mode) = self.mode.filter(|_| is_symmetric_tcp_nat(local_nat)) else {
            return Ok(None);
        };
        let peer = peer.context("missing airlab caller")?;
        if !self.peers.paired(peer, self.protocol, role).await? {
            return Ok(None);
        }
        anyhow::ensure!(
            isolated(stun),
            "requires an isolated airlab TCP observation"
        );
        let classification = (mode == Mode::Calibrated || mode.uses_steps())
            .then(|| stun.tcp_trial_history())
            .flatten();
        let mut state = self.state.lock().unwrap();
        let number = state
            .budget
            .reserve(peer)
            .context("busy or exhausted airlab TCP budget")?;
        let previous = state.previous.take();
        let agreed = state.agreed.take();
        let saved = if number == 1 {
            state.classification = classification;
            classification
        } else {
            state
                .classification
                .take()
                .filter(|&prior| Some(prior) == classification)
        };
        if !mode.front_loaded() {
            tracing::info!(
                "CDE_E stage=begin protocol={} role={} peer={} round={} mode={:?}",
                self.protocol.name(),
                role.name(),
                peer,
                number,
                mode
            );
        }
        Ok(Some(Round {
            reserved: Instant::now(),
            session: self.clone(),
            mode,
            peer,
            role,
            number,
            previous,
            classification: saved,
            agreed,
            exchange: None,
            current: None,
            target: None,
            progress: Default::default(),
            first_copy_sent: initial_frame::budget(
                self.protocol,
                std::env::var("KDU_E_FIRST_FRAME").ok().as_deref(),
            ),
            contacted: AtomicBool::new(false),
            elapsed: AtomicBool::new(false),
            finished: false,
        }))
    }
}

// Public only in the test module, so the existing internal TCP helpers can
// accept a borrowed observer when compiled in the isolated harness.
pub struct Round {
    reserved: Instant,
    session: Arc<Session>,
    mode: Mode,
    peer: PeerId,
    role: Role,
    number: u8,
    previous: Option<(Sample, Instant)>,
    classification: Option<(i64, [SocketAddr; 3])>,
    agreed: Option<schedule::Steps>,
    exchange: Option<(Sample, schedule::Decision)>,
    current: Option<(Sample, Instant)>,
    target: Option<SocketAddr>,
    progress: Arc<std::sync::atomic::AtomicU8>,
    // One allowance across simultaneous open and any fallback accept.
    first_copy_sent: Option<Arc<initial_frame::Allowance>>,
    contacted: AtomicBool,
    elapsed: AtomicBool,
    finished: bool,
}

impl Round {
    fn prior(&self) -> Option<schedule::Prior> {
        self.previous.map(|(sample, at)| schedule::Prior {
            sample,
            age: at.elapsed(),
            agreed: self.agreed,
        })
    }
}

// These two adapters are invoked only by the optional detached schema.
// Both peers recompute the validity of their own observation at use time.
#[allow(dead_code)]
pub(super) fn check_request(round: &Option<Round>, incoming: Option<i32>) -> anyhow::Result<()> {
    if let Some(value) = incoming {
        anyhow::ensure!(
            STEP_WIRE
                && matches!(value, -8..=-1 | 1..=8)
                && round
                    .as_ref()
                    .is_some_and(|r| { r.role == Role::Responder && r.mode.uses_steps() }),
            "unavailable or invalid signed TCP step"
        );
    }
    Ok(())
}

#[allow(dead_code)]
pub(super) fn step_offer(
    round: &Option<Round>,
    bound: u16,
    local: SocketAddr,
    stun: &dyn StunInfoProvider,
) -> anyhow::Result<Option<i32>> {
    let Some(r) = round.as_ref().filter(|r| r.mode.uses_steps()) else {
        return Ok(None);
    };
    let info = stun.get_stun_info();
    anyhow::ensure!(
        STEP_WIRE
            && trial::side(local).is_some()
            && is_symmetric_tcp_nat(info.tcp_nat_type())
            && info.public_ip.contains(&local.ip().to_string())
            && (r.number == 1) == r.previous.is_none()
            && r.reserved.elapsed() <= Duration::from_secs(5),
        "unavailable or stale paired measurement"
    );
    let history = r
        .classification
        .filter(|&h| stun.tcp_trial_history() == Some(h))
        .map(|(_, history)| history);
    Ok(schedule::offer_for(
        r.mode,
        history,
        r.prior(),
        bound,
        local,
    ))
}

#[allow(dead_code)]
pub(super) fn step_exchange(
    round: &mut Option<Round>,
    bound: u16,
    local: SocketAddr,
    remote: SocketAddr,
    sent: Option<i32>,
    received: Option<i32>,
    stun: &dyn StunInfoProvider,
) -> anyhow::Result<Option<i32>> {
    if !round.as_ref().is_some_and(|r| r.mode.uses_steps()) {
        anyhow::ensure!(
            sent.is_none() && received.is_none(),
            "unexpected step outside paired test"
        );
        return Ok(None);
    }
    let sample = Sample {
        bound,
        local,
        remote,
    };
    let local = step_offer(round, sample.bound, sample.local, stun)?;
    let r = round.as_mut().context("missing paired attempt")?;
    anyhow::ensure!(
        r.exchange.is_none() && (r.role == Role::Responder || local == sent),
        "duplicate or changed observation"
    );
    let choice = schedule::select(r.mode, r.prior(), sample, local, received)
        .context("unusable step or endpoint")?;
    let send = if r.role == Role::Responder {
        choice.reply()
    } else {
        sent
    };
    tracing::info!(
        "CDE_E stage=exchange protocol={} role={} peer={} round={} sent={} received={} history={:?} decision={:?}",
        r.session.protocol.name(),
        r.role.name(),
        r.peer,
        r.number,
        send.unwrap_or(0),
        received.unwrap_or(0),
        r.classification.map(|x| x.1),
        choice.reason
    );
    r.exchange = Some((sample, choice));
    Ok(send)
}

pub(super) fn choose(
    round: &mut Option<Round>,
    bound: u16,
    local: SocketAddr,
    remote: SocketAddr,
) -> anyhow::Result<SocketAddr> {
    let Some(round) = round else {
        return Ok(remote);
    };
    let sample = Sample {
        local,
        remote,
        bound,
    };
    let previous = round.previous.map(|(s, t)| (s, t.elapsed()));
    let (target, evidence) = if round.mode.uses_steps() {
        let (observed, choice) = round.exchange.context("missing step decision")?;
        anyhow::ensure!(observed == sample, "observation no longer matches binding");
        Some((choice.target, choice.reason))
    } else if round.mode == Mode::Calibrated {
        let history = round.previous.and(round.classification.map(|x| x.1));
        tracing::info!(?history, "CDE_E stage=calibration");
        trial::with_history(round.mode, previous, sample, history)
    } else {
        trial::decide(round.mode, previous, sample)
    }
    .context("invalid or non-laboratory TCP anchors")?;
    tracing::info!(
        "CDE_E stage=plan protocol={} role={} peer={} round={} mode={:?} bound={} local={} remote={} target={} age_ms={} evidence={:?}",
        round.session.protocol.name(),
        round.role.name(),
        round.peer,
        round.number,
        round.mode,
        bound,
        local,
        remote,
        target,
        previous.map_or(0, |(_, age)| age.as_millis()),
        evidence
    );
    round.current = Some((sample, Instant::now()));
    round.target = Some(target);
    Ok(target)
}

impl Round {
    pub(super) fn connected<S: VirtualTcpSocket>(
        &self,
        socket: &S,
        route: &str,
    ) -> anyhow::Result<()> {
        self.check_socket(socket, route, self.target)
    }

    fn check_socket<S: VirtualTcpSocket>(
        &self,
        socket: &S,
        route: &str,
        selected: Option<SocketAddr>,
    ) -> anyhow::Result<()> {
        self.contacted.store(true, Ordering::Relaxed);
        let local = socket.local_addr()?;
        let peer = socket.peer_addr()?;
        let label = socket.transport_label().unwrap_or("tcp");
        let valid = self.current.is_some_and(|(s, _)| local.port() == s.bound)
            && selected == Some(peer)
            && super::super::diagnostics::tunnel_protocol(label)
                == Some(self.session.protocol.name());
        tracing::info!(
            "CDE_E stage=socket protocol={} role={} peer={} round={} route={} local={} remote={} label={} valid={}",
            self.session.protocol.name(),
            self.role.name(),
            self.peer,
            self.number,
            route,
            local,
            peer,
            label,
            valid
        );
        anyhow::ensure!(valid, "airlab TCP tuple or transport mismatch");
        Ok(())
    }

    pub(super) fn dial<S: VirtualTcpSocket, E>(
        &self,
        attempt: u32,
        result: &Result<anyhow::Result<S>, E>,
    ) -> anyhow::Result<()> {
        match result {
            Ok(Ok(socket)) => self.connected(socket, "connect"),
            Err(_) => {
                let progress = self.progress.swap(0, Ordering::Relaxed);
                if !empty_dial(self.session.protocol, progress) {
                    self.contacted.store(true, Ordering::Relaxed);
                    tracing::info!(progress, "CDE_E driver_timeout");
                    anyhow::bail!("timeout before capture or after OS connect");
                }
                self.elapsed.store(true, Ordering::Relaxed);
                tracing::info!(
                    "CDE_E stage=timeout protocol={} role={} peer={} round={} dial={}",
                    self.session.protocol.name(),
                    self.role.name(),
                    self.peer,
                    self.number,
                    attempt
                );
                Ok(())
            }
            Ok(Err(error)) => {
                self.contacted.store(true, Ordering::Relaxed);
                let kind = error
                    .downcast_ref::<std::io::Error>()
                    .map(std::io::Error::kind);
                tracing::info!(
                    "CDE_E stage=socket_error protocol={} role={} peer={} round={} dial={} kind={:?}",
                    self.session.protocol.name(),
                    self.role.name(),
                    self.peer,
                    self.number,
                    attempt,
                    kind
                );
                anyhow::bail!("airlab TCP socket or driver error")
            }
        }
    }

    pub(super) fn empty_timeout(&self) -> bool {
        self.progress.load(Ordering::Relaxed) < 2
            && self.elapsed.load(Ordering::Relaxed)
            && !self.contacted.load(Ordering::Relaxed)
            && self.current.is_some()
    }

    fn record(&mut self, outcome: &str, timeout: bool) {
        let unobserved = timeout && self.empty_timeout();
        let mut state = self.session.state.lock().unwrap();
        state.budget.finish(unobserved);
        if !unobserved || self.number == 2 {
            state.classification = None;
        }
        state.previous = if unobserved && self.number == 1 && !self.mode.front_loaded() {
            self.current
        } else {
            None
        };
        state.agreed = state.previous.and_then(|_| self.exchange?.1.agreed);
        self.finished = true;
        tracing::info!(
            "CDE_E stage=finish protocol={} role={} peer={} round={} outcome={} saved={}",
            self.session.protocol.name(),
            self.role.name(),
            self.peer,
            self.number,
            outcome,
            state.previous.is_some()
        );
    }

    pub(super) fn complete(mut self, admitted: bool) {
        self.record(
            if admitted {
                "admitted"
            } else if self.contacted.load(Ordering::Relaxed) {
                "socket_or_session_failure"
            } else {
                "no_candidate"
            },
            !admitted,
        );
    }
}

impl Drop for Round {
    fn drop(&mut self) {
        if !self.finished {
            self.record("stopped", false);
        }
    }
}

pub(super) async fn guarded(
    round: &Option<Round>,
    policies: &dyn super::super::diagnostics::PunchPolicy,
    operation: impl std::future::Future<Output = anyhow::Result<()>>,
) -> anyhow::Result<()> {
    let Some(round) = round else {
        return operation.await;
    };
    guarded_attempt(round, policies, operation).await
}

async fn guarded_attempt(
    round: &Round,
    policies: &dyn super::super::diagnostics::PunchPolicy,
    operation: impl std::future::Future<Output = anyhow::Result<()>>,
) -> anyhow::Result<()> {
    let mut changes = policies.changes();
    let allowed = || {
        policies
            .mode(round.peer)
            .permits(Some(round.session.protocol.name()))
    };
    anyhow::ensure!(allowed(), "airlab policy changed");
    tokio::pin!(operation);
    loop {
        tokio::select! {
            biased;
            update=changes.changed()=>{
                if update.is_err() || !allowed(){
                    round.contacted.store(true,Ordering::Relaxed);
                    anyhow::bail!("airlab responder cancelled by policy")
                }
            }
            result=&mut operation => return result,
        }
    }
}

// Scope the expected peer and the current dial's observations to the future
// that owns the socket. No process-wide "last peer" or shared NAT history.
tokio::task_local! {
    static ACTIVE: (PeerId, Arc<std::sync::atomic::AtomicU8>, Option<Arc<initial_frame::Allowance>>);
}

/// Called by the instrumented FakeTCP runtime in the detached Linux harness.
/// False means capture is ready. True means the OS connection completed.
pub fn record_driver_progress(connected: bool) {
    let _ = ACTIVE.try_with(|(_, state, _)| {
        state.fetch_max(if connected { 2 } else { 1 }, Ordering::Relaxed);
    });
}

pub(crate) fn matches_peer(actual: PeerId, same_network: bool) -> bool {
    ACTIVE
        .try_with(|(expected, _, allowance)| {
            let ok = same_network && *expected == actual;
            if let Some(allowance) = allowance {
                allowance.checked_identity(ok);
            }
            tracing::info!(?actual, ?expected, ok, "CDE_E identity");
            ok
        })
        .unwrap_or(true)
}

pub(super) async fn scoped<F: std::future::Future>(round: Option<&Round>, task: F) -> F::Output {
    let Some(round) = round else {
        return task.await;
    };
    let expected = round.peer;
    ACTIVE
        .scope(
            (
                expected,
                round.progress.clone(),
                round.first_copy_sent.clone(),
            ),
            task,
        )
        .await
}

fn empty_dial(protocol: TcpPunchTransport, status: u8) -> bool {
    match protocol {
        TcpPunchTransport::Tcp => status == 0,
        TcpPunchTransport::FakeTcp => status == 1,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[tokio::test]
    async fn expected_peer_and_driver_state_end_with_the_test_attempt() {
        let progress = Arc::new(std::sync::atomic::AtomicU8::new(0));
        ACTIVE
            .scope((77, progress.clone(), None), async {
                assert!(matches_peer(77, true));
                assert!(!matches_peer(76, true));
                assert!(!matches_peer(77, false));
                record_driver_progress(false);
                assert_eq!(progress.load(Ordering::Relaxed), 1);
                record_driver_progress(true);
                record_driver_progress(false);
                assert_eq!(progress.load(Ordering::Relaxed), 2);
            })
            .await;
        assert!(matches_peer(78, true));
        assert!(ACTIVE.try_with(|_| ()).is_err());
    }

    #[test]
    fn driver_setup_and_post_connect_timeouts_do_not_train_a_second_round() {
        assert!(!empty_dial(TcpPunchTransport::FakeTcp, 0));
        assert!(empty_dial(TcpPunchTransport::FakeTcp, 1));
        assert!(!empty_dial(TcpPunchTransport::FakeTcp, 2));
        assert!(empty_dial(TcpPunchTransport::Tcp, 0));
    }
}
