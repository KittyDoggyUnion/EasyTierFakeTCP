//! Negotiated TCP and FakeTCP simultaneous open for two symmetric IPv4 mappings.
//! No route capability is inferred from an application version or network name.
use super::*;
use crate::socket::tcp::VirtualTcpSocket;
use std::{collections::HashMap, sync::Weak};

#[path = "hybrid.rs"]
pub(super) mod hybrid;
#[path = "initial_frame.rs"]
pub(super) mod initial_frame;
#[path = "schedule.rs"]
mod schedule;
#[allow(dead_code)]
#[path = "trial.rs"]
mod trial;
use trial::{Mode, Sample};

#[derive(Clone, Copy, PartialEq, Eq)]
pub(super) enum Role { Initiator, Responder }
impl Role {
    fn name(self) -> &'static str {
        match self { Self::Initiator=>"initiator", Self::Responder=>"responder" }
    }
}

pub(crate) fn advertise(out: &mut PeerFeatureFlag, flags: &crate::proto::common::Flags, owned: bool) {
    let eligible = cfg!(feature="tcp-hole-punch") && owned && !flags.disable_p2p
        && !flags.disable_sym_hole_punching && !out.is_public_server && out.overlay_owner_peer_id.is_none();
    out.kdu_tcp_punch_v1 = (eligible && flags.enable_enhanced_tcp_punch && !flags.disable_tcp_hole_punching).then_some(true);
    out.kdu_faketcp_punch_v1 = (eligible && flags.enable_enhanced_faketcp_punch && !flags.disable_faketcp_hole_punching).then_some(true);
}

pub(crate) fn supports(f: &PeerFeatureFlag, protocol: TcpPunchTransport) -> bool {
    !f.disable_p2p && !f.is_public_server && f.overlay_owner_peer_id.is_none() &&
    match protocol {
        TcpPunchTransport::Tcp => f.kdu_tcp_punch_v1 == Some(true),
        TcpPunchTransport::FakeTcp => f.kdu_faketcp_punch_v1 == Some(true),
    }
}

fn permitted(me:PeerId, c:&TcpPunchCandidate, protocol:TcpPunchTransport, role:Role) -> bool {
    me != c.peer_id && (me<c.peer_id)==(role==Role::Initiator)
        && is_symmetric_tcp_nat(c.tcp_nat_type)
        && c.feature_flag.as_ref().is_some_and(|f| supports(f,protocol))
}
#[async_trait]
trait Observer: Send + Sync {
    fn revision(&self) -> Option<u64>;
    fn enabled(&self, peer:PeerId, protocol:TcpPunchTransport)->bool;
    async fn paired(&self,peer:PeerId,protocol:TcpPunchTransport,role:Role)->anyhow::Result<bool>;
}
#[async_trait]
impl<P:TcpHolePunchPeerSource> Observer for Weak<P> {
    fn revision(&self) -> Option<u64> {
        let source = self.upgrade()?;
        let changes = super::super::diagnostics::PunchPolicy::changes(source.policies());
        let revision = *changes.borrow();
        Some(revision)
    }
    fn enabled(&self,peer:PeerId,protocol:TcpPunchTransport)->bool {
        self.upgrade().is_some_and(|source| source.enhanced_tcp_allowed(protocol) && source.allow_punch(peer,protocol.name()))
    }
    async fn paired(&self,peer:PeerId,protocol:TcpPunchTransport,role:Role)->anyhow::Result<bool> {
        let source=self.upgrade().context("TCP peer source stopped")?;
        let Some(remote)=source.candidates().await.into_iter().find(|c|c.peer_id==peer) else { return Ok(false) };
        Ok(self.enabled(peer,protocol) && permitted(source.local_peer_id(),&remote,protocol,role)
            && !source.already_direct(peer,protocol.name(),remote.has_direct_connection))
    }
}

type History = (i64, [SocketAddr; 3]);

#[derive(Clone, Copy)]
struct Saved {
    role: Role,
    revision: u64,
    sample: Sample,
    at: Instant,
    agreed: Option<schedule::Steps>,
    history: Option<History>,
    confirmed: bool,
}

#[derive(Clone, Copy)]
struct Remembered {
    role: Role,
    revision: u64,
    history: History,
    miss: schedule::Miss,
}

const WINDOW: Duration = Duration::from_secs(24);

#[derive(Default)]
struct State {
    running: bool,
    retry: Option<Saved>,
    blocked_until: Option<Instant>,
    memory: Option<Remembered>,
}

impl State {
    fn active(&self, now: Instant) -> bool {
        self.running
            || self
                .retry
                .is_some_and(|p| now.duration_since(p.at) <= WINDOW)
    }

    fn blocked(&self, now: Instant) -> bool {
        self.blocked_until.is_some_and(|t| t > now)
    }

    fn retain(&self, now: Instant) -> bool {
        self.active(now) || self.blocked(now) ||
            // A hint is usable for one window after the normal cooldown.
            // Its lifetime neither schedules a dial nor extends the block.
            (self.memory.is_some() && self.blocked_until.is_some_and(|t| now <= t + WINDOW))
    }
}

// Both transports share one in-flight slot per peer. Only fully silent first
// attempts own a second turn. Never let one peer spend another peer's budget.
#[derive(Default)]
pub(super) struct Rounds(Mutex<HashMap<(PeerId, TcpPunchTransport), State>>);

impl Rounds {
    fn available(&self, id: PeerId, protocol: TcpPunchTransport) -> bool {
        let now = Instant::now();
        let states = self.0.lock().unwrap();
        !states.get(&(id, protocol)).is_some_and(|s| s.blocked(now))
            && !states
                .get(&(id, other(protocol)))
                .is_some_and(|s| s.active(now))
    }

    fn claim(
        &self,
        id: PeerId,
        protocol: TcpPunchTransport,
        number: u32,
    ) -> anyhow::Result<(Option<Saved>, Option<Remembered>)> {
        let mut states = self.0.lock().unwrap();
        let now = Instant::now();
        states.retain(|_, s| s.retain(now));
        anyhow::ensure!(
            !states
                .get(&(id, other(protocol)))
                .is_some_and(|s| s.active(now)),
            "other TCP transport busy"
        );
        let key = (id, protocol);
        let retry = match number {
            1 => {
                anyhow::ensure!(
                    !states
                        .get(&key)
                        .is_some_and(|s| s.active(now) || s.blocked(now)),
                    "TCP attempt already in progress or cooling down"
                );
                None
            }
            2 => {
                let s = states.get(&key).context("no matching TCP round")?;
                anyhow::ensure!(
                    !s.running
                        && s.retry
                            .is_some_and(|p| now.duration_since(p.at) >= Duration::from_secs(3)),
                    "invalid TCP retry"
                );
                s.retry
            }
            _ => anyhow::bail!("unsupported TCP round"),
        };
        let old = states.insert(
            key,
            State {
                running: true,
                ..Default::default()
            },
        );
        Ok((retry, old.and_then(|s| s.memory)))
    }

    fn finish(
        &self,
        id: PeerId,
        protocol: TcpPunchTransport,
        retry: Option<Saved>,
        success: bool,
        memory: Option<Remembered>,
    ) {
        let mut map = self.0.lock().unwrap();
        let key = (id, protocol);
        if success {
            map.remove(&key);
        } else {
            map.insert(
                key,
                State {
                    running: false,
                    retry,
                    blocked_until: retry.is_none().then(|| Instant::now() + WINDOW),
                    memory,
                },
            );
        }
    }
}

fn other(p:TcpPunchTransport)->TcpPunchTransport {
    match p {TcpPunchTransport::Tcp=>TcpPunchTransport::FakeTcp,TcpPunchTransport::FakeTcp=>TcpPunchTransport::Tcp}
}
pub(super) struct Session {
    peers:Box<dyn Observer>,
    protocol:TcpPunchTransport,
    rounds:Arc<Rounds>,
}
impl Session {
    pub(super) fn new<P:TcpHolePunchPeerSource>(source:&Arc<P>,protocol:TcpPunchTransport,rounds:Arc<Rounds>)->Arc<Self>{
        Arc::new(Self{peers:Box::new(Arc::downgrade(source)),protocol,rounds})
    }
    pub(super) fn schedule(&self,me:PeerId,c:&TcpPunchCandidate)->bool {
        self.peers.enabled(c.peer_id,self.protocol) && permitted(me,c,self.protocol,Role::Initiator)
            && self.rounds.available(c.peer_id,self.protocol)
    }
    pub(super) async fn reserve(
        self: &Arc<Self>,
        peer: PeerId,
        role: Role,
        number: u32,
        stun: &dyn StunInfoProvider,
    ) -> anyhow::Result<Round> {
        anyhow::ensure!(
            is_symmetric_tcp_nat(stun.get_stun_info().tcp_nat_type())
                && self.peers.paired(peer, self.protocol, role).await?,
            "TCP pair unavailable"
        );
        let history = stun.tcp_trial_history();
        let revision = self.peers.revision().context("TCP peer source stopped")?;
        let (saved, memory) = self.rounds.claim(peer, self.protocol, number)?;
        // A retry still owns its original slot, not the right to apply
        // earlier predictions under a different policy or direction.
        let classification = match saved {
            Some(p) => history.filter(|h| {
                p.role == role && p.revision == revision && Some(*h) == p.history
            }),
            None => history,
        };
        let miss = memory
            .filter(|m| {
                m.role == role && m.revision == revision && Some(m.history) == classification
            })
            .map(|m| m.miss);
        Ok(Round {
            reserved: Instant::now(),
            coordination: Duration::ZERO,
            session: self.clone(),
            mode: Mode::Hybrid,
            peer,
            role,
            number,
            previous: saved.map(|s| (s.sample, s.at)),
            classification,
            agreed: saved.and_then(|s| s.agreed),
            extended: saved.is_none_or(|v| v.confirmed),
            miss,
            revision,
            held: None,
            exchange: None,
            current: None,
            target: None,
            progress: Default::default(),
            first_copy_sent: initial_frame::budget(self.protocol, Some("2")),
            contacted: AtomicBool::new(false),
            elapsed: AtomicBool::new(false),
            finished: false,
        })
    }
}

pub(super) struct Round {
    pub(super) coordination: Duration,
    reserved:Instant, session:Arc<Session>, mode:Mode, peer:PeerId, role:Role,
    pub(super) number:u32,
    previous:Option<(Sample,Instant)>,classification:Option<History>,agreed:Option<schedule::Steps>,
    exchange:Option<(Sample,schedule::Decision)>,current:Option<(Sample,Instant)>,target:Option<SocketAddr>,
    // Only a mutual first exchange permits a retained step on a retry.
    extended: bool,
    revision: u64,
    miss: Option<schedule::Miss>,
    held: Option<bool>,
    progress:Arc<std::sync::atomic::AtomicU8>,
    first_copy_sent:Option<Arc<initial_frame::Allowance>>,
    contacted:AtomicBool,elapsed:AtomicBool,finished:bool,
}

// Presence and false have distinct meanings on the wire. A legacy peer
// understands a numeric step but cannot coordinate a measured reserve.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub(super) struct Step {
    pub(super) value: Option<i32>,
    pub(super) held: Option<bool>,
}

impl Step {
    pub(super) fn parse(
        number: Option<u32>,
        value: Option<i32>,
        held: Option<bool>,
    ) -> anyhow::Result<Self> {
        anyhow::ensure!(
            matches!(number, None | Some(1 | 2))
                && value.is_none_or(|v| number.is_some() && matches!(v, -8..=-1 | 1..=8))
                && (held.is_none() || value.is_some()),
            "invalid enhanced TCP fields"
        );
        Ok(Self { value, held })
    }

    fn offer(value: Option<i32>, held: bool, extended: bool) -> Self {
        if value.is_none() || (held && !extended) {
            return Self::default();
        }
        Self {
            value,
            held: extended.then_some(held),
        }
    }

    fn reconcile(self, other: Self) -> (Option<i32>, Option<i32>, Option<bool>) {
        match (self.held, other.held) {
            (Some(local), Some(remote)) => (self.value, other.value, Some(local || remote)),
            // A step older than the legacy limit must never train the other
            // end's next round if either side did not opt into the extension.
            (Some(true), None) | (None, Some(true)) => (None, None, None),
            _ => (self.value, other.value, None),
        }
    }
}

impl Round {
    fn prior(&self) -> Option<schedule::Prior> {
        self.previous.map(|(sample, t)| schedule::Prior {
            sample,
            age: t.elapsed(),
            agreed: self.agreed,
        })
    }

    pub(super) fn offer(
        &self,
        bound: u16,
        local: SocketAddr,
        stun: &dyn StunInfoProvider,
    ) -> anyhow::Result<Step> {
        let info = stun.get_stun_info();
        anyhow::ensure!(
            trial::usable(local)
                && is_symmetric_tcp_nat(info.tcp_nat_type())
                && info.public_ip.contains(&local.ip().to_string())
                && self.reserved.elapsed() <= Duration::from_secs(8)
                && self.session.peers.enabled(self.peer, self.session.protocol),
            "stale or disabled TCP mapping"
        );
        // Recheck before sending a step and on receipt of the answer.
        // A stale answer must not retroactively validate a new order.
        if self.session.peers.revision() != Some(self.revision) {
            return Ok(Step::default());
        }
        let Some((stamp, history)) = self
            .classification
            .filter(|h| stun.tcp_trial_history() == Some(*h))
        else {
            return Ok(Step::default());
        };
        // Only a new local measurement that continues the observed signed
        // stride gives a nonempty step. Never dial a prior probe address.
        let held = crate::connectivity::stun::revalidated_tcp_history(stamp);
        let prior = self.prior();
        let step = schedule::offer_for(self.mode, Some(history), prior, bound, local).or_else(|| {
            let miss = self.miss?;
            if self.mode != Mode::Hybrid
                || !self.extended
                || !held
                || self.session.peers.revision() != Some(self.revision)
            {
                return None;
            }
            miss.offer(prior, bound, local)
        });
        Ok(Step::offer(step, held, self.extended))
    }

    pub(super) fn exchange(
        &mut self,
        bound: u16,
        local: SocketAddr,
        remote: SocketAddr,
        sent: Option<Step>,
        received: Step,
        stun: &dyn StunInfoProvider,
    ) -> anyhow::Result<Step> {
        let sample = Sample {
            bound,
            local,
            remote,
        };
        let checked = self.offer(bound, local, stun)?;
        anyhow::ensure!(self.exchange.is_none(), "duplicate TCP exchange");
        // The responder sees the flag sent with the request. Keep that same
        // classification if the age boundary passed during an otherwise
        // valid exchange. The measurement and generation are still checked.
        let offered = match (self.role, sent) {
            (Role::Responder, None) => checked,
            (Role::Initiator, Some(request))
                if checked.value == request.value
                    && (received.value.is_none() || request.value.is_some())
                    && (received.held.is_none() || request.held.is_some()) =>
            {
                request
            }
            _ => anyhow::bail!("inconsistent TCP step"),
        };
        let (ours, theirs, held) = offered.reconcile(received);
        let decision = schedule::select(self.mode, self.prior(), sample, ours, theirs)
            .context("invalid TCP endpoint or step")?;
        self.current = Some((sample, Instant::now()));
        self.target = Some(decision.target);
        self.exchange = Some((sample, decision));
        self.held = held;
        // An old or newly reclassified peer cannot corroborate an earlier
        // failure. The ordinary measured path remains available.
        if received.held != Some(true) || offered.held != Some(true) {
            self.miss = None;
        }
        tracing::debug!(peer = self.peer, protocol = self.session.protocol.name(), round = self.number, decision = ?decision.reason, "paired TCP decision");
        tracing::debug!(round = self.number, ours = ?offered.held, theirs = ?received.held, ?held, "bc_caps");
        Ok(Step {
            value: decision.reply(),
            held: held.and(offered.held),
        })
    }

    fn empty_timeout(&self)->bool{
        self.elapsed.load(Ordering::Relaxed) && !self.contacted.load(Ordering::Relaxed) && self.current.is_some()
    }
    fn plan(&self) -> Option<schedule::Plan> {
        let (s, decision) = self.exchange?;
        Some(decision.plan(
            self.mode,
            s,
            self.held,
            self.previous.map(|p| p.0),
            self.miss,
        ))
    }

    fn remember(&self, stun: &dyn StunInfoProvider) -> Option<Remembered> {
        if !self.empty_timeout()
            || self.held != Some(true)
            || self.session.peers.revision() != Some(self.revision)
            || !self.session.peers.enabled(self.peer, self.session.protocol)
        {
            return None;
        }
        let history = self
            .classification
            .filter(|h| stun.tcp_trial_history() == Some(*h))?;
        let miss = match self.number {
            1 => self.miss?,
            2 => {
                let (s, d) = self.exchange?;
                schedule::Miss::after(s, d, self.plan()?)?
            }
            _ => return None,
        };
        Some(Remembered {
            role: self.role,
            revision: self.revision,
            history,
            miss,
        })
    }

    fn complete(mut self, success: bool, stun: &dyn StunInfoProvider) {
        let retry = if !success && self.number == 1 && self.empty_timeout() {
            self.current.map(|(sample, at)| Saved {
                role: self.role,
                revision: self.revision,
                sample,
                at,
                agreed: self.exchange.and_then(|(_, d)| d.agreed),
                history: self.classification,
                confirmed: self.held.is_some(),
            })
        } else {
            None
        };
        let memory = if success { None } else { self.remember(stun) };
        self.session
            .rounds
            .finish(self.peer, self.session.protocol, retry, success, memory);
        self.finished = true;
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
        tracing::debug!(
            "enhanced_tcp stage=socket protocol={} role={} peer={} round={} route={} local={} remote={} label={} valid={}",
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
        anyhow::ensure!(valid, "TCP tuple or transport mismatch");
        Ok(())
    }

}
impl Drop for Round {
    fn drop(&mut self) {
        if !self.finished {
            self.session
                .rounds
                .finish(self.peer, self.session.protocol, None, false, None);
        }
    }
}
async fn guarded_attempt(
    round: &Round,
    policies: &dyn super::super::diagnostics::PunchPolicy,
    operation: impl std::future::Future<Output = anyhow::Result<()>>,
) -> anyhow::Result<()> {
    let mut changes = policies.changes();
    let allowed = || {
        round.session.peers.enabled(round.peer,round.session.protocol) && policies
            .mode(round.peer)
            .permits(Some(round.session.protocol.name()))
    };
    anyhow::ensure!(allowed(), "TCP policy changed");
    tokio::pin!(operation);
    loop {
        tokio::select! {
            biased;
            update=changes.changed()=>{
                if update.is_err() || !allowed(){
                    round.contacted.store(true,Ordering::Relaxed);
                    anyhow::bail!("TCP responder cancelled by policy")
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

/// Called inside the connecting task on Windows and Linux.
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
            tracing::debug!(?actual, ?expected, ok, "enhanced_tcp identity");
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

    #[test]
    fn revalidation_requires_a_valid_numbered_step_but_not_new_messages() {
        assert_eq!(Step::parse(None, None, None).unwrap(), Step::default());
        for marker in [false, true] {
            for bad in [None, Some(0), Some(3), Some(u32::MAX)] {
                assert!(Step::parse(bad, Some(1), Some(marker)).is_err());
            }
            for bad in [None, Some(0), Some(-9), Some(9), Some(i32::MIN)] {
                assert!(Step::parse(Some(2), bad, Some(marker)).is_err());
            }
        }
        let fresh = Step::offer(Some(-4), false, true);
        let held = Step::offer(Some(2), true, true);
        let old = Step::offer(Some(2), false, false);
        assert_eq!(Step::offer(Some(2), true, false), Step::default());
        assert_eq!(Step::offer(None, false, true), Step::default());
        assert_eq!(fresh.reconcile(old), (Some(-4), Some(2), None));
        assert_eq!(held.reconcile(old), (None, None, None));
        assert_eq!(old.reconcile(held), (None, None, None));
        assert_eq!(held.reconcile(fresh), (Some(2), Some(-4), Some(true)));
        assert_eq!(fresh.reconcile(held), (Some(-4), Some(2), Some(true)));
        assert_eq!(fresh.reconcile(fresh).2, Some(false));
        assert_eq!(held.reconcile(held).2, Some(true));
    }

    #[test]
    fn old_wire_layout_discards_the_optional_bool_and_keeps_original_fields() {
        use prost::Message;
        // The old request and response share the field numbers and types.
        #[derive(Clone, PartialEq, Message)]
        struct Previous {
            #[prost(message, optional, tag = "1")]
            addr: Option<crate::proto::common::SocketAddr>,
            #[prost(sint32, optional, tag = "2")]
            step: Option<i32>,
            #[prost(uint32, optional, tag = "3")]
            round: Option<u32>,
        }
        let addr = SocketAddr::from(([198, 18, 1, 2], 33952));
        for number in [1, 2] {
            for step in (-8..=8).filter(|v| *v != 0) {
                let old = Previous {
                    addr: Some(addr.into()),
                    step: Some(step),
                    round: Some(number),
                };
                let bytes = old.encode_to_vec();
                let mut req = TcpHolePunchRequest::decode(bytes.as_slice()).unwrap();
                let mut res = TcpHolePunchResponse::decode(bytes.as_slice()).unwrap();
                assert_eq!(req.tcp_revalidated_v1, None);
                assert_eq!(res.tcp_revalidated_v1, None);
                for marker in [None, Some(false), Some(true)] {
                    req.tcp_revalidated_v1 = marker;
                    res.tcp_revalidated_v1 = marker;
                    for raw in [req.encode_to_vec(), res.encode_to_vec()] {
                        assert_eq!(raw.len(), bytes.len() + 2 * usize::from(marker.is_some()));
                        assert_eq!(Previous::decode(raw.as_slice()).unwrap(), old);
                        assert_eq!(
                            TcpHolePunchRequest::decode(raw.as_slice())
                                .unwrap()
                                .tcp_revalidated_v1,
                            marker
                        );
                        assert_eq!(
                            TcpHolePunchResponse::decode(raw.as_slice())
                                .unwrap()
                                .tcp_revalidated_v1,
                            marker
                        );
                    }
                }
            }
        }
    }
}


// Exercise the real RPC offer/response and cooldown state without sockets.
// Only stored monotonic timestamps are moved in this module.
#[cfg(test)]
mod sequence_tests {
    use super::*;
    use crate::proto::common::StunInfo;
    use schedule::Order;
    use std::sync::atomic::AtomicU64;

    struct Policy(Arc<AtomicU64>);
    #[async_trait]
    impl Observer for Policy {
        fn revision(&self) -> Option<u64> {
            Some(self.0.load(Ordering::Relaxed))
        }
        fn enabled(&self, _: PeerId, _: TcpPunchTransport) -> bool {
            true
        }
        async fn paired(&self, _: PeerId, _: TcpPunchTransport, _: Role) -> anyhow::Result<bool> {
            Ok(true)
        }
    }
    struct Probes {
        ip: u8,
        stamp: i64,
    }
    impl Probes {
        fn addr(&self, n: u16) -> SocketAddr {
            let p = if self.ip == 1 {
                31000 + 4 * n
            } else {
                45000 - 2 * n
            };
            SocketAddr::from(([198, 18, self.ip, 2], p))
        }
    }
    #[async_trait]
    impl StunInfoProvider for Probes {
        fn get_stun_info(&self) -> StunInfo {
            StunInfo {
                tcp_nat_type: NatType::Symmetric as i32,
                public_ip: vec![self.addr(0).ip().to_string()],
                ..Default::default()
            }
        }
        fn tcp_trial_history(&self) -> Option<History> {
            Some((self.stamp, [self.addr(0), self.addr(1), self.addr(2)]))
        }
        async fn get_udp_port_mapping(&self, _: u16) -> anyhow::Result<SocketAddr> {
            unreachable!()
        }
        async fn get_tcp_port_mapping(&self, _: u16) -> anyhow::Result<SocketAddr> {
            unreachable!()
        }
        fn update_stun_info(&self) {
            unreachable!()
        }
    }
    struct Side {
        session: Arc<Session>,
        probes: Probes,
        revision: Arc<AtomicU64>,
        role: Role,
    }
    impl Side {
        fn new(ip: u8, protocol: TcpPunchTransport) -> Self {
            let revision = Arc::new(AtomicU64::new(11));
            let session = Arc::new(Session {
                peers: Box::new(Policy(revision.clone())),
                protocol,
                rounds: Default::default(),
            });
            let stamp = std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_secs() as i64
                - 80;
            Self {
                session,
                probes: Probes { ip, stamp },
                revision,
                role: if ip == 1 {
                    Role::Initiator
                } else {
                    Role::Responder
                },
            }
        }
        fn key(&self) -> (PeerId, TcpPunchTransport) {
            (45, self.session.protocol)
        }
        async fn start(&self, n: u32) -> Round {
            self.session
                .reserve(self.key().0, self.role, n, &self.probes)
                .await
                .unwrap()
        }
        fn change(&self, f: impl FnOnce(&mut State)) {
            let mut all = self.session.rounds.0.lock().unwrap();
            f(all.get_mut(&self.key()).unwrap());
        }
        fn elapsed(&self, n: u64) {
            self.change(|s| s.blocked_until = Some(Instant::now() - Duration::from_secs(n)));
        }
        fn finish_first(&self, r: Round) {
            r.elapsed.store(true, Ordering::Relaxed);
            r.complete(false, &self.probes);
            assert!(
                self.session
                    .rounds
                    .claim(45, self.session.protocol, 2)
                    .is_err()
            );
            self.change(|s| s.retry.as_mut().unwrap().at = Instant::now() - Duration::from_secs(4));
        }
        fn finish_miss(&self, r: Round, remember: bool) {
            r.elapsed.store(true, Ordering::Relaxed);
            r.complete(false, &self.probes);
            self.change(|s| assert_eq!(s.memory.is_some(), remember));
            assert!(!self.session.rounds.available(45, self.session.protocol));
            assert!(
                self.session
                    .rounds
                    .claim(45, self.session.protocol, 1)
                    .is_err()
            );
            self.elapsed(1);
            assert!(self.session.rounds.available(45, self.session.protocol));
        }
    }

    async fn exchange(a: &Side, b: &Side, n: u32, x: u16, y: u16) -> (Round, Round) {
        let mut l = a.start(n).await;
        let mut r = b.start(n).await;
        let (u, v) = (a.probes.addr(x), b.probes.addr(y));
        let (client, server, x, y, u, v, local, peer) = match (a.role, b.role) {
            (Role::Initiator, Role::Responder) => (&mut l, &mut r, x, y, u, v, a, b),
            (Role::Responder, Role::Initiator) => (&mut r, &mut l, y, x, v, u, b, a),
            _ => panic!("the test must have exactly one initiator"),
        };
        // A rebinding may return the same public port. Use distinct
        // local ranges for the first and second binding in this fixture.
        let slot = if n == 1 { 2000 } else { 0 };
        let step = client.offer(51000 + slot + x, u, &local.probes).unwrap();
        let response = server
            .exchange(52000 + slot + y, v, u, None, step, &peer.probes)
            .unwrap();
        client
            .exchange(51000 + slot + x, u, v, Some(step), response, &local.probes)
            .unwrap();
        let (u, v) = if a.role == Role::Initiator {
            (u, v)
        } else {
            (v, u)
        };
        let p = l.plan().unwrap();
        let q = r.plan().unwrap();
        assert_eq!(p.targets[0], Some(v));
        assert_eq!(q.targets[0], Some(u));
        assert_eq!(p.order, q.order);
        if n == 1 {
            assert_eq!(p.targets[1..], [None, None]);
            assert_eq!(q.targets[1..], [None, None]);
        }
        (l, r)
    }
    async fn retry(a: &Side, b: &Side, x: u16, y: u16) -> (Round, Round) {
        let (l, r) = exchange(a, b, 1, x, y).await;
        a.finish_first(l);
        b.finish_first(r);
        exchange(a, b, 2, x + 1, y + 2).await
    }
    async fn primed(protocol: TcpPunchTransport) -> (Side, Side) {
        let a = Side::new(1, protocol);
        let b = Side::new(2, protocol);
        let (l, r) = retry(&a, &b, 3, 3).await;
        assert_eq!(l.plan().unwrap().order, Some(Order::Cross));
        a.finish_miss(l, true);
        b.finish_miss(r, true);
        (a, b)
    }

    // A policy may disappear and return before the second exchange.
    // The numeric step still fits, but belongs to the wrong campaign.
    #[tokio::test]
    async fn kdu_retry_requires_same_generation_and_roles() {
        for proto in [TcpPunchTransport::Tcp, TcpPunchTransport::FakeTcp] {
            for variant in 0..5 {
                let mut a = Side::new(1, proto);
                let mut b = Side::new(2, proto);
                let (l, r) = exchange(&a, &b, 1, 3, 3).await;
                a.finish_first(l);
                b.finish_first(r);
                match variant {
                    0 => { a.revision.fetch_add(1, Ordering::Relaxed); }
                    1 => { b.revision.fetch_add(2, Ordering::Relaxed); }
                    2 => std::mem::swap(&mut a.role, &mut b.role),
                    3 => a.probes.stamp += 1,
                    _ => {}
                }
                let (l, r) = exchange(&a, &b, 2, 4, 5).await;
                for round in [&l, &r] {
                    let p = round.plan().unwrap();
                    assert_eq!(p.targets.iter().flatten().count(), if variant == 4 {3} else {1},
                        "variant {variant}, protocol {proto:?}");
                    assert_eq!(p.targets[0], Some(round.current.unwrap().0.remote));
                    assert_eq!(p.order.is_some(), variant == 4);
                }
            }
        }
    }

    #[tokio::test]
    async fn kdu_stale_offer_cannot_promote_a_replayed_second_target() {
        for proto in [TcpPunchTransport::Tcp, TcpPunchTransport::FakeTcp] {
            let a = Side::new(1, proto);
            let mut l = a.start(1).await;
            let addr = a.probes.addr(3);
            let step = l.offer(53003, addr, &a.probes).unwrap();
            assert!(step.value.is_some());
            a.revision.fetch_add(1, Ordering::Relaxed);
            assert_eq!(l.offer(53003, addr, &a.probes).unwrap(), Step::default());
            assert!(l.exchange(53003, addr, SocketAddr::from(([198,18,2,2], 45008)),
                Some(step), Step::default(), &a.probes).is_err());
        }
    }

    #[tokio::test]
    async fn paired_miss_aligns_restores_and_expires_without_self_scheduling() {
        for proto in [TcpPunchTransport::Tcp, TcpPunchTransport::FakeTcp] {
            let (a, b) = primed(proto).await;
            let (l, r) = retry(&a, &b, 6, 9).await;
            assert_eq!(r.plan().unwrap().order, Some(Order::Aligned));
            assert_eq!(r.plan().unwrap().targets[1], Some(a.probes.addr(8)));
            a.finish_miss(l, true);
            b.finish_miss(r, true);
            let (l, r) = retry(&a, &b, 9, 15).await;
            assert_eq!(r.plan().unwrap().order, Some(Order::Restore));
            assert_eq!(r.plan().unwrap().targets[1], Some(a.probes.addr(12)));
            a.finish_miss(l, true);
            b.finish_miss(r, true);
            let (l, r) = retry(&a, &b, 12, 21).await;
            assert_eq!(l.plan().unwrap().order, Some(Order::Aligned));
            assert_eq!(r.plan().unwrap().pass, 4);
            a.finish_miss(l, false);
            b.finish_miss(r, false);
            let (l, r) = retry(&a, &b, 15, 27).await;
            assert_eq!(l.plan().unwrap().targets[1], None);
            assert_eq!(r.plan().unwrap().targets[1], None);
            a.finish_miss(l, false);
            b.finish_miss(r, false);
        }
    }

    #[tokio::test]
    async fn invalidate_on_probes_revision_ttl_role_and_unrelated_allocations() {
        for reason in 0..6 {
            let (mut a, mut b) = primed(TcpPunchTransport::FakeTcp).await;
            let mut x = 6;
            match reason {
                0 => a.probes.stamp += 1,
                1 => {
                    a.revision.fetch_add(1, Ordering::Relaxed);
                }
                2 => a.elapsed(25),
                3 => std::mem::swap(&mut a.role, &mut b.role),
                4 => x = 12,
                _ => a.session.rounds.0.lock().unwrap().clear(),
            }
            let (l, r) = retry(&a, &b, x, 9).await;
            assert_eq!(l.plan().unwrap().targets[1], None);
            assert_eq!(r.plan().unwrap().targets[1], None);
            a.finish_miss(l, false);
            b.finish_miss(r, false);
        }
    }

    #[tokio::test]
    async fn failed_contact_cancellation_success_and_peer_boundaries_do_not_train() {
        for outcome in 0..5 {
            let (a, b) = primed(TcpPunchTransport::Tcp).await;
            let elsewhere = a
                .session
                .rounds
                .claim(99, TcpPunchTransport::Tcp, 1)
                .unwrap();
            assert!(elsewhere.1.is_none());
            a.session
                .rounds
                .finish(99, TcpPunchTransport::Tcp, None, true, None);
            let other = a
                .session
                .rounds
                .claim(45, TcpPunchTransport::FakeTcp, 1)
                .unwrap();
            assert!(other.1.is_none());
            assert!(
                a.session
                    .rounds
                    .claim(45, TcpPunchTransport::Tcp, 1)
                    .is_err()
            );
            a.session
                .rounds
                .finish(45, TcpPunchTransport::FakeTcp, None, true, None);
            let (l, r) = retry(&a, &b, 6, 9).await;
            assert_eq!(r.plan().unwrap().order, Some(Order::Aligned));
            match outcome {
                0 => drop(r),
                1 => r.complete(true, &b.probes),
                2 => r.complete(false, &b.probes),
                3 => {
                    r.contacted.store(true, Ordering::Relaxed);
                    r.elapsed.store(true, Ordering::Relaxed);
                    r.complete(false, &b.probes);
                }
                _ => {
                    b.revision.fetch_add(1, Ordering::Relaxed);
                    r.elapsed.store(true, Ordering::Relaxed);
                    r.complete(false, &b.probes);
                }
            }
            drop(l);
            let states = b.session.rounds.0.lock().unwrap();
            assert!(
                states
                    .get(&b.key())
                    .is_none_or(|s| s.memory.is_none() && s.retry.is_none() && !s.running)
            );
        }
    }

    #[tokio::test]
    async fn a_responder_rejects_a_forged_local_offer_and_clears_the_hint() {
        let (a, b) = primed(TcpPunchTransport::Tcp).await;
        let mut r = b.start(1).await;
        let u = a.probes.addr(6);
        let v = b.probes.addr(9);
        let bogus = r.offer(52009, v, &b.probes).unwrap();
        assert!(
            r.exchange(52009, v, u, Some(bogus), Step::default(), &b.probes)
                .is_err()
        );
        drop(r);
        b.change(|s| assert!(s.memory.is_none() && s.retry.is_none() && !s.running));
    }

    #[tokio::test]
    async fn late_orders_are_bilateral_bounded_and_do_not_depend_on_initiator() {
        for proto in [TcpPunchTransport::Tcp, TcpPunchTransport::FakeTcp] {
            for reverse in [false, true] {
                for (gaps, expected) in [
                    (
                        [(2, 4), (4, 3), (3, 3)],
                        [Order::Aligned, Order::Restore, Order::Aligned],
                    ),
                    (
                        [(2, 4), (4, 3), (4, 3)],
                        [Order::Aligned, Order::Restore, Order::Reverse],
                    ),
                    (
                        [(2, 4), (4, 3), (4, 4)],
                        [Order::Aligned, Order::Restore, Order::FarFirst],
                    ),
                    (
                        [(4, 4), (4, 4), (3, 4)],
                        [Order::Restore, Order::Aligned, Order::Restore],
                    ),
                ] {
                    let mut a = Side::new(1, proto);
                    let mut b = Side::new(2, proto);
                    if reverse {
                        std::mem::swap(&mut a.role, &mut b.role);
                    }
                    let (l, r) = retry(&a, &b, 3, 3).await;
                    a.finish_miss(l, true);
                    b.finish_miss(r, true);
                    let (mut x, mut y) = (4, 5);
                    for (pass, ((u, v), order)) in gaps.into_iter().zip(expected).enumerate() {
                        let (l, r) = retry(&a, &b, x + u, y + v).await;
                        for round in [&l, &r] {
                            let p = round.plan().unwrap();
                            assert_eq!(p.order, Some(order));
                            assert_eq!(p.pass as usize, pass + 2);
                            assert_eq!(p.targets.iter().flatten().count(), 3);
                        }
                        a.finish_miss(l, pass < 2);
                        b.finish_miss(r, pass < 2);
                        x += u + 1;
                        y += v + 2;
                    }
                    let (l, r) = retry(&a, &b, x + 3, y + 3).await;
                    for round in [&l, &r] {
                        let p = round.plan().unwrap();
                        assert_eq!(p.targets[1..], [None, None]);
                        assert_eq!(p.pass, 0);
                    }
                    a.finish_miss(l, false);
                    b.finish_miss(r, false);
                }
            }
        }
    }

    #[tokio::test]
    async fn late_missing_peer_hint_or_reclassification_returns_to_measurements() {
        for fail in 0..6 {
            let (mut a, mut b) = primed(TcpPunchTransport::FakeTcp).await;
            for (x, y) in [(6, 9), (11, 14)] {
                let (l, r) = retry(&a, &b, x, y).await;
                a.finish_miss(l, true);
                b.finish_miss(r, true);
            }
            match fail {
                0 => b.change(|s| s.memory = None),
                1 => a.elapsed(25),
                2 => b.probes.stamp += 1,
                3 => std::mem::swap(&mut a.role, &mut b.role),
                4 => {
                    a.revision.fetch_add(1, Ordering::Relaxed);
                }
                _ => a.change(|s| s.memory = None),
            }
            let (l, r) = retry(&a, &b, 15, 19).await;
            for round in [&l, &r] {
                assert!(round.miss.is_none());
                assert_eq!(round.plan().unwrap().targets[1..], [None, None]);
            }
            a.finish_miss(l, false);
            b.finish_miss(r, false);
        }
    }

    #[tokio::test]
    async fn a_stationary_anchor_needs_a_moving_partner_and_two_fresh_measurements() {
        for proto in [TcpPunchTransport::Tcp, TcpPunchTransport::FakeTcp] {
            for (left, right, permitted) in
                [(0, 0, false), (0, 1, true), (2, 0, true), (0, 5, false)]
            {
                let (a, b) = primed(proto).await;
                let (l, r) = retry(&a, &b, 4 + left, 5 + right).await;
                for round in [&l, &r] {
                    let p = round.plan().unwrap();
                    assert_eq!(p.order, permitted.then_some(Order::Reused));
                    assert_eq!(p.targets[1].is_some(), permitted);
                }
                a.finish_miss(l, permitted);
                b.finish_miss(r, permitted);
            }
        }
    }
}
