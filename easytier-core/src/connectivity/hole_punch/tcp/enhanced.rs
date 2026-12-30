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
    fn enabled(&self, peer:PeerId, protocol:TcpPunchTransport)->bool;
    async fn paired(&self,peer:PeerId,protocol:TcpPunchTransport,role:Role)->anyhow::Result<bool>;
}
#[async_trait]
impl<P:TcpHolePunchPeerSource> Observer for Weak<P> {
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

type History = (i64,[SocketAddr;3]);
type Saved = (Sample, Instant, Option<schedule::Steps>, Option<History>, bool);
const WINDOW:Duration=Duration::from_secs(24);
#[derive(Default)]
struct State {
    running:bool,
    retry:Option<Saved>,
    blocked_until:Option<Instant>,
}
impl State {
    fn active(&self,now:Instant)->bool {
        self.running || self.retry.is_some_and(|(_,at,_,_,_)| now.duration_since(at)<=WINDOW)
    }
    fn retain(&self,now:Instant)->bool {
        self.active(now)||self.blocked_until.is_some_and(|t| t>now)
    }
}
// Both transports share one in-flight slot per peer. Only fully silent first
// attempts own a second turn. Never let one peer spend another peer's budget.
#[derive(Default)]
pub(super) struct Rounds(Mutex<HashMap<(PeerId,TcpPunchTransport),State>>);

impl Rounds {
    fn available(&self,id:PeerId,protocol:TcpPunchTransport)->bool {
        let now=Instant::now();
        let states=self.0.lock().unwrap();
        !states.get(&(id,protocol)).is_some_and(|s| s.blocked_until.is_some_and(|t|t>now))
        && !states.get(&(id,other(protocol))).is_some_and(|s|s.active(now))
    }
    fn claim(&self,id:PeerId,protocol:TcpPunchTransport,number:u32)->anyhow::Result<Option<Saved>>{
        let now=Instant::now();
        let mut states=self.0.lock().unwrap();
        states.retain(|_,s|s.retain(now));
        anyhow::ensure!(!states.get(&(id,other(protocol))).is_some_and(|s|s.active(now)),"other TCP transport busy");
        let key=(id,protocol);
        let retry=match number {
            1=>{anyhow::ensure!(!states.contains_key(&key),"TCP attempt already in progress or cooling down");None}
            2=>{
                let s=states.get_mut(&key).context("no matching TCP round")?;
                anyhow::ensure!(!s.running && s.retry.is_some_and(|(_,at,_,_,_)|now.duration_since(at)>=Duration::from_secs(3)),"invalid TCP retry");
                Some(s.retry.take().context("missing TCP observation")?)
            }
            _=>anyhow::bail!("unsupported TCP round"),
        };
        states.insert(key,State{running:true,..Default::default()});
        Ok(retry)
    }
    fn finish(&self,id:PeerId,protocol:TcpPunchTransport,retry:Option<Saved>,success:bool){
        let mut map=self.0.lock().unwrap();
        let key=(id,protocol);
        if success {map.remove(&key);}
        else {
            map.insert(key,State{running:false,retry,blocked_until:retry.is_none().then(||Instant::now()+WINDOW)});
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
    pub(super) async fn reserve(self:&Arc<Self>,peer:PeerId,role:Role,number:u32,stun:&dyn StunInfoProvider)->anyhow::Result<Round>{
        anyhow::ensure!(is_symmetric_tcp_nat(stun.get_stun_info().tcp_nat_type()) &&
            self.peers.paired(peer,self.protocol,role).await?,"TCP pair unavailable");
        let history=stun.tcp_trial_history();
        let saved=self.rounds.claim(peer,self.protocol,number)?;
        let classification=if let Some((_,_,_,prior,_))=saved { history.filter(|h|Some(*h)==prior) }else{history};
        Ok(Round{
            reserved:Instant::now(),session:self.clone(),mode:Mode::Hybrid,peer,role,number,
            previous:saved.map(|(s,t,_,_,_)|(s,t)),classification,agreed:saved.and_then(|x|x.2),
            extended: saved.is_none_or(|v| v.4),
            held: None,
            exchange:None,current:None,target:None,progress:Default::default(),
            first_copy_sent:initial_frame::budget(self.protocol,Some("2")),
            contacted:AtomicBool::new(false),elapsed:AtomicBool::new(false),finished:false,
        })
    }
}

pub(super) struct Round {
    reserved:Instant, session:Arc<Session>, mode:Mode, peer:PeerId, role:Role,
    pub(super) number:u32,
    previous:Option<(Sample,Instant)>,classification:Option<History>,agreed:Option<schedule::Steps>,
    exchange:Option<(Sample,schedule::Decision)>,current:Option<(Sample,Instant)>,target:Option<SocketAddr>,
    // Only a mutual first exchange permits a retained step on a retry.
    extended: bool,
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
        let Some((stamp, history)) = self
            .classification
            .filter(|h| stun.tcp_trial_history() == Some(*h))
        else {
            return Ok(Step::default());
        };
        // Only a new local measurement that continues the observed signed
        // stride gives a nonempty step. Never dial a prior probe address.
        let step = schedule::offer_for(self.mode, Some(history), self.prior(), bound, local);
        let held = crate::connectivity::stun::revalidated_tcp_history(stamp);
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
    fn complete(mut self,success:bool){
        let retry=if !success && self.number==1 && self.empty_timeout(){
            self.current.map(|(s,t)|(s,t,self.exchange.and_then(|(_,d)|d.agreed),self.classification,self.held.is_some()))
        }else{None};
        self.session.rounds.finish(self.peer,self.session.protocol,retry,success);
        self.finished=true;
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
impl Drop for Round{
    fn drop(&mut self){
        if !self.finished{self.session.rounds.finish(self.peer,self.session.protocol,None,false);}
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
