//! Recent punch observations for a single instance. No packet payloads,
//! addresses, credentials, RPC error text or cross-instance state.
use crate::{
    config::PeerId,
    proto::common::{PunchDiagnostic, PunchTrace},
};
use std::{
    collections::{HashMap, HashSet},
    sync::{Arc, Mutex},
    time::{Instant, SystemTime, UNIX_EPOCH},
};

#[derive(Debug, Clone, Copy, PartialEq, Eq, strum::IntoStaticStr)]
#[strum(serialize_all = "snake_case")]
pub(crate) enum Reason {
    Disabled,
    Unsupported,
    Excluded,
    Conflict,
    Unmatched,
    Policy,
    Connected,
    LocalUnknown,
    RemoteUnknown,
    Symmetric,
    Waiting,
    Ineligible,
    Retry,
    Scheduled,
    NoService,
    RpcTimeout,
    RpcError,
    Failed,
    Admitted,
    Cancelled,
    Responding,
    Disconnected,
}

pub(crate) fn sampled_at_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis() as u64
}

fn now() -> i64 {
    (sampled_at_ms() / 1000) as i64
}

type Key = (PeerId, &'static str);

#[derive(Default)]
struct Entry {
    value: PunchDiagnostic,
    selection: Option<Reason>,
    required_by_peer: bool,
    attempt: Option<Arc<Observation>>,
    series: Option<(Instant, u32)>,
    admitted_id: Option<String>,
}

pub(crate) fn tunnel_protocol(kind: &str) -> Option<&'static str> {
    match kind {
        "udp" | "udp6" => Some("udp"),
        "tcp" | "tcp6" => Some("tcp"),
        "faketcp" | "faketcp6" | "faketcp_linux_bpf" | "faketcp_windivert" | "faketcp_pnet"
        | "faketcp_macos_bpf" | "faketcp_pcap" => Some("faketcp"),
        _ => None,
    }
}

#[derive(Clone, Default)]
pub struct PunchBook(Arc<Mutex<HashMap<Key, Entry>>>);

pub(crate) trait PunchPolicy: Send + Sync + 'static {
    fn mode(&self, peer: PeerId) -> crate::config::direct::DirectMode;
    fn changes(&self) -> tokio::sync::watch::Receiver<u64>;
}

pub(crate) trait PunchSource {
    type Rules: PunchPolicy + Clone;
    fn punches(&self) -> &PunchBook;
    fn policies(&self) -> &Self::Rules;
    fn has_protocol(&self, peer: PeerId, protocol: &str) -> bool;

    fn allow_punch(&self, peer: PeerId, protocol: &'static str) -> bool {
        if !self.policies().mode(peer).permits(Some(protocol)) {
            self.punches().decision(peer, protocol, Reason::Excluded);
            return false;
        }
        true
    }

    /// Recheck after queueing, even when a preference disappeared during
    /// backoff. A connected fallback does not prevent the preferred dial.
    fn launch_allowed(&self, peer: PeerId, protocol: &'static str) -> bool {
        if !self.allow_punch(peer, protocol) {
            return false;
        }
        let mode = self.policies().mode(peer);
        let ready = self.has_protocol(peer, protocol)
            || mode
                .target()
                .is_some_and(|other| other != protocol && self.has_protocol(peer, other));
        if ready {
            self.punches().decision(peer, protocol, Reason::Connected);
        }
        !ready
    }

    fn already_direct(&self, peer: PeerId, protocol: &'static str, any: bool) -> bool {
        if self.policies().mode(peer).target() == Some(protocol) {
            self.has_protocol(peer, protocol)
        } else {
            any
        }
    }

    // Yield one existing retry interval only to an eligible first attempt.
    // Missing, unsupported and failed preferred transports never block fallback.
    fn defer_fallback(&self, peer: PeerId, protocol: &'static str) -> bool {
        let crate::config::direct::DirectMode::Prefer(first) = self.policies().mode(peer) else {
            return false;
        };
        if first == protocol {
            return false;
        }
        self.punches()
            .0
            .lock()
            .unwrap()
            .get(&(peer, first))
            .is_some_and(|r| {
                r.selection == Some(Reason::Scheduled)
                    && (r.value.outcome.is_empty() || r.attempt.is_some())
            })
    }
}

fn entry(records: &mut HashMap<Key, Entry>, key: Key) -> &mut Entry {
    records.entry(key).or_insert_with(|| Entry {
        value: PunchDiagnostic {
            peer_id: key.0,
            protocol: key.1.into(),
            ..Default::default()
        },
        ..Default::default()
    })
}

impl PunchBook {
    // Only direct peer-to-peer reports can establish a conflict. A declined
    // punch could also have come from an automatic or a legacy peer.
    pub(crate) fn observe_requirement(&self, id: PeerId, required: Option<&str>) {
        let mut records = self.0.lock().unwrap();
        for name in ["udp", "tcp", "faketcp"] {
            if required == Some(name) {
                entry(&mut records, (id, name)).required_by_peer = true;
            } else if let Some(previous) = records.get_mut(&(id, name)) {
                previous.required_by_peer = false;
            }
        }
    }

    pub(crate) fn conflicts_with(
        &self,
        id: PeerId,
        mode: crate::config::direct::DirectMode,
    ) -> bool {
        let Some(local) = mode.required_protocol() else {
            return false;
        };
        let records = self.0.lock().unwrap();
        ["udp", "tcp", "faketcp"].into_iter().any(|name| {
            name != local && records.get(&(id, name)).is_some_and(|r| r.required_by_peer)
        })
    }

    pub(crate) fn decision(&self, id: PeerId, protocol: &'static str, reason: Reason) {
        let mut records = self.0.lock().unwrap();
        let record = entry(&mut records, (id, protocol));
        record.selection = Some(reason);
        let data = &mut record.value;
        let name: &'static str = reason.into();
        if data.decision != name {
            data.decision = name.to_owned();
            data.observed_at = now();
        }
    }

    pub(crate) fn attempt(
        &self,
        id: PeerId,
        protocol: &'static str,
        role: &'static str,
    ) -> Attempt {
        let key = (id, protocol);
        let mut records = self.0.lock().unwrap();
        let record = entry(&mut records, key);
        let started = Instant::now();
        // A queued attempt can start just after an inbound admission.
        // Do not overwrite the identity/trace of a still-live connection.
        if record.admitted_id.is_some() {
            return Attempt {
                book: self.clone(),
                key,
                token: Arc::new(Observation {
                    first: started,
                    started,
                    trace: Mutex::new(PunchTrace::default()),
                }),
            };
        }
        let (first, count) = record.series.get_or_insert((started, 0));
        *count = count.saturating_add(1);
        let token = Arc::new(Observation {
            first: *first,
            started,
            trace: Mutex::new(PunchTrace {
                started_at_ms: sampled_at_ms(),
                attempt: *count,
                ..Default::default()
            }),
        });
        record.value.trace = None;
        record.attempt = Some(token.clone());
        record.value.role = role.into();
        record.value.attempt_at = now();
        record.value.retry_at = 0;
        record.value.outcome = "probing".into();
        Attempt {
            book: self.clone(),
            key,
            token,
        }
    }

    // Peer admission, unlike a successful STUN response, identifies the real
    // connection. Its close event is the only one allowed to mark it lost.
    pub(crate) fn admitted(&self, id: PeerId, protocol: &'static str, conn: &str) {
        let mut records = self.0.lock().unwrap();
        let rec = entry(&mut records, (id, protocol));
        rec.admitted_id = Some(conn.to_owned());
        rec.series = None;
        // A simultaneous inbound UDP connection is not evidence that our
        // outgoing prediction won. Only trust the exact accepting future.
        let active = rec.attempt.take().filter(|token| {
            ACTIVE
                .try_with(|current| Arc::ptr_eq(token, current))
                .unwrap_or(false)
        });
        let mut trace = if let Some(token) = active {
            let mut trace = token.snapshot();
            trace.admitted_strategy = trace.strategies.last().cloned().unwrap_or_default();
            trace
        } else {
            rec.value.role = "responder".into();
            PunchTrace::default()
        };
        trace.connection_id = conn.into();
        trace.stage = "admitted".into();
        rec.value.trace = Some(trace);
        rec.value.outcome = "admitted".into();
        rec.value.attempt_at = now();
        rec.value.retry_at = 0;
    }

    pub(crate) fn closed(&self, id: PeerId, protocol: &'static str, conn: &str) {
        let mut records = self.0.lock().unwrap();
        if let Some(rec) = records.get_mut(&(id, protocol))
            && rec.admitted_id.as_deref() == Some(conn)
        {
            rec.admitted_id = None;
            if rec.value.outcome == "admitted" {
                rec.value.outcome = <&'static str>::from(Reason::Disconnected).to_owned();
                rec.value.attempt_at = now();
            }
        }
    }

    pub(crate) fn retain(&self, peers: impl IntoIterator<Item = PeerId>) {
        let active = peers.into_iter().collect::<HashSet<_>>();
        self.0
            .lock()
            .unwrap()
            .retain(|(id, _), _| active.contains(id));
    }

    pub(crate) fn snapshot(&self, peers: &[PeerId]) -> Vec<PunchDiagnostic> {
        let visible: HashSet<_> = peers.iter().copied().collect();
        let mut rows = self
            .0
            .lock()
            .unwrap()
            .values()
            .filter(|record| visible.contains(&record.value.peer_id))
            .map(|record| {
                let mut value = record.value.clone();
                if let Some(active) = &record.attempt {
                    value.trace = Some(active.snapshot());
                }
                value
            })
            .collect::<Vec<_>>();
        let at = now();
        for row in &mut rows {
            if row.retry_at <= at {
                row.retry_at = 0;
            }
        }
        rows.sort_by(|a, b| (a.peer_id, &a.protocol).cmp(&(b.peer_id, &b.protocol)));
        rows
    }
}

// Only the current attempt and the most recent terminal observation are kept.
// No packet contents, port numbers, network identities or unbounded history.
struct Observation {
    first: Instant,
    started: Instant,
    trace: Mutex<PunchTrace>,
}

impl Observation {
    fn snapshot(&self) -> PunchTrace {
        let mut value = self.trace.lock().unwrap().clone();
        let end = Instant::now();
        value.elapsed_ms = end.duration_since(self.started).as_millis() as u64;
        value.series_elapsed_ms = end.duration_since(self.first).as_millis() as u64;
        value
    }
}

tokio::task_local! {
    static ACTIVE: Arc<Observation>;
}

// The scope follows a future between executor threads. Unrelated inbound
// connections and standalone calls outside the scheduler have no scope.
pub(crate) fn observe(update: impl FnOnce(&mut PunchTrace)) {
    let _ = ACTIVE.try_with(|active| update(&mut active.trace.lock().unwrap()));
}

pub(crate) fn stage(name: &'static str) {
    observe(|trace| trace.stage = name.into());
}

pub(crate) fn strategy(name: &'static str) {
    observe(|trace| {
        if trace.strategies.last().map(String::as_str) != Some(name) {
            trace.strategies.push(name.into());
        }
        trace.stage = "probing".into();
    });
}

// A late timeout, abort or previous incarnation of a peer cannot overwrite
// the outcome of a newer attempt. Aborted tasks release their slot on drop.
pub(crate) struct Attempt {
    book: PunchBook,
    key: Key,
    token: Arc<Observation>,
}

impl Attempt {
    pub(crate) async fn track<T>(
        &self,
        name: &'static str,
        round: u32,
        action: impl std::future::Future<Output = T>,
    ) -> T {
        ACTIVE
            .scope(self.token.clone(), async {
                strategy(name);
                observe(|trace| trace.round = round);
                action.await
            })
            .await
    }

    pub(crate) async fn resume<T>(&self, action: impl std::future::Future<Output = T>) -> T {
        ACTIVE.scope(self.token.clone(), action).await
    }

    pub(crate) fn peer(&self) -> PeerId {
        self.key.0
    }
    pub(crate) fn finish(self, reason: Reason) {
        self.complete(reason, 0);
    }
    pub(crate) fn unavailable(self, seconds: i64) {
        self.complete(Reason::NoService, seconds);
    }

    fn complete(&self, reason: Reason, seconds: i64) {
        let mut records = self.book.0.lock().unwrap();
        let Some(record) = records.get_mut(&self.key) else {
            return;
        };
        if !record
            .attempt
            .as_ref()
            .is_some_and(|t| Arc::ptr_eq(t, &self.token))
        {
            return;
        }
        record.attempt = None;
        record.value.trace = Some(self.token.snapshot());
        if reason == Reason::Admitted {
            record.series = None;
        }
        let at = now();
        let name: &'static str = reason.into();
        record.value.outcome = name.into();
        record.value.attempt_at = at;
        if seconds > 0 {
            record.value.decision = "retry".into();
            record.value.observed_at = at;
            record.value.retry_at = at + seconds;
        }
    }
}

impl Drop for Attempt {
    fn drop(&mut self) {
        self.complete(Reason::Cancelled, 0)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn trace_attributes_only_the_admitted_strategy_and_resets_after_close() {
        let book = PunchBook::default();
        let first = book.attempt(2, "udp", "initiator");
        first
            .track("udp_cone", 0, async {
                stage("select_listener");
                observe(|trace| trace.listener_ms = Some(5000));
            })
            .await;
        first.finish(Reason::RpcTimeout);
        let failed = book.snapshot(&[2]).remove(0).trace.unwrap();
        assert_eq!(failed.listener_ms, Some(5000));
        assert!(failed.admitted_strategy.is_empty());
        assert_eq!(failed.stage, "select_listener");

        let second = book.attempt(2, "udp", "initiator");
        second
            .track("udp_sym_to_cone", 1, async {
                strategy("udp_predicted_window");
                observe(|trace| trace.predicted_windows = 3);
                let in_progress = book.snapshot(&[2]).remove(0).trace.unwrap();
                assert!(in_progress.admitted_strategy.is_empty());
                strategy("udp_random");
                book.admitted(2, "udp", "winner");
            })
            .await;
        drop(second);
        let row = book.snapshot(&[2]).remove(0);
        let trace = row.trace.unwrap();
        assert_eq!(row.role, "initiator");
        assert_eq!(trace.attempt, 2);
        assert_eq!(trace.predicted_windows, 3);
        assert_eq!(trace.listener_ms, None);
        assert_eq!(trace.connection_id, "winner");
        assert_eq!(trace.admitted_strategy, "udp_random");
        assert_eq!(
            trace.strategies,
            ["udp_sym_to_cone", "udp_predicted_window", "udp_random"]
        );
        book.closed(2, "udp", "winner");
        let _new = book.attempt(2, "udp", "initiator");
        let trace = book.snapshot(&[2]).remove(0).trace.unwrap();
        assert_eq!(trace.attempt, 1);
        assert!(trace.admitted_strategy.is_empty());
        assert!(trace.connection_id.is_empty());
    }

    #[tokio::test]
    async fn simultaneous_inbound_does_not_borrow_a_pending_prediction() {
        let book = PunchBook::default();
        let outgoing = book.attempt(3, "udp", "initiator");
        outgoing
            .track("udp_predicted_window", 1, async {
                let other = book.clone();
                tokio::spawn(async move { other.admitted(3, "udp", "incoming") })
                    .await
                    .unwrap();
            })
            .await;
        outgoing.finish(Reason::Failed);
        let row = book.snapshot(&[3]).remove(0);
        assert_eq!(row.role, "responder");
        assert_eq!(row.outcome, "admitted");
        let trace = row.trace.unwrap();
        assert_eq!(trace.connection_id, "incoming");
        assert!(trace.admitted_strategy.is_empty());
    }

    #[test]
    fn outcome_survives_cancellation_and_a_later_scheduling_decision() {
        let book = PunchBook::default();
        let old = book.attempt(2, "tcp", "initiator");
        let accepted = book.attempt(2, "tcp", "responder");
        accepted.finish(Reason::Admitted);
        drop(old);
        book.decision(2, "tcp", Reason::Connected);
        let result = book.snapshot(&[2]);
        let tcp = result.iter().find(|d| d.protocol == "tcp").unwrap();
        assert_eq!(tcp.decision, "connected");
        assert_eq!(tcp.outcome, "admitted");
        assert_eq!(tcp.role, "responder");
        assert!(book.snapshot(&[]).is_empty());
        book.retain([]);
        assert!(book.snapshot(&[2]).is_empty());
    }

    #[test]
    fn fallback_admission_wins_and_a_different_connection_cannot_close_it() {
        let book = PunchBook::default();
        let running = book.attempt(2, "faketcp", "initiator");
        book.admitted(2, "faketcp", "new");
        running.finish(Reason::Failed);
        book.closed(2, "faketcp", "old");
        assert_eq!(book.snapshot(&[2])[0].outcome, "admitted");
        book.closed(2, "faketcp", "new");
        assert_eq!(book.snapshot(&[2])[0].outcome, "disconnected");
    }

    #[test]
    fn only_confirmed_incompatible_pair_requirements_are_conflicts() {
        use crate::config::direct::DirectMode::*;
        let book = PunchBook::default();
        book.decision(3, "udp", Reason::Excluded);
        assert!(!book.conflicts_with(3, Only("tcp")));
        book.observe_requirement(3, Some("udp"));
        assert!(book.conflicts_with(3, Only("tcp")));
        assert!(!book.conflicts_with(3, Only("udp")));
        assert!(!book.conflicts_with(3, Prefer("tcp")));
        assert!(!book.conflicts_with(3, Auto));
        assert!(!book.conflicts_with(4, Only("tcp")));
        book.observe_requirement(3, Some(""));
        assert!(!book.conflicts_with(3, Only("tcp")));
        book.observe_requirement(3, None);
        assert!(!book.conflicts_with(3, Only("tcp")));
    }

    #[test]
    fn viewing_a_partial_snapshot_does_not_cancel_other_pending_attempts() {
        let book = PunchBook::default();
        book.decision(2, "udp", Reason::Scheduled);
        let attempt = book.attempt(3, "tcp", "initiator");
        let shown = book.snapshot(&[2]);
        assert_eq!(shown.len(), 1);
        assert_eq!(shown[0].peer_id, 2);
        attempt.finish(Reason::Admitted);
        let all = book.snapshot(&[2, 3]);
        assert!(
            all.iter()
                .any(|d| d.peer_id == 3 && d.outcome == "admitted")
        );
        book.retain([2]);
        assert_eq!(book.snapshot(&[2, 3]).len(), 1);
    }

    #[test]
    fn no_service_has_a_cooldown_but_unknown_does_not_fabricate_an_attempt() {
        let book = PunchBook::default();
        book.decision(3, "faketcp", Reason::LocalUnknown);
        book.attempt(2, "faketcp", "initiator").unavailable(3600);
        let records = book.snapshot(&[2, 3]);
        let rejected = records.iter().find(|d| d.peer_id == 2).unwrap();
        let unknown = records.iter().find(|d| d.peer_id == 3).unwrap();
        assert_eq!(rejected.outcome, "no_service");
        assert_eq!(rejected.retry_at - rejected.attempt_at, 3600);
        assert!(unknown.outcome.is_empty());
        assert_eq!(unknown.decision, "local_unknown");
    }

    #[test]
    fn stale_queued_work_cannot_erase_a_healthy_admission() {
        let book = PunchBook::default();
        for protocol in ["udp", "tcp", "faketcp"] {
            book.admitted(5, protocol, "live");
            book.attempt(5, protocol, "initiator").unavailable(3600);
            let r = book
                .snapshot(&[5])
                .into_iter()
                .find(|r| r.protocol == protocol)
                .unwrap();
            assert_eq!(r.outcome, "admitted");
            assert_eq!(r.trace.unwrap().connection_id, "live");
            assert_eq!(r.retry_at, 0);
            book.closed(5, protocol, "live");
            book.attempt(5, protocol, "initiator")
                .finish(Reason::Failed);
            assert!(
                book.snapshot(&[5])
                    .iter()
                    .any(|r| r.protocol == protocol && r.outcome == "failed")
            );
        }
    }

    #[test]
    fn queued_fallback_rechecks_preference_and_connection() {
        use crate::config::direct::DirectMode::{self, *};
        #[derive(Clone)]
        struct Rules(DirectMode);
        impl PunchPolicy for Rules {
            fn mode(&self, _: PeerId) -> DirectMode {
                self.0
            }
            fn changes(&self) -> tokio::sync::watch::Receiver<u64> {
                tokio::sync::watch::channel(0).1
            }
        }
        struct Source(PunchBook, Rules, &'static str);
        impl PunchSource for Source {
            type Rules = Rules;
            fn punches(&self) -> &PunchBook {
                &self.0
            }
            fn policies(&self) -> &Rules {
                &self.1
            }
            fn has_protocol(&self, _: PeerId, p: &str) -> bool {
                p == self.2
            }
        }
        for name in ["udp", "tcp", "faketcp"] {
            let mut s = Source(PunchBook::default(), Rules(Prefer(name)), "");
            assert!(s.launch_allowed(1, name));
            let alt = if name == "udp" { "tcp" } else { "udp" };
            assert!(s.launch_allowed(1, alt));
            s.2 = name;
            assert!(!s.launch_allowed(1, alt));
            assert!(!s.launch_allowed(1, name));
            s.2 = alt;
            assert!(s.launch_allowed(1, name));
            s.1.0 = Only(name);
            s.2 = "";
            assert!(!s.launch_allowed(1, alt));
            s.1.0 = Auto;
            assert!(s.launch_allowed(1, alt));
        }
    }
}
