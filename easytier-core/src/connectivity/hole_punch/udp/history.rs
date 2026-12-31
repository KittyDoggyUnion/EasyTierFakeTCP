//! In-memory evidence for one connector. A reservation counts even if cancelled.
//! A normal punch may preempt a warm sample, but never the other way around.
use super::adaptive::{Frame, MAX_AGE_MS, ROUNDS};
use crate::socket::SocketContext;
use std::{
    collections::VecDeque,
    net::{Ipv4Addr, SocketAddr},
    sync::Mutex,
};

const WARM_MIN_INTERVAL_MS: u64 = 2_000;
const RESERVATIONS: usize = 6;

#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) struct Network {
    pub source: Ipv4Addr,
    pub context: SocketContext,
    pub probe_at: i64,
    pub servers: Vec<SocketAddr>,
}

impl Network {
    fn same_path(&self, other: &Self) -> bool {
        self.probe_at > 0
            && self.probe_at == other.probe_at
            && self.source == other.source
            && self.context == other.context
            && self
                .servers
                .iter()
                .any(|server| other.servers.contains(server))
    }
}

#[derive(Default)]
struct State {
    key: Option<Network>,
    serial: u64,
    // A quiet reflector set is not a firewall verdict. This affects only
    // speculative work between ordinary attempts on this exact path.
    silent_primaries: u8,
    active: Option<u64>,
    preempt: Option<tokio::sync::oneshot::Sender<()>>,
    frames: VecDeque<Frame>,
    starts: VecDeque<u64>,
}

impl State {
    fn reset(&mut self, key: Option<Network>) {
        self.key = key;
        self.silent_primaries = 0;
        self.active = None;
        self.preempt = None;
        self.frames.clear();
        // Resetting a route or toggling a setting cannot refill the warm budget.
    }
    fn expire(&mut self, now: u64) {
        self.frames
            .retain(|r| now.saturating_sub(r.start) <= MAX_AGE_MS);
        self.starts.retain(|t| now.saturating_sub(*t) <= MAX_AGE_MS);
    }
}

#[derive(Default)]
pub(super) struct History(Mutex<State>);

pub(super) struct Ticket<'a> {
    owner: &'a History,
    id: u64,
    start: u64,
    cancelled: Option<tokio::sync::oneshot::Receiver<()>>,
}

impl History {
    pub fn clear(&self) {
        self.0.lock().unwrap().reset(None);
    }
    pub fn begin(&self, key: Network, now: u64, background: bool) -> Option<Ticket<'_>> {
        let mut state = self.0.lock().unwrap();
        if state.starts.back().is_some_and(|t| *t > now) {
            return None;
        }
        if state.key.as_ref() != Some(&key) {
            if background {
                return None;
            }
            // A subset of the same live generation can change between
            // attempts. The selector additionally requires *direct* common
            // target and mapped-IP evidence for each reused frame.
            if state.key.as_ref().is_some_and(|old| old.same_path(&key)) {
                state.key = Some(key);
                state.silent_primaries = 0;
            } else {
                state.reset(Some(key));
            }
        }
        state.expire(now);
        if background
            && (state.active.is_some()
                || state.frames.is_empty()
                || state.silent_primaries >= 2
                || state.starts.len() >= RESERVATIONS
                || state
                    .starts
                    .back()
                    .is_some_and(|t| now.saturating_sub(*t) < WARM_MIN_INTERVAL_MS)
                || state
                    .frames
                    .back()
                    .is_some_and(|v| v.persistent().len() >= 2 || !v.fresh_exits().is_empty()))
        {
            return None;
        }
        if state.starts.len() == RESERVATIONS {
            state.starts.pop_front();
        }
        state.starts.push_back(now);
        state.serial = state.serial.wrapping_add(1);
        let id = state.serial;
        state.active = Some(id);
        let cancelled = if background {
            let (tx, rx) = tokio::sync::oneshot::channel();
            state.preempt = Some(tx);
            Some(rx)
        } else {
            state.preempt = None;
            None
        };
        Some(Ticket {
            owner: self,
            id,
            start: now,
            cancelled,
        })
    }
}

impl Drop for Ticket<'_> {
    fn drop(&mut self) {
        let mut state = self.owner.0.lock().unwrap();
        if state.active == Some(self.id) {
            state.active = None;
            state.preempt = None;
        }
    }
}

impl Ticket<'_> {
    pub async fn preempted(&mut self) {
        if let Some(channel) = &mut self.cancelled {
            let _ = channel.await;
        } else {
            std::future::pending::<()>().await;
        }
    }
    pub fn finish(self, key: Option<&Network>, frame: &Frame) -> Option<Vec<Frame>> {
        let mut state = self.owner.0.lock().unwrap();
        if state.active != Some(self.id) {
            return None;
        }
        state.active = None;
        state.preempt = None;
        if key != state.key.as_ref()
            || frame.start < self.start
            || frame.end < frame.start
            || frame.end - self.start > 5000
        {
            state.reset(None);
            return None;
        }
        state.expire(frame.end);
        let previous = state
            .frames
            .iter()
            .filter(|f| f.end <= frame.start)
            .cloned()
            .collect();
        if frame.data.is_empty() {
            if self.cancelled.is_none() && key.is_some_and(|k| k.servers.len() >= 2) {
                state.silent_primaries = state.silent_primaries.saturating_add(1);
            }
        } else {
            state.silent_primaries = 0;
            if state.frames.len() == ROUNDS {
                state.frames.pop_front();
            }
            state.frames.push_back(frame.clone());
        }
        Some(previous)
    }
}

#[cfg(test)]
mod tests {
    use super::super::adaptive::Sample;
    use super::*;

    fn net() -> Network {
        Network {
            source: Ipv4Addr::new(192, 168, 1, 9),
            context: SocketContext::default(),
            probe_at: 1,
            servers: vec![([192, 0, 2, 2], 3478).into(), ([192, 0, 2, 3], 3478).into()],
        }
    }
    fn batch(start: u64) -> Frame {
        Frame {
            start,
            end: start + 100,
            data: vec![Sample {
                slot: 0,
                batch: 0,
                local: 48888,
                target: net().servers[0],
                ip: Ipv4Addr::new(198, 51, 100, 1),
                port: 40000,
                sent: start,
            }],
        }
    }
    fn commit(h: &History, t: u64) -> Vec<Frame> {
        h.begin(net(), t, false)
            .unwrap()
            .finish(Some(&net()), &batch(t))
            .unwrap()
    }
    #[test]
    fn only_consecutive_empty_foreground_samples_pause_warming() {
        let h = History::default();
        commit(&h, 0);
        let silent = |t, background| {
            let mut empty = batch(t);
            empty.data.clear();
            h.begin(net(), t, background)
                .unwrap()
                .finish(Some(&net()), &empty)
                .unwrap();
        };
        silent(2000, true);
        silent(4000, false);
        // A late response from even one server resets the quiet streak.
        assert!(
            h.begin(net(), 6000, true)
                .unwrap()
                .finish(Some(&net()), &batch(6000))
                .is_some()
        );
        silent(8000, false);
        assert!(h.begin(net(), 10000, true).is_some());

        let h = History::default();
        commit(&h, 0);
        for t in [2000, 4000] {
            let mut empty = batch(t);
            empty.data.clear();
            h.begin(net(), t, false)
                .unwrap()
                .finish(Some(&net()), &empty)
                .unwrap();
        }
        assert!(h.begin(net(), 6000, true).is_none());
        // Neither foreground sampling nor its next successful warm-up is blocked.
        assert_eq!(commit(&h, 6100).len(), 1);
        assert!(h.begin(net(), 8100, true).is_some());
    }

    #[test]
    fn silence_does_not_cross_reflector_sets_or_count_cancellations() {
        let h = History::default();
        commit(&h, 0);
        drop(h.begin(net(), 2000, false));
        let mut empty = batch(4000);
        empty.data.clear();
        h.begin(net(), 4000, false)
            .unwrap()
            .finish(Some(&net()), &empty)
            .unwrap();
        assert!(h.begin(net(), 6000, true).is_some());
        let mut key = net();
        key.servers[1] = ([192, 0, 2, 77], 3478).into();
        empty.start = 8000;
        empty.end = 8100;
        h.begin(key.clone(), 8000, false)
            .unwrap()
            .finish(Some(&key), &empty)
            .unwrap();
        assert!(h.begin(key, 10000, true).is_some());
    }

    #[test]
    fn budgets_survive_empty_cancelled_and_reset_samples() {
        let h = History::default();
        assert!(h.begin(net(), 0, true).is_none());
        commit(&h, 0);
        assert!(h.begin(net(), 1999, true).is_none());
        for i in 1..=5 {
            let t = i * 2000;
            let r = h.begin(net(), t, true).unwrap();
            assert!(h.begin(net(), t + 2000, true).is_none());
            if i % 2 == 1 {
                let mut empty = batch(t);
                empty.data.clear();
                assert_eq!(r.finish(Some(&net()), &empty).unwrap().len(), 1);
            }
        }
        assert!(h.begin(net(), 12000, true).is_none());
        h.clear();
        assert_eq!(commit(&h, 12000).len(), 0);
        assert!(h.begin(net(), 14000, true).is_none());
        assert_eq!(commit(&h, MAX_AGE_MS + 13000).len(), 0);
        assert!(h.begin(net(), MAX_AGE_MS + 15000, true).is_some());
    }
    #[test]
    fn bounded_lifetime_including_exact_boundary_and_disordered_clock() {
        let h = History::default();
        for i in 0..=25 {
            let t = i * 300;
            let prior = commit(&h, t);
            assert_eq!(prior.len(), ROUNDS.min(i as usize));
            assert!(prior.iter().all(|x| x.end <= t));
        }
        assert!(h.begin(net(), 3, false).is_none());
        assert_eq!(commit(&h, 26 * 300).len(), ROUNDS);
        let h = History::default();
        commit(&h, 0);
        assert_eq!(commit(&h, MAX_AGE_MS - 100).len(), 1);
        assert_eq!(commit(&h, MAX_AGE_MS + 1).len(), 1);
    }
    #[test]
    fn route_context_probe_servers_and_invalid_time_invalidate_history() {
        let h = History::default();
        for kind in 0..7 {
            h.clear();
            commit(&h, 0);
            let ticket = h.begin(net(), 0, false).unwrap();
            let mut key = net();
            let mut f = batch(0);
            match kind {
                0 => key.source = Ipv4Addr::new(192, 168, 1, 10),
                1 => key.context.socket_mark = Some(999),
                2 => key.probe_at += 1,
                3 => {
                    key.servers.pop();
                }
                4 => f.end = 5001,
                5 => f.start = 101,
                _ => {}
            }
            assert!(ticket.finish((kind != 6).then_some(&key), &f).is_none());
            assert_eq!(h.0.lock().unwrap().frames.len(), 0);
        }
    }
    #[tokio::test]
    async fn preempted_background_cannot_displace_primary_or_repopulate_after_reset() {
        let h = History::default();
        commit(&h, 0);
        let mut warm = h.begin(net(), 2500, true).unwrap();
        let primary = h.begin(net(), 2800, false).unwrap();
        tokio::time::timeout(std::time::Duration::from_millis(100), warm.preempted())
            .await
            .unwrap();
        assert!(warm.finish(Some(&net()), &batch(2500)).is_none());
        assert!(h.begin(net(), 5000, true).is_none());
        assert_eq!(primary.finish(Some(&net()), &batch(2800)).unwrap().len(), 1);
        let mut warm = h.begin(net(), 5100, true).unwrap();
        h.clear();
        tokio::time::timeout(std::time::Duration::from_millis(100), warm.preempted())
            .await
            .unwrap();
        assert!(warm.finish(Some(&net()), &batch(5100)).is_none());
        assert!(h.begin(net(), 8000, true).is_none());
        assert!(commit(&h, 8000).is_empty());
    }

    #[test]
    fn divergent_or_persistent_route_does_not_spend_warm_reservations() {
        let h = History::default();
        commit(&h, 0);
        let mut other = net();
        other.probe_at += 1;
        assert!(h.begin(other, 3000, true).is_none());
        let mut f = batch(3000);
        let first = f.data[0];
        f.data.clear();
        for slot in 0..8 {
            for target in net().servers {
                let local = 40000 + slot as u16;
                f.data.push(Sample {
                    slot,
                    batch: slot / 3,
                    local,
                    port: local,
                    target,
                    ..first
                });
            }
        }
        assert_eq!(
            h.begin(net(), 3000, false)
                .unwrap()
                .finish(Some(&net()), &f)
                .unwrap()
                .len(),
            1
        );
        assert!(h.begin(net(), 6000, true).is_none());
        assert_eq!(h.0.lock().unwrap().starts.len(), 2);
    }
    #[test]
    fn concurrent_warm_workers_share_one_reservation() {
        let h = History::default();
        commit(&h, 0);
        let winners = std::thread::scope(|scope| {
            let jobs = (0..16)
                .map(|_| scope.spawn(|| h.begin(net(), 2000, true).is_some()))
                .collect::<Vec<_>>();
            jobs.into_iter()
                .map(|job| usize::from(job.join().unwrap()))
                .sum::<usize>()
        });
        assert_eq!(winners, 1);
    }

    #[test]
    fn roster_rotation_retains_only_same_path_and_never_crosses_a_live_ticket() {
        let h = History::default();
        commit(&h, 0);
        let mut overlap = net();
        overlap.servers.pop();
        assert!(h.begin(overlap.clone(), 2500, true).is_none());
        let overlapping = h.begin(overlap.clone(), 2500, false).unwrap();
        assert_eq!(
            overlapping
                .finish(Some(&overlap), &batch(2500))
                .unwrap()
                .len(),
            1
        );
        let mut different = net();
        different.servers.remove(0);
        let replacement = h.begin(different.clone(), 5000, false).unwrap();
        assert!(
            replacement
                .finish(Some(&different), &batch(5000))
                .unwrap()
                .is_empty()
        );
        let late = h.begin(different.clone(), 7000, false).unwrap();
        assert!(late.finish(Some(&overlap), &batch(7000)).is_none());
        assert!(commit(&h, 10000).is_empty());
    }
}
