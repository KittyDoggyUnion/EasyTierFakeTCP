//! Decisions for two cooperating TCP peers. Neither peer knows the
//! other's classification history. Each may disclose only a signed step.
//! This module receives no gateway settings, ordinal, seed or future mapping.
use super::trial::{Evidence, Mode, Sample, usable};
use std::{net::SocketAddr, time::Duration};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) struct Steps {
    local: i16,
    remote: i16,
}

#[derive(Clone, Copy, Debug)]
pub(super) struct Prior {
    pub sample: Sample,
    pub agreed: Option<Steps>,
    pub age: Duration,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) struct Decision {
    pub target: SocketAddr,
    pub reason: Evidence,
    pub agreed: Option<Steps>,
}

impl Decision {
    /// Both peers must be able to project both directions without wrapping.
    /// The exact address is always the first lane for the two-stride retry.
    /// Another destination can consume its own mapping. Retain the single
    /// stride for a gateway which instead preserves a mapping across ports.
    pub(super) fn alternatives(self, mode: Mode, s: Sample) -> [Option<SocketAddr>; 2] {
        let none = [None, None];
        if !mode.combined()
            || !s.valid()
            || self.target != s.remote
            || self.reason != Evidence::RetryMeasured
        {
            return none;
        }
        let Some(d) = self.agreed else { return none };
        let pair = |n: i16| {
            project(s.local, d.local * n)?;
            project(s.remote, d.remote * n)
        };
        let one = pair(1);
        if mode == Mode::Literal {
            return [one, None];
        }
        let Some(two) = pair(2) else { return none };
        [Some(two), if mode == Mode::RaceOnly { None } else { one }]
    }
    /// A one-sided step can be consumed by changing the destination.
    /// Keep the first dial that the unextended pair would have made.
    /// None means no bilateral support for a coordinated reserve.
    pub(super) fn targets(
        self,
        mode: Mode,
        s: Sample,
        held: Option<bool>,
    ) -> [Option<SocketAddr>; 3] {
        let [second, last] = self.alternatives(mode, s);
        let original = [Some(self.target), second, last];
        let (Mode::Hybrid, Some(held), Some(steps)) = (mode, held, self.agreed) else {
            return original;
        };
        if !s.valid() {
            return original;
        }
        // When changing the destination consumes a new mapping, two
        // partners searching in lockstep can stay one stride apart. Keep
        // the measured first choice and use opposite orders for the two
        // remaining slots. Both directions must fit the existing range.
        if held
            && project(s.local, 2 * steps.local).is_some()
            && let Some(two) = project(s.remote, 2 * steps.remote)
            && let Some(one) = project(s.remote, steps.remote)
        {
            match self.reason {
                Evidence::RemoteAdvanced if self.target == one => {
                    return [Some(s.remote), Some(one), Some(two)];
                }
                Evidence::RemoteMeasured if self.target == s.remote => {
                    return [Some(s.remote), Some(two), Some(one)];
                }
                _ => {}
            }
        }
        match self.reason {
            Evidence::RemoteAdvanced
                if project(s.remote, steps.remote) == Some(self.target)
                    && self.target != s.remote =>
            {
                // With an older pattern, the measured port would have been
                // tried first. Otherwise preserve the live prediction.
                let measured = Some(s.remote);
                let projected = Some(self.target);
                if held {
                    [measured, projected, None]
                } else {
                    [projected, measured, None]
                }
            }
            Evidence::RemoteMeasured if self.target == s.remote => {
                // The partner may spend another mapping by switching ports.
                // Keep the original socket open while covering that shift.
                [Some(self.target), project(s.remote, steps.remote), None]
            }
            _ => original,
        }
    }

    pub fn reply(self) -> Option<i32> {
        self.agreed.map(|s| i32::from(s.local))
    }
}

fn bounded(d: i32) -> Option<i16> {
    matches!(d, -8..=-1 | 1..=8).then_some(d as i16)
}

fn gap(a: SocketAddr, b: SocketAddr) -> i32 {
    i32::from(b.port()) - i32::from(a.port())
}

fn project(addr: SocketAddr, d: i16) -> Option<SocketAddr> {
    let p = addr.port().checked_add_signed(d).filter(|&p| p >= 1024)?;
    Some(SocketAddr::new(addr.ip(), p))
}

/// Classifier records are sampled before the first anchor, not inferred
/// from the distance between the two anchors after the dial.
#[allow(dead_code)]
pub(super) fn offer(
    history: Option<[SocketAddr; 3]>,
    old: Option<Prior>,
    bound: u16,
    local: SocketAddr,
) -> Option<i32> {
    offer_for(Mode::Auto, history, old, bound, local)
}

fn fresh(mode: Mode, age: Duration) -> bool {
    let earliest = if mode.combined() { 3 } else { 10 };
    (Duration::from_secs(earliest)..=Duration::from_secs(24)).contains(&age)
}

pub(super) fn offer_for(
    mode: Mode,
    history: Option<[SocketAddr; 3]>,
    old: Option<Prior>,
    bound: u16,
    local: SocketAddr,
) -> Option<i32> {
    usable(local).then_some(())?;
    if bound == 0 {
        return None;
    }
    let [a, b, c] = history?;
    let first = old.map_or(local, |v| v.sample.local);
    if [a, b, c, first]
        .iter()
        .any(|&v| !usable(v) || v.ip() != local.ip())
    {
        return None;
    }
    let d = gap(a, b);
    let step = bounded(d)?;
    if gap(b, c) != d || gap(c, first) != d || project(first, step).is_none() {
        return None;
    }
    if let Some(prev) = old {
        // A two-step side may need its next mapping. If projecting it
        // would leave the permitted range, withdraw our offer before the
        // exchange so both sides can still dial the actual observation.
        if mode == Mode::Hybrid
            && movement(first, local, step) == Some(2)
            && project(local, step).is_none()
        {
            return None;
        }
        if !prev.sample.valid()
            || prev.sample.bound == bound
            || !fresh(mode, prev.age)
            || prev.agreed?.local != step
            || movement(first, local, step).is_none()
        {
            return None;
        }
    }
    Some(d)
}

fn movement(first: SocketAddr, now: SocketAddr, step: i16) -> Option<u8> {
    if first.ip() != now.ip() {
        return None;
    }
    let diff = gap(first, now);
    (1..=2).find(|&n| diff == i32::from(n) * i32::from(step))
}

/// The offer and response describe *actual* local classifier steps. The
/// original address fields always hold the current, real STUN responses.
/// An absent offer forces a measured target for both peers. Bad wire
/// values cannot select another address or cause a new attempt.
pub(super) fn select(
    mode: Mode,
    prior: Option<Prior>,
    sample: Sample,
    offered: Option<i32>,
    received: Option<i32>,
) -> Option<Decision> {
    use Evidence::*;
    if !mode.uses_steps() || !sample.valid() {
        return None;
    }
    if let Some(prev) = prior {
        if !prev.sample.valid()
            || prev.sample.bound == sample.bound
            || prev.sample.local.ip() != sample.local.ip()
            || prev.sample.remote.ip() != sample.remote.ip()
            || !fresh(mode, prev.age)
        {
            return None;
        }
    }
    for value in [offered, received].into_iter().flatten() {
        bounded(value)?;
    }
    let measured = Decision {
        target: sample.remote,
        reason: NoAgreement,
        agreed: None,
    };
    let (Some(local), Some(remote)) = (offered, received) else {
        return Some(measured);
    };
    let steps = Steps {
        local: bounded(local)?,
        remote: bounded(remote)?,
    };
    let (advance, reason) = if let Some(prev) = prior {
        if prev.agreed != Some(steps) {
            return None;
        }
        let here = movement(prev.sample.local, sample.local, steps.local)?;
        let there = movement(prev.sample.remote, sample.remote, steps.remote)?;
        match (here, there) {
            (1, 1) => (false, BothMeasured),
            (1, 2) => (true, RemoteAdvanced),
            (2, 1) => (false, RemoteMeasured),
            // Both gateways consumed two strides and the double advance
            // already failed without contact. Try the measured binding.
            // This diversifies a silent retry, it does NOT detect the future.
            (2, 2) if mode == Mode::Auto || mode.combined() => (false, RetryMeasured),
            (2, 2) => (true, RetryAdvance),
            _ => return None,
        }
    } else if mode.combined() {
        // A binding that is reusable only on the first dial cannot be recovered later.
        (false, MeasuredFirst)
    } else {
        project(sample.local, steps.local)?;
        (true, BothAdvance)
    };
    // A failed checked addition is terminal on *both* sides, including
    // the side which will itself target an unchanged binding.
    if matches!(reason, RemoteMeasured | RetryAdvance) {
        project(sample.local, steps.local)?;
    }
    let target = if advance {
        project(sample.remote, steps.remote)?
    } else {
        sample.remote
    };
    Some(Decision {
        target,
        reason,
        agreed: Some(steps),
    })
}

/// Only a fully silent, three-target asymmetric retry can leave a hint.
/// The first dial in each new attempt still uses its current measurement.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum Order {
    Cross,
    Aligned,
    // Same targets as Aligned. Distinguish the protected, previously
    // measured-only path when choosing the next order.
    Reused,
    Restore,
    Reverse,
    FarFirst,
}

#[derive(Clone, Copy, Debug)]
pub(super) struct Miss {
    last: Sample,
    steps: Steps,
    reason: Evidence,
    order: Order,
    pass: u8,
}

#[derive(Clone, Copy, Debug)]
pub(super) struct Plan {
    pub targets: [Option<SocketAddr>; 3],
    pub order: Option<Order>,
    // Current campaign number in this chain. Only full silent attempts advance it.
    pub pass: u8,
}

impl Miss {
    pub(super) fn after(sample: Sample, decision: Decision, plan: Plan) -> Option<Self> {
        let order = plan.order?;
        // No new timer or retry is requested. At most three hints can be
        // passed to the existing scheduler, even under continuous demand.
        if !(1..=3).contains(&plan.pass) || plan.targets[2].is_none() {
            return None;
        }
        Some(Self {
            last: sample,
            steps: decision.agreed?,
            reason: decision.reason,
            order,
            pass: plan.pass,
        })
    }

    // Three different targets plus the new STUN measurement can advance a
    // monotonic allocator by at most four steps without unrelated traffic.
    // A repeated public endpoint on a different binding is provisional:
    // no predicted destination is allowed on this first exchange. A
    // backwards, fractional, or larger change is never admitted.
    fn distance(old: SocketAddr, now: SocketAddr, step: i16) -> Option<u8> {
        if !usable(now) || !usable(old) || old.ip() != now.ip() || step == 0 {
            return None;
        }
        (0..=4).find(|&n| gap(old, now) == i32::from(n) * i32::from(step))
    }

    fn distances(self, first: Sample) -> Option<(u8, u8)> {
        if !first.valid() || first.bound == self.last.bound {
            return None;
        }
        let a = Self::distance(self.last.local, first.local, self.steps.local)?;
        let b = Self::distance(self.last.remote, first.remote, self.steps.remote)?;
        // One side must have advanced. Both must demonstrate the same
        // signed 1/2-step roles again before any backup can be used.
        (a != 0 || b != 0).then_some((a, b))
    }

    /// Reuse the previously verified step only with a new, consistent pair
    /// of measured anchors. The caller checks generation and policy first.
    pub(super) fn offer(self, prior: Option<Prior>, bound: u16, local: SocketAddr) -> Option<i32> {
        if bound == 0 || bound == self.last.bound || !usable(local) {
            return None;
        }
        let step = self.steps.local;
        if let Some(p) = prior {
            self.distances(p.sample)?;
            if p.sample.bound == bound
                || p.agreed != Some(self.steps)
                || !fresh(Mode::Hybrid, p.age)
            {
                return None;
            }
            // Withdraw the step if this side no longer has the same role.
            // A missing offer makes both peers keep the measured address.
            let expected = match self.reason {
                Evidence::RemoteAdvanced => 1,
                Evidence::RemoteMeasured => 2,
                _ => return None,
            };
            if movement(p.sample.local, local, step) != Some(expected) {
                return None;
            }
            project(local, 2 * step)?;
        } else {
            Self::distance(self.last.local, local, step)?;
            project(local, step)?;
        }
        Some(i32::from(step))
    }

    fn next(self, first: Sample, decision: Decision) -> Option<Order> {
        let (a, b) = self.distances(first)?;
        if decision.agreed != Some(self.steps) || decision.reason != self.reason {
            return None;
        }
        // Both peers normalize observations by the measured movement
        // inside a campaign, independent of initiator and port direction.
        let (one, two) = match self.reason {
            Evidence::RemoteAdvanced => (a, b),
            Evidence::RemoteMeasured => (b, a),
            _ => return None,
        };
        use Order::*;
        match (self.pass, self.order) {
            // Keep the admitted sequence for nonzero advances, including
            // the crossed recovery after a regular aligned miss.
            (1, Cross) if one == 0 || two == 0 => Some(Reused),
            (1, Cross) => Some(if one + two <= 6 { Aligned } else { Restore }),
            (2, Aligned) => Some(Restore),
            // When the old scheduler would already have stopped predicting,
            // try +1 before +2 on both sides. An early +2 can consume the
            // mapping a measured-only retry would have reused next.
            (2, Restore | Reused) => Some(Aligned),
            // One last revalidated opportunity. A 4/4 advance fits two
            // allocators consuming every mapping. A 4/3 can fit a change
            // on just one side. Both are hypotheses, not NAT types.
            (3, Restore | Aligned) => Some(match (one, two) {
                (4, 4) => FarFirst,
                (4, 3) => Reverse,
                (3, 4) if self.order == Aligned => Restore,
                _ => Aligned,
            }),
            _ => None,
        }
    }
}

impl Decision {
    pub(super) fn plan(
        self,
        mode: Mode,
        sample: Sample,
        held: Option<bool>,
        previous: Option<Sample>,
        miss: Option<Miss>,
    ) -> Plan {
        let mut targets = self.targets(mode, sample, held);
        let (order, pass) = match (mode, held, self.reason, targets[2], previous) {
            (
                Mode::Hybrid,
                Some(true),
                Evidence::RemoteAdvanced | Evidence::RemoteMeasured,
                Some(_),
                Some(first),
            ) => match miss {
                None => (Some(Order::Cross), 1),
                Some(hint) => match hint.next(first, self) {
                    Some(next) => (Some(next), hint.pass + 1),
                    // A rejected hint cannot start a fresh chain.
                    None => (Some(Order::Restore), 0),
                },
            },
            _ => (None, 0),
        };
        // The crossed baseline already uses +1 then +2 on the one-step
        // side and +2 then +1 on the other. Never touch the measured lane.
        let flip = match order {
            Some(Order::Reverse) => true,
            Some(Order::FarFirst) => self.reason == Evidence::RemoteAdvanced,
            Some(Order::Aligned | Order::Reused) => self.reason == Evidence::RemoteMeasured,
            _ => false,
        };
        if flip {
            targets.swap(1, 2);
        }
        Plan {
            targets,
            order,
            pass,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn ep(id: u8, port: u16) -> SocketAddr {
        SocketAddr::from(([198, 18, id, 2], port))
    }
    fn mk(local: u16, remote: u16, bound: u16) -> Sample {
        Sample {
            local: ep(1, local),
            remote: ep(2, remote),
            bound,
        }
    }
    fn flip(s: Sample) -> Sample {
        Sample {
            local: s.remote,
            remote: s.local,
            bound: s.bound + 2,
        }
    }
    fn past(addr: SocketAddr, d: i16) -> [SocketAddr; 3] {
        [3, 2, 1].map(|n| project(addr, -d * n).unwrap())
    }
    fn shifted(a: Sample, d: i16, e: i16, x: i16, y: i16) -> Sample {
        Sample {
            local: project(a.local, d * x).unwrap(),
            remote: project(a.remote, e * y).unwrap(),
            bound: a.bound + 1,
        }
    }
    fn initial(s: Sample, d: i16, e: i16) -> Prior {
        let lhs = offer(Some(past(s.local, d)), None, s.bound, s.local);
        let rhs = offer(Some(past(s.remote, e)), None, s.bound + 2, s.remote);
        let result = select(Mode::Auto, None, s, lhs, rhs).unwrap();
        assert_eq!(result.target, project(s.remote, e).unwrap());
        assert_eq!(result.reply(), lhs);
        Prior {
            sample: s,
            agreed: result.agreed,
            age: Duration::from_secs(14),
        }
    }
    fn again(a: Prior, s: Sample, mode: Mode) -> Decision {
        let hit = a.agreed.unwrap();
        let lhs = offer(
            Some(past(a.sample.local, hit.local)),
            Some(a),
            s.bound,
            s.local,
        );
        assert_eq!(lhs, Some(hit.local.into()));
        select(mode, Some(a), s, lhs, Some(hit.remote.into())).unwrap()
    }
    #[test]
    fn recorded_seventh_and_mixed_failures() {
        let prior = initial(mk(35084, 36858, 46311), 4, -2);
        let second = mk(35092, 36854, 46749);
        let d = again(prior, second, Mode::Auto);
        assert_eq!(
            (d.target.port(), d.reason),
            (36854, Evidence::RetryMeasured)
        );
        assert_eq!(again(prior, second, Mode::Forward).target.port(), 36852);
        let prior = initial(mk(31500, 34500, 52000), 3, 2);
        let d = again(prior, mk(31503, 34504, 52001), Mode::Auto);
        assert_eq!(
            (d.target.port(), d.reason),
            (34506, Evidence::RemoteAdvanced)
        );
    }
    #[test]
    fn all_signed_steps_each_side_only_sees_its_own_history() {
        let start = mk(31521, 34507, 52000);
        for d in (-8..=8).filter(|n| *n != 0) {
            for e in (-8..=8).filter(|n| *n != 0) {
                let a = initial(start, d, e);
                let b = initial(flip(start), e, d);
                for x in 1..=2 {
                    for y in 1..=2 {
                        let s = shifted(start, d, e, x, y);
                        let left = again(a, s, Mode::Auto);
                        let right = again(b, flip(s), Mode::Auto);
                        let hit = |addr, h, t, step| {
                            if h == 2 && t == 1 {
                                project(addr, step).unwrap()
                            } else {
                                addr
                            }
                        };
                        assert_eq!(left.target, hit(s.remote, y, x, e));
                        assert_eq!(right.target, hit(s.local, x, y, d));
                        assert_eq!(left.reply(), Some(i32::from(d)));
                        assert_eq!(right.reply(), Some(i32::from(e)));
                    }
                }
            }
        }
    }
    #[test]
    fn absent_and_malformed_do_not_extrapolate() {
        let s = mk(38000, 41000, 50432);
        for (left, right) in [(None, None), (Some(-1), None), (None, Some(3))] {
            let d = select(Mode::Auto, None, s, left, right).unwrap();
            assert_eq!(
                (d.target, d.reply(), d.reason),
                (s.remote, None, Evidence::NoAgreement)
            );
        }
        for bad in [i32::MIN, -9, 0, 9, i32::MAX] {
            assert!(select(Mode::Auto, None, s, Some(1), Some(bad)).is_none());
            assert!(select(Mode::Auto, None, s, Some(bad), None).is_none());
        }
        let old = initial(s, 1, 2);
        let second = shifted(s, 1, 2, 2, 2);
        assert!(select(Mode::Auto, Some(old), second, Some(1), Some(4)).is_none());
        let silent = Prior {
            agreed: None,
            ..old
        };
        assert_eq!(
            offer(
                Some(past(s.local, 1)),
                Some(silent),
                second.bound,
                second.local
            ),
            None
        );
        assert_eq!(
            select(Mode::Auto, Some(silent), second, None, None)
                .unwrap()
                .target,
            second.remote
        );
    }
    #[test]
    fn refuse_to_train_on_noise_and_stale_or_reused_local_socket() {
        let s = mk(41000, 35000, 40561);
        let mut hist = past(s.local, -3);
        for d in [-9, 9, 0] {
            assert_eq!(offer(Some(past(s.local, d)), None, s.bound, s.local), None);
        }
        assert_eq!(offer(None, None, s.bound, s.local), None);
        assert_eq!(offer(Some(hist), None, 0, s.local), None);
        hist[1] = ep(2, 41006);
        assert_eq!(offer(Some(hist), None, s.bound, s.local), None);
        hist[1] = ep(1, 41007);
        assert_eq!(offer(Some(hist), None, s.bound, s.local), None);
        let prev = initial(s, -3, 4);
        let b = shifted(s, -3, 4, 2, 1);
        for millis in [0, 9999, 24001, u64::MAX] {
            let stale = Prior {
                age: Duration::from_millis(millis),
                ..prev
            };
            assert_eq!(
                offer(Some(past(s.local, -3)), Some(stale), b.bound, b.local),
                None
            );
            assert!(select(Mode::Auto, Some(stale), b, None, None).is_none());
        }
        for secs in [10, 24] {
            assert!(
                select(
                    Mode::Auto,
                    Some(Prior {
                        age: Duration::from_secs(secs),
                        ..prev
                    }),
                    b,
                    Some(-3),
                    Some(4)
                )
                .is_some()
            );
        }
        for now in [
            Sample {
                bound: s.bound,
                ..b
            },
            Sample {
                remote: ep(1, 42000),
                ..b
            },
            Sample {
                remote: ep(2, 35012),
                ..b
            },
            Sample {
                local: ep(1, 41000),
                ..b
            },
            Sample {
                remote: "[::1]:2300".parse().unwrap(),
                ..b
            },
        ] {
            assert!(select(Mode::Auto, Some(prev), now, Some(-3), Some(4)).is_none());
        }
        assert!(select(Mode::Calibrated, None, s, Some(-3), Some(4)).is_none());
    }
    #[test]
    fn combined_preserves_first_only_and_compensates_for_a_second_flow() {
        let s = mk(37260, 35450, 45501);
        let opening = select(Mode::Hybrid, None, s, Some(4), Some(-2)).unwrap();
        assert_eq!(opening.target, s.remote);
        assert_eq!(opening.reason, Evidence::MeasuredFirst);
        assert_eq!(opening.alternatives(Mode::Hybrid, s), [None, None]);
        let prior = Prior {
            sample: s,
            agreed: opening.agreed,
            age: Duration::from_secs(4),
        };
        let v = mk(37268, 35446, 45502);
        for mode in [Mode::Hybrid, Mode::Serial, Mode::Literal, Mode::RaceOnly] {
            let choice = select(mode, Some(prior), v, Some(4), Some(-2)).unwrap();
            assert_eq!(choice.target, v.remote);
            let next = choice.alternatives(mode, v);
            let one = Some(ep(2, 35444));
            let two = Some(ep(2, 35442));
            match mode {
                Mode::Hybrid | Mode::Serial => assert_eq!(next, [two, one]),
                Mode::Literal => assert_eq!(next, [one, None]),
                Mode::RaceOnly => assert_eq!(next, [two, None]),
                _ => unreachable!(),
            }
        }
        assert!(select(Mode::Auto, Some(prior), v, Some(4), Some(-2)).is_none());
    }

    #[test]
    fn combined_only_branches_after_verified_two_stride_movement_on_both_sides() {
        let a = mk(32123, 44117, 50123);
        for d in (-8..=8).filter(|k| *k != 0) {
            for e in (-8..=8).filter(|k| *k != 0) {
                let prior = initial(a, d, e);
                for left in 1..=2 {
                    for right in 1..=2 {
                        let b = shifted(a, d, e, left, right);
                        let here = again(prior, b, Mode::Hybrid);
                        let rev = again(initial(flip(a), e, d), flip(b), Mode::Hybrid);
                        assert_eq!(here.target, again(prior, b, Mode::Auto).target);
                        assert_eq!(
                            here.alternatives(Mode::Hybrid, b),
                            if left == 2 && right == 2 {
                                [project(b.remote, 2 * e), project(b.remote, e)]
                            } else {
                                [None, None]
                            }
                        );
                        assert_eq!(
                            rev.alternatives(Mode::Hybrid, flip(b)),
                            if left == 2 && right == 2 {
                                [project(b.local, 2 * d), project(b.local, d)]
                            } else {
                                [None, None]
                            }
                        );
                        let missing =
                            select(Mode::Hybrid, Some(prior), b, None, Some(i32::from(e))).unwrap();
                        assert_eq!(missing.alternatives(Mode::Hybrid, b), [None, None]);
                    }
                }
            }
        }
    }

    #[test]
    fn combined_rejects_premature_delayed_and_wrapped_projections() {
        let s = mk(65532, 1027, 49999);
        let b = mk(65534, 1025, 50000);
        let a = initial(s, 1, -1);
        for ms in [2999, 3000, 24000, 24001] {
            let old = Prior {
                age: Duration::from_millis(ms),
                ..a
            };
            let accept = (3000..=24000).contains(&ms);
            assert_eq!(
                offer_for(
                    Mode::Hybrid,
                    Some(past(s.local, 1)),
                    Some(old),
                    b.bound,
                    b.local
                )
                .is_some(),
                accept
            );
            let v = select(Mode::Hybrid, Some(old), b, Some(1), Some(-1));
            assert_eq!(v.is_some(), accept);
            if let Some(q) = v {
                assert_eq!(q.alternatives(Mode::Hybrid, b), [None, None]);
            }
        }
        assert!(select(Mode::Hybrid, Some(a), b, Some(1), Some(-2)).is_none());
        assert!(select(Mode::Hybrid, Some(a), b, Some(1), Some(0)).is_none());
    }

    #[test]
    fn neither_side_uses_a_wrapped_target() {
        for (port, d) in [(65535, 1), (65532, 6), (1024, -1), (1026, -3)] {
            let s = mk(34454, port, 52000);
            assert_eq!(
                offer(Some(past(s.remote, d)), None, s.bound, s.remote),
                None
            );
            assert!(select(Mode::Auto, None, s, Some(2), Some(i32::from(d))).is_none());
        }
        let a = mk(34454, 65533, 52000);
        let b = mk(34455, 65535, 52001);
        assert!(select(Mode::Auto, Some(initial(a, 1, 1)), b, Some(1), Some(1)).is_none());
        assert!(
            select(
                Mode::Auto,
                Some(initial(flip(a), 1, 1)),
                flip(b),
                Some(1),
                Some(1)
            )
            .is_none()
        );
    }

    #[test]
    fn retained_pattern_requires_a_fresh_continuation_and_two_live_anchors() {
        let first = mk(41000, 35000, 40561);
        let old = past(first.local, -3);
        let step = |s: Sample, prior| offer_for(Mode::Hybrid, Some(old), prior, s.bound, s.local);
        assert_eq!(step(first, None), Some(-3));
        for changed in [ep(2, 41000), ep(1, 40999), ep(1, 41003), ep(1, 40997)] {
            assert_eq!(
                step(
                    Sample {
                        local: changed,
                        ..first
                    },
                    None
                ),
                None
            );
        }
        let agreed = select(Mode::Hybrid, None, first, Some(-3), Some(2)).unwrap();
        assert_eq!(agreed.target, first.remote);
        assert_eq!(agreed.alternatives(Mode::Hybrid, first), [None, None]);
        let mut prior = Prior {
            sample: first,
            age: Duration::from_secs(4),
            agreed: agreed.agreed,
        };
        let retry = shifted(first, -3, 2, 2, 2);
        assert_eq!(step(retry, Some(prior)), Some(-3));
        let silent = select(Mode::Hybrid, Some(prior), retry, Some(-3), None).unwrap();
        assert_eq!(silent.target, retry.remote);
        assert_eq!(silent.alternatives(Mode::Hybrid, retry), [None, None]);
        assert_eq!(step(shifted(first, -3, 2, 3, 2), Some(prior)), None);
        prior.age = Duration::from_secs(25);
        assert_eq!(step(retry, Some(prior)), None);
    }

    #[test]
    fn preserve_the_first_tuple_before_any_destination_change() {
        let a = mk(32123, 44117, 50123);
        for d in (-8..=8).filter(|k| *k != 0) {
            for e in (-8..=8).filter(|k| *k != 0) {
                let p = initial(a, d, e);
                let first = select(Mode::Hybrid, None, a, Some(d.into()), Some(e.into())).unwrap();
                assert_eq!(
                    first.targets(Mode::Hybrid, a, Some(true)),
                    [Some(a.remote), None, None]
                );
                for here in 1..=2 {
                    for there in 1..=2 {
                        let b = shifted(a, d, e, here, there);
                        let ready = again(p, b, Mode::Hybrid);
                        let old = ready.targets(Mode::Hybrid, b, None);
                        assert_eq!(old[0], Some(ready.target));
                        assert_eq!(old[1..], ready.alternatives(Mode::Hybrid, b));
                        let live = ready.targets(Mode::Hybrid, b, Some(false));
                        let held = ready.targets(Mode::Hybrid, b, Some(true));
                        assert_eq!(live[0], Some(ready.target));
                        assert_eq!(held[0], Some(b.remote));
                        for targets in [live, held] {
                            let mut unique = std::collections::BTreeSet::new();
                            for target in targets.into_iter().flatten() {
                                assert!(unique.insert(target) && target.ip() == b.remote.ip());
                                assert!(target.port() >= 1024);
                            }
                            if here != there {
                                assert_eq!(unique.len(), if targets == held { 3 } else { 2 });
                                assert!(unique.contains(&b.remote));
                                assert!(unique.contains(&project(b.remote, e).unwrap()));
                            } else {
                                assert_eq!(targets, old);
                            }
                        }
                    }
                }
            }
        }
    }

    #[test]
    fn no_reserve_without_a_verified_step_or_beyond_port_bounds() {
        let s = mk(41000, 35000, 40561);
        let unknown = select(Mode::Hybrid, None, s, None, Some(3)).unwrap();
        assert_eq!(
            unknown.targets(Mode::Hybrid, s, Some(true)),
            [Some(s.remote), None, None]
        );
        for (port, remote) in [(65535, 1), (1024, -1)] {
            let b = mk(41000, port, 40562);
            let decision = Decision {
                target: b.remote,
                reason: Evidence::RemoteMeasured,
                agreed: Some(Steps { local: 2, remote }),
            };
            assert_eq!(
                decision.targets(Mode::Hybrid, b, Some(true)),
                [Some(b.remote), None, None]
            );
        }
    }

    #[test]
    fn withdraw_unrepresentable_offer_without_losing_the_observation() {
        for (first, d) in [(65533, 1), (1026, -1)] {
            let a = mk(first, 35000, 52000);
            let prev = initial(a, d, 3);
            let second = shifted(a, d, 3, 2, 1);
            let step = offer_for(
                Mode::Hybrid,
                Some(past(a.local, d)),
                Some(prev),
                second.bound,
                second.local,
            );
            assert_eq!(step, None);
            let ours = select(Mode::Hybrid, Some(prev), second, step, Some(3)).unwrap();
            assert_eq!(
                ours.targets(Mode::Hybrid, second, None),
                [Some(second.remote), None, None]
            );
            let flipped = flip(second);
            let other = select(
                Mode::Hybrid,
                Some(initial(flip(a), 3, d)),
                flipped,
                Some(3),
                step,
            )
            .unwrap();
            assert_eq!(
                other.targets(Mode::Hybrid, flipped, None),
                [Some(second.local), None, None]
            );
        }
    }

    fn failure_pair(d: i16, e: i16) -> (Sample, Miss, Miss) {
        let first = mk(38000, 47000, 28005);
        let second = shifted(first, d, e, 1, 2);
        let fail = |a: Sample, b: Sample, u, v| {
            let decision = again(initial(a, u, v), b, Mode::Hybrid);
            let plan = decision.plan(Mode::Hybrid, b, Some(true), Some(a), None);
            assert_eq!(plan.order, Some(Order::Cross));
            Miss::after(b, decision, plan).unwrap()
        };
        (
            second,
            fail(first, second, d, e),
            fail(flip(first), flip(second), e, d),
        )
    }

    #[test]
    fn one_sided_switch_uses_both_real_gaps_and_never_changes_first_choice() {
        for d in (-8..=8).filter(|k| *k != 0) {
            for e in (-8..=8).filter(|k| *k != 0) {
                let (last, left, right) = failure_pair(d, e);
                for u in 1..=4 {
                    for v in 1..=4 {
                        let first = shifted(last, d, e, u, v);
                        let second = shifted(first, d, e, 1, 2);
                        for (a, b, x, y, miss, changed) in [
                            (first, second, d, e, left, false),
                            (flip(first), flip(second), e, d, right, true),
                        ] {
                            assert_eq!(miss.offer(None, a.bound, a.local), Some(x.into()));
                            let old = initial(a, x, y);
                            assert_eq!(miss.offer(Some(old), b.bound, b.local), Some(x.into()));
                            let now = again(old, b, Mode::Hybrid);
                            let base = now.targets(Mode::Hybrid, b, Some(true));
                            let plan = now.plan(Mode::Hybrid, b, Some(true), Some(a), Some(miss));
                            let align = u + v <= 6;
                            assert_eq!(
                                plan.order,
                                Some(if align {
                                    Order::Aligned
                                } else {
                                    Order::Restore
                                })
                            );
                            let mut wanted = base;
                            if align && changed {
                                wanted.swap(1, 2);
                            }
                            assert_eq!(plan.targets, wanted);
                            assert_eq!(plan.targets[0], Some(b.remote));
                            assert_eq!(plan.pass, 2);
                            assert!(Miss::after(b, now, plan).is_some());
                            for marker in [None, Some(false)] {
                                let plain = now.plan(Mode::Hybrid, b, marker, Some(a), Some(miss));
                                assert_eq!(plain.order, None);
                                assert_eq!(plain.targets, now.targets(Mode::Hybrid, b, marker));
                                assert!(Miss::after(b, now, plain).is_none());
                            }
                        }
                    }
                }
            }
        }
    }

    #[test]
    fn stale_history_gap_exit_or_changed_stride_cannot_reuse_a_miss() {
        let (last, miss, _) = failure_pair(3, -5);
        let a = shifted(last, 3, -5, 2, 4);
        let b = shifted(a, 3, -5, 1, 2);
        assert!(miss.offer(None, last.bound, a.local).is_none());
        assert!(miss.offer(None, 0, a.local).is_none());
        assert_eq!(miss.offer(None, a.bound, last.local), Some(3));
        for local in [
            project(last.local, -3).unwrap(),
            project(last.local, 4).unwrap(),
            project(last.local, 15).unwrap(),
            ep(3, a.local.port()),
            ep(1, 1023),
        ] {
            assert!(miss.offer(None, a.bound, local).is_none());
        }
        let prior = initial(a, 3, -5);
        for age in [2, 25] {
            assert!(
                miss.offer(
                    Some(Prior {
                        age: Duration::from_secs(age),
                        ..prior
                    }),
                    b.bound,
                    b.local
                )
                .is_none()
            );
        }
        for bad in [
            Prior {
                agreed: None,
                ..prior
            },
            initial(a, 2, -5),
            initial(a, 3, -4),
            Prior {
                sample: Sample {
                    remote: ep(4, a.remote.port()),
                    ..a
                },
                ..prior
            },
        ] {
            assert!(miss.offer(Some(bad), b.bound, b.local).is_none());
        }
        assert!(
            miss.offer(Some(prior), b.bound, project(a.local, 6).unwrap())
                .is_none()
        );
        assert!(miss.offer(Some(prior), a.bound, b.local).is_none());
        assert!(miss.offer(Some(prior), last.bound, b.local).is_none());
        assert!(miss.offer(Some(prior), b.bound, ep(1, 65535)).is_none());
        for (port, d) in [(65535, 1), (1024, -1)] {
            let f = mk((i32::from(port) - 4 * d) as u16, 38004, 22200);
            let s = shifted(f, d as i16, 1, 1, 2);
            let q = again(initial(f, d as i16, 1), s, Mode::Hybrid);
            let hint =
                Miss::after(s, q, q.plan(Mode::Hybrid, s, Some(true), Some(f), None)).unwrap();
            assert!(hint.offer(None, 22202, ep(1, port)).is_none());
        }
    }

    #[test]
    fn aligned_failure_restores_before_the_bounded_last_campaign() {
        let (last, _, b) = failure_pair(4, -2);
        let first = shifted(flip(last), -2, 4, 4, 2);
        let second = shifted(first, -2, 4, 2, 1);
        let d = again(initial(first, -2, 4), second, Mode::Hybrid);
        let plan = d.plan(Mode::Hybrid, second, Some(true), Some(first), Some(b));
        assert_eq!(plan.order, Some(Order::Aligned));
        assert_eq!(plan.targets[1], project(second.remote, 4));
        let after = Miss::after(second, d, plan).unwrap();
        let next = shifted(second, -2, 4, 4, 2);
        let last = shifted(next, -2, 4, 2, 1);
        let d = again(initial(next, -2, 4), last, Mode::Hybrid);
        let plan = d.plan(Mode::Hybrid, last, Some(true), Some(next), Some(after));
        assert_eq!(plan.order, Some(Order::Restore));
        assert_eq!(plan.targets, d.targets(Mode::Hybrid, last, Some(true)));
        assert_eq!(plan.pass, 3);
        let hint = Miss::after(last, d, plan).unwrap();
        let first = shifted(last, -2, 4, 4, 4);
        let second = shifted(first, -2, 4, 2, 1);
        let d = again(initial(first, -2, 4), second, Mode::Hybrid);
        let plan = d.plan(Mode::Hybrid, second, Some(true), Some(first), Some(hint));
        assert_eq!(plan.order, Some(Order::FarFirst));
        assert_eq!(plan.pass, 4);
        assert!(Miss::after(second, d, plan).is_none());
    }

    #[test]
    fn both_roles_agree_on_late_backup_targets_and_forget_after_four() {
        use Order::*;
        for (d, e) in [(1, 1), (-1, -1), (8, -8), (-8, 8), (4, -2)] {
            for (gaps, expected) in [
                ([(2, 4), (4, 3), (3, 3)], [Aligned, Restore, Aligned]),
                ([(2, 4), (4, 3), (4, 3)], [Aligned, Restore, Reverse]),
                ([(2, 4), (4, 3), (4, 4)], [Aligned, Restore, FarFirst]),
                ([(4, 4), (4, 3), (3, 4)], [Restore, Aligned, Restore]),
                ([(4, 4), (4, 4), (4, 3)], [Restore, Aligned, Reverse]),
                ([(4, 3), (3, 3), (4, 3)], [Restore, Aligned, Reverse]),
                ([(4, 4), (4, 3), (4, 4)], [Restore, Aligned, FarFirst]),
                ([(4, 3), (3, 4), (2, 4)], [Restore, Aligned, Aligned]),
                ([(2, 0), (3, 4), (4, 4)], [Reused, Aligned, FarFirst]),
                ([(0, 4), (4, 3), (3, 4)], [Reused, Aligned, Restore]),
            ] {
                let (mut s, a, b) = failure_pair(d, e);
                let mut hints = [Some(a), Some(b)];
                for (i, ((x, y), order)) in gaps.into_iter().zip(expected).enumerate() {
                    let first = shifted(s, d, e, x, y);
                    s = shifted(first, d, e, 1, 2);
                    for (side, (p, q, u, v)) in [(first, s, d, e), (flip(first), flip(s), e, d)]
                        .into_iter()
                        .enumerate()
                    {
                        let hint = hints[side].unwrap();
                        assert_eq!(hint.offer(None, p.bound, p.local), Some(i32::from(u)));
                        let old = initial(p, u, v);
                        assert_eq!(hint.offer(Some(old), q.bound, q.local), Some(i32::from(u)));
                        let decision = again(old, q, Mode::Hybrid);
                        let plan = decision.plan(Mode::Hybrid, q, Some(true), Some(p), Some(hint));
                        assert_eq!(plan.pass as usize, i + 2);
                        assert_eq!(plan.order, Some(order));
                        let far = match order {
                            Aligned | Reused => false,
                            Reverse => side == 0,
                            FarFirst => true,
                            Cross | Restore => side == 1,
                        };
                        let ord = if far { [0, 2, 1] } else { [0, 1, 2] };
                        assert_eq!(plan.targets, ord.map(|n| project(q.remote, n * v)));
                        hints[side] = Miss::after(q, decision, plan);
                        assert_eq!(hints[side].is_some(), i < 2);
                    }
                }
            }
        }
    }

    #[test]
    fn expired_or_inconsistent_late_observations_cannot_refresh_the_chain() {
        let (last, mut hint, _) = failure_pair(4, -2);
        hint.order = Order::Restore;
        hint.pass = 3;
        let a = shifted(last, 4, -2, 4, 3);
        let b = shifted(a, 4, -2, 1, 2);
        let d = again(initial(a, 4, -2), b, Mode::Hybrid);
        for bad in [
            last,
            shifted(last, 4, -2, 0, 0),
            shifted(last, 4, -2, 4, 5),
            shifted(last, 4, -2, -1, 4),
            Sample {
                remote: ep(3, a.remote.port()),
                ..a
            },
        ] {
            assert!(hint.next(bad, d).is_none());
            assert!(
                hint.offer(Some(initial(bad, 4, -2)), b.bound, b.local)
                    .is_none()
            );
            let p = d.plan(Mode::Hybrid, b, Some(true), Some(bad), Some(hint));
            assert!(Miss::after(b, d, p).is_none());
            assert_eq!(p.targets, d.targets(Mode::Hybrid, b, Some(true)));
        }
        let mut expired = initial(a, 4, -2);
        expired.age = Duration::from_secs(25);
        assert!(hint.offer(Some(expired), b.bound, b.local).is_none());
        let changed = shifted(a, 4, -2, 2, 1);
        assert!(
            hint.offer(Some(initial(a, 4, -2)), changed.bound, changed.local)
                .is_none()
        );
        for held in [None, Some(false)] {
            let p = d.plan(Mode::Hybrid, b, held, Some(a), Some(hint));
            assert!(p.order.is_none());
            assert_eq!(p.pass, 0);
            assert!(Miss::after(b, d, p).is_none());
        }
    }

    #[test]
    fn a_repeated_endpoint_is_only_a_provisional_offer() {
        for d in (-8..=8).filter(|x| *x != 0) {
            for e in (-8..=8).filter(|x| *x != 0) {
                let (last, a, b) = failure_pair(d, e);
                for (x, y) in [(0, 0), (0, 1), (1, 0), (0, 4), (4, 0)] {
                    let first = shifted(last, d, e, x, y);
                    let second = shifted(first, d, e, 1, 2);
                    for (hint, s, t, dx, dy) in [
                        (a, first, second, d, e),
                        (b, flip(first), flip(second), e, d),
                    ] {
                        assert_eq!(hint.offer(None, s.bound, s.local), Some(i32::from(dx)));
                        let info = initial(s, dx, dy);
                        let offer = hint.offer(Some(info), t.bound, t.local);
                        if x + y == 0 {
                            assert!(offer.is_none());
                        } else {
                            assert_eq!(offer, Some(i32::from(dx)));
                        }
                        // Missing movement within the new campaign still withdraws the offer.
                        assert!(hint.offer(Some(info), t.bound, s.local).is_none());
                        assert!(hint.offer(Some(info), s.bound, t.local).is_none());
                    }
                }
            }
        }
    }
}
