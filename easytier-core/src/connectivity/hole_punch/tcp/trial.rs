//! Small, network-free model for the two authorized airlab processes.
//! The exchange carries real TCP STUN endpoints, never a synthetic prediction.
//! A second anchor is evidence for a hypothesis, not a unique NAT classifier.

use std::{net::SocketAddr, time::Duration};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum Mode {
    Anchor,
    Step,
    Adaptive,
    Directional,
    Calibrated,
    Regular,
    Mirror,
    // Activated only in a detached export with bilateral step evidence.
    Auto,
    Forward,
    Hybrid,
    Serial,
    Literal,
    RaceOnly,
}

impl Mode {
    pub(super) fn parse(value: &str) -> Option<Self> {
        match value {
            "anchor" => Some(Self::Anchor),
            "step" => Some(Self::Step),
            "adaptive" => Some(Self::Adaptive),
            "directional" => Some(Self::Directional),
            "calibrated" => Some(Self::Calibrated),
            "regular" => Some(Self::Regular),
            "mirror" => Some(Self::Mirror),
            "auto" => Some(Self::Auto),
            "forward" => Some(Self::Forward),
            "hybrid" => Some(Self::Hybrid),
            "serial" => Some(Self::Serial),
            "literal" => Some(Self::Literal),
            "raceonly" => Some(Self::RaceOnly),
            _ => None,
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) struct Sample {
    pub local: SocketAddr,
    pub remote: SocketAddr,
    pub bound: u16,
}

pub(super) fn side(addr: SocketAddr) -> Option<u8> {
    if let SocketAddr::V4(v4) = addr
        && let [198, 18, side @ (1 | 2), 2] = v4.ip().octets()
        && v4.port() >= 1024
    {
        return Some(side);
    }
    None
}

// A scoped peer RPC may only extend a usable IPv4 mapping, never an
// internal service or a privileged port. Keep test-only models isolated.
pub(super) fn usable(addr: SocketAddr) -> bool {
    let SocketAddr::V4(a) = addr else { return false };
    let ip=a.ip();
    let [x,y,_,_]=ip.octets();
    a.port()>=1024 && x!=0 && x<224 && !ip.is_private() && !ip.is_loopback() && !ip.is_link_local()
        && !(x==100 && (64..128).contains(&y))
}

impl Sample {
    pub(super) fn valid(self) -> bool {
        self.bound!=0 && usable(self.local) && usable(self.remote) && self.local!=self.remote
    }

    pub(super) fn isolated(self) -> bool {
        self.bound != 0
            && matches!((side(self.local), side(self.remote)), (Some(a), Some(b)) if a != b)
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum Evidence {
    First,
    FirstAdjacent,
    Expired,
    Changed,
    Ambiguous,
    Unconfirmed,
    OneAllocation,
    Reuse,
    Project(i16),
    Edge,
    Step(i16),
    BothAdvance,
    MeasuredFirst,
    BothMeasured,
    RemoteAdvanced,
    RemoteMeasured,
    RetryMeasured,
    RetryAdvance,
    NoAgreement,
}

fn stride(old: u16, new: u16) -> Option<i16> {
    let gap = i32::from(new) - i32::from(old);
    // One peer mapping and the next measurement. Kernel retransmissions on
    // the original tuple are NOT counted as new allocations. If the world
    // did something else the inference may be wrong; keep the counterexamples.
    if gap == 0 || gap.abs() > 16 || gap % 2 != 0 {
        None
    } else {
        Some((gap / 2) as i16)
    }
}

pub(super) fn decide(
    mode: Mode,
    previous: Option<(Sample, Duration)>,
    current: Sample,
) -> Option<(SocketAddr, Evidence)> {
    with_history(mode, previous, current, None)
}

// Only the preceding TCP classification on this endpoint is visible. All
// three advertised mappings must continue through the first live anchor.
fn movement(history: [SocketAddr; 3], old: SocketAddr, now: SocketAddr) -> Option<i32> {
    let [a, b, c] = history;
    if [a, b, c]
        .iter()
        .any(|&x| side(x).is_none() || x.ip() != old.ip())
    {
        return None;
    }
    let diff = |from: SocketAddr, to: SocketAddr| i32::from(to.port()) - i32::from(from.port());
    let d = diff(a, b);
    if !(1..=8).contains(&d.abs()) || diff(b, c) != d || diff(c, old) != d {
        return None;
    }
    let jump = diff(old, now);
    if jump == d {
        Some(1)
    } else if jump == 2 * d {
        Some(2)
    } else {
        None
    }
}

pub(super) fn with_history(
    mode: Mode,
    previous: Option<(Sample, Duration)>,
    current: Sample,
    history: Option<[SocketAddr; 3]>,
) -> Option<(SocketAddr, Evidence)> {
    use Evidence::*;
    if !current.isolated() || mode.front_loaded() || mode.uses_steps() {
        return None;
    }
    let unchanged = |why| Some((current.remote, why));
    let Some((old, age)) = previous else {
        // A single adjacent port is a first-dial hypothesis, not an
        // observation about this gateway. Never change the RPC anchor.
        if mode == Mode::Adaptive {
            let Some(port) = current.remote.port().checked_add(1) else {
                return unchanged(Edge);
            };
            let mut target = current.remote;
            target.set_port(port);
            return Some((target, FirstAdjacent));
        }
        return unchanged(First);
    };
    // The existing TCP operation spends 3 s dialing and 10 s listening.
    // Very early duplicates and stale anchors are not second-round evidence.
    if !(Duration::from_secs(10)..=Duration::from_secs(24)).contains(&age) {
        return unchanged(Expired);
    }
    if !old.isolated()
        || old.local.ip() != current.local.ip()
        || old.remote.ip() != current.remote.ip()
        || old.bound == current.bound
    {
        return unchanged(Changed);
    }
    // Each machine checks both sides but advances only the *remote* anchor.
    // Neither side assumes equal directions, steps, or clocks.
    // One gateway may have reused the first binding without consuming a
    // second allocation. Keep its exact address, while still allowing the
    // other direction a small two-allocation step. Odd jumps are only an
    // ambiguity signal, never proof of how the gateway will behave next.
    let local_gap = old.local.port().abs_diff(current.local.port());
    let independent = if mode == Mode::Calibrated {
        let Some(count) = history.and_then(|h| movement(h, old.local, current.local)) else {
            return unchanged(Unconfirmed);
        };
        // With only one local step, the opposite small gap can also be
        // just one allocation. Prefer its observed binding in that tie.
        // Only larger, exact double steps support advancing in this arm.
        if count == 1 && old.remote.port().abs_diff(current.remote.port()) <= 8 {
            return unchanged(OneAllocation);
        }
        true
    } else {
        mode == Mode::Directional && (1..=8).contains(&local_gap)
    };
    if !independent && stride(old.local.port(), current.local.port()).is_none() {
        return unchanged(Ambiguous);
    }
    let Some(step) = stride(old.remote.port(), current.remote.port()) else {
        return unchanged(Ambiguous);
    };
    // Even if both offsets are +1, a silent first dial is not evidence
    // that the next mapping will reuse its STUN port. Keep the measured
    // stride rule, applied to the fresh anchor, just like the Step control.
    let Some(port) = current.remote.port().checked_add_signed(step) else {
        return unchanged(Edge);
    };
    if port < 1024 {
        return unchanged(Edge);
    }
    let mut target = current.remote;
    if !matches!(mode, Mode::Anchor) {
        target.set_port(port);
    }
    Some((target, Step(step)))
}

impl Mode {
    pub(super) fn combined(self) -> bool {
        matches!(
            self,
            Self::Hybrid | Self::Serial | Self::Literal | Self::RaceOnly
        )
    }

    pub(super) fn uses_steps(self) -> bool {
        self.combined() || matches!(self, Self::Auto | Self::Forward)
    }

    pub(super) fn front_loaded(self) -> bool {
        matches!(self, Self::Regular | Self::Mirror)
    }
}

/// Two observations preceding either attempt. Each side sees the same
/// anchors in opposite order. The role comes from the authenticated pair,
/// never from an address, a timing signal, or a property of the fixture.
pub(super) fn paired_target(
    mode: Mode,
    initiator: bool,
    first: Sample,
    second: Sample,
    gap: Duration,
    retry: Option<Duration>,
) -> Option<(SocketAddr, Evidence)> {
    if !mode.front_loaded()
        || !first.isolated()
        || !second.isolated()
        || first.bound == second.bound
        || first.local.ip() != second.local.ip()
        || first.remote.ip() != second.remote.ip()
        || gap > Duration::from_secs(5)
        || retry
            .is_some_and(|age| !(Duration::from_secs(10)..=Duration::from_secs(24)).contains(&age))
    {
        return None;
    }
    let offset = |a: SocketAddr, b: SocketAddr| {
        let d = i32::from(b.port()) - i32::from(a.port());
        (1..=8).contains(&d.abs()).then_some(d as i16)
    };
    let later = retry.is_some();
    let measured = if later { second.remote } else { first.remote };
    let Some((_, delta)) =
        offset(first.local, second.local).zip(offset(first.remote, second.remote))
    else {
        return (mode == Mode::Regular).then_some((measured, Evidence::Ambiguous));
    };
    let project = match mode {
        Mode::Regular => !later,
        Mode::Mirror => initiator == later,
        _ => return None,
    };
    if !project {
        return Some((measured, Evidence::Reuse));
    }
    // The second attempt spends the second binding. For an advancing
    // gateway, the first peer dial already used one step beyond anchor two.
    let change = if later { 2 * delta } else { delta };
    let Some(port) = second
        .remote
        .port()
        .checked_add_signed(change)
        .filter(|&p| p >= 1024)
    else {
        return (mode == Mode::Regular).then_some((measured, Evidence::Edge));
    };
    let mut target = second.remote;
    target.set_port(port);
    Some((target, Evidence::Project(change)))
}

#[derive(Default, Debug)]
pub(super) struct Budget {
    peer: Option<u32>,
    running: bool,
    closed: bool,
    used: u8,
}

impl Budget {
    pub(super) fn eligible(&self, peer: u32) -> bool {
        !self.closed && self.peer.is_none_or(|id| id == peer)
    }

    pub(super) fn reserve(&mut self, peer: u32) -> Option<u8> {
        if !self.eligible(peer) || self.running || self.used >= 2 {
            return None;
        }
        self.peer = Some(peer);
        self.used += 1;
        self.running = true;
        Some(self.used)
    }

    pub(super) fn finish(&mut self, unobserved: bool) {
        self.running = false;
        self.closed |= !unobserved || self.used >= 2;
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn sample(a: u16, b: u16, bound: u16) -> Sample {
        Sample {
            local: SocketAddr::from(([198, 18, 1, 2], a)),
            remote: SocketAddr::from(([198, 18, 2, 2], b)),
            bound,
        }
    }

    #[test]
    fn current_pair_requires_both_isolated_gateways_and_a_real_binding() {
        let good = sample(41001, 44003, 31000);
        assert_eq!(
            decide(Mode::Step, None, good),
            Some((good.remote, Evidence::First))
        );
        for bad in [
            Sample {
                remote: good.local,
                ..good
            },
            Sample {
                remote: "[::1]:30000".parse().unwrap(),
                ..good
            },
            Sample {
                remote: "203.0.113.2:41002".parse().unwrap(),
                ..good
            },
            sample(0, 44003, 31000),
            sample(41001, 22, 31000),
            sample(41001, 44003, 0),
        ] {
            assert_eq!(decide(Mode::Step, None, bad), None);
        }
    }

    #[test]
    fn known_delta_allows_opposite_signs_but_no_extra_candidate() {
        let first = sample(41001, 44003, 31000);
        let second = sample(41005, 43997, 32000);
        let old = Some((first, Duration::from_secs(14)));
        assert_eq!(
            decide(Mode::Anchor, old, second),
            Some((second.remote, Evidence::Step(-3)))
        );
        assert_eq!(decide(Mode::Step, old, second).unwrap().0.port(), 43994);
        let swap = |s: Sample| Sample {
            remote: s.local,
            local: s.remote,
            ..s
        };
        assert_eq!(
            decide(
                Mode::Step,
                Some((swap(first), Duration::from_secs(13))),
                swap(second)
            )
            .unwrap()
            .0
            .port(),
            41007
        );
    }

    #[test]
    fn calibrated_one_and_two_allocations_choose_different_targets() {
        let old = sample(35504, 36846, 31001);
        let fresh = sample(35500, 36840, 32001);
        let pick = |history: Option<[u16; 3]>| {
            let h = history.map(|ports| ports.map(|p| sample(p, 36846, 31001).local));
            with_history(
                Mode::Calibrated,
                Some((old, Duration::from_secs(14))),
                fresh,
                h,
            )
            .unwrap()
        };
        assert_eq!(pick(Some([35510, 35508, 35506])).0.port(), 36837);
        assert_eq!(
            pick(Some([35516, 35512, 35508])),
            (fresh.remote, Evidence::OneAllocation)
        );
        for invalid in [
            None,
            Some([35516, 35511, 35508]),
            Some([35510, 35507, 35504]),
            Some([35504; 3]),
        ] {
            assert_eq!(pick(invalid), (fresh.remote, Evidence::Unconfirmed));
        }
        assert_eq!(
            decide(
                Mode::Calibrated,
                Some((old, Duration::from_secs(14))),
                fresh
            )
            .unwrap()
            .0,
            fresh.remote
        );
    }

    #[test]
    fn mirror_swaps_the_advancing_side_within_two_measurements() {
        let a = sample(31300, 18806, 30100);
        let b = sample(31302, 18803, 30101);
        let gap = Duration::from_millis(850);
        let later = Some(Duration::from_secs(13));
        let pick = |mode, init, retry| {
            paired_target(mode, init, a, b, gap, retry)
                .unwrap()
                .0
                .port()
        };
        assert_eq!(pick(Mode::Regular, true, None), 18800);
        assert_eq!(pick(Mode::Regular, false, later), 18803);
        assert_eq!(pick(Mode::Mirror, true, None), 18806);
        assert_eq!(pick(Mode::Mirror, true, later), 18797);
        assert_eq!(pick(Mode::Mirror, false, None), 18800);
        assert_eq!(pick(Mode::Mirror, false, later), 18803);
        assert_eq!(decide(Mode::Mirror, None, a), None);
        for (a, b, elapsed, retry) in [
            (a, a, gap, None),
            (a, b, Duration::from_millis(5001), None),
            (a, b, gap, Some(Duration::from_millis(9999))),
            (a, b, gap, Some(Duration::from_millis(24001))),
            (a, sample(31311, 18803, 30101), gap, None),
            (a, sample(31302, 18806, 30101), gap, None),
            (
                sample(31300, 65532, 30100),
                sample(31302, 65534, 30101),
                gap,
                later,
            ),
            (
                sample(31300, 1029, 30100),
                sample(31302, 1027, 30101),
                gap,
                later,
            ),
            (
                a,
                Sample {
                    remote: "198.18.2.3:18803".parse().unwrap(),
                    ..b
                },
                gap,
                None,
            ),
        ] {
            assert_eq!(
                paired_target(Mode::Mirror, true, a, b, elapsed, retry),
                None
            );
        }
    }

    #[test]
    fn directional_keeps_reused_side_and_advances_only_the_other() {
        let first = sample(35057, 30400, 33251);
        let second = sample(35052, 30404, 33883);
        let swap = |s: Sample| Sample {
            local: s.remote,
            remote: s.local,
            ..s
        };
        let pick = |a, b| {
            decide(Mode::Directional, Some((a, Duration::from_secs(13))), b)
                .unwrap()
                .0
        };
        assert_eq!(pick(first, second).port(), 30406);
        assert_eq!(pick(swap(first), swap(second)), second.local);
        assert_eq!(
            decide(Mode::Directional, None, first).unwrap().0,
            first.remote
        );
        for next in [
            sample(35057, 30404, 33883),
            sample(35066, 30404, 33883),
            sample(35253, 30404, 33883),
            sample(35052, 30404, 33251),
        ] {
            assert_eq!(pick(first, next), next.remote);
        }
    }

    #[test]
    fn adaptive_first_attempt_uses_one_adjacent_port_without_wrapping() {
        let a = sample(41000, 44000, 31000);
        let (target, evidence) = decide(Mode::Adaptive, None, a).unwrap();
        assert_eq!(target.ip(), a.remote.ip());
        assert_eq!(target.port(), 44001);
        assert_eq!(evidence, Evidence::FirstAdjacent);
        for mode in [Mode::Anchor, Mode::Step] {
            assert_eq!(decide(mode, None, a), Some((a.remote, Evidence::First)));
        }
        let edge = sample(41000, u16::MAX, 31000);
        assert_eq!(
            decide(Mode::Adaptive, None, edge),
            Some((edge.remote, Evidence::Edge))
        );
        assert_eq!(decide(Mode::Adaptive, None, sample(41000, 22, 31000)), None);
    }

    #[test]
    fn adaptive_second_attempt_matches_step_even_after_a_silent_unit_dial() {
        let first = sample(41000, 44000, 31000);
        let old = Some((first, Duration::from_secs(14)));
        for (a, b, expected) in [
            (41002, 44002, 44003),
            (41002, 43996, 43994),
            (40996, 44002, 44003),
            (41004, 44004, 44006),
            (40998, 43998, 43997),
        ] {
            let next = sample(a, b, 32000);
            let prediction = decide(Mode::Adaptive, old, next);
            assert_eq!(prediction, decide(Mode::Step, old, next));
            assert_eq!(prediction.unwrap().0.port(), expected);
        }
    }

    #[test]
    fn a_first_dial_miss_cannot_disambiguate_early_reuse_from_delay() {
        let first = sample(41000, 44000, 31000);
        let second = sample(41002, 44002, 32000);
        let old = Some((first, Duration::from_secs(14)));
        // First attempt used +1. The second dial can either reuse the
        // reported port or advance again. Identical observations, one choice.
        let target = decide(Mode::Adaptive, old, second).unwrap().0;
        assert_eq!(target.port(), 44003);
        assert_ne!(target.port(), 44002);
    }

    #[test]
    fn stale_duplicate_egress_reuse_and_odd_gaps_abstain() {
        let a = sample(41000, 42000, 31000);
        let b = sample(41004, 42004, 32000);
        for (old, next, age, why) in [
            (a, b, 2, Evidence::Expired),
            (a, b, 25, Evidence::Expired),
            (
                a,
                Sample {
                    bound: a.bound,
                    ..b
                },
                14,
                Evidence::Changed,
            ),
            (
                Sample {
                    remote: a.local,
                    ..a
                },
                b,
                14,
                Evidence::Changed,
            ),
            (a, sample(41004, 42007, 32000), 14, Evidence::Ambiguous),
            (a, sample(41021, 42004, 32000), 14, Evidence::Ambiguous),
            (a, sample(41000, 42004, 32000), 14, Evidence::Ambiguous),
            (a, sample(41004, 42000, 32000), 14, Evidence::Ambiguous),
            (
                sample(41000, 65530, 31000),
                sample(41004, 65534, 32000),
                14,
                Evidence::Edge,
            ),
            (
                sample(41000, 1028, 31000),
                sample(41004, 1024, 32000),
                14,
                Evidence::Edge,
            ),
        ] {
            for mode in [Mode::Step, Mode::Adaptive] {
                assert_eq!(
                    decide(mode, Some((old, Duration::from_secs(age))), next),
                    Some((next.remote, why))
                );
            }
        }
    }

    #[test]
    fn disabled_unknown_mode_and_spent_busy_or_cancelled_budget_never_issue_more_attempts() {
        assert_eq!(Mode::parse(""), None);
        assert_eq!(Mode::parse("default"), None);
        assert_eq!(Mode::parse("anchor"), Some(Mode::Anchor));
        assert_eq!(Mode::parse("step"), Some(Mode::Step));
        assert_eq!(Mode::parse("adaptive"), Some(Mode::Adaptive));
        let mut trial = Budget::default();
        assert_eq!(trial.reserve(7), Some(1));
        assert_eq!(trial.reserve(7), None);
        assert_eq!(trial.reserve(8), None);
        trial.finish(true);
        assert_eq!(trial.reserve(7), Some(2));
        trial.finish(true);
        assert_eq!(trial.reserve(7), None);
        let mut cancelled = Budget::default();
        assert_eq!(cancelled.reserve(8), Some(1));
        cancelled.finish(false);
        assert_eq!(cancelled.reserve(8), None);
    }

    #[test]
    fn a_hidden_allocation_can_mimic_another_stride() {
        // Same evidence can mean a step of two, or a step of one plus
        // two background allocations. The 196-gap regression also abstains.
        let first = sample(41000, 42000, 31000);
        let old = Some((first, Duration::from_secs(14)));
        let target = decide(Mode::Step, old, sample(41002, 42004, 32000))
            .unwrap()
            .0
            .port();
        assert_eq!(target, 42006);
        assert_ne!(target, 42005);
        assert_eq!(
            decide(Mode::Step, old, sample(41002, 42196, 32000))
                .unwrap()
                .1,
            Evidence::Ambiguous
        );
    }
}
