//! Task-local UDP experiments for isolated, paired test endpoints.
//!
//! Only a measured address, ordered batches of observations, and the budget
//! enter this module. It has no access to gateway state or a peer's clock.
//! A result is one candidate, never a classification or permission to dial.
use std::{
    collections::{BTreeMap, BTreeSet},
    net::SocketAddr,
};

pub(super) use super::sequence::Sample;
pub(super) use super::sequence::regular;
use super::sequence::{HIGH, LOW, Progress, motion, port, prepare, progress, span, split, valid};

#[derive(Debug, Copy, Clone, PartialEq, Eq)]
pub struct Pick {
    pub port: u16,
    pub kind: &'static str,
}

/// With *only* the remote base, test an adjacent unused hypothesis.
/// Flipping the low bit preserves membership in every even-aligned pair.
/// This cannot establish a block, a stride, or that the port is available.
pub fn neighbor(current: SocketAddr, retry: bool) -> Option<u16> {
    valid(current).then_some(current.port() ^ if retry { 2 } else { 1 })
}

// One switch per offline comparison. No application setting or wire field.
#[derive(Clone, Copy)]
struct Methods {
    blocks: bool,
    tracks: bool,
    targets: bool,
    drift: bool,
}

const COMBINED: Methods = Methods {
    blocks: true,
    tracks: true,
    targets: true,
    drift: true,
};

// A destination association needs repeated, crossed observations with the
// same local sockets. This prevents confusing different sockets or egresses
// with a destination effect. Only an exact revisit can use such a partition.
fn target_groups(rows: &[Sample]) -> Option<BTreeMap<SocketAddr, Vec<Sample>>> {
    let mut by_target = BTreeMap::<_, Vec<_>>::new();
    for &s in rows {
        by_target.entry(s.target).or_default().push(s);
    }
    if by_target.len() < 2 {
        return None;
    }
    let first = by_target.values().next()?;
    let mut common: BTreeSet<_> = first.iter().map(|s| (s.batch, s.socket)).collect();
    let mut ranges = Vec::new();
    for group in by_target.values() {
        common.retain(|key| group.iter().any(|s| (s.batch, s.socket) == *key));
        let (lo, hi) = span(group)?;
        if group.len() < 4 || hi - lo >= 512 {
            return None;
        }
        ranges.push((lo, hi));
    }
    ranges.sort_unstable();
    (common
        .iter()
        .map(|key| key.0)
        .collect::<BTreeSet<_>>()
        .len()
        >= 3
        && ranges.windows(2).all(|w| w[1].0 - w[0].1 > 32))
    .then_some(by_target)
}

impl Progress {
    fn predict(self, base: i32, now_ms: u64, units: u16, drift: bool) -> Option<u16> {
        let shift = (base - self.last) / self.step;
        if (base - self.last) % self.step != 0 || !(0..=4).contains(&shift) || units == 0 {
            return None;
        }
        let age = now_ms.checked_sub(self.at)?;
        // A fresh anchor supersedes observed drift. Otherwise test the
        // intersection of the next array if background activity stops
        // [1, n] and if it continues [d + 1, d + n]. Never add another
        // array of guesses. An empty intersection has no stable answer.
        let mut offset = i32::from(units.min(20));
        if drift && self.excess > 0 && shift == 0 {
            if self.elapsed == 0 {
                return None;
            }
            let d = self.excess as u64 * age / self.elapsed;
            if d >= u64::from(units) {
                return None;
            }
            offset = offset.max(d as i32 + 1);
        }
        port(base + self.step * offset)
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Shape {
    #[cfg(test)]
    Observed,
    #[cfg(test)]
    Aligned,
    #[cfg(test)]
    Offset,
    Compact,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct Interval {
    lo: i32,
    hi: i32,
}

impl Interval {
    fn contains(self, p: i32) -> bool {
        (self.lo..=self.hi).contains(&p)
    }

    fn fit(rows: &[Sample], shape: Shape) -> Option<Self> {
        // Hold out a complete batch. Never fit the range around a new anchor.
        let end = rows.last()?.batch;
        let n = rows.partition_point(|s| s.batch < end);
        let train = &rows[..n];
        let (lo, hi) = span(train)?;
        let distinct = train
            .iter()
            .map(|s| s.mapped.port())
            .collect::<BTreeSet<_>>();
        if distinct.len() < 4 || hi - lo >= 512 {
            return None;
        }
        let width = ((hi - lo + 1) as u32).next_power_of_two() as i32;
        let aligned = (lo / width) * width;
        let offset = (lo - (width - (hi - lo + 1)) / 2).clamp(LOW, HIGH - width + 1);
        let bounds = |start, size| Self {
            lo: start,
            hi: start + size - 1,
        };
        let range = match shape {
            #[cfg(test)]
            Shape::Observed => Self { lo, hi },
            #[cfg(test)]
            Shape::Aligned if hi >= aligned + width => {
                let wider = (lo / (width * 2)) * width * 2;
                if width > 256 || hi >= wider + width * 2 {
                    return None;
                }
                bounds(wider, width * 2)
            }
            #[cfg(test)]
            Shape::Aligned => bounds(aligned, width),
            #[cfg(test)]
            Shape::Offset => bounds(offset, width),
            Shape::Compact if hi < aligned + width => bounds(aligned, width),
            Shape::Compact => bounds(offset, width),
        };
        if range.lo < LOW
            || range.hi > HIGH
            || rows[n..]
                .iter()
                .any(|r| !range.contains(i32::from(r.mapped.port())))
        {
            return None;
        }
        Some(range)
    }

    fn vacant(self, rows: &[Sample], current: i32, retry: bool) -> Option<u16> {
        let used: BTreeSet<_> = rows.iter().map(|s| i32::from(s.mapped.port())).collect();
        let middle = self.lo + (self.hi - self.lo) / if retry { 3 } else { 2 };
        let value = (self.lo..=self.hi)
            .filter(|p| *p != current && !used.contains(p))
            .min_by_key(|p| (p - middle).abs())?;
        port(value)
    }
}

/// The real adapter only sees `Pick`. Keeping the range separate allows a
/// blinded evaluator to distinguish candidate coverage from range coverage.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct Estimate {
    pick: Pick,
    ranges: [Option<Interval>; 2],
}

fn track(port: u16, kind: &'static str) -> Estimate {
    Estimate {
        pick: Pick { port, kind },
        ranges: [None, None],
    }
}

fn block(rows: &[Sample], base: i32, retry: bool, exact: bool, shape: Shape) -> Option<Estimate> {
    let range = Interval::fit(rows, shape)?;
    if !exact && !range.contains(base) {
        return None;
    }
    Some(Estimate {
        pick: Pick {
            port: range.vacant(rows, base, retry)?,
            kind: if exact { "target-block" } else { "block" },
        },
        ranges: [Some(range), None],
    })
}

#[derive(Clone, Copy)]
struct Query {
    current: SocketAddr,
    peer: Option<SocketAddr>,
    now_ms: u64,
    slots: u16,
    retry: bool,
}

fn estimate(samples: &[Sample], q: Query, methods: Methods) -> Option<Estimate> {
    if !(1..=25).contains(&q.slots) {
        return None;
    }
    // A known target observed on another egress cannot safely inherit
    // the current egress's trend.
    if methods.targets
        && q.peer.is_some_and(|peer| {
            samples
                .iter()
                .any(|s| s.target == peer && s.mapped.ip() != q.current.ip())
        })
    {
        return None;
    }
    let rows = prepare(samples, q.current, q.now_ms)?;
    let base = i32::from(q.current.port());
    if methods.targets
        && let Some(groups) = target_groups(&rows)
    {
        let group = groups.get(&q.peer?)?;
        // Even on a revisit, an anchor entirely outside all measured pools
        // can mean that the mapping policy has changed.
        if !groups.values().any(|g| {
            Interval::fit(g, Shape::Compact).is_some_and(|r| r.contains(base))
                || progress(g).is_some_and(|p| p.predict(base, q.now_ms, q.slots, false).is_some())
        }) {
            return None;
        }
        if let Some(p) = progress(group) {
            let anchor = if p.predict(base, q.now_ms, q.slots, false).is_some() {
                base
            } else {
                p.last
            };
            return Some(track(
                p.predict(anchor, q.now_ms, q.slots, methods.drift)?,
                "target-track",
            ));
        }
        if motion(group).is_some() {
            return None;
        }
        return block(group, base, q.retry, true, Shape::Compact);
    }
    // A continuous sequence may cross an aligned block boundary. Test a
    // single progress line first, including the held-out batch.
    if methods.tracks
        && let Some(p) = progress(&rows)
    {
        return Some(track(
            p.predict(base, q.now_ms, q.slots, methods.drift)?,
            "single",
        ));
    }
    if methods.tracks && motion(&rows).is_some() {
        return None;
    }
    if let Some((left, right)) = split(&rows) {
        if methods.tracks
            && let (Some(a), Some(b)) = (progress(&left), progress(&right))
        {
            let (near, far) = if (a.last - base).abs() < (b.last - base).abs() {
                (a, b)
            } else {
                (b, a)
            };
            let units = q.slots / 2;
            let first = near.predict(base, q.now_ms, units, methods.drift)?;
            let candidate = if q.retry {
                far.predict(far.last, q.now_ms, units, methods.drift)?
            } else {
                first
            };
            return Some(track(candidate, "interleaved"));
        }
        if methods.tracks && (motion(&left).is_some() || motion(&right).is_some()) {
            return None;
        }
        if methods.blocks {
            let a = Interval::fit(&left, Shape::Compact)?;
            let b = Interval::fit(&right, Shape::Compact)?;
            if a.hi >= b.lo || (!a.contains(base) && !b.contains(base)) {
                return None;
            }
            let range = if a.contains(base) != q.retry { a } else { b };
            return Some(Estimate {
                pick: Pick {
                    port: range.vacant(&rows, base, q.retry)?,
                    kind: "two-blocks",
                },
                ranges: [Some(a), Some(b)],
            });
        }
        return None;
    }
    if methods.blocks {
        return block(&rows, base, q.retry, false, Shape::Compact);
    }
    None
}

/// The caller owns eligibility, policy, peer authentication and retransmission.
/// `retry` is true only after a verified empty round on the same task.
pub fn pick(
    samples: &[Sample],
    current: SocketAddr,
    peer: Option<SocketAddr>,
    now_ms: u64,
    slots: u16,
    retry: bool,
) -> Option<Pick> {
    let q = Query {
        current,
        peer,
        now_ms,
        slots,
        retry,
    };
    Some(estimate(samples, q, COMBINED)?.pick)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn mapped(p: u16) -> SocketAddr {
        SocketAddr::from(([198, 51, 100, 4], p))
    }

    fn target(n: u8) -> SocketAddr {
        SocketAddr::from(([192, 0, 2, n], 3478))
    }

    fn grid(port: impl Fn(usize) -> u16) -> Vec<Sample> {
        (0..24)
            .map(|i| Sample {
                batch: i / 3,
                socket: i / 3,
                target: target((i % 3) as u8 + 1),
                mapped: mapped(port(i)),
                at_ms: (i / 3) as u64 * 100,
            })
            .collect()
    }

    fn use_grid(rows: &[Sample], p: u16) -> Option<Pick> {
        pick(rows, mapped(p), None, 750, 25, false)
    }

    #[test]
    fn control_guesses_only_apply_to_valid_ipv4_anchors() {
        assert_eq!(neighbor(mapped(1024), false), Some(1025));
        assert_eq!(neighbor(mapped(65535), true), Some(65533));
        assert_eq!(neighbor(mapped(1023), true), None);
        assert_eq!(neighbor("[::1]:3000".parse().unwrap(), false), None);
        assert_eq!(regular(mapped(41222), true), Some(41246));
        assert_eq!(regular(mapped(41222), false), Some(41198));
        assert_eq!(regular(mapped(1047), false), None);
        assert_eq!(regular(mapped(65512), true), None);
    }

    #[test]
    fn crossing_an_aligned_boundary_is_one_track_in_either_direction() {
        for up in [true, false] {
            let ports = |i| {
                if up {
                    32060 + i as u16
                } else {
                    32071 - i as u16
                }
            };
            let mut v = grid(ports);
            let a = use_grid(&v, ports(24)).unwrap();
            assert_eq!(a.kind, "single");
            assert_eq!(a.port, ports(44));
            v.reverse();
            assert_eq!(use_grid(&v, ports(24)), Some(a));
            for s in &mut v {
                s.batch = 0;
            }
            assert_eq!(use_grid(&v, ports(24)), None);
        }
    }

    #[test]
    fn two_persistent_orders_differ_from_the_same_set_in_segments() {
        let p = |lane: usize, x: usize| {
            if lane == 0 {
                40000 + 2 * x as u16
            } else {
                42000 - 3 * x as u16
            }
        };
        let mut v = grid(|i| p(i % 2, i / 2));
        let anchor = p(0, 12);
        assert_eq!(
            use_grid(&v, anchor),
            Some(Pick {
                port: p(0, 24),
                kind: "interleaved"
            })
        );
        assert_eq!(
            pick(&v, mapped(anchor), None, 750, 25, true).unwrap().port,
            p(1, 23)
        );
        v.reverse();
        assert_eq!(use_grid(&v, anchor).unwrap().kind, "interleaved");
        let s = grid(|i| p(i / 12, i % 12));
        assert_eq!(use_grid(&s, anchor), None);
        let x = grid(|i| 30000 + (i % 3) as u16 * 2048 + (i / 3) as u16);
        assert_eq!(use_grid(&x, 30008), None);
    }

    #[test]
    fn revisits_require_the_exact_address_and_crossed_sockets() {
        let mut v = grid(|i| 30000 + (i % 3) as u16 * 2048 + (i / 3) as u16);
        let peer = target(2);
        let predict = |r: &[Sample], addr| pick(r, mapped(30008), Some(addr), 745, 25, false);
        assert_eq!(
            predict(&v, peer),
            Some(Pick {
                port: 32075,
                kind: "target-track"
            })
        );
        assert_eq!(predict(&v, target(9)), None);
        let mut alt = peer;
        alt.set_port(3479);
        assert_eq!(predict(&v, alt), None);
        for (i, s) in v.iter_mut().enumerate() {
            s.socket = i;
        }
        assert_eq!(target_groups(&v), None);
    }

    #[test]
    fn bounded_pools_avoid_reserved_ports_and_reject_a_new_anchor() {
        let v = grid(|i| 32000 + ((i * 23 + 5) % 64) as u16);
        let a = use_grid(&v, 32029).unwrap();
        assert_eq!(a.kind, "block");
        assert!((32000..32064).contains(&a.port) && a.port != 32029);
        assert!(v.iter().all(|s| s.mapped.port() != a.port));
        assert_eq!(use_grid(&v, 52000), None);
        // Held-out 63 lies beyond the raw observed training interval [2, 61].
        assert_eq!(Interval::fit(&v, Shape::Observed), None);
        for model in [Shape::Aligned, Shape::Offset] {
            let r = Interval::fit(&v, model).unwrap();
            assert!(r.contains(32029));
            assert!(r.hi - r.lo < 64);
        }
        let two = grid(|i| 32000 + (i % 2) as u16 * 1024 + (((i / 2) * 23 + 5) % 64) as u16);
        assert_eq!(use_grid(&two, 32029).unwrap().kind, "two-blocks");
    }

    #[test]
    fn incomplete_stale_changed_or_conflicting_samples_fail_closed() {
        let mut v = grid(|i| 40000 + i as u16);
        assert_eq!(use_grid(&v[..4], 40004), None);
        assert_eq!(pick(&v, mapped(40024), None, 5001, 25, false), None);
        assert_eq!(pick(&v, mapped(40024), None, 600, 25, false), None);
        assert_eq!(pick(&v, mapped(40024), None, 760, 0, false), None);
        assert_eq!(pick(&v, mapped(40024), None, 760, 26, false), None);
        assert_eq!(
            pick(
                &v,
                "203.0.113.7:40024".parse().unwrap(),
                None,
                760,
                25,
                false
            ),
            None
        );
        let original = use_grid(&v, 40024);
        v.extend_from_within(..);
        assert_eq!(use_grid(&v, 40024), original);
        v[25].mapped.set_port(41001);
        assert_eq!(use_grid(&v, 40024), None);
    }

    #[test]
    fn drift_excludes_local_allocations_and_does_not_double_count_retransmissions() {
        let mut v = grid(|i| 31000 + i as u16 + 2 * (i / 3) as u16);
        let p = progress(&v).unwrap();
        assert_eq!(p.excess, 14);
        let anchor = v.last().unwrap().mapped;
        let a = pick(&v, anchor, None, 950, 25, false).unwrap();
        assert_eq!(a.port, anchor.port() + 20);
        v.extend_from_within(..);
        assert_eq!(pick(&v, anchor, None, 950, 25, false), Some(a));
        assert_eq!(
            pick(&v, mapped(anchor.port() + 1), None, 950, 25, false)
                .unwrap()
                .port,
            anchor.port() + 21
        );
    }

    #[test]
    fn an_irregular_progression_is_not_a_reusable_pool() {
        let uneven = grid(|i| 32000 + (i + i / 2) as u16);
        assert!(motion(&uneven).is_some());
        assert!(progress(&uneven).is_none());
        assert_eq!(use_grid(&uneven, 32036), None);
        let mixed = grid(|i| {
            if i % 2 == 0 {
                32000 + i as u16
            } else {
                34200 + ((i * 23) % 64) as u16
            }
        });
        assert!(split(&mixed).is_some());
        assert_eq!(use_grid(&mixed, 32024), None);
    }

    #[test]
    fn a_known_target_on_a_different_egress_does_not_borrow_progress() {
        let mut v = grid(|i| 32000 + (i / 3) as u16);
        for s in &mut v {
            if s.target != target(1) {
                s.mapped.set_ip([203, 0, 113, 8].into());
            }
        }
        assert_eq!(
            pick(&v, mapped(32008), Some(target(2)), 750, 25, false),
            None
        );
        assert_eq!(
            pick(&v, mapped(32008), Some(target(1)), 750, 25, false)
                .unwrap()
                .port,
            32028
        );
    }

    #[test]
    fn one_slot_must_work_if_observed_background_continues_or_stops() {
        let p = Progress {
            last: 32000,
            step: 3,
            excess: 1,
            elapsed: 10,
            at: 0,
        };
        for d in 0..=24u64 {
            let chosen = p.predict(p.last, 10 * d, 25, true).unwrap();
            for actual in 0..=d {
                let slot = (chosen - 32000) / 3;
                assert!(slot > actual as u16 && slot <= actual as u16 + 25);
            }
        }
        assert_eq!(p.predict(p.last, 250, 25, true), None);
        assert_eq!(p.predict(p.last - 1, 100, 25, true), None);
    }
}
