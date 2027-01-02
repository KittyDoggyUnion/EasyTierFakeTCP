//! Target-scoped UDP evidence. This module never learns a peer's address
//! from a previous session. A forecast can spend only an existing second pass.
use super::{Frame, PortWindow, Sample, range};
use std::collections::{BTreeMap, BTreeSet};
use std::net::{Ipv4Addr, SocketAddr};

#[derive(Debug, Clone, Copy)]
struct Lane {
    ip: Ipv4Addr,
    target: SocketAddr,
    at: u64,
    edge: u16,
    increasing: bool,
    distinct: usize,
}

fn lane(target: SocketAddr, rows: &[&Sample], minimum: usize) -> Option<Lane> {
    let ip = rows.first()?.ip;
    let mut by_batch = BTreeMap::<usize, Vec<u16>>::new();
    let mut ports = BTreeSet::new();
    let mut bindings = BTreeMap::new();
    for q in rows {
        if q.ip != ip
            || q.port < 1024
            || q.local == q.port
            || bindings
                .insert(q.slot, (q.local, q.port))
                .is_some_and(|p| p != (q.local, q.port))
        {
            return None;
        }
        if ports.insert(q.port) {
            by_batch.entry(q.batch).or_default().push(q.port);
        }
    }
    // Do not count reused local or public ports as independent bindings.
    let locals = bindings.values().map(|v| v.0).collect::<BTreeSet<_>>();
    if locals.len() != bindings.len() || ports.len() != bindings.len() {
        return None;
    }
    let low = *ports.first()?;
    let high = *ports.last()?;
    if ports.len() < minimum || high - low > 48 || by_batch.len() < 2 {
        return None;
    }
    let centers: Vec<_> = by_batch
        .values_mut()
        .map(|q| {
            q.sort_unstable();
            u32::from(q[q.len() / 2]) + u32::from(q[(q.len() - 1) / 2])
        })
        .collect();
    let increasing = centers.windows(2).all(|p| p[0] < p[1]);
    if !increasing && !centers.windows(2).all(|p| p[0] > p[1]) {
        return None;
    }
    Some(Lane {
        ip,
        target,
        at: rows.iter().map(|r| r.sent).max()?,
        edge: if increasing { high } else { low },
        increasing,
        distinct: bindings.len(),
    })
}

fn lanes(f: &Frame) -> Vec<Lane> {
    segments(f, 4)
}

fn segments(f: &Frame, minimum: usize) -> Vec<Lane> {
    let mut by_target = BTreeMap::<_, Vec<_>>::new();
    for s in &f.data {
        by_target.entry(s.target).or_default().push(s);
    }
    by_target
        .into_iter()
        .filter_map(|(k, v)| lane(k, &v, minimum))
        .collect()
}

// A single rising/falling pool is not enough to infer fragmentation.
pub(crate) fn fragmented(f: &Frame) -> bool {
    let a = lanes(f);
    a.iter().any(|x| {
        a.iter()
            .any(|y| x.target != y.target && (x.ip != y.ip || x.edge.abs_diff(y.edge) > 128))
    })
}

#[derive(Debug, Clone, Copy)]
pub(crate) struct Hint {
    pub index: usize,
    pub replacement: PortWindow,
    pub drift: u16,
}

impl Hint {
    pub(crate) fn lower(self) -> u16 {
        range(&self.replacement).0
    }
}

// Forecast only the residual movement after removing distinct observed
// bindings. Duplicate packets are not allocations. A weak fit contributes
// no displacement, leaving the nearest ports in their original order.
fn residual(chain: &[Lane], now: u64) -> u16 {
    if chain.len() < 4 {
        return 0;
    }
    let mut rates = Vec::new();
    for q in chain.windows(2).take(5) {
        let elapsed = q[0].at.saturating_sub(q[1].at);
        if !(1000..=20000).contains(&elapsed)
            || q[0].distinct != 8
            || q[0].increasing != q[1].increasing
        {
            return 0;
        }
        let step = if q[0].increasing {
            q[0].edge.checked_sub(q[1].edge)
        } else {
            q[1].edge.checked_sub(q[0].edge)
        };
        let Some(extra) = step.and_then(|d| d.checked_sub(8)) else {
            return 0;
        };
        rates.push(u64::from(extra) * 1000000 / elapsed);
    }
    rates.sort_unstable();
    let m = rates[rates.len() / 2];
    if m > 8000 || rates.iter().any(|v| v.abs_diff(m) > 500) {
        return 0;
    }
    let move_by = (m * now.saturating_sub(chain[0].at).min(20000) + 500000) / 1000000;
    reserve_offset(move_by)
}

// Fit two hypotheses in a single 16-port reserve. A stationary allocator
// would use [1, 8], the observed movement suggests [d+1, d+8]. Center the
// window on their envelope, breaking ties toward the nearer pool. For d>22
// even a single position from each no longer fits, so preserve the anchor.
fn reserve_offset(d: u64) -> u16 {
    if d > 22 {
        return 0;
    }
    (d.saturating_sub(8) / 2) as u16
}

// A second-pass hedge only. Infer the size of a discontinuity from
// adjacent measured ranges on several distinct targets. Never transfer
// another target's absolute port, egress or direction.
fn offset(
    f: &Frame,
    history: &[Frame],
    last: Lane,
    windows: &[PortWindow],
) -> Option<(usize, u16)> {
    let donor = windows
        .iter()
        .position(|p| p.ip == last.ip && p.count == 16 && p.incremental == last.increasing)?;
    let w = windows[donor];
    let gap = if last.increasing {
        w.base.checked_sub(last.edge)?
    } else {
        last.edge.checked_sub(w.base)?
    };
    if gap > 0 && gap <= 16 {
        // The time estimate skipped the leading edge. Retain a complete
        // second window on this egress. Do not follow it past a wrap.
        return Some((donor, 0));
    }
    if gap != 0 || !fragmented(f) {
        return None;
    }
    let mut previous = BTreeMap::<_, Lane>::new();
    let mut jumps = Vec::new();
    for prev in history.iter().rev().take(super::ROUNDS).rev() {
        if prev.end > f.start
            || f.end.saturating_sub(prev.end) > 65000
            || !f.shares_mapping_source(prev)
        {
            continue;
        }
        for now in segments(prev, 2) {
            let Some(old) = previous.insert((now.ip, now.target), now) else {
                continue;
            };
            if old.increasing != now.increasing
                || !(500..=16000).contains(&now.at.saturating_sub(old.at))
            {
                continue;
            }
            let start = prev
                .data
                .iter()
                .filter(|p| p.target == now.target)
                .map(|p| p.port)
                .min_by_key(|v| v.abs_diff(old.edge))?;
            let delta = if now.increasing {
                start.checked_sub(old.edge)
            } else {
                old.edge.checked_sub(start)
            };
            if let Some(distance @ 33..=192) = delta {
                jumps.push((distance, now.target, now.ip, now.distinct));
            }
        }
    }
    jumps.sort_unstable();
    if jumps.len() < 2 || jumps.iter().map(|r| r.1).collect::<BTreeSet<_>>().len() < 2 {
        return None;
    }
    let midpoint = jumps[jumps.len() / 2].0;
    let support = jumps
        .iter()
        .filter(|p| p.0.abs_diff(midpoint) <= 9)
        .map(|p| p.1)
        .collect::<BTreeSet<_>>();
    // Sparse observations can corroborate the scale only if there is
    // also a multi-binding measurement in the same cluster.
    if support.len() < 2
        || !jumps
            .iter()
            .any(|p| p.0.abs_diff(midpoint) <= 9 && p.3 >= 4)
    {
        return None;
    }
    Some((donor, midpoint.saturating_sub(8)))
}

// A suffix of equal observations supports a sticky exit. A forecast of
// rotation requires three complete periods on consecutive, current frames.
// No historical address by itself authorizes a destination.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Route {
    Sparse,
    Same,
    Rotation { period: usize, next: Ipv4Addr },
    Changed,
}

fn classify(latest_first: &[Ipv4Addr]) -> Route {
    if latest_first.len() < 2 {
        return Route::Sparse;
    }
    for period in 2..=4 {
        let Some(run) = latest_first.get(..3 * period) else {
            continue;
        };
        if run.iter().any(|ip| *ip != run[0]) && run[period..] == run[..2 * period] {
            return Route::Rotation {
                period,
                next: run[period - 1],
            };
        }
    }
    // Two equal observations after a recent turnover do not establish
    // stickiness. Require the recent suffix to agree before re-learning.
    if latest_first.iter().take(4).all(|ip| *ip == latest_first[0]) {
        Route::Same
    } else {
        Route::Changed
    }
}

fn rotation_anchor(f: &Frame, history: &[Frame], target: SocketAddr, fresh: Lane) -> Option<Lane> {
    let mut recent = Vec::new();
    for prior in history.iter().rev().take(super::ROUNDS) {
        if !f.shares_mapping_source(prior) || f.end.saturating_sub(prior.end) > 40000 {
            break;
        }
        let observations = prior
            .data
            .iter()
            .filter(|q| q.target == target)
            .collect::<Vec<_>>();
        if observations.is_empty() {
            break;
        }
        let Some(segment) = lane(target, &observations, 2) else {
            // A gap breaks the rotation sequence. It cannot invalidate a
            // fresher lane that has already independently passed admission.
            break;
        };
        recent.push(segment);
    }
    let exits = recent.iter().map(|s| s.ip).collect::<Vec<_>>();
    let (period, next) = match classify(&exits) {
        Route::Changed => return None,
        Route::Rotation { period, next } => (period, next),
        _ => return Some(fresh),
    };
    let candidate = recent[period - 1];
    let before = recent[2 * period - 1];
    let mut last_at = f.end;
    let mut gaps = Vec::new();
    for segment in &recent[..3 * period] {
        let gap = last_at.checked_sub(segment.at)?;
        if !(500..=15000).contains(&gap) {
            return None;
        }
        gaps.push(gap);
        last_at = segment.at;
    }
    let smallest = *gaps.iter().min()?;
    if *gaps.iter().max()? > 2 * smallest
        || candidate.ip != next
        || candidate.increasing != before.increasing
        || candidate.distinct < 4
        || before.distinct < 4
        || candidate.edge.abs_diff(before.edge) > 96
        || (candidate.edge > before.edge) != candidate.increasing
        || candidate.edge == before.edge
        || !f.data.iter().any(|p| p.ip == next && p.target != target)
    {
        return None;
    }
    Some(candidate)
}

pub(crate) fn advise(
    f: &Frame,
    history: &[Frame],
    allowed: &[Ipv4Addr],
    windows: &[PortWindow],
    compensate: bool,
) -> Option<Hint> {
    if f.data.is_empty()
        || windows.is_empty()
        || !f.persistent().is_empty()
        || !f.fresh_exits().is_empty()
    {
        return None;
    }
    if f.start > f.end
        || history
            .iter()
            .any(|old| old.start > old.end || old.end > f.start || old.start >= f.start)
        || history
            .windows(2)
            .any(|w| w[0].end > w[1].start || w[0].start >= w[1].start)
    {
        return None;
    }
    let active = lanes(f);
    let live = f.exits();
    let seen: BTreeSet<_> = f.data.iter().map(|r| r.target).collect();
    let mut missing = BTreeSet::new();
    let mut chains = BTreeMap::<SocketAddr, Vec<Lane>>::new();
    let mut invalid = BTreeSet::new();
    for old in history.iter().rev().take(super::ROUNDS) {
        if old.end > f.start
            || old.start >= f.start
            || !f.shares_mapping_source(old)
            || f.end.saturating_sub(old.end) > 40000
        {
            continue;
        }
        let evidence = segments(old, 2);
        for target in old.data.iter().map(|x| x.target).collect::<BTreeSet<_>>() {
            if seen.contains(&target) || invalid.contains(&target) {
                continue;
            }
            missing.insert(target);
            let Some(q) = evidence.iter().find(|z| z.target == target) else {
                invalid.insert(target);
                continue;
            };
            let history = chains.entry(target).or_default();
            if history
                .first()
                .is_some_and(|a| a.ip != q.ip || a.increasing != q.increasing)
            {
                invalid.insert(target);
                continue;
            }
            history.push(*q);
        }
    }
    if missing.len() != 1 {
        return None;
    }
    let chain = chains.get(missing.first()?)?;
    let anchor = *chain.first()?;
    let last = rotation_anchor(f, history, anchor.target, anchor)?;
    let rotated = last.at != anchor.at;
    if !(100..=20000).contains(&f.end.checked_sub(last.at)?) {
        return None;
    }
    if !(live.contains(&last.ip) || allowed.contains(&last.ip)) {
        return None;
    }
    // A partial response can maintain a proven direction, never establish one.
    if last.distinct < 4 {
        let Some(previous) = chain.iter().skip(1).find(|q| q.distinct >= 4) else {
            return None;
        };
        if live.contains(&last.ip)
            || !fragmented(f)
            || last.at.saturating_sub(previous.at) > 20000
            || last.edge.abs_diff(previous.edge) > 192
            || (last.edge > previous.edge) != last.increasing
        {
            return None;
        }
    }
    // A path must also be witnessed now. A past address alone cannot
    // authorize even a single request. Do not mix same-IP counter bands.
    if !active.iter().any(|other| {
        other.target != last.target && (other.ip != last.ip || other.edge.abs_diff(last.edge) > 128)
    }) {
        return None;
    }
    if f.data
        .iter()
        .any(|p| p.ip == last.ip && p.port.abs_diff(last.edge) <= 64)
    {
        return None;
    }
    let restored = !live.contains(&last.ip);
    let (index, drift) = if restored {
        if !compensate {
            return None;
        }
        offset(f, history, last, windows)?
    } else {
        (
            windows
                .iter()
                .rposition(|p| p.ip == last.ip && p.count == 16)?,
            if compensate && !rotated {
                residual(chain, f.end)
            } else {
                0
            },
        )
    };
    let base = if last.increasing {
        last.edge.checked_add(drift)?
    } else {
        last.edge.checked_sub(drift)?
    };
    if !(1040..=65519).contains(&base) {
        return None;
    }
    let w = PortWindow {
        ip: last.ip,
        base,
        count: 16,
        incremental: last.increasing,
    };
    let (a, b) = range(&w);
    if windows[index] == w
        || windows.iter().enumerate().any(|(i, p)| {
            let (l, h) = range(p);
            p.ip == w.ip && l <= b && h >= a && (!restored || i != index)
        })
    {
        return None;
    }
    // Reuse only the same egress, with no change to the first pass,
    // number of requests, per-pass width, deadline or randomized fallback.

    Some(Hint {
        index,
        replacement: w,
        drift,
    })
}

#[cfg(test)]
#[path = "pool_tests.rs"]
mod checks;

/// A cold start can reuse a current collector observation only if a live,
/// independent reference on this egress still agrees. The archived anchor
/// has no measured sign, so the interval straddles the exact observation.
pub(crate) fn cold(
    f: &Frame,
    probes: &[(SocketAddr, SocketAddr)],
    windows: &[PortWindow],
) -> Option<Hint> {
    if !fragmented(f) || !f.persistent().is_empty() || !f.fresh_exits().is_empty() {
        return None;
    }
    let active = lanes(f);
    let mut centers = BTreeMap::new();
    for &(target, mapped) in probes {
        if centers.insert(target, mapped).is_some_and(|v| v != mapped) {
            return None;
        }
    }
    let mut absent = centers
        .iter()
        .filter(|(target, _)| !f.data.iter().any(|q| q.target == **target));
    let (_, absent_map) = absent.next()?;
    if absent.next().is_some() {
        return None;
    }
    let SocketAddr::V4(endpoint) = absent_map else {
        return None;
    };
    let ip = *endpoint.ip();
    if !(1031..=65527).contains(&endpoint.port()) {
        return None;
    }
    let trusted = active.iter().any(|q| {
        q.ip == ip
            && q.edge.abs_diff(endpoint.port()) > 128
            && centers.get(&q.target).is_some_and(|a| {
                a.ip() == ip
                    && (1..=24).contains(&a.port().abs_diff(q.edge))
                    && (q.edge > a.port()) == q.increasing
            })
    });
    if !trusted {
        return None;
    }
    let lo = endpoint.port() - 7;
    if windows.iter().any(|p| {
        let (a, b) = range(p);
        p.ip == ip && a <= lo + 15 && b >= lo
    }) {
        return None;
    }
    let index = windows.iter().rposition(|p| p.ip == ip && p.count == 16)?;
    Some(Hint {
        index,
        drift: 0,
        replacement: PortWindow {
            ip,
            base: lo - 1,
            count: 16,
            incremental: true,
        },
    })
}

#[cfg(test)]
mod cold_tests {
    use super::*;
    #[test]
    fn seed_requires_live_matching_egress_and_exactly_one_absent_target() {
        let mut f = Frame {
            start: 100,
            end: 300,
            data: vec![],
        };
        for index in [1u8, 2] {
            for k in 0..8 {
                f.data.push(Sample {
                    batch: k / 3,
                    slot: k,
                    sent: 100 + k as u64,
                    target: ([192, 0, 2, index], 3478).into(),
                    ip: [198, 18, 0, index].into(),
                    local: 35000 + k as u16,
                    port: 9000 + 1000 * index as u16 + k as u16,
                });
            }
        }
        let w = PortWindow {
            ip: [198, 18, 0, 1].into(),
            base: 10007,
            count: 16,
            incremental: true,
        };
        let a = (
            ([192, 0, 2, 1], 3478).into(),
            ([198, 18, 0, 1], 9999).into(),
        );
        let b = (
            ([192, 0, 2, 3], 3478).into(),
            ([198, 18, 0, 1], 24000).into(),
        );
        assert_eq!(cold(&f, &[a, b], &[w]).unwrap().lower(), 23993);
        assert!(cold(&f, &[b], &[w]).is_none());
        assert!(cold(&f, &[a, b, (([192, 0, 2, 4], 3478).into(), b.1)], &[w]).is_none());
        assert!(cold(&f, &[a, (b.0, ([198, 18, 0, 3], 24000).into())], &[w]).is_none());
        assert!(cold(&f, &[a, (b.0, ([198, 18, 0, 1], 65530).into())], &[w]).is_none());
        assert!(cold(&f, &[(a.0, ([198, 18, 0, 1], 9200).into()), b], &[w]).is_none());
    }
}
