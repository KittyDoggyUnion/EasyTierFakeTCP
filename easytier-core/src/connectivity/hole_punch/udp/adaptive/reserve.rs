//! Supplemental suggestions for the negotiated, single secondary window.
//! The caller keeps the measured and historical primary windows, and gives
//! the previous missing-target and cold-start hints first refusal.
use super::{Frame, PortWindow, ROUNDS, Sample, WIDTH, campus::Hint, range};
use std::{
    cmp::Reverse,
    collections::{BTreeMap, BTreeSet},
    net::{Ipv4Addr, SocketAddr},
};

/// Full current observations are sufficient to establish a compact block.
/// A recent observation can confirm a scale but cannot authorize an IP.
fn scale(f: &Frame, ip: Ipv4Addr, prior: Option<u16>) -> Option<u16> {
    if !f.data.iter().any(|r| r.ip != ip) {
        return None;
    }
    let unique = f
        .data
        .iter()
        .filter(|p| p.ip == ip && p.port >= 1024)
        .map(|p| p.port)
        .collect::<BTreeSet<_>>();
    if unique.len() < 8 {
        return None;
    }
    for width in [64u16, 128, 256] {
        let mut cells = BTreeMap::<u16, usize>::new();
        for &p in &unique {
            *cells.entry(p / width).or_default() += 1;
        }
        cells.retain(|_, n| *n >= 3);
        let count = cells.values().sum::<usize>();
        if prior == Some(width) && cells.len() == 1 && count == unique.len() {
            return Some(width);
        }
        if let (Some(a), Some(b)) = (cells.keys().next(), cells.keys().next_back())
            && b - a >= 3
            && count * 4 >= unique.len() * 3
        {
            return Some(width);
        }
    }
    None
}

fn scopes(f: &Frame, history: &[Frame]) -> BTreeMap<Ipv4Addr, u16> {
    let mut result = BTreeMap::new();
    for ip in f.exits() {
        let prior = history
            .last()
            .filter(|p| {
                p.end <= f.start
                    && f.end.saturating_sub(p.end) <= 15000
                    // A missing reflector may itself have supplied the second
                    // band. Require every previous contributor on this exit
                    // to be present on that same exit before renewing its scale.
                    && p.data.iter().filter(|a| a.ip == ip).all(|a| {
                        f.data.iter().any(|b| b.ip == ip && a.target == b.target)
                    })
            })
            .and_then(|p| scale(p, ip, None));
        if let Some(w) = scale(f, ip, prior) {
            result.insert(ip, w);
        }
    }
    result
}

fn valid(f: &Frame, history: &[Frame], windows: &[PortWindow]) -> bool {
    if f.start > f.end
        || f.data.is_empty()
        || f.data.len() > 24
        || windows.is_empty()
        || windows.len() > 7
        || f.exits().len() < 2
        || !f.persistent().is_empty()
        || !f.fresh_exits().is_empty()
        || history
            .iter()
            .any(|p| p.end < p.start || p.end > f.start || p.start >= f.start)
        || history
            .windows(2)
            .any(|w| w[0].end > w[1].start || w[0].start >= w[1].start)
    {
        return false;
    }
    let mut bindings = BTreeMap::new();
    let mut routes = BTreeMap::new();
    let mut sockets = BTreeMap::new();
    let mut seen = BTreeSet::new();
    f.data.iter().all(|s| {
        s.batch < 3
            && s.slot < 8
            && s.port >= 1024
            && s.local >= 1024
            && s.port != s.local
            && (f.start..=f.end).contains(&s.sent)
            && s.target.is_ipv4()
            && s.target.port() != 0
            && seen.insert((s.slot, s.target))
            && routes.insert(s.target, s.ip).is_none_or(|old| old == s.ip)
            && sockets
                .insert(s.local, s.slot)
                .is_none_or(|old| old == s.slot)
            && bindings
                .insert(s.slot, (s.batch, s.local))
                .is_none_or(|b| b == (s.batch, s.local))
    })
}

fn donor(windows: &[PortWindow], ip: Ipv4Addr) -> Option<usize> {
    windows.iter().rposition(|w| w.ip == ip && w.count == WIDTH)
}
fn hint(index: usize, ip: Ipv4Addr, lo: u16, drift: u16) -> Hint {
    Hint {
        index,
        replacement: PortWindow {
            ip,
            base: lo - 1,
            count: WIDTH,
            incremental: true,
        },
        drift,
    }
}
fn occupied(windows: &[PortWindow], ip: Ipv4Addr, port: u16) -> bool {
    windows.iter().any(|w| {
        w.ip == ip && {
            let (l, h) = range(w);
            (l..=h).contains(&port)
        }
    })
}

/// If motion is not identifiable, prefer a previously uncovered continuation
/// in a dense, currently witnessed cell. No rollover to an unseen cell.
fn compact(
    f: &Frame,
    windows: &[PortWindow],
    widths: &BTreeMap<Ipv4Addr, u16>,
    seeds: &[(SocketAddr, SocketAddr)],
) -> Option<Hint> {
    let mut proposals = Vec::new();
    for (&ip, &width) in widths {
        let Some(index) = donor(windows, ip) else {
            continue;
        };
        let mut pools = BTreeMap::<(SocketAddr, u16), Vec<&Sample>>::new();
        for p in f.data.iter().filter(|p| p.ip == ip) {
            pools.entry((p.target, p.port / width)).or_default().push(p);
        }
        for ((target, cell), rows) in pools {
            if rows.len() < 3 || f.data.iter().any(|x| x.target == target && x.ip != ip) {
                continue;
            }
            let mut by_batch = BTreeMap::<usize, BTreeSet<u16>>::new();
            let mut local = BTreeSet::new();
            let mut ports = BTreeSet::new();
            for p in &rows {
                by_batch.entry(p.batch).or_default().insert(p.port);
                local.insert(p.local);
                ports.insert(p.port);
            }
            if by_batch.len() < 2 || local.len() != rows.len() || ports.len() != rows.len() {
                continue;
            }
            let seq = by_batch.values().collect::<Vec<_>>();
            if !seq.windows(2).all(|x| x[0].last() < x[1].first()) {
                continue;
            }
            let edge = *ports.last()?;
            // Only one additional contiguous segment. Skip covered bands
            // within this cell, never cross its end to fill a partial window.
            let mut pos = u32::from(edge) + 1;
            let end = (u32::from(cell) + 1) * u32::from(width);
            while pos + u32::from(WIDTH) <= end {
                let lo = pos as u16;
                if !(pos..pos + u32::from(WIDTH)).any(|p| occupied(windows, ip, p as u16)) {
                    let run = ports.len() == 8
                        && by_batch.values().map(BTreeSet::len).eq([3, 2, 3])
                        && edge - *ports.first()? == 7
                        && pos == u32::from(edge) + 1 + u32::from(WIDTH);
                    proposals.push((
                        (
                            pos - u32::from(edge),
                            Reverse(by_batch.len()),
                            Reverse(ports.len()),
                            ip,
                        ),
                        hint(index, ip, lo, 0),
                        run.then(|| lead(seeds, target, ip, *ports.first()?, width))
                            .flatten(),
                        end,
                    ));
                    break;
                }
                pos += 1;
            }
        }
    }
    // Only compare two full runs with their own verified startup anchors.
    // A higher absolute port or different block alignment is not movement.
    let best = proposals.iter().min_by_key(|q| (q.0, q.1.lower()))?;
    let mut tied = proposals.iter().filter(|q| q.0 == best.0);
    let a = tied.next()?;
    let Some(b) = tied.next() else {
        return Some(best.1);
    };
    let (Some(left), Some(right)) = (a.2, b.2) else {
        return Some(best.1);
    };
    if tied.next().is_some() || left.abs_diff(right) < 2 {
        return Some(best.1);
    }
    let (_, h, _, end) = if left > right { *a } else { *b };
    let lo = h.lower();
    let ip = h.replacement.ip;
    // Keep at least six positions for a burst just beyond the primary.
    // Never cross another window or the end of the current cell.
    let shift = (0..2u16)
        .take_while(|d| {
            let extra = u32::from(lo) + u32::from(WIDTH + d);
            extra < end && !occupied(windows, ip, extra as u16)
        })
        .count() as u16;
    Some(hint(h.index, ip, lo + shift, 0))
}

// The caller supplies only same-generation UDP observations already
// accepted for cold start. Missing, ambiguous or distant anchors cannot
// authorize another address or move the old window.
fn lead(
    seeds: &[(SocketAddr, SocketAddr)],
    target: SocketAddr,
    ip: Ipv4Addr,
    start: u16,
    width: u16,
) -> Option<u16> {
    let mut matches = seeds.iter().filter(|(t, _)| *t == target).map(|(_, a)| *a);
    let first = matches.next()?;
    if first.ip() != ip
        || first.port() < 1024
        || first.port() / width != start / width
        || matches.any(|a| a != first)
    {
        return None;
    }
    start
        .checked_sub(first.port())
        .filter(|v| (1..=8).contains(v))
}

// Estimate motion only inside a single (exit, reflection target, band).
// Batches are unordered. Deduct newly observed distinct bindings, never
// application packets or retransmissions, from each pair of batch edges.
fn middle(v: &mut [i32]) -> i32 {
    v.sort_unstable();
    (v[(v.len() - 1) / 2] + v[v.len() / 2]) / 2
}

fn history_rates(f: &Frame, history: &[Frame], last: &Sample, edge: u16, at: u64) -> Vec<i32> {
    let mut estimates = Vec::new();
    for prev in history.iter().rev().take(ROUNDS) {
        if f.end.saturating_sub(prev.end) > 20_000 {
            break;
        }
        let by_target = |x: &&Sample| x.target == last.target;
        if prev.data.iter().filter(by_target).any(|p| p.ip != last.ip) {
            break;
        }
        let Some(q) = prev
            .data
            .iter()
            .filter(by_target)
            .filter(|p| {
                p.ip == last.ip
                    && p.port >= 1024
                    && p.local != p.port
                    && p.sent <= prev.end
                    && p.sent >= prev.start
                    && (600..=20_000).contains(&at.saturating_sub(p.sent))
                    && p.port.abs_diff(edge) < 3072
            })
            .min_by_key(|p| (p.port.abs_diff(edge), Reverse(p.sent), p.port))
        else {
            continue;
        };
        let v = (i32::from(edge) - i32::from(q.port)) * 1000 / (at - q.sent) as i32;
        if !(4..=180).contains(&v) {
            break;
        }
        estimates.push(v);
        if estimates.len() == 3 {
            break;
        }
    }
    estimates
}

#[derive(Clone, Copy)]
struct Estimate {
    age: u64,
    batches: usize,
    history: usize,
    difference: u32,
    displacement: u16,
    edge: u16,
}

fn estimate(f: &Frame, prior: &[Frame], band: &[&Sample]) -> Option<Estimate> {
    let mut points = BTreeMap::<usize, (u64, u16, i32)>::new();
    let mut locals = BTreeSet::new();
    let mut ports = BTreeSet::new();
    for s in band {
        if !ports.insert(s.port) || !locals.insert(s.local) {
            return None;
        }
        let point = points.entry(s.batch).or_default();
        point.0 = point.0.max(s.sent);
        point.1 = point.1.max(s.port);
        point.2 += 1;
    }
    let points = points.into_values().collect::<Vec<_>>();
    let &(at, edge, _) = points.last()?;
    let age = f.end.checked_sub(at)?;
    if !(300..=2000).contains(&age)
        || edge != *ports.last()?
        || points
            .windows(2)
            .any(|p| p[0].0 >= p[1].0 || p[0].1 >= p[1].1)
    {
        return None;
    }
    let mut samples = Vec::new();
    for (i, &(t, p, _)) in points.iter().enumerate() {
        let mut own = 0;
        for &(t2, q, n) in &points[i + 1..] {
            own += n;
            let elapsed = t2.checked_sub(t)?;
            if elapsed < 128 {
                continue;
            }
            let gap = i32::from(q) - i32::from(p);
            let rate = (gap - own) * 1000 / (elapsed as i32);
            if !(4..=180).contains(&rate) {
                return None;
            }
            samples.push(rate);
        }
    }
    let mut rates = history_rates(f, prior, band.first()?, edge, at);
    // A new singleton cannot define a rate on its own. Older observations
    // may corroborate a band only on this active exit and same destination.
    if samples.is_empty() && (rates.len() < 2 || rates.iter().max()? - rates.iter().min()? > 32) {
        return None;
    }
    let rate = if samples.is_empty() {
        middle(&mut rates)
    } else {
        middle(&mut samples)
    };
    let diff = if rates.is_empty() {
        0
    } else {
        middle(&mut rates).abs_diff(rate)
    };
    let displacement = (rate as u64 * age + 500) / 1000;
    if !(10..=192).contains(&displacement) {
        return None;
    }
    Some(Estimate {
        age,
        batches: points.len(),
        history: rates.len(),
        difference: diff,
        displacement: displacement as u16,
        edge,
    })
}

fn motion_slot(
    v: Estimate,
    observations: usize,
    windows: &[PortWindow],
    ip: Ipv4Addr,
) -> Option<(u16, bool)> {
    let center = v.edge.checked_add(v.displacement)?;
    let overlap = |lo| (0..WIDTH).filter(|p| occupied(windows, ip, lo + p)).count();
    if !occupied(windows, ip, center) {
        // Keep at least twelve fresh positions and a two-port margin.
        return (2..=13u16)
            .filter_map(|shift| {
                let lo = center.checked_sub(shift)?;
                if lo <= v.edge || lo > 65520 {
                    return None;
                }
                let used = overlap(lo);
                (used <= 4).then_some((used, shift.abs_diff(7), lo))
            })
            .min()
            .map(|(_, _, lo)| (lo, false));
    }

    // A slowdown can put the next binding in a hole between the near
    // and projected windows. Fill only a bounded gap, confirmed by three
    // current batches and the median of at least two historical rates.
    if v.batches < 3
        || observations < 4
        || v.history < 2
        || u64::from(v.difference) * v.age > u64::from(WIDTH) * 1000
    {
        return None;
    }
    let mut lanes = windows.iter().filter(|w| w.ip == ip).map(range);
    let lo = lanes
        .clone()
        .filter(|&(a, b)| (a..=b).contains(&center))
        .map(|(a, _)| a)
        .min()?
        .checked_sub(WIDTH)?;
    (lo > v.edge
        && overlap(lo) <= 4
        && lanes
            .any(|(a, b)| a <= v.edge.saturating_add(8) && b < center && b.saturating_add(1) >= lo))
    .then_some((lo, true))
}

struct Proposal {
    estimate: Estimate,
    observations: usize,
    first_only: bool,
    bridge: bool,
    hint: Hint,
}

fn prefer(candidates: &[Proposal], sufficient: bool) -> Option<Hint> {
    let reliability = |p: &Proposal| {
        let v = p.estimate;
        (
            Reverse(v.history),
            v.difference,
            Reverse(v.batches),
            p.hint.replacement.ip,
            p.hint.lower(),
        )
    };
    // Reconstruct the old winner first. Evidence lost in a later batch
    // is not on its own a reason to change a working secondary window.
    let previous = candidates.iter().filter(|p| !p.bridge).min_by_key(|p| {
        (
            Reverse(p.estimate.age / 50),
            p.estimate.batches == 1,
            reliability(p),
        )
    });
    let next = candidates.iter().min_by_key(|p| {
        (
            p.estimate.batches == 1,
            Reverse(p.estimate.age / 50),
            Reverse(p.bridge),
            reliability(p),
        )
    })?;
    if let Some(old) = previous {
        let v = next.estimate;
        // Only displace one isolated first-batch observation. Require
        // current measurements and the historical median to agree to
        // a quarter-window over the remaining projection horizon.
        // Require at least a twofold reduction in the projection horizon.
        if !sufficient
            || !old.first_only
            || old.estimate.age < v.age * 2
            || next.observations < 3
            || v.batches < 2
            || v.history < 2
            || u64::from(v.difference) * v.age > u64::from(WIDTH / 4) * 1000
        {
            return Some(old.hint);
        }
    }
    Some(next.hint)
}

fn moving(f: &Frame, history: &[Frame], windows: &[PortWindow]) -> Option<Hint> {
    let mut by_target = BTreeMap::<_, Vec<_>>::new();
    for v in &f.data {
        by_target.entry(v.target).or_default().push(v);
    }
    // This concerns only the reflectors still visible in the current
    // frame. A completely silent target cannot supply an exit or a rate.
    // Don't penalize existing hints when more than a third is missing.
    let slots = super::super::prediction::SAMPLE_BATCHES
        .iter()
        .sum::<usize>();
    let sufficient = 3 * f.data.len() >= 2 * slots * by_target.len();
    let mut proposals = Vec::new();
    for mut rows in by_target.into_values() {
        let ip = rows[0].ip;
        // Also check the local track in isolation. No rate can be measured
        // between different egresses of the same reflector.
        if rows.iter().any(|r| r.ip != ip) {
            continue;
        }
        let Some(index) = donor(windows, ip) else {
            continue;
        };
        rows.sort_unstable_by_key(|p| p.port);
        let mut remaining = rows.as_slice();
        while let Some(head) = remaining.first() {
            let n = remaining.partition_point(|p| p.port - head.port <= 512);
            let (band, tail) = remaining.split_at(n);
            remaining = tail;
            let Some(v) = estimate(f, history, band) else {
                continue;
            };
            let Some((lo, bridge)) = motion_slot(v, band.len(), windows, ip) else {
                continue;
            };
            proposals.push(Proposal {
                estimate: v,
                observations: band.len(),
                first_only: band.len() == 1 && band[0].batch == 0,
                bridge,
                hint: hint(index, ip, lo, v.displacement),
            });
        }
    }
    prefer(&proposals, sufficient)
}

// A previous allocation trend can vanish. If all three new batches
// interleave inside a small range, try an interior window instead of
// extrapolating past its high end. History confirms the path, never the
// interval. No new target, pass or socket is opened here.
fn interior(f: &Frame, history: &[Frame], windows: &[PortWindow]) -> Option<Hint> {
    let previous = history.last()?;
    if f.end.checked_sub(previous.end)? > 20_000 {
        return None;
    }
    let mut best = None;
    for target in f.data.iter().map(|p| p.target).collect::<BTreeSet<_>>() {
        let mut prior = previous.data.iter().filter(|p| p.target == target);
        let Some(first) = prior.next() else { continue };
        let ip = first.ip;
        let Some(index) = donor(windows, ip) else {
            continue;
        };
        if !prior
            .clone()
            .any(|s| s.local != first.local && s.port != first.port)
            || std::iter::once(first).chain(prior).any(|s| {
                s.ip != ip
                    || s.local == s.port
                    || !(previous.start..=previous.end).contains(&s.sent)
            })
        {
            continue;
        }
        let mut batches = [BTreeSet::new(), BTreeSet::new(), BTreeSet::new()];
        let mut ports = BTreeSet::new();
        for r in f.data.iter().filter(|r| r.target == target && r.ip == ip) {
            batches[r.batch].insert(r.port);
            ports.insert(r.port);
        }
        if ports.len() != 8
            || batches.each_ref().map(BTreeSet::len) != [3, 2, 3]
            || !batches
                .windows(2)
                .all(|v| v[0].first() < v[1].last() && v[1].first() < v[0].last())
        {
            continue;
        }
        let (low, high) = (*ports.first()?, *ports.last()?);
        let span = high - low + 1;
        if !(WIDTH..=128).contains(&span)
            || ports
                .iter()
                .zip(ports.iter().skip(1))
                .any(|(a, b)| b - a > span / 2)
        {
            continue;
        }
        // Prefer uncovered, unoccupied positions near the middle of
        // this measured span. Stay entirely within the observed bounds.
        let midpoint = low + (span - WIDTH) / 2;
        for lo in low..=high - (WIDTH - 1) {
            let band = lo..=lo + (WIDTH - 1);
            if band.clone().any(|p| occupied(windows, ip, p)) {
                continue;
            }
            let used = ports.range(band).count();
            let rank = (span, used, lo.abs_diff(midpoint), ip, lo);
            if best.as_ref().is_none_or(|(key, _)| rank < *key) {
                best = Some((rank, hint(index, ip, lo, 0)));
            }
        }
    }
    best.map(|q| q.1)
}

/// Called only when the previous reserve and collector fallback declined.
/// Keep each proposal on a previously accepted IP, in exactly one full slot.
pub(crate) fn select(f: &Frame, history: &[Frame], windows: &[PortWindow]) -> Option<Hint> {
    choose(f, history, windows, &[])
}

pub(crate) fn cold(
    f: &Frame,
    seeds: &[(SocketAddr, SocketAddr)],
    windows: &[PortWindow],
) -> Option<Hint> {
    choose(f, &[], windows, seeds)
}

fn choose(
    f: &Frame,
    history: &[Frame],
    windows: &[PortWindow],
    seeds: &[(SocketAddr, SocketAddr)],
) -> Option<Hint> {
    if !valid(f, history, windows) {
        return None;
    }
    moving(f, history, windows)
        .or_else(|| compact(f, windows, &scopes(f, history), seeds))
        .or_else(|| interior(f, history, windows))
}

#[cfg(test)]
#[path = "reserve_tests.rs"]
mod tests;
