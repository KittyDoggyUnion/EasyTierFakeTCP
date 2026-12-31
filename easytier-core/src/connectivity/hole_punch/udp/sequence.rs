//! Evidence for alternating UDP port sequences and a verified mixed-pair stride.
//! Only ordered local batches and the current measured address enter this model.
use std::{
    collections::{BTreeMap, BTreeSet},
    net::SocketAddr,
};

pub(super) const FRESH_MS: u64 = 5_000;
pub(super) const LOW: i32 = 1024;
pub(super) const HIGH: i32 = u16::MAX as i32;

#[derive(Debug, Copy, Clone, PartialEq, Eq)]
pub(crate) struct Sample {
    pub batch: usize,
    pub socket: usize,
    pub target: SocketAddr,
    pub mapped: SocketAddr,
    /// Milliseconds from the start of this task, not wall time.
    pub at_ms: u64,
}

pub(super) fn valid(addr: SocketAddr) -> bool {
    addr.is_ipv4() && i32::from(addr.port()) >= LOW
}

pub(super) fn port(value: i32) -> Option<u16> {
    (LOW..=HIGH).contains(&value).then_some(value as u16)
}

/// Fixed control for an independently known regular endpoint. 24 is
/// divisible by 2, 3, 4, 6 and 8 and fits inside the 25-socket experiment.
pub(super) fn regular(current: SocketAddr, increasing: bool) -> Option<u16> {
    valid(current).then_some(())?;
    port(i32::from(current.port()) + if increasing { 24 } else { -24 })
}

pub(super) fn prepare(samples: &[Sample], current: SocketAddr, now_ms: u64) -> Option<Vec<Sample>> {
    if !valid(current) || samples.len() > 128 {
        return None;
    }
    // A retransmission must not count as a second local allocation. If the
    // same binding changed, the sample set does not describe one network.
    let mut seen = BTreeMap::new();
    for &s in samples {
        if !valid(s.mapped)
            || !s.target.is_ipv4()
            || s.target.port() == 0
            || now_ms.checked_sub(s.at_ms)? > FRESH_MS
        {
            return None;
        }
        let first = seen.entry((s.socket, s.target)).or_insert(s);
        if first.mapped != s.mapped {
            return None;
        }
        if (s.batch, s.at_ms) < (first.batch, first.at_ms) {
            *first = s;
        }
    }
    let mut rows: Vec<_> = seen
        .into_values()
        .filter(|s| s.mapped.ip() == current.ip())
        .collect();
    rows.sort_by_key(|s| (s.batch, s.at_ms, s.mapped, s.socket, s.target));
    if rows.len() < 6
        || rows.windows(2).any(|w| w[0].at_ms > w[1].at_ms)
        || rows.iter().map(|s| s.batch).collect::<BTreeSet<_>>().len() < 3
    {
        return None;
    }
    Some(rows)
}

pub(super) fn span(rows: &[Sample]) -> Option<(i32, i32)> {
    let mut ports = rows.iter().map(|r| i32::from(r.mapped.port()));
    let p = ports.next()?;
    Some(ports.fold((p, p), |(lo, hi), p| (lo.min(p), hi.max(p))))
}

/// Two sets must persist across batches. A single change of range is
/// insufficient. Sorting finds a gap; original batches supply the order.
pub(super) fn split(rows: &[Sample]) -> Option<(Vec<Sample>, Vec<Sample>)> {
    let mut ports: Vec<_> = rows.iter().map(|s| i32::from(s.mapped.port())).collect();
    ports.sort_unstable();
    let gap = ports.windows(2).max_by_key(|w| w[1] - w[0])?;
    let distance = gap[1] - gap[0];
    if distance < 32 {
        return None;
    }
    let (left, right): (Vec<_>, Vec<_>) = rows
        .iter()
        .copied()
        .partition(|s| i32::from(s.mapped.port()) <= gap[0]);
    let batches = |v: &[Sample]| v.iter().map(|s| s.batch).collect::<BTreeSet<_>>();
    if batches(&left).intersection(&batches(&right)).count() < 3 {
        return None;
    }
    for lane in [&left, &right] {
        let (lo, hi) = span(lane)?;
        if lane.len() < 4 || hi - lo >= distance {
            return None;
        }
    }
    Some((left, right))
}

#[derive(Debug, Clone, Copy)]
pub(super) struct Progress {
    pub(super) last: i32,
    pub(super) step: i32,
    /// Unexplained stride units, not the number of packets.
    pub(super) excess: i32,
    pub(super) elapsed: u64,
    pub(super) at: u64,
}

// A moving range with irregular gaps is not evidence that old ports can
// be reused. Keep this test separate from the stricter stride fit.
pub(super) fn motion(rows: &[Sample]) -> Option<(i32, i32, i32)> {
    let bands: Vec<_> = rows
        .chunk_by(|a, b| a.batch == b.batch)
        .filter_map(span)
        .collect();
    if rows.len() < 4 || bands.len() < 3 {
        return None;
    }
    let first = bands.first()?;
    let last = bands.last()?;
    if bands.windows(2).all(|w| w[0].1 < w[1].0) {
        Some((first.0, last.1, 1))
    } else if bands.windows(2).all(|w| w[0].0 > w[1].1) {
        Some((first.1, last.0, -1))
    } else {
        None
    }
}

pub(super) fn progress(rows: &[Sample]) -> Option<Progress> {
    let (first, last, direction) = motion(rows)?;
    let mut previous = None;
    let mut inner = Vec::new();
    let mut outer = Vec::new();
    for batch in rows.chunk_by(|a, b| a.batch == b.batch) {
        // Direction must be visible *between* batches. Adjacent numeric
        // differences within a batch test spacing only.
        let mut p: Vec<_> = batch
            .iter()
            .map(|s| direction * i32::from(s.mapped.port()))
            .collect();
        p.sort_unstable();
        if let Some(prev) = previous {
            outer.push(p[0] - prev);
        }
        previous = p.last().copied();
        inner.extend(p.windows(2).map(|w| w[1] - w[0]));
    }
    let stride = inner.first().copied().unwrap_or(outer[0]);
    if !(1..=32).contains(&stride)
        || inner.iter().any(|&d| d != stride)
        || outer
            .iter()
            .any(|&d| d < stride || d % stride != 0 || d > stride * 64)
    {
        return None;
    }
    let excess = direction * (last - first) / stride - (rows.len() as i32 - 1);
    // A jump cannot by itself establish a background rate. With no within-
    // batch spacing there is also no independent estimate of stride.
    if excess > 0 && (inner.len() < 3 || outer.iter().any(|&d| d != outer[0])) {
        return None;
    }
    let at = rows.last()?.at_ms;
    Some(Progress {
        last,
        step: direction * stride,
        excess,
        elapsed: at.checked_sub(rows.first()?.at_ms)?,
        at,
    })
}

// A destination must have really replied. No candidate is valid across
// egresses, conflicting samples, gaps, a missing batch or a phase reversal.
pub(super) fn select(
    samples: &[Sample],
    current: SocketAddr,
    now_ms: u64,
    slots: u16,
) -> Option<u16> {
    if samples.iter().any(|v| v.mapped.ip() != current.ip()) {
        return None;
    }
    let rows = prepare(samples, current, now_ms)?;
    if motion(&rows).is_some() || slots < 2 {
        return None;
    }
    let (left, right) = split(&rows)?;
    let targets = |v: &[Sample]| v.iter().map(|x| x.target).collect::<BTreeSet<_>>();
    // A different port range for each fixed destination looks similar to
    // interleaving. Demand evidence that each track crosses destinations.
    let left_targets = targets(&left);
    let right_targets = targets(&right);
    if left_targets.intersection(&right_targets).count() < 2 {
        return None;
    }
    let n = targets(&rows).len();
    if !(2..=3).contains(&n) {
        return None;
    }
    let boundary = span(&left)?.1;
    let mut balance = 0_i32;
    let mut count = 0;
    for (i, batch) in rows.chunk_by(|a, b| a.batch == b.batch).enumerate() {
        if batch[0].batch != i
            || batch.len() != n
            || targets(batch).len() != n
            || batch.iter().any(|v| v.socket != i)
        {
            return None;
        }
        let lo = batch
            .iter()
            .filter(|v| i32::from(v.mapped.port()) <= boundary)
            .count();
        if lo == 0 || lo == n {
            return None;
        }
        balance += 2 * lo as i32 - n as i32;
        if balance.abs() > 1 {
            return None;
        }
        count += 1;
    }
    if count != BATCHES {
        return None;
    }
    let a = progress(&left)?;
    let b = progress(&right)?;
    if [a, b]
        .iter()
        .any(|track| track.excess != 0 || track.elapsed > FRESH_MS || track.at > now_ms)
    {
        return None;
    }
    let base = i32::from(current.port());
    let (x, y) = (a.last + a.step == base, b.last + b.step == base);
    let step = match (x, y) {
        (true, false) if balance <= 0 => a.step,
        (false, true) if balance >= 0 => b.step,
        _ => return None,
    };
    // Keep the simple target if it lies on this sequence within the
    // existing 25 sockets. Otherwise use the middle of the visible lane.
    let steps = i32::from(slots / 2);
    let jump = if 20 % step == 0 && 20 / step.abs() <= steps {
        20 * step.signum()
    } else {
        step * ((steps / 2).max(1))
    };
    port(base + jump)
}
// Fallback only for a Mixed initiator. A directionally ordered sequence
// can be classified as hard simply because the first STUN span exceeded 15.
// Require all batches, a new anchor and evidence against a fixed pool per
// destination. No order is assumed between simultaneous probe replies.
pub(super) fn single_track(
    samples: &[Sample],
    current: SocketAddr,
    now_ms: u64,
    slots: u16,
) -> Option<u16> {
    if slots < 2 || samples.iter().any(|s| s.mapped.ip() != current.ip()) {
        return None;
    }
    let rows = prepare(samples, current, now_ms)?;
    let n = rows.len() / BATCHES;
    if !(2..=3).contains(&n) || rows.len() != n * BATCHES {
        return None;
    }
    let mut ranks = BTreeMap::<SocketAddr, BTreeSet<usize>>::new();
    for (batch, group) in rows.chunks_exact(n).enumerate() {
        // prepare() sorts equal-time observations by mapped address.
        for (rank, item) in group.iter().enumerate() {
            if item.batch != batch || item.socket != batch || item.at_ms != group[0].at_ms {
                return None;
            }
            ranks.entry(item.target).or_default().insert(rank);
        }
    }
    if ranks.len() != n || ranks.values().any(|seen| seen.len() < 2) {
        return None;
    }
    let fit = progress(&rows)?;
    let base = i32::from(current.port());
    if fit.excess != 0 || fit.last + fit.step != base {
        return None;
    }
    // Leave margin in the existing array for minor allocation jitter.
    port(base + fit.step * i32::from(slots / 2))
}

pub(super) const BATCHES: usize = 8;

#[cfg(test)]
mod tests {
    use super::*;
    fn addr(port: u16) -> SocketAddr {
        ([198, 18, 2, 2], port).into()
    }
    fn observations(phase: usize, a: i32, b: i32, n: usize) -> (Vec<Sample>, SocketAddr) {
        let mapping = |i: usize| {
            let step = i as i32 / 2;
            addr(
                (if i % 2 == phase {
                    25_000 + a * step
                } else {
                    46_000 + b * step
                }) as u16,
            )
        };
        (
            (0..BATCHES * n)
                .map(|i| Sample {
                    batch: i / n,
                    socket: i / n,
                    target: ([198, 18, 0, 10 + (i % n) as u8], 3478).into(),
                    mapped: mapping(i),
                    at_ms: (i / n * 12) as u64,
                })
                .collect(),
            mapping(BATCHES * n),
        )
    }
    fn linear(n: usize, step: i32, rotate: bool) -> (Vec<Sample>, SocketAddr) {
        let mapping = |i: usize| addr((30000 + step * i as i32) as u16);
        let rows = (0..BATCHES * n)
            .map(|i| {
                let batch = i / n;
                let target = if rotate { (i + batch) % n } else { i % n };
                Sample {
                    batch,
                    socket: batch,
                    target: ([192, 0, 2, 10 + target as u8], 3478).into(),
                    mapped: mapping(i),
                    at_ms: 20 * batch as u64,
                }
            })
            .collect();
        (rows, mapping(BATCHES * n))
    }

    #[test]
    fn mixed_monotone_uses_a_verified_anchor_and_preserves_direction() {
        for n in [2, 3] {
            for step in (-32..=32).filter(|s| *s != 0) {
                let (mut rows, base) = linear(n, step, true);
                assert_eq!(select(&rows, base, 200, 25), None);
                let expected = Some((i32::from(base.port()) + step * 12) as u16);
                assert_eq!(single_track(&rows, base, 200, 25), expected);
                rows.reverse();
                assert_eq!(single_track(&rows, base, 200, 25), expected);
            }
        }
    }

    #[test]
    fn mixed_monotone_refuses_partial_pinned_stale_or_changed_mappings() {
        for n in [2, 3] {
            for step in [-11, 9] {
                let (rows, base) = linear(n, step, true);
                let bad = |x: &[Sample]| assert_eq!(single_track(x, base, 200, 25), None);
                bad(&linear(n, step, false).0);
                bad(&rows[..rows.len() - 1]);
                assert_eq!(single_track(&rows, base, 6000, 25), None);
                assert_eq!(single_track(&rows, addr(base.port() + 1), 200, 25), None);
                for i in 0..rows.len() {
                    let mut v = rows.clone();
                    v[i].mapped.set_ip("198.18.2.3".parse().unwrap());
                    bad(&v);
                    let mut v = rows.clone();
                    v[i].mapped = addr(v[i].mapped.port() + 1);
                    bad(&v);
                }
                let mut changed = rows.clone();
                changed[6].mapped = changed[5].mapped;
                bad(&changed);
                let mut changed = rows.clone();
                changed[3].target = ([192, 0, 2, 77], 3478).into();
                bad(&changed);
                let mut changed = rows.clone();
                changed[2].socket = 99;
                bad(&changed);
            }
        }
        for step in [-33, 0, 33] {
            let (rows, base) = linear(3, step, true);
            assert_eq!(single_track(&rows, base, 200, 25), None);
        }
    }

    #[test]
    fn mixed_never_wraps_or_substitutes_an_interleaved_track() {
        for (step, anchor) in [(10, 65530), (-10, 1030)] {
            let (mut rows, _) = linear(3, step, true);
            let count = rows.len() as i32;
            for (i, row) in rows.iter_mut().enumerate() {
                row.mapped = addr((anchor - (count - i as i32) * step) as u16);
            }
            assert_eq!(single_track(&rows, addr(anchor as u16), 200, 25), None);
        }
        let (rows, base) = observations(1, 2, -3, 3);
        assert!(select(&rows, base, 200, 25).is_some());
        assert_eq!(single_track(&rows, base, 200, 25), None);
    }

    #[test]
    fn both_orders_and_directions_use_one_landing_inside_the_original_window() {
        for phase in 0..2 {
            for a in [-8, -4, -3, -2, -1, 1, 2, 3, 4, 5, 8] {
                for b in [-7, -3, -1, 1, 2, 4, 8] {
                    let (mut v, me) = observations(phase, a, b, 3);
                    let answer = select(&v, me, 100, 25).unwrap();
                    let stride = if phase == 0 { a } else { b };
                    assert!(
                        (1..=12).any(|i| i32::from(me.port()) + stride * i == i32::from(answer))
                    );
                    if stride == 2 {
                        assert_eq!(answer, me.port() + 20);
                    }
                    v.reverse();
                    assert_eq!(select(&v, me, 100, 25), Some(answer));
                }
            }
        }
    }
    #[test]
    fn ambiguous_or_incomplete_observations_abstain() {
        let (v, me) = observations(0, 2, -3, 3);
        assert_eq!(select(&v, me, 5010, 25), None);
        assert_eq!(select(&v[..v.len() - 1], me, 100, 25), None);
        assert_eq!(select(&v, addr(me.port() + 1), 100, 25), None);
        assert_eq!(select(&v, addr(me.port() - 2), 100, 25), None);
        for i in 0..v.len() {
            let mut changed = v.clone();
            changed[i].mapped.set_ip("198.18.3.2".parse().unwrap());
            assert_eq!(select(&changed, me, 100, 25), None);
        }
        let mut changed = v.clone();
        changed[12].mapped = addr(29_486);
        assert_eq!(select(&changed, me, 100, 25), None);
        let mut shifted = v.clone();
        for x in &mut shifted[12..] {
            x.mapped = addr(x.mapped.port() + 2);
        }
        assert_eq!(select(&shifted, me, 100, 25), None);
        let (mut by_target, base) = observations(0, 2, -3, 2);
        assert_eq!(select(&by_target, base, 100, 25), None);
        for pair in by_target.chunks_exact_mut(4) {
            pair[2].target = pair[1].target;
            pair[3].target = pair[0].target;
        }
        assert_eq!(select(&by_target, base, 100, 25), Some(base.port() + 20));
    }
    #[test]
    fn regular_offset_is_directional_and_never_wraps() {
        assert_eq!(regular(addr(30_000), true), Some(30_024));
        assert_eq!(regular(addr(30_000), false), Some(29_976));
        assert_eq!(regular(addr(65512), true), None);
        assert_eq!(regular(addr(1047), false), None);
    }
    #[test]
    fn two_crossed_reflectors_are_not_two_target_specific_pools() {
        for phase in 0..2 {
            let (mut v, base) = observations(phase, 3, -2, 2);
            let mut pools = v.clone();
            for i in 0..BATCHES {
                if i % 2 == 1 {
                    let k = i * 2;
                    let swapped = [v[k + 1].target, v[k].target];
                    for j in 0..2 {
                        v[k + j].target = swapped[j];
                        pools[k + j].target = swapped[j];
                    }
                    // A fixed pool per target switches positions with the
                    // target, unlike a true alternating allocation.
                    let tmp = pools[k].mapped;
                    pools[k].mapped = pools[k + 1].mapped;
                    pools[k + 1].mapped = tmp;
                }
            }
            assert!(select(&v, base, 200, 25).is_some());
            assert!(select(&pools, base, 200, 25).is_none());
        }
    }
}
