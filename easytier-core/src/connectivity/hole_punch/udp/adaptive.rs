//! Supplemental UDP candidates. The ordinary prediction is always the prefix.
//! No IP learned only from history is a destination. A cached port range is
//! evidence for allocation patterns, never authorization to contact an address.
#[cfg(test)]
#[path = "adaptive/tests.rs"]
mod tests;
#[path = "adaptive/trajectory.rs"]
mod trajectory;
#[path = "adaptive/reserve.rs"]
pub(crate) mod reserve;
#[path = "adaptive/campus.rs"]
pub(crate) mod campus;

use super::prediction::{Observation, PortWindow, predict_windows};
use std::collections::{BTreeMap, BTreeSet};
use std::net::{Ipv4Addr, SocketAddr};

pub(super) const ROUNDS: usize = 12;
pub(super) const MAX_AGE_MS: u64 = 90_000;
const WIDTH: u16 = 16;

#[derive(Clone, Copy, Debug, Eq, Ord, PartialEq, PartialOrd)]
pub(super) struct Sample {
    pub batch: usize,
    pub slot: usize,
    pub local: u16,
    pub target: SocketAddr,
    pub ip: Ipv4Addr,
    pub port: u16,
    pub sent: u64,
}

#[derive(Clone, Debug, Default)]
pub(super) struct Frame {
    pub start: u64,
    pub end: u64,
    pub data: Vec<Sample>,
}

impl Frame {
    fn shares_mapping_source(&self, other: &Frame) -> bool {
        self.data.iter().any(|p| {
            other
                .data
                .iter()
                .any(|q| p.target == q.target && p.ip == q.ip)
        })
    }

    pub fn baseline(&self) -> Vec<PortWindow> {
        let obs = self
            .data
            .iter()
            .map(|s| Observation {
                batch: s.batch,
                target: s.target,
                mapped: (s.ip, s.port).into(),
            })
            .collect::<Vec<_>>();
        predict_windows(&obs)
    }

    pub fn exits(&self) -> BTreeSet<Ipv4Addr> {
        self.data.iter().map(|s| s.ip).collect()
    }

    // Requiring distinct sockets *and* destinations rules out a NAT which
    // only preserves the first STUN mapping and then remaps everything.
    pub fn fresh_exits(&self) -> Vec<Ipv4Addr> {
        if self.data.is_empty()
            || self
                .data
                .iter()
                .any(|r| r.local < 1024 || r.local != r.port)
        {
            return Vec::new();
        }
        let mut slots = BTreeMap::<usize, BTreeSet<SocketAddr>>::new();
        let mut ips = BTreeMap::<Ipv4Addr, BTreeSet<usize>>::new();
        for r in &self.data {
            slots.entry(r.slot).or_default().insert(r.target);
            ips.entry(r.ip).or_default().insert(r.slot);
        }
        if slots.values().filter(|t| t.len() >= 2).count() < 4 {
            return Vec::new();
        }
        let mut live = ips
            .into_iter()
            .filter(|(_, seen)| seen.len() >= 2)
            .map(|(ip, seen)| (std::cmp::Reverse(seen.len()), ip))
            .collect::<Vec<_>>();
        live.sort_unstable();
        live.into_iter().take(2).map(|(_, ip)| ip).collect()
    }

    pub fn persistent(&self) -> Vec<(Ipv4Addr, u16)> {
        let mut slots = BTreeMap::<usize, Vec<&Sample>>::new();
        for r in &self.data {
            slots.entry(r.slot).or_default().push(r);
        }
        if slots.len() < 4
            || self.data.iter().filter(|r| r.local == r.port).count() * 5 < self.data.len() * 4
        {
            return vec![];
        }
        let mut candidates = BTreeMap::<_, Vec<_>>::new();
        for (slot, samples) in slots {
            let p = samples[0].local;
            if p < 1024 || !samples.iter().all(|r| r.port == p && r.local == p) {
                continue;
            }
            let mut witnesses = BTreeMap::<_, BTreeSet<_>>::new();
            for r in samples {
                witnesses.entry(r.ip).or_default().insert(r.target);
            }
            for (ip, servers) in witnesses {
                // The first mapping alone can be port-preserving on a symmetric NAT.
                if servers.len() >= 2 {
                    candidates.entry(ip).or_default().push((
                        std::cmp::Reverse(servers.len()),
                        slot,
                        p,
                    ));
                }
            }
        }
        for v in candidates.values_mut() {
            v.sort_unstable();
        }
        let mut result = Vec::new();
        for rank in 0..3 {
            for (&ip, v) in &candidates {
                if let Some((_, _, p)) = v.get(rank) {
                    result.push((ip, *p));
                }
            }
        }
        result.truncate(3);
        result
    }
}

fn range(w: &PortWindow) -> (u16, u16) {
    if w.incremental {
        (w.base + 1, w.base + w.count)
    } else {
        (w.base - w.count, w.base - 1)
    }
}

struct Selection<'a> {
    frame: &'a Frame,
    windows: Vec<PortWindow>,
    cap: usize,
    allowed: &'a [Ipv4Addr],
}

impl Selection<'_> {
    fn push(&mut self, ip: Ipv4Addr, start: u32, len: u16) -> bool {
        if self.windows.len() >= self.cap
            || start < 1024
            || len == 0
            || len > WIDTH
            || start > 65536 - u32::from(len)
            || !(self.frame.data.iter().any(|r| r.ip == ip) || self.allowed.contains(&ip))
        {
            return false;
        }
        let lo = start as u16;
        let hi = lo + (len - 1);
        if self.windows.iter().any(|w| {
            let (l, h) = range(w);
            w.ip == ip && l <= hi && lo <= h
        }) {
            return false;
        }
        self.windows.push(PortWindow {
            ip,
            base: lo - 1,
            count: len,
            incremental: true,
        });
        true
    }
}

// Across a batch, neither send order nor response order is allocation order.
fn tracks(out: &mut Selection<'_>) {
    let f = out.frame;
    let Some(last) = f.data.iter().map(|s| s.sent).max() else {
        return;
    };
    if f.end.saturating_sub(last) < 400 {
        return;
    }
    let mut candidates = Vec::new();
    let mut shoulders = Vec::new();
    for ip in f.exits() {
        let rows = f.data.iter().filter(|r| r.ip == ip).collect::<Vec<_>>();
        let mut highs = rows
            .iter()
            .filter(|r| r.batch == 2)
            .map(|r| r.port)
            .collect::<Vec<_>>();
        highs.sort_unstable_by(|a, b| b.cmp(a));
        let mut selected = None;
        for p in highs {
            if selected.is_some_and(|prev: u16| prev.abs_diff(p) < 512) {
                continue;
            }
            selected = Some(p);
            if rows.iter().any(|r| r.port > p && r.port - p < 512) {
                continue;
            }
            let mut points = [None; 3];
            for r in &rows {
                if r.port <= p && p - r.port < 512 && r.batch < 3 {
                    let old = points[r.batch].unwrap_or((0, 0));
                    points[r.batch] = Some((old.0.max(r.sent), old.1.max(r.port)));
                }
            }
            let points = points.into_iter().flatten().collect::<Vec<_>>();
            if points.len() < 2 || points.windows(2).any(|v| v[1].1 <= v[0].1) {
                continue;
            }
            let dt = points.last().unwrap().0;
            let duration = dt.saturating_sub(points[0].0);
            let horizon = f.end.saturating_sub(dt);
            if duration < 100 || horizon > duration.saturating_add(5) {
                continue;
            }
            let mut estimates = Vec::new();
            for (i, (t, v)) in points.iter().enumerate() {
                for (t2, v2) in &points[i + 1..] {
                    let gap = t2.saturating_sub(*t);
                    if gap >= 100 {
                        estimates.push(f64::from(v2 - v) * horizon as f64 / gap as f64);
                    }
                }
            }
            if estimates.is_empty() {
                continue;
            }
            estimates.sort_by(f64::total_cmp);
            let n = estimates.len();
            let delta = ((estimates[(n - 1) / 2] + estimates[n / 2]) / 2.).round() as u32;
            if !(8..=199).contains(&delta) {
                continue;
            }
            let lo = u32::from(p) + delta - 6;
            let present = out.windows.iter().any(|w| w.ip == ip);
            // Resolve a partially covered band into disjoint, encodable
            // runs. Short completions cost fewer datagrams than a full band.
            if lo > 65520 {
                continue;
            }
            let density = rows
                .iter()
                .filter(|r| r.port <= p && p - r.port < 512)
                .count();
            let support = std::cmp::Reverse((points.len(), density));
            let covered = |x: u32| {
                out.windows
                    .iter()
                    .filter(|w| w.ip == ip)
                    .map(range)
                    .any(|(l, h)| (u32::from(l)..=u32::from(h)).contains(&x))
            };
            let mut x = lo;
            while x < lo + 16 {
                if covered(x) {
                    x += 1;
                    continue;
                }
                let first = x;
                while x < lo + 16 && !covered(x) {
                    x += 1;
                }
                candidates.push((present, (x - first) as u16, support, ip, first));
            }
            shoulders.push((rows.len(), support, ip, lo + 16));
        }
    }
    candidates.sort_unstable();
    for (_, len, _, ip, lo) in candidates {
        out.push(ip, lo, len);
    }
    // Prefer a single extra allowance on the less-observed uplink when
    // multiple independent batches show motion past a standard window.
    shoulders.sort_unstable();
    out.cap = 7.min(out.cap + 1);
    for (_, _, ip, lo) in shoulders {
        if out.push(ip, lo, WIDTH) {
            break;
        }
    }
}

// A recent different destination on this same egress can expose a separate
// allocation lane. Avoid selecting one arbitrarily when there are several.
fn previous_lane(out: &mut Selection<'_>, ip: Ipv4Addr, previous: &[&Frame]) {
    let f = out.frame;
    let current = f.data.iter().map(|r| r.target).collect::<BTreeSet<_>>();
    if current.len() < 2 {
        return;
    }
    for h in previous.iter().rev() {
        if f.end.saturating_sub(h.start) > 8000 {
            break;
        }
        let mut absent = BTreeMap::<_, Vec<_>>::new();
        for r in &h.data {
            if !current.contains(&r.target) {
                absent.entry(r.target).or_default().push(r);
            }
        }
        let mut proposals = BTreeSet::new();
        for rows in absent.values() {
            if rows.len() < 2 || rows.iter().any(|r| r.ip != ip) {
                continue;
            }
            let Some((_, high)) = rows.iter().map(|r| (r.batch, r.port)).max() else {
                continue;
            };
            if f.data.iter().all(|r| high.abs_diff(r.port) >= 32) {
                proposals.insert(u32::from(high) + 1);
            }
        }
        match proposals.len() {
            0 => continue,
            1 => {
                out.push(ip, *proposals.first().unwrap(), WIDTH);
            }
            _ => {}
        }
        break;
    }
}

// A small allocation band must be established from multiple previous
// observations. Infer the edges; never assume an operator-specific pool size.
fn compact(out: &mut Selection<'_>, ip: Ipv4Addr, previous: &[&Frame]) {
    let f = out.frame;
    let mut old = Vec::new();
    for h in previous.iter().rev() {
        if h.data.iter().any(|r| r.ip != ip) {
            break;
        }
        if !h.data.is_empty() {
            old.push(*h)
        }
    }
    if old.len() < 3 {
        return;
    }
    let mut ports = BTreeSet::new();
    let mut servers = BTreeSet::new();
    for h in &old {
        for r in &h.data {
            ports.insert(r.port);
            servers.insert(r.target);
        }
    }
    if ports.len() < 48 || servers.len() < 2 {
        return;
    }
    let mut low = *ports.first().unwrap();
    let mut high = *ports.last().unwrap();
    if !(64..=1024).contains(&(u32::from(high - low) + 1))
        || f.data
            .iter()
            .any(|r| r.port < low.saturating_sub(8) || r.port > high.saturating_add(8))
    {
        return;
    }
    let mut targets = BTreeMap::<_, Vec<_>>::new();
    for r in &f.data {
        low = low.min(r.port);
        high = high.max(r.port);
        targets.entry(r.target).or_default().push(r.port);
    }
    if high - low >= 1024 {
        return;
    }
    let mut frontier = BTreeMap::new();
    let mut wraps = BTreeMap::<SocketAddr, usize>::new();
    for h in old.iter().rev() {
        for batch in 0..3 {
            let mut row = BTreeMap::<_, Vec<_>>::new();
            for r in h.data.iter().filter(|r| r.batch == batch) {
                row.entry(r.target).or_default().push(r.port);
            }
            for (target, mut v) in row {
                v.sort_unstable();
                let p = v[v.len() / 2];
                if let Some(last) = frontier.insert(target, p) {
                    if u32::from(last.saturating_sub(p)) * 100 > 65 * u32::from(high - low) {
                        *wraps.entry(target).or_default() += 1;
                    }
                }
            }
        }
    }
    // At u16::MAX the ordinary forward window is empty. A reset to a
    // guessed lower bound is unsafe: require two earlier wraps for this
    // target and a measured low edge in the same small allocation pool.
    let at_ceiling = high == u16::MAX
        && f.data.iter().any(|r| {
            r.batch == 2 && r.port == high && wraps.get(&r.target).is_some_and(|k| *k >= 2)
        });
    if at_ceiling
        || (!wraps.is_empty()
            && out.windows.iter().any(|w| {
                w.incremental && w.base <= high && u32::from(range(w).1) >= u32::from(high) + 12
            }))
    {
        out.push(ip, u32::from(low), WIDTH);
    }
    // An interleaved band can move past one ordinary window in a batch.
    let mut extensions = Vec::new();
    for w in &out.windows {
        if !w.incremental || u32::from(range(w).1) + 16 > u32::from(high) {
            continue;
        }
        let current = f
            .data
            .iter()
            .filter(|p| p.batch == 2 && p.port <= w.base && w.base - p.port < 32)
            .collect::<Vec<_>>();
        let fanout = current
            .iter()
            .map(|r| r.target)
            .collect::<BTreeSet<_>>()
            .len();
        if fanout >= 2 && current.iter().any(|p| p.port == w.base) {
            extensions.push((std::cmp::Reverse((fanout, current.len())), range(w).1));
        }
    }
    extensions.sort_unstable();
    for (_, p) in extensions {
        if out.push(ip, u32::from(p) + 1, WIDTH) {
            break;
        }
    }
    // Independent narrow lanes only. Avoid targeting recently occupied
    // ports or evicting a working window just to try a quiet interval.
    let mids = targets
        .values_mut()
        .filter_map(|v| {
            v.sort_unstable();
            (v.len() >= 2 && v[v.len() - 1] - v[0] <= 32).then(|| v[v.len() / 2])
        })
        .collect::<Vec<_>>();
    if mids.len() < 2 || mids.iter().max().unwrap() - mids.iter().min().unwrap() < 32 {
        return;
    }
    let size = usize::from(high - low) + 1;
    let mut cumulative = vec![0usize; size + 1];
    for h in old {
        for r in &h.data {
            cumulative[usize::from(r.port - low) + 1] += 1;
        }
    }
    for i in 0..size {
        cumulative[i + 1] += cumulative[i];
    }
    let mut taken = vec![false; size];
    for r in &f.data {
        taken[usize::from(r.port - low)] = true;
    }
    while out.windows.len() < out.cap {
        for w in &out.windows {
            let (l, h) = range(w);
            for p in l.max(low)..=h.min(high) {
                taken[usize::from(p - low)] = true;
            }
        }
        // Circular nearest-neighbour distances in two linear passes.
        let mut distances = vec![size; size];
        let mut dist = size;
        for i in (0..2 * size).chain((0..2 * size).rev()) {
            let j = i % size;
            dist = if taken[j] { 0 } else { dist + 1 };
            distances[j] = distances[j].min(dist);
        }
        let best = (0..=size - 16)
            .filter(|&j| !taken[j..j + 16].contains(&true))
            .min_by_key(|&j| {
                (
                    cumulative[j + 16] - cumulative[j],
                    std::cmp::Reverse(distances[j + 7].min(distances[j + 8])),
                )
            });
        let Some(j) = best else { break };
        if !out.push(ip, u32::from(low) + j as u32, WIDTH) {
            break;
        }
    }
}

// A partial run is directional evidence only across ordered batches. Within
// a batch allocations are unordered; never infer the direction from slot IDs.
fn stride(f: &Frame, ip: Ipv4Addr, target: SocketAddr) -> Option<(i16, u16)> {
    let rows = f
        .data
        .iter()
        .filter(|r| r.ip == ip && r.target == target)
        .collect::<Vec<_>>();
    let n = rows.len();
    if !(6..=8).contains(&n) || rows.iter().map(|p| p.slot).collect::<BTreeSet<_>>().len() != n {
        return None;
    }
    let mut spans = [(u16::MAX, 0u16); 3];
    let mut ports = Vec::with_capacity(n);
    for r in rows {
        let (lo, hi) = spans.get_mut(r.batch)?;
        *lo = (*lo).min(r.port);
        *hi = (*hi).max(r.port);
        ports.push(r.port);
    }
    if spans.iter().any(|&(lo, hi)| lo > hi) {
        return None;
    }
    ports.sort_unstable();
    let unit = ports.windows(2).map(|v| v[1] - v[0]).min()?;
    if !(1..=8).contains(&unit)
        || ports.windows(2).any(|v| (v[1] - v[0]) % unit != 0)
        || (ports[n - 1] - ports[0]) / unit > 7
    {
        return None;
    }
    if spans.windows(2).all(|w| w[0].1 < w[1].0) {
        Some((unit as i16, ports[n - 1]))
    } else if spans.windows(2).all(|w| w[0].0 > w[1].1) {
        Some((-(unit as i16), ports[0]))
    } else {
        None
    }
}

fn partial_descending(out: &mut Selection<'_>) {
    let pairs = out
        .frame
        .data
        .iter()
        .map(|r| (r.ip, r.target))
        .collect::<BTreeSet<_>>();
    out.cap = 7.min(out.windows.len() + 1);
    for (ip, server) in pairs {
        if let Some((step, port)) = stride(out.frame, ip, server)
            && step < 0
        {
            let start = port.saturating_sub(WIDTH).max(1024);
            if out.push(ip, u32::from(start), port.saturating_sub(start)) {
                break;
            }
        }
    }
}

fn sparse(out: &mut Selection<'_>, point: Sample, history: &[&Frame]) {
    // Keep a nearby positive follow-up when prior responses are close,
    // and require matching, independently directional runs for wider steps.
    let mut close = 0;
    let mut strides = BTreeMap::<i16, usize>::new();
    for h in history.iter().rev().take(4) {
        let mut v = h
            .data
            .iter()
            .filter(|r| r.target == point.target && r.ip == point.ip)
            .map(|r| r.port)
            .collect::<Vec<_>>();
        v.sort_unstable();
        close += usize::from(v.windows(2).any(|w| (1..=4).contains(&(w[1] - w[0]))));
        if let Some((step, _)) = stride(h, point.ip, point.target) {
            *strides.entry(step).or_default() += 1;
        }
    }
    let inc = strides.iter().any(|(&step, &hits)| step > 0 && hits >= 2);
    let dec = strides.iter().any(|(&step, &hits)| step < 0 && hits >= 2);
    if close >= 2 || (inc && !dec) {
        out.push(point.ip, u32::from(point.port) + 1, WIDTH);
    }
    if dec && !inc {
        let low = point.port.saturating_sub(WIDTH).max(1024);
        out.push(point.ip, u32::from(low), point.port.saturating_sub(low));
    }
}

pub(super) fn select(
    f: &Frame,
    history: &[Frame],
    bound: Option<u16>,
    allowed: &[Ipv4Addr],
) -> Vec<PortWindow> {
    let windows = f.baseline();
    if windows.len() >= 7 || f.data.is_empty() {
        return windows;
    }
    let mut out = Selection {
        frame: f,
        allowed,
        cap: 7.min(windows.len() + 2),
        windows,
    };
    let persistent = f.persistent();
    let fresh = bound
        .filter(|p| *p >= 1024 && f.data.iter().all(|r| r.local != *p))
        .map(|port| (port, f.fresh_exits()));
    if !persistent.is_empty() || fresh.as_ref().is_some_and(|(_, ips)| !ips.is_empty()) {
        out.cap = 7;
        let fixed = out.windows.len().max(1);
        for (i, p) in persistent {
            out.push(i, u32::from(p), 1);
        }
        if let Some((p, ips)) = fresh {
            for ip in ips {
                out.push(ip, u32::from(p), 1);
            }
        }
        // Preserve the original prediction prefix and first dial. A second
        // independently witnessed exit should have a turn before duplicates
        // of the same preserved path. Only permute already accepted windows.
        let mut next = fixed;
        while next < out.windows.len() {
            let (prefix, rest) = out.windows.split_at_mut(next);
            let Some(i) = rest
                .iter()
                .position(|w| prefix.iter().all(|p| p.ip != w.ip))
            else {
                break;
            };
            rest[..=i].rotate_right(1);
            next += 1;
        }
        return out.windows;
    }
    let mut history = history
        .iter()
        .rev()
        .filter(|h| {
            h.end <= f.start
                && h.start < f.start
                && f.end.saturating_sub(h.start) <= MAX_AGE_MS
                && f.shares_mapping_source(h)
        })
        .take(ROUNDS)
        .collect::<Vec<_>>();
    history.reverse();
    let ips = f.exits();
    if ips.len() > 1 {
        tracks(&mut out);
    } else {
        let ip = *ips.first().unwrap();
        if f.data.len() == 1 && out.windows.is_empty() {
            sparse(&mut out, f.data[0], &history);
        } else {
            compact(&mut out, ip, &history);
            if out.windows.len() < 7 {
                out.cap = 7.min(out.windows.len() + 1);
                previous_lane(&mut out, ip, &history);
            }
        }
    }
    if out.windows.len() < 7 && f.data.len() >= 6 {
        partial_descending(&mut out);
    }
    if out.windows.len() < 7 && !allowed.is_empty() {
        trajectory::returning(&mut out, &history);
    }
    out.windows
}
