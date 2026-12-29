use super::{Frame, Selection, WIDTH};
use std::{
    collections::{BTreeMap, BTreeSet},
    net::Ipv4Addr,
};

// Evidence from a recently missing egress is useful only if the current
// successful UDP collector still lists it. No historical address can enlarge
// the existing fallback set. Timestamps are monotonic milliseconds.
#[derive(Debug, Clone, Copy)]
struct Edge {
    ip: Ipv4Addr,
    port: u16,
    sent: u64,
    support: usize,
}
fn edges(f: &Frame) -> Vec<Edge> {
    let mut points = Vec::new();
    for ip in f.exits() {
        let mut rows = f.data.iter().filter(|r| r.ip == ip).collect::<Vec<_>>();
        rows.sort_unstable_by_key(|r| r.port);
        let mut at = 0;
        while at < rows.len() {
            let next = at + rows[at..].partition_point(|r| r.port - rows[at].port <= 512);
            let group = &rows[at..next];
            let last = group.iter().map(|r| r.sent).max().unwrap();
            let port = group
                .iter()
                .filter(|r| last - r.sent <= 5)
                .map(|r| r.port)
                .max()
                .unwrap();
            let support = group.iter().map(|r| r.slot).collect::<BTreeSet<_>>().len();
            points.push(Edge {
                ip,
                port,
                sent: last,
                support,
            });
            at = next;
        }
    }
    points
}

fn median(recent: &[u32]) -> Option<u32> {
    let mut v = recent.iter().rev().take(8).copied().collect::<Vec<_>>();
    if v.is_empty() {
        return None;
    }
    v.sort_unstable();
    Some((v[(v.len() - 1) / 2] + v[v.len() / 2]) / 2)
}

// Associate moving ranges one-to-one, never across IPs. Rates are in
// thousandths of a port per second. Millisecond clocks suffice on both targets.
fn match_edges(before: &[Edge], now: &[Edge]) -> Vec<(usize, u32)> {
    let mut options = Vec::new();
    for (i, a) in before.iter().enumerate() {
        for (j, b) in now.iter().enumerate() {
            let dt = b.sent.saturating_sub(a.sent);
            if a.ip != b.ip || !(1000..=25_000).contains(&dt) || a.port >= b.port {
                continue;
            }
            let gap = u64::from(b.port - a.port);
            if gap * 1000 <= 200 * dt {
                options.push((gap, i, j, dt));
            }
        }
    }
    options.sort_unstable();
    let mut used = BTreeSet::new();
    let mut consumed = BTreeSet::new();
    let mut rates = Vec::new();
    for (gap, i, j, dt) in options {
        if !used.contains(&i) && !consumed.contains(&j) {
            used.insert(i);
            consumed.insert(j);
            rates.push((j, (gap * 1_000_000 / dt) as u32));
        }
    }
    rates
}

#[derive(Clone, Copy, Debug)]
struct Forecast {
    age: u64,
    edge: Edge,
    shared: u32,
    local: u32,
    proxy: u32,
    lane: u32,
    primary: u32,
    steady: bool,
}

impl Forecast {
    fn start(&self, rate: u32, factor: u32, offset: i32) -> Option<u32> {
        // factor is in thousandths, the final division rounds to nearest port.
        let advance =
            (u64::from(rate) * self.age * u64::from(factor) + 500_000_000) / 1_000_000_000;
        let left = i32::from(self.edge.port) + advance as i32 - 7 + offset;
        (1024..=65520).contains(&left).then_some(left as u32)
    }
}

pub(super) fn returning(out: &mut Selection<'_>, history: &[&Frame]) {
    let live = out.frame.exits();
    if out.allowed.iter().all(|ip| live.contains(ip)) || history.is_empty() {
        return;
    }
    let mut last = BTreeMap::<Ipv4Addr, usize>::new();
    let now = out.frame.end;
    let frames = history
        .iter()
        .copied()
        .filter(|f| now.saturating_sub(f.end) <= 40_000)
        .chain(std::iter::once(out.frame))
        .map(edges)
        .collect::<Vec<_>>();
    let mut rates = Vec::new();
    for (i, frame) in frames.iter().enumerate() {
        for ip in frame.iter().map(|p| p.ip).collect::<BTreeSet<_>>() {
            let Some(j) = last.insert(ip, i) else {
                continue;
            };
            let prior = frames[j]
                .iter()
                .copied()
                .filter(|p| p.ip == ip)
                .collect::<Vec<_>>();
            for (k, v) in match_edges(&prior, frame) {
                rates.push((i, k, v));
            }
        }
    }
    let current = frames.last().unwrap();
    let recent = rates
        .iter()
        .filter(|&&(i, k, _)| now.saturating_sub(frames[i][k].sent) <= 20_000)
        .map(|r| r.2)
        .collect::<Vec<_>>();
    let mut forecasts = Vec::new();
    for (&ip, &i) in &last {
        if live.contains(&ip) || !out.allowed.contains(&ip) {
            continue;
        }
        let old = &frames[i];
        let nearby = match_edges(old, current)
            .into_iter()
            .map(|p| p.1)
            .collect::<Vec<_>>();
        let Some(shared) = median(&recent).or_else(|| median(&nearby)) else {
            continue;
        };
        let proxy = median(&nearby).unwrap_or(shared);
        let own = rates
            .iter()
            .filter(|&&(t, k, _)| frames[t][k].ip == ip)
            .map(|r| r.2)
            .collect::<Vec<_>>();
        let local = median(&own).unwrap_or(shared);
        let primary = if own.len() >= 2 { local } else { shared };
        for (k, &edge) in old.iter().enumerate() {
            if edge.ip != ip {
                continue;
            }
            let Some(age) = now.checked_sub(edge.sent) else {
                continue;
            };
            if age > 20_000 {
                continue;
            }
            let measured = rates
                .iter()
                .find(|&&(t, j, _)| t == i && j == k)
                .map(|r| r.2);
            // A lone address/port pair is not a trajectory.
            if edge.support < 2 && measured.is_none() {
                continue;
            }
            let lane = measured.unwrap_or(local);
            forecasts.push(Forecast {
                age,
                edge,
                shared,
                local,
                proxy,
                lane,
                primary,
                steady: own.len() >= 2
                    && own
                        .iter()
                        .rev()
                        .take(3)
                        .all(|&r| r.abs_diff(primary) <= primary / 10),
            });
        }
    }
    if forecasts.is_empty() {
        return;
    }
    forecasts.sort_by_key(|f| {
        (
            f.age,
            std::cmp::Reverse(f.edge.support),
            f.edge.ip,
            f.edge.port,
        )
    });
    out.cap = 7;
    // Preserve the ordinary pooled/egress estimate before trying uncertainty
    // bounds. When a coherent estimate is unavailable the normal fallback runs.
    let before = out.windows.len();
    for f in &forecasts {
        if let Some(start) = f.start(f.primary, 1000, 0) {
            out.push(f.edge.ip, start.max(u32::from(f.edge.port) + 1), WIDTH);
        }
        if out.windows.len() >= before + 2 {
            break;
        }
    }
    if out.windows.len() >= out.cap {
        return;
    }
    // A steady, independently observed lane is more likely to be a little
    // early or late than to jump to an unrelated allocation band.
    if let [f] = forecasts.as_slice()
        && f.steady
        && let Some(start) = f.start(f.primary, 1000, 0)
    {
        for side in [start.saturating_sub(16), start + 16] {
            out.push(f.edge.ip, side, WIDTH);
        }
        return;
    }
    let pooled = forecasts
        .iter()
        .all(|f| f.local == f.lane && f.lane == f.proxy && f.proxy == f.shared);
    let typical = median(&forecasts.iter().map(|f| f.local).collect::<Vec<_>>()).unwrap();
    let proxy = median(&forecasts.iter().map(|f| f.proxy).collect::<Vec<_>>()).unwrap();
    let aligned = 2 * typical.max(proxy) < 3 * typical.min(proxy);
    // Bracket a common slope. When egresses disagree, compare the last
    // independently matched range with the traffic seen on this same clock.
    for index in 0..4 {
        for f in &forecasts {
            let avg = median(&[f.local, f.shared, f.proxy, f.lane]).unwrap();
            let blend = (f.lane + f.proxy) / 2;
            let (rate, mult, offset) = if pooled {
                (avg, [667, 1500, 750, 1250][index], 0)
            } else if aligned {
                [
                    (f.primary, 750, 0),
                    (f.primary, 1250, 0),
                    (f.lane, 1000, 0),
                    (blend, 1000, 0),
                ][index]
            } else {
                let other = forecasts
                    .iter()
                    .find(|o| o.edge.ip == f.edge.ip && o.edge.port != f.edge.port)
                    .map(|v| v.lane)
                    .unwrap_or(f.local);
                if proxy > typical {
                    ([blend, avg, other, f.lane][index], 1000, -8)
                } else {
                    ([other, blend, f.lane, avg][index], 1000, 8)
                }
            };
            if let Some(start) = f.start(rate, mult, offset) {
                out.push(f.edge.ip, start, WIDTH);
            }
            if out.windows.len() >= out.cap {
                return;
            }
        }
    }
}
