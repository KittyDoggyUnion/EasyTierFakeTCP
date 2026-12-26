//! IPv4 window selection adapted from EasyTier/EasyTier#2916 at 953173a,
//! under the project's LGPL-3.0 license. Activation and fallback stay in client.rs.
use std::{
    cmp::Reverse,
    collections::{BTreeMap, BTreeSet},
    net::{Ipv4Addr, SocketAddr},
};

const WINDOW_SIZE: u16 = 16;
const MAX_PORT_GAP: u16 = 32;
const MAX_WINDOWS: usize = 7;
pub(super) const SAMPLE_BATCHES: [usize; 3] = [3, 2, 3];

#[derive(Clone, Copy, Debug)]
pub(super) struct Observation {
    pub batch: usize,
    pub target: SocketAddr,
    pub mapped: SocketAddr,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) struct PortWindow {
    pub ip: Ipv4Addr,
    pub base: u16,
    pub count: u16,
    pub incremental: bool,
}

// A batch is unordered. Only a completed batch preceding another one provides
// ordering evidence. Do not infer direction by sorting ports or matching replies
// to the order in which tasks were created.
fn descending(samples: &[Observation], ip: Ipv4Addr, pool: &[u16]) -> bool {
    if pool.len() < SAMPLE_BATCHES.iter().sum::<usize>() {
        return false;
    }
    let mut per_target = BTreeMap::<SocketAddr, [usize; SAMPLE_BATCHES.len()]>::new();
    let mut bounds = [(u16::MAX, 0); SAMPLE_BATCHES.len()];
    let mut seen = 0;
    for sample in samples {
        let port = sample.mapped.port();
        if sample.mapped.ip() != ip || pool.binary_search(&port).is_err() {
            continue;
        }
        per_target.entry(sample.target).or_default()[sample.batch] += 1;
        let (low, high) = &mut bounds[sample.batch];
        *low = (*low).min(port);
        *high = (*high).max(port);
        seen += 1;
    }
    if seen != pool.len() || per_target.values().any(|counts| *counts != SAMPLE_BATCHES) {
        return false;
    }
    // A sudden jump to a different allocation range can mimic a direction
    // change. Keep the existing forward prediction for uneven spacing.
    let gaps = pool.windows(2).map(|w| w[1] - w[0]);
    let smallest = gaps.clone().min().unwrap_or_default();
    bounds.windows(2).all(|b| b[0].0 > b[1].1) && gaps.max().unwrap_or_default() <= 2 * smallest
}

pub(super) fn predict_windows(samples: &[Observation]) -> Vec<PortWindow> {
    let mut ports_by_ip = BTreeMap::<Ipv4Addr, BTreeSet<u16>>::new();
    for sample in samples {
        if let SocketAddr::V4(v4) = sample.mapped
            && v4.port() >= 1024
        {
            ports_by_ip.entry(*v4.ip()).or_default().insert(v4.port());
        }
    }
    let mut ranked_windows = Vec::new();
    for (ip, ports) in ports_by_ip {
        let ports: Vec<u16> = ports.into_iter().collect();
        let mut pools: Vec<_> = ports
            .chunk_by(|a, b| *b - *a <= MAX_PORT_GAP)
            .filter(|pool| pool.len() >= 2)
            .filter_map(|pool| {
                let high = *pool.last()?;
                let count = WINDOW_SIZE.min(u16::MAX - high);
                if count == 0 {
                    return None;
                }
                let low = pool[0];
                let down = low >= 1024 + count && descending(samples, ip, pool);
                let window = PortWindow {
                    ip,
                    base: if down { low } else { high },
                    count,
                    incremental: !down,
                };
                Some((pool.len(), high, window))
            })
            .collect();
        pools.sort_by_key(|&(size, high, _)| (Reverse(size), high));
        ranked_windows.extend(
            pools
                .into_iter()
                .enumerate()
                .map(|(rank, (_, _, window))| (rank, window)),
        );
    }
    // Give each egress one window before spending more on secondary port pools.
    ranked_windows.sort_by_key(|(rank, window)| (*rank, window.ip));
    ranked_windows
        .into_iter()
        .take(MAX_WINDOWS)
        .map(|(_, window)| window)
        .collect()
}

// A failed round consumed one array of candidate sockets. The two STUN
// bases bracket those allocations, plus a few other mappings. Only try a
// different offset if ONE small stride explains the gap. This is a hint,
// never a change to the NAT classification or permission to start a task.
pub(super) fn retry_port(
    previous: SocketAddr,
    current: SocketAddr,
    increasing: bool,
    slots: u16,
    default_offset: u16,
) -> Option<u16> {
    if !current.is_ipv4()
        || previous.ip() != current.ip()
        || previous.port() < 1024
        || current.port() < 1024
    {
        return None;
    }
    let delta = if increasing {
        current.port().checked_sub(previous.port())?
    } else {
        previous.port().checked_sub(current.port())?
    };
    // Easy symmetric classification has an initial span of at most 15.
    // Allow a few interleaved mappings but reject ambiguous multipliers.
    let mut plausible = (1..=15u16).filter(|&stride| {
        delta.is_multiple_of(stride)
            && (slots..=slots.saturating_add(7)).contains(&(delta / stride))
    });
    let stride = plausible.next()?;
    if plausible.next().is_some() || default_offset.is_multiple_of(stride) {
        return None;
    }
    // Use the last whole stride inside the existing array. This leaves
    // room for intervening allocations before the first candidate. Neither
    // the array size nor the number of destinations changes.
    let offset = slots - slots % stride;
    if increasing {
        current.port().checked_add(offset)
    } else {
        current.port().checked_sub(offset).filter(|&p| p >= 1024)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn forward_windows(
        mappings: impl IntoIterator<Item = SocketAddr>,
    ) -> Vec<(Ipv4Addr, u16, u16)> {
        let observations: Vec<_> = mappings
            .into_iter()
            .map(|mapped| Observation {
                batch: 0,
                target: "192.0.2.1:3478".parse().unwrap(),
                mapped,
            })
            .collect();
        predict_windows(&observations)
            .into_iter()
            .map(|w| {
                assert!(w.incremental);
                (w.ip, w.base, w.count)
            })
            .collect()
    }

    fn observations(host: u8, ports: [u16; 8]) -> Vec<Observation> {
        let batches = SAMPLE_BATCHES
            .into_iter()
            .enumerate()
            .flat_map(|(batch, n)| std::iter::repeat_n(batch, n));
        ports
            .into_iter()
            .zip(batches)
            .map(|(port, batch)| Observation {
                batch,
                target: SocketAddr::from(([192, 0, 2, host], 3478)),
                mapped: SocketAddr::from(([198, 51, 100, host], port)),
            })
            .collect()
    }

    #[test]
    fn three_unordered_batches_select_each_egress_independently() {
        let mut obs = observations(1, [3007, 3009, 3008, 3005, 3006, 3002, 3004, 3003]);
        obs.extend(observations(
            2,
            [3003, 3002, 3004, 3006, 3005, 3009, 3007, 3008],
        ));
        obs.reverse();
        let windows = predict_windows(&obs);
        assert_eq!(windows.len(), 2);
        assert_eq!(
            windows[0],
            PortWindow {
                ip: Ipv4Addr::new(198, 51, 100, 1),
                base: 3002,
                count: 16,
                incremental: false
            }
        );
        assert_eq!(
            windows[1],
            PortWindow {
                ip: Ipv4Addr::new(198, 51, 100, 2),
                base: 3009,
                count: 16,
                incremental: true
            }
        );
    }

    #[test]
    fn incomplete_or_misleading_evidence_preserves_the_prior_forward_window() {
        let linear = observations(1, [3007, 3006, 3005, 3004, 3003, 3002, 3001, 3000]);
        let mut missing = linear.clone();
        missing.remove(4);
        let mut split = linear.clone();
        split[2].target.set_port(3480);
        for obs in [
            missing,
            split,
            observations(1, [3007, 3006, 3005, 3005, 3003, 3002, 3001, 3000]),
            observations(1, [3007, 3006, 3005, 3004, 3003, 2990, 2989, 2988]),
            observations(1, [3007, 3003, 3005, 3004, 3006, 3002, 3001, 3000]),
            observations(1, [1031, 1030, 1029, 1028, 1027, 1026, 1025, 1024]),
        ] {
            let windows = predict_windows(&obs);
            assert_eq!(windows.len(), 1);
            assert!(windows[0].incremental);
            assert_eq!(
                windows[0].base,
                obs.iter().map(|s| s.mapped.port()).max().unwrap()
            );
        }
    }

    #[test]
    fn same_exit_can_contain_independent_forward_and_reverse_pools() {
        let mut obs = observations(1, [3107, 3106, 3105, 3104, 3103, 3102, 3101, 3100]);
        let mut other = observations(1, [4400, 4401, 4402, 4403, 4404, 4405, 4406, 4407]);
        for row in &mut other {
            row.target.set_port(3480);
        }
        obs.extend(other);
        let windows = predict_windows(&obs);
        assert_eq!(windows.len(), 2);
        assert_eq!((windows[0].base, windows[0].incremental), (3100, false));
        assert_eq!((windows[1].base, windows[1].incremental), (4407, true));
    }
    #[test]
    fn separate_egresses_and_require_distinct_nearby_ports() {
        let addr = |ip, port| SocketAddr::from(([192, 0, 2, ip], port));
        let observations = [
            addr(1, 3000),
            addr(2, 3001),
            addr(1, 3000),
            addr(2, 3003),
            addr(1, 65533),
            addr(1, 65534),
            addr(2, 5100),
            addr(2, 5101),
        ];
        let windows = forward_windows(observations);
        assert_eq!(
            windows,
            vec![
                (Ipv4Addr::new(192, 0, 2, 1), 65534, 1),
                (Ipv4Addr::new(192, 0, 2, 2), 3003, 16),
                (Ipv4Addr::new(192, 0, 2, 2), 5101, 16),
            ]
        );
    }

    #[test]
    fn window_limit_keeps_one_window_per_egress_first() {
        let primary = Ipv4Addr::new(192, 0, 2, 1);
        let secondary = Ipv4Addr::new(192, 0, 2, 2);
        let observations = (2000..2800).step_by(100).flat_map(|port| {
            [
                SocketAddr::from((primary, port)),
                SocketAddr::from((primary, port + 1)),
            ]
        });
        let windows = forward_windows(observations.chain([
            SocketAddr::from((secondary, 3000)),
            SocketAddr::from((secondary, 3001)),
        ]));

        assert_eq!(windows.len(), MAX_WINDOWS);
        assert_eq!(windows[0], (primary, 2001, WINDOW_SIZE));
        assert_eq!(windows[1], (secondary, 3001, WINDOW_SIZE));
        assert_eq!(windows[6], (primary, 2501, WINDOW_SIZE));
    }
}
