use super::*;

fn exit(n: u8) -> Ipv4Addr {
    Ipv4Addr::new(198, 51, 100, n)
}
fn sample(slot: usize, start: u64, port: u16, ip: u8, target: u8) -> Sample {
    let batch = match slot {
        0..=2 => 0,
        3..=4 => 1,
        _ => 2,
    };
    Sample {
        batch,
        slot,
        local: 10000 + slot as u16 * 1000,
        target: ([192, 0, 2, target], 3478).into(),
        ip: exit(ip),
        port,
        sent: start + batch as u64 * 300,
    }
}
fn batch(start: u64, base: u16, ip: u8, target: u8) -> Frame {
    let data = (0..8)
        .map(|i| sample(i, start, base + i as u16, ip, target))
        .collect();
    Frame {
        start,
        end: start + 1050,
        data,
    }
}
fn covers(ws: &[PortWindow], ip: Ipv4Addr, port: u16) -> bool {
    ws.iter().any(|w| {
        let (l, h) = range(w);
        w.ip == ip && (l..=h).contains(&port)
    })
}
fn validate(f: &Frame, h: &[Frame], bound: Option<u16>, allowed: &[Ipv4Addr]) {
    let ws = select(f, h, bound, allowed);
    let mut rev = f.clone();
    rev.data.reverse();
    let mut other = h.to_vec();
    for h in &mut other {
        h.data.reverse();
    }
    assert_eq!(ws, select(&rev, &other, bound, allowed));
    assert!(ws.starts_with(&f.baseline()));
    assert!(ws.len() <= 7);
    let ips = f.exits();
    let mut seen = BTreeSet::new();
    for w in ws {
        assert!((1..=16).contains(&w.count));
        assert!(ips.contains(&w.ip) || allowed.contains(&w.ip));
        let (l, r) = range(&w);
        assert!(l >= 1024 && l <= r);
        for port in l..=r {
            assert!(seen.insert((w.ip, port)));
        }
    }
    assert!(seen.len() <= 112);
}

#[test]
fn empty_stale_and_nonoverlapping_history_cannot_add_a_destination() {
    assert!(
        select(
            &Frame::default(),
            &[batch(0, 20000, 1, 1)],
            Some(22222),
            &[exit(1)]
        )
        .is_empty()
    );
    let mut f = batch(60_000, 30000, 1, 1);
    f.data.extend(batch(60_000, 30008, 1, 2).data);
    let mut h = batch(56000, 22000, 1, 1);
    h.data.extend(batch(56000, 33000, 1, 3).data);
    assert!(covers(&select(&f, &[h.clone()], None, &[]), exit(1), 33008));
    h.data.retain(|r| r.target != f.data[0].target);
    assert_eq!(select(&f, &[h.clone()], None, &[]), f.baseline());
    h.data.extend(batch(56000, 23000, 2, 1).data);
    assert_eq!(select(&f, &[h.clone()], None, &[]), f.baseline());
    h.data.extend(batch(56000, 23000, 1, 1).data);
    h.end = 60001;
    assert_eq!(select(&f, &[h], None, &[]), f.baseline());
}
#[test]
fn first_only_preservation_cannot_request_a_fresh_port() {
    let mut f = batch(0, 10000, 1, 1);
    for row in &mut f.data {
        row.port = row.local;
    }
    assert!(f.persistent().is_empty());
    assert!(f.fresh_exits().is_empty());
    let mut other = f.data.clone();
    for r in &mut other {
        r.target = ([192, 0, 2, 2], 3478).into();
        r.port += 40;
    }
    f.data.extend(other);
    assert!(f.persistent().is_empty());
    assert!(!covers(&select(&f, &[], Some(23111), &[]), exit(1), 23111));
}
#[test]
fn confirmed_second_exit_precedes_duplicate_preserved_candidates() {
    let mut f = batch(0, 30000, 2, 1);
    for r in &mut f.data {
        r.port = r.local;
    }
    for t in [2, 3] {
        let mut next = f.data[..8].to_vec();
        for r in &mut next {
            r.target = ([192, 0, 2, t], 3478).into();
            if t == 3 {
                r.ip = exit(1);
            }
        }
        f.data.extend(next);
    }
    let initial = select(&f, &[], None, &[]);
    let ws = select(&f, &[], Some(41000), &[]);
    assert_eq!(initial.len(), 3);
    assert_eq!(ws.len(), 5);
    assert_eq!(ws[0], initial[0]);
    assert_eq!(ws[1].ip, exit(1));
    assert_eq!(range(&ws[1]), (41000, 41000));
    assert!(initial.iter().all(|w| ws.contains(w)));
    assert!(covers(&ws, exit(2), 41000));
    assert!(ws.iter().all(|w| w.count == 1));
    validate(&f, &[], Some(41000), &[]);
}

#[test]
fn cross_target_preservation_does_not_depend_on_slot_order_or_one_destination() {
    let mut f = batch(0, 30000, 1, 1);
    for r in &mut f.data {
        r.port = r.local;
    }
    let mut other = f.data.clone();
    for r in &mut other {
        r.target = ([192, 0, 2, 2], 3478).into();
    }
    f.data.extend(other.clone());
    let ws = select(&f, &[], Some(65535), &[]);
    assert_eq!(ws.len(), 4);
    assert!(covers(&ws, exit(1), 65535));
    assert!(ws.iter().all(|w| w.count == 1));
    for r in &mut f.data[8..] {
        r.ip = exit(2);
    }
    let ws = select(&f, &[], Some(1024), &[]);
    assert_eq!(ws.len(), 2);
    assert!(covers(&ws, exit(1), 1024) && covers(&ws, exit(2), 1024));
    assert!(select(&f, &[], Some(1023), &[]).is_empty());
    assert!(select(&f, &[], Some(10000), &[]).is_empty());
    validate(&f, &[], Some(65535), &[]);
}
#[test]
fn unrelated_disappeared_or_expired_egress_is_never_targeted() {
    let mut a = batch(0, 30000, 1, 1);
    let mut b = batch(3000, 30060, 1, 1);
    a.data.extend(batch(0, 18000, 2, 2).data);
    b.data.extend(batch(3000, 18060, 2, 2).data);
    let h = [a, b];
    let f = batch(6000, 30120, 1, 1);
    for allowed in [vec![], vec![exit(3)]] {
        assert!(
            !select(&f, &h, None, &allowed)
                .iter()
                .any(|w| w.ip == exit(2))
        );
    }
    let extra = select(&f, &h, None, &[exit(2)]);
    assert!(covers(&extra, exit(2), 18136));
    for t in [24000, 100000] {
        let later = batch(t, 31500, 1, 1);
        assert!(
            !select(&later, &h, None, &[exit(2)])
                .iter()
                .any(|w| w.ip == exit(2))
        );
    }
    let replaced = batch(6000, 30120, 1, 3);
    assert!(
        !select(&replaced, &h, None, &[exit(2)])
            .iter()
            .any(|w| w.ip == exit(2))
    );
}
#[test]
fn interleaved_trend_requires_distinct_batches_and_sensible_horizon() {
    let mut f = batch(0, 20000, 1, 1);
    f.data.extend(batch(0, 50000, 2, 2).data);
    for r in &mut f.data {
        r.port += r.batch as u16 * 50;
    }
    let extra = select(&f, &[], None, &[]);
    assert!(extra.len() > f.baseline().len());
    f.end = 1400;
    assert_eq!(select(&f, &[], None, &[]), f.baseline());
    for r in &mut f.data {
        r.batch = 0;
    }
    assert_eq!(select(&f, &[], None, &[]), f.baseline());
}
#[test]
fn sparse_followup_needs_two_prior_close_runs_on_the_same_egress() {
    let mut f = batch(5000, 21000, 1, 1);
    f.data.truncate(1);
    let mut h = vec![batch(0, 17000, 1, 1)];
    assert!(select(&f, &h, None, &[]).is_empty());
    h.push(batch(2000, 20000, 1, 1));
    assert!(covers(&select(&f, &h, None, &[]), exit(1), 21001));
    h[1] = batch(2000, 20000, 1, 3);
    assert!(select(&f, &h, None, &[]).is_empty());
}
#[test]
fn narrow_interleaved_pool_prefers_unused_bands_only_while_stable() {
    let mut h = Vec::new();
    for i in 0..4 {
        let mut f = batch(i * 3000, 30000 + i as u16 * 8, 1, 1);
        f.data
            .extend(batch(i * 3000, 30100 + i as u16 * 8, 1, 2).data);
        h.push(f);
    }
    let mut target = batch(15000, 30025, 1, 1);
    target.data.extend(batch(15000, 30115, 1, 2).data);
    let ws = select(&target, &h, None, &[]);
    assert!(ws.len() > target.baseline().len());
    for w in &ws[target.baseline().len()..] {
        let (lo, hi) = range(w);
        assert!(lo >= 30000 && hi <= 30131);
        assert!(target.data.iter().all(|r| !(lo..=hi).contains(&r.port)));
    }
    target.data[0].port = 51000;
    assert_eq!(select(&target, &h, None, &[]), target.baseline());
}

#[test]
fn deterministic_boundaries_reordering_and_changed_egresses() {
    let mut state = 0x3256b2cf91u64;
    let mut draw = || {
        state ^= state << 13;
        state ^= state >> 7;
        state ^= state << 17;
        state
    };
    let mut h = Vec::new();
    for i in 0..1536u64 {
        let start = i * 2100;
        let mut f = Frame {
            start,
            end: start + 400 + draw() % 1450,
            data: Vec::new(),
        };
        for slot in 0..8 {
            for dst in 1..=3 {
                if draw() % 6 == 0 {
                    continue;
                }
                let ip = 1 + (draw() % 3) as u8;
                let port = match i % 7 {
                    0 => 65535 - (draw() % 120) as u16,
                    1 => 1024 + (draw() % 128) as u16,
                    2 => 10000 + slot as u16 * 1000,
                    3 => 45000 + (draw() % 512) as u16,
                    4 => 22000 + (i % 127) as u16 * 40 + slot as u16,
                    5 => 20000 + slot as u16,
                    _ => 1024 + (draw() % 64512) as u16,
                };
                let mut r = sample(slot, start, port, ip, dst);
                r.sent = r.sent.min(f.end);
                f.data.push(r);
            }
        }
        validate(
            &f,
            &h,
            Some((draw() & 65535) as u16),
            &[exit(1), exit(2), exit(3)],
        );
        if h.len() == 12 {
            h.remove(0);
        }
        h.push(f);
    }
}

#[test]
fn partial_reverse_progress_requires_three_consistent_batches() {
    for step in 1..=8 {
        for missing in 0..8 {
            let mut f = batch(0, 52000, 1, 1);
            for r in &mut f.data {
                r.port = 51000 - r.slot as u16 * step;
            }
            f.data.remove(missing);
            let ws = select(&f, &[], None, &[]);
            assert!(ws.starts_with(&f.baseline()));
            assert!(covers(&ws, exit(1), 51000 - 8 * step));
            f.data.retain(|p| p.batch != 1);
            assert_eq!(select(&f, &[], None, &[]), f.baseline());
        }
    }
}
#[test]
fn unconfirmed_turn_and_inconsistent_cadence_cannot_invent_reverse_motion() {
    let mut f = batch(0, 51000, 1, 1);
    for r in &mut f.data {
        r.port = 51000 - r.slot as u16 * 4;
    }
    f.data.pop();
    f.data[0].port += 1;
    assert_eq!(select(&f, &[], None, &[]), f.baseline());
    f.data[0].port -= 1;
    f.data[3].batch = 2;
    f.data[6].batch = 1;
    assert_eq!(select(&f, &[], None, &[]), f.baseline());
}
#[test]
fn sparse_forward_or_reverse_extends_only_repeated_strides() {
    for d in [-1, 1] {
        let mut frames = Vec::new();
        for t in [0, 3000, 6000] {
            let mut f = batch(t, 19000, 1, 1);
            for r in &mut f.data {
                r.port = (30000 + (r.slot as i32) * 8 * d) as u16;
            }
            frames.push(f);
        }
        let mut f = batch(10000, 22000, 1, 1);
        f.data.truncate(1);
        assert!(covers(
            &select(&f, &frames, None, &[]),
            exit(1),
            (22000 + d * 8) as u16
        ));
    }
}

#[test]
fn ceiling_reuse_requires_measured_wraps_in_a_bounded_pool() {
    let mut h = Vec::new();
    for (i, base) in [65408u16, 65528, 65408, 65528, 65408, 65440]
        .into_iter()
        .enumerate()
    {
        let mut f = batch(3000 * i as u64, base, 1, 1);
        f.data
            .extend(batch(3000 * i as u64, 65460 + i as u16 * 8, 1, 2).data);
        h.push(f);
    }
    let f = batch(21000, 65528, 1, 1);
    assert!(select(&f, &[], None, &[]).is_empty());
    assert!(covers(&select(&f, &h, None, &[]), exit(1), 65408));
    assert!(!covers(&select(&f, &h[2..], None, &[]), exit(1), 65408));
    validate(&f, &h, None, &[]);
}
