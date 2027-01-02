use super::*;
fn frame(moving: bool) -> Frame {
    let mut f = Frame {
        start: 1000,
        end: 2800,
        data: Vec::new(),
    };
    for i in 0..3 {
        for j in 0..8 {
            let batch = [0, 0, 0, 1, 1, 2, 2, 2][j];
            let v = if moving && i == 0 { batch * 28 } else { 0 };
            let ip = Ipv4Addr::new(198, 18, 1, if i < 2 { 2 } else { 3 });
            f.data.push(Sample {
                batch,
                slot: j,
                local: 40000 + j as u16,
                target: ([192, 0, 2, i + 1], 3478).into(),
                ip,
                port: 16384 + u16::from(i) * 1024 + (j + v) as u16,
                sent: f.start + batch as u64 * 600,
            });
        }
    }
    f
}
#[test]
fn supplementary_cell_keeps_one_existing_full_slot() {
    let mut f = frame(false);
    let first = f.baseline();
    let a = f.data[0].ip;
    assert_eq!(scale(&f, a, None), Some(64));
    let next = select(&f, &[], &first).unwrap();
    assert_eq!(next.replacement.ip, a);
    assert_eq!(next.replacement.ip, first[next.index].ip);
    assert_eq!(next.lower(), 16384 + 8 + 16);
    assert_eq!(next.drift, 0);
    let old = f.clone();
    f.data.retain(|r| r.target != old.data[8].target);
    assert!(scale(&f, a, None).is_none());
    assert_eq!(scale(&f, a, Some(64)), Some(64));
    f.start = old.end + 500;
    f.end = f.start + 1800;
    for row in &mut f.data {
        row.sent += 2300;
    }
    assert!(!scopes(&f, std::slice::from_ref(&old)).contains_key(&a));
    let mut old = old;
    let removed = old.data[8].target;
    old.data.retain(|r| r.target != removed);
    for s in &mut old.data {
        if s.ip == a && s.slot >= 4 {
            s.port += 1024;
        }
    }
    assert_eq!(scopes(&f, std::slice::from_ref(&old)).get(&a), Some(&64));
    f.end += 16000;
    assert!(!scopes(&f, &[old]).contains_key(&a));
}

#[test]
fn reserve_rejects_invalid_samples_and_partial_windows() {
    let original = frame(false);
    let first = original.baseline();
    let mut short = first.clone();
    for w in &mut short {
        w.count = 8;
    }
    assert!(select(&original, &[], &short).is_none());
    for change in 0..11 {
        let mut f = original.clone();
        match change {
            0 => f.data[0].local = f.data[0].port,
            1 => f.data[3].batch = 7,
            2 => f.data[1].slot = f.data[0].slot,
            3 => f.data[4].sent = f.start - 1,
            4 => f.end = f.start - 1,
            5 => f.data[1].port = 30,
            6 => f.data[2].target.set_port(0),
            7 => f.data.truncate(16),
            8 => f.data[0].ip = Ipv4Addr::new(198, 18, 1, 4),
            9 => f.data[0].local = f.data[1].local,
            _ => f.data.push(f.data[0]),
        }
        assert!(select(&f, &[], &first).is_none(), "{change}");
    }
    assert!(select(&original, &[original.clone()], &first).is_none());
}

#[test]
fn motion_requires_a_track_and_excludes_conflicting_history() {
    let mut f = frame(true);
    let first = f.baseline();
    let target = f.data[0].ip;
    let pick = select(&f, &[], &first).unwrap();
    assert_eq!(pick.replacement.ip, target);
    assert_eq!(pick.drift, 28);
    let center = 16384 + 63 + 28;
    assert!((pick.lower()..=pick.lower() + 15).contains(&center));
    let prev = pick.replacement;
    f.data.reverse();
    assert_eq!(select(&f, &[], &first).unwrap().replacement, prev);
    let t = f.data.last().unwrap().target;
    f.data.last_mut().unwrap().ip = [198, 18, 0, 99].into();
    assert!(moving(&f, &[], &first).is_none());
    f.data.retain(|r| r.target != t);
    assert!(moving(&f, &[], &first).is_none());
}
#[test]
fn only_fresh_relative_progress_breaks_ties_and_never_crosses_a_window() {
    for lane in 0..2 {
        let mut f = frame(false);
        let seeds = [0, 8].map(|i| {
            (
                f.data[i].target,
                SocketAddr::from((f.data[i].ip, f.data[i].port)),
            )
        });
        for p in &mut f.data {
            p.port += 1;
        }
        let base = f.data[lane * 8].port;
        for p in &mut f.data[lane * 8..lane * 8 + 8] {
            p.port += 2;
        }
        let mut w = f.baseline();
        let prev = select(&f, &[], &w).unwrap();
        let h = cold(&f, &seeds, &w).unwrap();
        let mut conflict = seeds[0];
        conflict.1.set_port(conflict.1.port() + 1);
        for bad in [&seeds[..1], &[seeds[0], seeds[1], conflict][..]] {
            assert_eq!(cold(&f, bad, &w).unwrap().replacement, prev.replacement);
        }
        assert_eq!(
            cold(&f, &[seeds[0], seeds[1], seeds[1]], &w)
                .unwrap()
                .replacement,
            h.replacement
        );
        let equal = [0, 8].map(|i| {
            (
                f.data[i].target,
                SocketAddr::from((f.data[i].ip, f.data[i].port - 1)),
            )
        });
        assert_eq!(cold(&f, &equal, &w).unwrap().replacement, prev.replacement);
        let start = base + 2 + 8 + WIDTH;
        assert_eq!(h.lower(), start + 2);
        for offset in 0..=17 {
            let burst = start + offset;
            assert!((burst..burst + 8).any(|p| (h.lower()..h.lower() + 16).contains(&p)));
        }
        assert_eq!(h.lower() / 64, (h.lower() + 15) / 64);
        w.push(PortWindow {
            ip: h.replacement.ip,
            base: start + 16,
            count: 16,
            incremental: true,
        });
        assert_eq!(cold(&f, &seeds, &w).unwrap().lower(), start + 1);
        f.data.reverse();
        assert_eq!(cold(&f, &seeds, &w).unwrap().lower(), start + 1);
    }
}

#[test]
fn gap_requires_history_agreement_bounds_and_uncovered_space() {
    let ip = frame(false).data[0].ip;
    let mut w = [10000, 10032].map(|base| PortWindow {
        base,
        ip,
        count: 16,
        incremental: true,
    });
    let v = Estimate {
        age: 600,
        batches: 3,
        history: 2,
        difference: 6,
        displacement: 38,
        edge: 10000,
    };
    assert_eq!(motion_slot(v, 5, &w, ip), Some((10017, true)));
    assert_eq!(motion_slot(v, 3, &w, ip), None);
    for weak in [
        Estimate { history: 1, ..v },
        Estimate { batches: 2, ..v },
        Estimate {
            difference: 29,
            ..v
        },
    ] {
        assert_eq!(motion_slot(weak, 5, &w, ip), None);
    }
    assert!(motion_slot(v, 5, &w[1..], ip).is_none());
    w[1].base -= 5;
    assert!(motion_slot(v, 5, &w, ip).is_none());
    w[1].base = 10034;
    assert!(motion_slot(v, 5, &w, ip).is_none());
}

#[test]
fn preserve_previous_choice_unless_both_sources_agree() {
    let ip = frame(false).data[0].ip;
    let old = || Proposal {
        estimate: Estimate {
            age: 1650,
            batches: 1,
            history: 3,
            difference: 0,
            displacement: 45,
            edge: 10000,
        },
        observations: 1,
        first_only: true,
        bridge: false,
        hint: hint(0, ip, 10038, 45),
    };
    let new = || Proposal {
        estimate: Estimate {
            age: 800,
            batches: 2,
            history: 2,
            difference: 5,
            displacement: 35,
            edge: 15000,
        },
        observations: 3,
        first_only: false,
        bridge: false,
        hint: hint(0, ip, 15028, 35),
    };
    assert_eq!(prefer(&[old(), new()], true).unwrap().lower(), 15028);
    assert_eq!(prefer(&[new(), old()], true).unwrap().lower(), 15028);
    assert_eq!(prefer(&[new(), old()], false).unwrap().lower(), 10038);
    let mut near = old();
    near.estimate.age = 1599;
    assert_eq!(prefer(&[near, new()], true).unwrap().lower(), 10038);
    let mut border = old();
    border.estimate.age = 1600;
    assert_eq!(prefer(&[border, new()], true).unwrap().lower(), 15028);
    for i in 0..6 {
        let (mut a, mut b) = (old(), new());
        match i {
            0 => a.first_only = false,
            1 => b.observations = 2,
            2 => b.estimate.batches = 1,
            3 => b.estimate.history = 1,
            4 => b.estimate.difference = 6,
            _ => b.estimate.age += 1,
        }
        assert_eq!(prefer(&[a, b], true).unwrap().lower(), 10038);
    }
    assert!(prefer(&[], true).is_none());
}

fn unordered_pool() -> (Frame, Frame, Vec<PortWindow>) {
    let old = frame(false);
    let mut now = old.clone();
    now.start += 4200;
    now.end += 4200;
    for r in &mut now.data {
        r.sent += 4200;
        if r.ip == old.data[0].ip && r.target == old.data[0].target {
            r.port = 30000 + [1, 30, 54, 11, 48, 3, 25, 58][r.slot];
        }
    }
    let w = now.baseline();
    (now, old, w)
}

#[test]
fn interior_stays_inside_current_non_aligned_span_and_uses_one_existing_slot() {
    let (mut f, p, w) = unordered_pool();
    let prior = std::slice::from_ref(&p);
    let q = interior(&f, prior, &w).unwrap();
    assert_eq!(q.replacement.ip, f.data[0].ip);
    assert_eq!(q.replacement.ip, w[q.index].ip);
    assert_eq!(q.replacement.count, w[q.index].count);
    assert!(q.lower() >= 30001 && q.lower() + 15 <= 30058);
    assert!((q.lower()..q.lower() + 16).all(|n| !occupied(&w, q.replacement.ip, n)));
    f.data.reverse();
    assert_eq!(interior(&f, prior, &w).unwrap().replacement, q.replacement);
    assert!(interior(&f, &[], &w).is_none());
}

#[test]
fn interior_abstains_on_missing_stale_split_or_sparse_evidence() {
    for change in 0..10 {
        let (mut f, mut p, mut w) = unordered_pool();
        let target = f.data[0].target;
        match change {
            0 => f.end += 20000,
            1 => p.data[0].ip = [198, 18, 1, 4].into(),
            2 => p.data.retain(|r| r.target != target || r.slot == 0),
            3 => f.data.retain(|r| r.target != target || r.slot != 0),
            4 => f.data[0].port = f.data[1].port,
            5 => f.data[2].port += 256,
            6 => {
                for r in &mut f.data[..8] {
                    r.port = 30000 + [0, 1, 80, 2, 81, 82, 3, 83][r.slot];
                }
            }
            7 => {
                for r in &mut f.data[..8] {
                    r.port = 30000 + 5 * r.slot as u16;
                }
            }
            8 => {
                for slot in &mut w {
                    slot.count = 8;
                }
            }
            _ => p.data[0].sent = p.end + 1,
        }
        assert!(interior(&f, &[p], &w).is_none(), "{change}");
    }
}

#[test]
fn no_wrap_or_invalid_reserve_on_extreme_edges() {
    for value in [1024, 1056, 40700, 65400, 65472] {
        let mut f = frame(true);
        for e in &mut f.data[0..8] {
            e.port = e.port - 16384 + value;
        }
        let w = f.baseline();
        if let Some(h) = select(&f, &[], &w) {
            assert_eq!(w[h.index].ip, h.replacement.ip);
            assert_eq!(w[h.index].count, 16);
            assert!((1024..=65520).contains(&h.lower()));
        }
    }
}
