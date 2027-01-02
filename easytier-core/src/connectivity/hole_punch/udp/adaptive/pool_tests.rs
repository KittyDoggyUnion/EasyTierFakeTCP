#[cfg(test)]
mod tests {
    use super::super::*;

    fn frame(t: u64, rows: &[(u8, u8, u16)]) -> Frame {
        let mut f = Frame {
            start: t,
            end: t + 100,
            data: Vec::new(),
        };
        for &(target, ip, base) in rows {
            for i in 0..8 {
                f.data.push(Sample {
                    batch: i / 3,
                    slot: i,
                    local: 50100 + i as u16,
                    ip: [198, 18, 0, ip].into(),
                    target: ([192, 0, 2, target], 3478).into(),
                    port: base + i as u16,
                    sent: t + (i / 3) as u64 * 12,
                });
            }
        }
        f
    }
    fn w(ip: u8, base: u16) -> PortWindow {
        PortWindow {
            ip: [198, 18, 0, ip].into(),
            base,
            count: 16,
            incremental: true,
        }
    }
    #[test]
    fn scoped_missing_pool_uses_only_current_egress_and_identity() {
        let prior = frame(10, &[(1, 1, 3400), (2, 1, 43000)]);
        let now = frame(1100, &[(1, 1, 3410)]);
        let a = [w(1, 3417)];
        let h = advise(&now, &[prior.clone()], &[], &a, true).unwrap();
        assert_eq!(h.replacement, w(1, 43007));
        assert!(advise(&now, &[], &[], &a, true).is_none());
        assert!(advise(&now, &[prior.clone()], &[], &[w(2, 3417)], true).is_none());
        assert!(
            advise(
                &frame(22000, &[(1, 1, 3450)]),
                &[prior.clone()],
                &[],
                &a,
                true
            )
            .is_none()
        );
        assert!(
            advise(
                &frame(1200, &[(3, 1, 3410)]),
                &[prior.clone()],
                &[],
                &a,
                true
            )
            .is_none()
        );
        assert!(
            advise(
                &now,
                &[frame(10, &[(1, 1, 3400), (2, 2, 43000)])],
                &[],
                &a,
                true
            )
            .is_none()
        );
        assert!(
            advise(
                &now,
                &[frame(10, &[(1, 1, 3400), (2, 1, 43000), (3, 1, 44000)])],
                &[],
                &a,
                true
            )
            .is_none()
        );
        assert!(fragmented(&prior));
        assert!(!fragmented(&now));
    }

    #[test]
    fn first_validated_egress_is_not_a_reusable_old_destination() {
        let old = frame(0, &[(1, 1, 3200), (2, 2, 43000), (3, 1, 5000)]);
        let now = frame(3000, &[(1, 1, 3208), (3, 1, 5008)]);
        let existing = [w(1, 3215), w(2, 43014)];
        assert!(advise(&now, &[old.clone()], &[], &existing, true).is_none());
        let h = advise(&now, &[old.clone()], &[existing[1].ip], &existing, true).unwrap();
        assert_eq!(h.index, 1);
        assert_eq!(h.replacement, w(2, 43007));
        assert!(advise(&now, &[old], &[existing[1].ip], &existing[..1], true).is_none());
    }

    #[test]
    fn reject_wrap_collisions_or_single_batch() {
        for t in [65520, 65527] {
            let h = frame(0, &[(1, 1, 3300), (2, 1, t)]);
            assert!(
                advise(
                    &frame(1200, &[(1, 1, 3310)]),
                    &[h],
                    &[],
                    &[w(1, 3317)],
                    true
                )
                .is_none()
            );
        }
        let mut bad = frame(0, &[(1, 1, 3300), (2, 1, 43000)]);
        bad.data.iter_mut().for_each(|s| s.batch = 0);
        assert!(!fragmented(&bad));
        let mut q = frame(0, &[(1, 1, 3300), (2, 1, 43000)]);
        q.data[8].ip = [198, 18, 0, 2].into();
        assert!(!fragmented(&q));
    }

    #[test]
    fn reserve_has_best_worst_case_coverage_without_claiming_a_ninth_binding() {
        for delta in 0..=22 {
            let overlap = |shift: u64, start: u64| {
                (start + 1..=start + 8)
                    .filter(|x| (shift + 1..=shift + 16).contains(x))
                    .count()
            };
            let score = |s| overlap(s, 0).min(overlap(s, delta));
            let applied = u64::from(reserve_offset(delta));
            assert_eq!(score(applied), (0..=30).map(score).max().unwrap());
            assert!(score(applied) >= 1 && applied <= 7);
        }
        for v in [23, 25, u64::MAX] {
            assert_eq!(reserve_offset(v), 0);
        }
    }

    #[test]
    fn subtract_local_allocations_ignore_repeated_packets_and_noise() {
        let near = frame(5000, &[(1, 1, 3610)]);
        let f = frame(6000, &[(1, 1, 3610)]);
        let old = (0..5)
            .map(|i| {
                frame(
                    i * 1000,
                    &[(1, 1, 3500 + i as u16 * 8), (2, 1, 44000 + i as u16 * 14)],
                )
            })
            .collect::<Vec<_>>();
        let windows = [w(1, 3617)];
        assert_eq!(advise(&near, &old, &[], &windows, true).unwrap().drift, 0);
        let h = advise(&f, &old, &[], &windows, true).unwrap();
        assert!(h.drift > 0 && h.drift <= 12);
        let mut repeat = old.clone();
        for batch in &mut repeat {
            batch.data.extend(batch.data.clone());
        }
        assert_eq!(
            advise(&f, &repeat, &[], &windows, true).unwrap().drift,
            h.drift
        );
        let mut folded = old.clone();
        let last = folded.last_mut().unwrap();
        last.data[9].local = last.data[8].local;
        assert!(advise(&f, &folded, &[], &windows, true).is_none());
        let mut folded = old.clone();
        let last = folded.last_mut().unwrap();
        last.data[9].port = last.data[8].port;
        assert!(advise(&f, &folded, &[], &windows, true).is_none());
        let mut unstable = old;
        for s in &mut unstable[3].data {
            s.port += 30;
        }
        assert_eq!(advise(&f, &unstable, &[], &windows, true).unwrap().drift, 0);
    }
    #[test]
    fn route_revalidation_requires_contiguous_frames_and_a_live_witness() {
        let v: Vec<Ipv4Addr> = (1..=4).map(|j| [198, 18, 0, j].into()).collect();
        assert_eq!(classify(&[v[0]]), Route::Sparse);
        assert_eq!(classify(&[v[0]; 8]), Route::Same);
        assert_eq!(classify(&[v[0], v[0], v[0], v[1]]), Route::Changed);
        assert_eq!(classify(&[v[0], v[0], v[0], v[0], v[1]]), Route::Same);
        assert_eq!(classify(&[v[1], v[0], v[1], v[0]]), Route::Changed);
        for period in 2..=4 {
            let exits = v[..period].repeat(3);
            assert_eq!(
                classify(&exits),
                Route::Rotation {
                    period,
                    next: v[period - 1]
                }
            );
        }
        let samples = (0..6u16)
            .map(|i| {
                frame(
                    1000 * i as u64,
                    &[(1, 1, 3400 + 8 * i), (2, 1 + (i % 2) as u8, 22000 + 8 * i)],
                )
            })
            .collect::<Vec<_>>();
        let now = frame(6000, &[(1, 1, 3448)]);
        let d = [w(1, 3455)];
        let reserve = advise(&now, &samples, &[], &d, true).unwrap();
        assert_eq!(reserve.replacement, w(1, 22039));
        assert_eq!(reserve.drift, 0);
        assert!(advise(&now, &samples[1..], &[], &d, true).is_none());
        let mut reversed = samples.clone();
        reversed.swap(0, 1);
        assert!(advise(&now, &reversed, &[], &d, true).is_none());
        assert!(advise(&frame(5950, &[(1, 1, 3450)]), &samples, &[], &d, true).is_some());
        assert!(advise(&frame(5000, &[(1, 1, 3448)]), &samples, &[], &d, true).is_none());
        let interrupted = frame(15000, &[(1, 1, 3448)]);
        assert!(advise(&interrupted, &samples, &[], &d, true).is_none());
        let mut changed = samples.clone();
        for p in &mut changed[4].data[8..] {
            p.port += 500;
        }
        assert!(advise(&now, &changed, &[], &d, true).is_none());
    }
}
