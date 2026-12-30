//! Race raw sockets, never two peer admissions.
//! A branch is a borrowed future. Leaving the scope drops every unfinished
//! connect before the single winning socket can reach the handshake.
use super::*;
use crate::connectivity::hole_punch::diagnostics::PunchPolicy;
use std::{future::Future, sync::atomic::AtomicU8};

const STAGGER: Duration = Duration::from_millis(240);
// Only the coordinated, one-sided recovery needs a live second socket
// while the partner reuses an expired slot. The dial timeout is unchanged.
const CROSS_STAGGER: Duration = Duration::from_millis(600);
const DIAL: Duration = Duration::from_secs(3);

type Outcome<T> = anyhow::Result<Option<(usize, T)>>;

async fn compete<T, F: Future<Output = Outcome<T>>>(
    mode: Mode,
    extra: [bool; 2],
    progress: &AtomicU8,
    replace: Option<(&AtomicU8, schedule::Order)>,
    protocol: TcpPunchTransport,
    start: impl Fn(usize) -> F,
) -> Outcome<T> {
    if !extra[0] {
        return start(0).await;
    }
    // Aligned and reversed attempts may need either adjacent pair to overlap.
    // A half-dial offset maximizes the shorter overlap, without extending
    // any socket timeout. Initial and restored BC timings are unchanged.
    let stagger = match replace {
        Some((
            _,
            schedule::Order::Aligned | schedule::Order::Reused | schedule::Order::Reverse,
        )) => DIAL / 2,
        Some(_) => CROSS_STAGGER,
        None => STAGGER,
    };
    let mut last = extra[1];
    let pair = async {
        let first = start(0);
        tokio::pin!(first);
        if mode == Mode::Serial {
            return match first.await? {
                Some(hit) => Ok(Some(hit)),
                None => start(1).await,
            };
        }
        tokio::select! {
            biased;
            a = &mut first => return match a? {
                Some(hit) => Ok(Some(hit)),
                None => start(1).await,
            },
            _ = tokio::time::sleep(stagger) => {}
        }
        // Do not start another connection if the driver has already seen
        // an OS connection or if its receive path has not become ready.
        if !empty_dial(protocol, progress.load(Ordering::Relaxed)) {
            // The receive hook runs inside this exact future. Recheck after
            // each poll, with its waker and original timeout. No second timer,
            // background task, or fallback after OS contact.
            use std::task::Poll;
            let finished = std::future::poll_fn(|cx| match first.as_mut().poll(cx) {
                Poll::Ready(done) => Poll::Ready(Some(done)),
                Poll::Pending if empty_dial(protocol, progress.load(Ordering::Relaxed)) => {
                    Poll::Ready(None)
                }
                Poll::Pending => Poll::Pending,
            })
            .await;
            if let Some(result) = finished {
                let single = result?;
                anyhow::ensure!(single.is_some(), "not ready at the race boundary");
                return Ok(single);
            }
        }
        let other = start(1);
        tokio::pin!(other);
        tokio::select! {
            biased;
            a = &mut first => match a? {
                Some(hit) => Ok(Some(hit)),
                None => {
                    // Slot zero has actually timed out without contact.
                    // Give slot one its normal priority, then fill only the
                    // freed slot. No extra dial on cancellation or contact.
                    let Some((progress, _)) = replace.filter(|_| last) else {
                        return other.await;
                    };
                    tokio::select! {
                        biased;
                        done = &mut other => return done,
                        _ = std::future::ready(()) => {}
                    }
                    if !empty_dial(protocol, progress.load(Ordering::Relaxed)) {
                        return other.await;
                    }
                    last = false;
                    let reserve = start(2);
                    tokio::pin!(reserve);
                    tokio::select! {
                        biased;
                        b = &mut other => match b? {
                            Some(hit) => Ok(Some(hit)),
                            None => reserve.await,
                        },
                        c = &mut reserve => match c? {
                            Some(hit) => Ok(Some(hit)),
                            None => other.await,
                        }
                    }
                }
            },
            b = &mut other => match b? {
                Some(hit) => Ok(Some(hit)),
                None => first.await,
            },
        }
    }
    .await?;
    if pair.is_none() && last {
        start(2).await
    } else {
        Ok(pair)
    }
}

struct Scope<'a> {
    r: &'a Round,
    slot: usize,
    target: SocketAddr,
    progress: &'a AtomicU8,
    outcome: &'static str,
}

impl Drop for Scope<'_> {
    fn drop(&mut self) {
        tracing::debug!(
            "enhanced_tcp stage=lane_end protocol={} role={} round={} slot={} target={} outcome={} progress={}",
            self.r.session.protocol.name(),
            self.r.role.name(),
            self.r.number,
            self.slot,
            self.target,
            self.outcome,
            self.progress.load(Ordering::Relaxed)
        );
    }
}

// The native Windows adapter defaults to TCP address reuse off. On a
// negotiated parallel retry, all dials need the same measured source port.
// Set reuse on slot zero as well: setting it only on replicas is too late.
// Leave non-negotiated clients, listeners and ordinary dials untouched.
#[cfg(target_os = "windows")]
fn windows_parallel_bind(
    mut options: TcpConnectOptions,
    number: u32,
    mode: Mode,
    confirmed: Option<bool>,
    backup: bool,
) -> TcpConnectOptions {
    if number == 2 && mode == Mode::Hybrid && confirmed.is_some() && backup {
        options.bind = options.bind.with_reuse_addr(true);
    }
    options
}

// A crossed pair can require slot 2 on the two-step side while slot 0
// on the other side is still alive. With identical deadlines their windows
// touch only at the boundary. Keep the ordinary 3 s timeout if either
// socket is not ready, already contacted, or the backup has not started.
#[derive(Default)]
struct Backup {
    started: AtomicBool,
    progress: Arc<AtomicU8>,
}

fn may_handoff(order: Option<schedule::Order>, why: trial::Evidence) -> bool {
    matches!(
        order,
        Some(schedule::Order::Cross | schedule::Order::Restore)
    ) && why == trial::Evidence::RemoteMeasured
}

async fn wait_for_dial<F: Future>(
    pending: F,
    protocol: TcpPunchTransport,
    status: &AtomicU8,
    reserve: Option<&Backup>,
) -> (Option<F::Output>, bool) {
    let full = crate::foundation::time::timeout(DIAL, pending);
    tokio::pin!(full);
    if let Some(other) = reserve {
        tokio::select! {
            biased;
            outcome = &mut full => return (outcome.ok(), false),
            _ = tokio::time::sleep(DIAL - CROSS_STAGGER) => {
                if other.started.load(Ordering::Acquire)
                    && empty_dial(protocol, status.load(Ordering::Relaxed))
                    && empty_dial(protocol, other.progress.load(Ordering::Relaxed))
                {
                    return (None, true);
                }
            }
        }
    }
    (full.await.ok(), false)
}

async fn one<H: TcpHolePunchHost>(
    r: &Round,
    host: &H,
    context: &SocketContext,
    stun: &dyn StunInfoProvider,
    slot: usize,
    target: SocketAddr,
    progress: Arc<AtomicU8>,
    reserve: Option<&Backup>,
) -> Outcome<ConnectedTcpSocket<H>> {
    let protocol = r.session.protocol;
    let (sample, start) = r.current.context("missing local binding")?;
    anyhow::ensure!(
        r.session.peers.paired(r.peer, protocol, r.role).await?
            && sample.valid()
            && target.ip() == sample.remote.ip()
            && target.port() >= 1024,
        "paired TCP endpoint changed"
    );
    let info = stun.get_stun_info();
    let age = start.elapsed();
    anyhow::ensure!(
        age <= Duration::from_secs(10)
            && info.public_ip.contains(&sample.local.ip().to_string())
            && is_symmetric_tcp_nat(info.tcp_nat_type())
            && (target == sample.remote
                || (r.classification.is_some() && r.classification == stun.tcp_trial_history())),
        "prediction expired before launching a lane"
    );
    let mut scope = Scope {
        r,
        slot,
        target,
        progress: &progress,
        outcome: "cancelled",
    };
    tracing::debug!(
        "enhanced_tcp stage=lane_begin protocol={} role={} round={} slot={} bound={} target={} age_ms={}",
        protocol.name(),
        r.role.name(),
        r.number,
        slot,
        sample.bound,
        target,
        age.as_millis()
    );
    let bind = bind_addr_for_port(sample.bound, false);
    let options = TcpConnectOptions::hole_punch(target, Some(bind))
        .with_purpose(protocol.connect_purpose())
        .with_bind(
            TcpBindOptions::default()
                .with_context(context.clone().with_ip_version(IpVersion::V4))
                .with_local_addr(Some(bind))
                .with_only_v6(true),
        );
    #[cfg(target_os = "windows")]
    let options = windows_parallel_bind(
        options,
        r.number,
        r.mode,
        r.held,
        r.plan().is_some_and(|plan| plan.targets[1].is_some()),
    );
    let pending = host.connect_tcp(options);
    let state = ACTIVE.with(|(expected, _, copy)| (*expected, progress.clone(), copy.clone()));
    if slot == 1
        && let Some(b) = reserve
    {
        b.started.store(true, Ordering::Release);
    }
    let (result, yielded) = wait_for_dial(
        ACTIVE.scope(state, pending),
        protocol,
        &progress,
        reserve.filter(|_| slot == 0),
    )
    .await;
    match result {
        Some(Ok(socket)) => {
            scope.outcome = "socket";
            r.contacted.store(true, Ordering::Relaxed);
            Ok(Some((slot, socket)))
        }
        None if empty_dial(protocol, progress.load(Ordering::Relaxed)) => {
            if yielded {
                tracing::debug!(round = r.number, slot, "empty_cross_handoff");
            }
            scope.outcome = "silent";
            Ok(None)
        }
        None => {
            scope.outcome = "driver_timeout";
            r.contacted.store(true, Ordering::Relaxed);
            let progress = progress.load(Ordering::Relaxed);
            tracing::debug!(progress, "enhanced_tcp driver_timeout");
            anyhow::bail!("no capture or OS contact without session")
        }
        Some(Err(error)) => {
            scope.outcome = "socket_error";
            r.contacted.store(true, Ordering::Relaxed);
            tracing::debug!(
                "enhanced_tcp stage=socket_error protocol={} role={} peer={} round={} dial={} kind={:?}",
                protocol.name(),
                r.role.name(),
                r.peer,
                r.number,
                slot + 1,
                error
                    .downcast_ref::<std::io::Error>()
                    .map(std::io::Error::kind)
            );
            Err(error)
        }
    }
}

async fn conduct<H: TcpHolePunchHost>(
    r: &Round,
    host: &H,
    sink: &TcpHolePunchTransportSinkFor<H>,
    context: &SocketContext,
    stun: &dyn StunInfoProvider,
) -> anyhow::Result<()> {
    let (sample, decision) = r.exchange.context("no paired decision")?;
    anyhow::ensure!(
        r.mode.combined()
            && r.target == Some(decision.target)
            && r.current.map(|x| x.0) == Some(sample),
        "changed paired decision"
    );
    let plan = r.plan().context("missing paired targets")?;
    let aims = plan.targets;
    let [_, second, last] = aims;
    anyhow::ensure!(
        r.number == 2 || (second.is_none() && last.is_none()),
        "illegal first-round competition"
    );
    let staggered = plan.order.is_some();
    tracing::debug!(round = r.number, order = ?plan.order, remembered = r.miss.is_some(), pass = plan.pass, "sequence_retry");
    tracing::debug!(round = r.number, held = ?r.held, staggered, measured_first = aims[0] == Some(sample.remote), "bc_pair");
    let backup = Backup::default();
    let earlier = may_handoff(plan.order, decision.reason) && last.is_some() && plan.pass > 0;
    let protocol = r.session.protocol;
    let first = Arc::new(AtomicU8::new(0));
    let winner = compete(
        r.mode,
        [second.is_some(), last.is_some()],
        &first,
        plan.order.map(|order| (backup.progress.as_ref(), order)),
        protocol,
        |slot| {
            let state = match slot {
                0 => first.clone(),
                1 => backup.progress.clone(),
                _ => Arc::new(AtomicU8::new(0)),
            };
            one(
                r,
                host,
                context,
                stun,
                slot,
                aims[slot].expect("only planned lanes"),
                state,
                earlier.then_some(&backup),
            )
        },
    )
    .await?;
    let Some((slot, socket)) = winner else {
        r.elapsed.store(true, Ordering::Relaxed);
        anyhow::bail!("all planned targets silent");
    };
    let chosen = aims[slot].context("unplanned winner")?;
    crate::connectivity::hole_punch::diagnostics::observe(|trace| {
        trace.winning_slot = Some(slot as u32);
        trace.stage = "validate_socket".into();
    });
    tracing::debug!(
        "enhanced_tcp stage=winner protocol={} role={} round={} slot={} target={}",
        protocol.name(),
        r.role.name(),
        r.number,
        slot,
        chosen
    );
    r.check_socket(&socket, "connect", Some(chosen))?;
    anyhow::ensure!(
        r.session.peers.paired(r.peer, protocol, r.role).await?,
        "TCP eligibility changed before admission"
    );
    let side = if r.role == Role::Initiator {
        TcpHolePunchAdmission::Server
    } else {
        TcpHolePunchAdmission::Client
    };
    crate::connectivity::hole_punch::diagnostics::stage("admission");
    sink.add_connected_transport(socket, protocol.url(chosen), side)
        .await?;
    Ok(())
}

pub(crate) async fn run<H: TcpHolePunchHost>(
    r: Round,
    host: Arc<H>,
    sink: Arc<TcpHolePunchTransportSinkFor<H>>,
    context: SocketContext,
    policies: &dyn PunchPolicy,
    stun: &dyn StunInfoProvider,
) -> Reason {
    let result = guarded_attempt(
        &r,
        policies,
        scoped(
            Some(&r),
            conduct::<H>(&r, host.as_ref(), sink.as_ref(), &context, stun),
        ),
    )
    .await;
    let retry = r.number == 1 && result.is_err() && r.empty_timeout();
    let admitted = result.is_ok();
    if let Err(error) = result {
        tracing::debug!(?error, "enhanced_tcp combined attempt ended");
    }
    r.complete(admitted, stun);
    if admitted {
        Reason::Admitted
    } else if retry {
        Reason::Retry
    } else {
        Reason::Failed
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::AtomicUsize;
    use tokio::time::{Instant as TestInstant, sleep};

    struct Active<'a>(&'a AtomicUsize);
    impl Drop for Active<'_> {
        fn drop(&mut self) {
            self.0.fetch_sub(1, Ordering::Relaxed);
        }
    }

    async fn simulate(
        mode: Mode,
        replies: [(u64, i8); 3],
        status: u8,
        transport: TcpPunchTransport,
    ) -> (Outcome<usize>, usize, usize, Duration) {
        let active = AtomicUsize::new(0);
        let peak = AtomicUsize::new(0);
        let started = AtomicUsize::new(0);
        let first = AtomicU8::new(status);
        let now = TestInstant::now();
        let result = compete(mode, [true, true], &first, None, transport, |k| {
            let started = &started;
            let active = &active;
            let peak = &peak;
            async move {
                let _guard = Active(active);
                let current = active.fetch_add(1, Ordering::Relaxed) + 1;
                peak.fetch_max(current, Ordering::Relaxed);
                started.fetch_add(1, Ordering::Relaxed);
                if k == 2 {
                    assert_eq!(current, 1);
                }
                sleep(Duration::from_millis(replies[k].0)).await;
                match replies[k].1 {
                    0 => Ok(None),
                    1 => Ok(Some((k, k))),
                    _ => anyhow::bail!("terminal"),
                }
            }
        })
        .await;
        assert_eq!(active.load(Ordering::Relaxed), 0, "a losing future escaped");
        (
            result,
            started.load(Ordering::Relaxed),
            peak.load(Ordering::Relaxed),
            now.elapsed(),
        )
    }

    #[tokio::test(start_paused = true)]
    async fn one_winner_no_late_launch_or_detached_loser() {
        use TcpPunchTransport::Tcp;
        for (times, slot, count, peak) in [
            ([(40, 1), (10, 1), (5, 1)], 0, 1, 1),
            ([(800, 1), (80, 1), (5, 1)], 1, 2, 2),
            ([(500, 1), (900, 1), (5, 1)], 0, 2, 2),
            ([(3000, 0), (2900, 1), (5, 1)], 1, 2, 2),
            ([(3000, 0), (3000, 0), (20, 1)], 2, 3, 2),
        ] {
            let (result, started, high, _) = simulate(Mode::Hybrid, times, 0, Tcp).await;
            assert_eq!(result.unwrap(), Some((slot, slot)));
            assert_eq!((started, high), (count, peak));
        }
    }

    #[tokio::test(start_paused = true)]
    async fn binding_or_driver_error_never_triggers_another_hypothesis() {
        for (times, n) in [
            ([(12, -1), (30, 1), (30, 1)], 1),
            ([(320, -1), (300, 1), (30, 1)], 2),
            ([(3000, 0), (100, -1), (1, 1)], 2),
        ] {
            let (result, total, _, _) =
                simulate(Mode::Hybrid, times, 1, TcpPunchTransport::FakeTcp).await;
            assert!(result.is_err());
            assert_eq!(total, n);
        }
        for progress in [0, 2] {
            let (result, total, _, _) = simulate(
                Mode::Hybrid,
                [(3000, -1), (1, 1), (1, 1)],
                progress,
                TcpPunchTransport::FakeTcp,
            )
            .await;
            assert!(result.is_err());
            assert_eq!(total, 1);
        }
    }

    #[tokio::test(start_paused = true)]
    async fn same_limit_serial_control_and_retry_after_two_empty_lanes() {
        let event = [(3000, 0), (3000, 0), (25, 1)];
        let (a, na, pa, ta) = simulate(Mode::Hybrid, event, 1, TcpPunchTransport::FakeTcp).await;
        let (b, nb, pb, tb) = simulate(Mode::Serial, event, 1, TcpPunchTransport::FakeTcp).await;
        assert_eq!(a.unwrap(), b.unwrap());
        assert_eq!((na, nb, pa, pb), (3, 3, 2, 1));
        assert!(ta < Duration::from_secs(4) && tb >= Duration::from_secs(6));
    }
    #[tokio::test(start_paused = true)]
    async fn cancel_in_flight_drops_both_and_does_not_start_last() {
        let open = AtomicUsize::new(0);
        let calls = AtomicUsize::new(0);
        let progress = AtomicU8::new(0);
        {
            let test = compete::<(), _>(
                Mode::Hybrid,
                [true, true],
                &progress,
                None,
                TcpPunchTransport::Tcp,
                |_| async {
                    open.fetch_add(1, Ordering::Relaxed);
                    calls.fetch_add(1, Ordering::Relaxed);
                    let _guard = Active(&open);
                    std::future::pending().await
                },
            );
            assert!(
                tokio::time::timeout(Duration::from_millis(950), test)
                    .await
                    .is_err()
            );
        }
        assert_eq!(calls.load(Ordering::Relaxed), 2);
        assert_eq!(open.load(Ordering::Relaxed), 0);
    }
    #[tokio::test(start_paused = true)]
    async fn delayed_capture_resumes_only_while_the_socket_is_still_empty() {
        // A stalled driver must neither permanently forfeit the second lane
        // nor start it before the first receive path actually reports ready.
        for (ready_at, connected, expected) in [
            (5, false, 2),
            (1500, false, 2),
            (1500, true, 1),
            (241, false, 2),
            (240, true, 1),
            (2800, false, 2),
        ] {
            let first = AtomicU8::new(0);
            let started = AtomicUsize::new(0);
            let clock = TestInstant::now();
            let race = compete(
                Mode::Hybrid,
                [true, true],
                &first,
                None,
                TcpPunchTransport::FakeTcp,
                |slot| {
                    let state = &first;
                    let count = &started;
                    async move {
                        count.fetch_add(1, Ordering::Relaxed);
                        if slot == 0 {
                            sleep(Duration::from_millis(ready_at)).await;
                            state.store(if connected { 2 } else { 1 }, Ordering::Relaxed);
                            sleep(Duration::from_millis(3000 - ready_at)).await;
                            if connected {
                                anyhow::bail!("terminal after contact")
                            }
                            return Ok(None);
                        }
                        assert_eq!(slot, 1);
                        assert_eq!(state.load(Ordering::Relaxed), 1);
                        assert!(clock.elapsed() >= STAGGER);
                        assert!(clock.elapsed() < DIAL);
                        Ok(Some((slot, slot)))
                    }
                },
            );
            let outcome = race.await;
            assert_eq!(
                started.load(Ordering::Relaxed),
                expected,
                "ready at {ready_at}"
            );
            if connected {
                assert!(outcome.is_err());
            } else {
                assert_eq!(outcome.unwrap(), Some((1, 1)));
            }
        }
    }

    #[tokio::test(start_paused = true)]
    async fn after_silence_keep_the_live_backup_while_replacing_one_slot() {
        for protocol in [TcpPunchTransport::Tcp, TcpPunchTransport::FakeTcp] {
            let empty = u8::from(protocol == TcpPunchTransport::FakeTcp);
            for (winner, delay) in [(0, 50), (1, 400), (1, 2810), (2, 70), (3, 0)] {
                let first = AtomicU8::new(empty);
                let second = AtomicU8::new(empty);
                let active = AtomicUsize::new(0);
                let peak = AtomicUsize::new(0);
                let starts = Mutex::new(Vec::new());
                let now = TestInstant::now();
                let result = compete(
                    Mode::Hybrid,
                    [true, true],
                    &first,
                    Some((&second, schedule::Order::Cross)),
                    protocol,
                    |slot| {
                        let starts = &starts;
                        let active = &active;
                        let peak = &peak;
                        async move {
                            let live = active.fetch_add(1, Ordering::Relaxed) + 1;
                            let _active = Active(active);
                            peak.fetch_max(live, Ordering::Relaxed);
                            starts.lock().unwrap().push((slot, now.elapsed()));
                            if slot == 2 {
                                assert_eq!(live, 2);
                                assert!(
                                    now.elapsed() >= DIAL && now.elapsed() < DIAL + CROSS_STAGGER
                                );
                            }
                            if winner == slot {
                                sleep(Duration::from_millis(delay)).await;
                                Ok(Some((slot, slot)))
                            } else {
                                sleep(DIAL).await;
                                Ok(None)
                            }
                        }
                    },
                )
                .await
                .unwrap();
                assert_eq!(result.map(|(s, _)| s), (winner < 3).then_some(winner));
                assert!(peak.load(Ordering::Relaxed) <= 2);
                assert_eq!(active.load(Ordering::Relaxed), 0);
                let count = if winner == 0 {
                    1
                } else if winner == 1 && delay < 2000 {
                    2
                } else {
                    3
                };
                let starts = starts.into_inner().unwrap();
                assert_eq!(
                    starts.iter().map(|x| x.0).collect::<Vec<_>>(),
                    (0..count).collect::<Vec<_>>()
                );
            }
        }
    }

    #[tokio::test(start_paused = true)]
    async fn no_replacement_if_capture_or_identity_has_not_cleared_the_attempt() {
        for state in [0, 1, 2] {
            let first = AtomicU8::new(1);
            let second = AtomicU8::new(state);
            let starts = AtomicUsize::new(0);
            let result = compete::<(), _>(
                Mode::Hybrid,
                [true, true],
                &first,
                Some((&second, schedule::Order::Cross)),
                TcpPunchTransport::FakeTcp,
                |slot| {
                    let starts = &starts;
                    async move {
                        starts.fetch_add(1, Ordering::Relaxed);
                        match slot {
                            0 => {
                                sleep(DIAL).await;
                                Ok(None)
                            }
                            1 => {
                                sleep(if state == 1 {
                                    DIAL - CROSS_STAGGER
                                } else {
                                    DIAL
                                })
                                .await;
                                anyhow::bail!("terminal contact or capture error")
                            }
                            _ => panic!("replacement after existing contact or driver failure"),
                        }
                    }
                },
            )
            .await;
            assert!(result.is_err());
            assert_eq!(starts.load(Ordering::Relaxed), 2);
        }
    }

    #[tokio::test(start_paused = true)]
    async fn cancelled_replacement_cannot_escape_its_round() {
        let first = AtomicU8::new(0);
        let second = AtomicU8::new(0);
        let starts = AtomicUsize::new(0);
        let active = AtomicUsize::new(0);
        let race = compete::<(), _>(
            Mode::Hybrid,
            [true, true],
            &first,
            Some((&second, schedule::Order::Cross)),
            TcpPunchTransport::Tcp,
            |slot| {
                let active = &active;
                let started = &starts;
                async move {
                    assert!(active.fetch_add(1, Ordering::Relaxed) < 2);
                    let _active = Active(active);
                    started.fetch_add(1, Ordering::Relaxed);
                    if slot == 0 {
                        sleep(DIAL).await;
                    } else {
                        std::future::pending::<()>().await;
                    }
                    Ok(None)
                }
            },
        );
        assert!(
            tokio::time::timeout(DIAL + Duration::from_millis(100), race)
                .await
                .is_err()
        );
        assert_eq!(starts.load(Ordering::Relaxed), 3);
        assert_eq!(active.load(Ordering::Relaxed), 0);
    }

    #[tokio::test(start_paused = true)]
    async fn only_asymmetric_held_pairs_delay_the_second_lane() {
        let first = AtomicU8::new(0);
        let second = AtomicU8::new(0);
        for cross in [false, true] {
            let start = TestInstant::now();
            let winner = compete(
                Mode::Hybrid,
                [true, true],
                &first,
                cross.then_some((&second, schedule::Order::Cross)),
                TcpPunchTransport::Tcp,
                |slot| async move {
                    if slot == 0 {
                        sleep(DIAL).await;
                        return Ok(None);
                    }
                    assert_eq!(slot, 1);
                    let expected = if cross { CROSS_STAGGER } else { STAGGER };
                    assert!(
                        (expected..expected + Duration::from_millis(3)).contains(&start.elapsed())
                    );
                    Ok(Some((slot, ())))
                },
            )
            .await
            .unwrap();
            assert_eq!(winner, Some((1, ())));
        }
    }

    #[cfg(target_os = "windows")]
    #[test]
    fn windows_reuse_is_scoped_to_negotiated_parallel_second_round() {
        for protocol in [TcpPunchTransport::Tcp, TcpPunchTransport::FakeTcp] {
            let local = bind_addr_for_port(41122, false);
            let target = SocketAddr::from(([127, 0, 0, 1], 41888));
            let opt = TcpConnectOptions::hole_punch(target, Some(local))
                .with_purpose(protocol.connect_purpose());
            for number in [1, 2] {
                for mode in [Mode::Hybrid, Mode::Serial] {
                    for marker in [None, Some(false), Some(true)] {
                        for backup in [false, true] {
                            let mut wanted = opt.clone();
                            if (number, mode, backup) == (2, Mode::Hybrid, true) && marker.is_some()
                            {
                                wanted.bind.reuse_addr = Some(true);
                            }
                            assert_eq!(
                                windows_parallel_bind(opt.clone(), number, mode, marker, backup),
                                wanted
                            );
                        }
                    }
                }
            }
        }
    }

    #[cfg(target_os = "windows")]
    #[tokio::test]
    async fn windows_two_live_destinations_and_replacement_share_the_measured_source() {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        use tokio::net::{TcpListener, TcpSocket};
        for protocol in [TcpPunchTransport::Tcp, TcpPunchTransport::FakeTcp] {
            let check = async {
                let mut shared = 0;
                let mut live = Vec::new();
                for slot in 0..3u8 {
                    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
                    let target = listener.local_addr().unwrap();
                    let opt = TcpConnectOptions::hole_punch(
                        target,
                        Some(bind_addr_for_port(shared, false)),
                    )
                    .with_purpose(protocol.connect_purpose());
                    let opt = windows_parallel_bind(opt, 2, Mode::Hybrid, Some(true), true);
                    let sock = TcpSocket::new_v4().unwrap();
                    sock.set_reuseaddr(opt.bind.reuse_addr.unwrap_or(false))
                        .unwrap();
                    sock.bind(opt.bind.local_addr.unwrap()).unwrap();
                    if shared == 0 {
                        shared = sock.local_addr().unwrap().port();
                    }
                    let stream = sock.connect(target).await.unwrap();
                    let (peer, addr) = listener.accept().await.unwrap();
                    assert_eq!(addr.port(), shared);
                    live.push((slot, listener, stream, peer));
                    assert!(live.len() <= 2);
                    for (index, _, tx, rx) in &mut live {
                        tx.write_u8(*index).await.unwrap();
                        assert_eq!(rx.read_u8().await.unwrap(), *index);
                        rx.write_u8(slot).await.unwrap();
                        assert_eq!(tx.read_u8().await.unwrap(), slot);
                    }
                    if slot == 1 {
                        drop(live.remove(0));
                    }
                }
            };
            tokio::time::timeout(Duration::from_secs(5), check)
                .await
                .unwrap();
        }
    }

    #[tokio::test(start_paused = true)]
    async fn bounded_orders_preserve_timeouts_and_concurrency() {
        for protocol in [TcpPunchTransport::Tcp, TcpPunchTransport::FakeTcp] {
            for order in [
                schedule::Order::Cross,
                schedule::Order::Aligned,
                schedule::Order::Restore,
                schedule::Order::Reused,
                schedule::Order::Reverse,
                schedule::Order::FarFirst,
            ] {
                let status = u8::from(protocol == TcpPunchTransport::FakeTcp);
                let first = AtomicU8::new(status);
                let second = AtomicU8::new(status);
                let offset = if matches!(
                    order,
                    schedule::Order::Aligned | schedule::Order::Reused | schedule::Order::Reverse
                ) {
                    DIAL / 2
                } else {
                    CROSS_STAGGER
                };
                let start = TestInstant::now();
                let times = Mutex::new(Vec::new());
                let result = compete::<(), _>(
                    Mode::Hybrid,
                    [true, true],
                    &first,
                    Some((&second, order)),
                    protocol,
                    |slot| {
                        let times = &times;
                        async move {
                            times.lock().unwrap().push((slot, start.elapsed()));
                            sleep(DIAL).await;
                            Ok(None)
                        }
                    },
                )
                .await
                .unwrap();
                assert!(result.is_none());
                let seen = times.into_inner().unwrap();
                assert_eq!(seen.len(), 3);
                for (i, t) in [Duration::ZERO, offset, DIAL].into_iter().enumerate() {
                    assert_eq!(seen[i].0, i);
                    assert!((t..t + Duration::from_millis(4)).contains(&seen[i].1));
                }
                assert!(start.elapsed() < DIAL * 2 + Duration::from_millis(5));
            }
        }
    }

    #[test]
    fn cross_handoff_is_limited_to_the_two_step_side() {
        use schedule::Order::*;
        for value in [
            None,
            Some(Cross),
            Some(Restore),
            Some(Aligned),
            Some(Reverse),
            Some(Reused),
            Some(FarFirst),
        ] {
            assert_eq!(
                may_handoff(value, trial::Evidence::RemoteMeasured),
                matches!(value, Some(Cross | Restore))
            );
            for why in [
                trial::Evidence::RemoteAdvanced,
                trial::Evidence::NoAgreement,
                trial::Evidence::MeasuredFirst,
                trial::Evidence::RetryMeasured,
            ] {
                assert!(!may_handoff(value, why));
            }
        }
    }

    #[tokio::test(start_paused = true)]
    async fn handoff_requires_both_empty_and_never_preempts_contact() {
        for proto in [TcpPunchTransport::Tcp, TcpPunchTransport::FakeTcp] {
            let armed = u8::from(proto == TcpPunchTransport::FakeTcp);
            for (a, b, running, eligible) in [
                (armed, armed, true, true),
                (armed, armed, false, false),
                (armed, 2, true, false),
                (2, armed, true, false),
                (1 - armed, armed, true, false),
                (armed, 1 - armed, true, false),
            ] {
                let first = AtomicU8::new(a);
                let second = Backup::default();
                second.started.store(running, Ordering::Relaxed);
                second.progress.store(b, Ordering::Relaxed);
                let start = TestInstant::now();
                let (value, early) = wait_for_dial(
                    sleep(Duration::from_millis(2800)),
                    proto,
                    &first,
                    Some(&second),
                )
                .await;
                assert_eq!(early, eligible);
                assert_eq!(value.is_none(), eligible);
                let t = if eligible { 2400 } else { 2800 };
                assert!((t..t + 4).contains(&start.elapsed().as_millis()));
            }
            let first = AtomicU8::new(armed);
            let second = Backup::default();
            second.started.store(true, Ordering::Relaxed);
            second.progress.store(armed, Ordering::Relaxed);
            let t = DIAL - CROSS_STAGGER;
            assert_eq!(
                wait_for_dial(
                    async {
                        sleep(t).await;
                        42
                    },
                    proto,
                    &first,
                    Some(&second)
                )
                .await,
                (Some(42), false)
            );
            assert_eq!(
                wait_for_dial(
                    async {
                        sleep(t + Duration::from_millis(50)).await;
                        42
                    },
                    proto,
                    &first,
                    None
                )
                .await,
                (Some(42), false)
            );
            let future = async {
                sleep(Duration::from_secs(1)).await;
                first.store(2, Ordering::Relaxed);
                sleep(Duration::from_millis(1680)).await;
                42
            };
            assert_eq!(
                wait_for_dial(future, proto, &first, Some(&second)).await,
                (Some(42), false)
            );
        }
    }

    #[tokio::test(start_paused = true)]
    async fn real_competition_handoff_frees_a_slot_before_replacing_it() {
        for proto in [TcpPunchTransport::Tcp, TcpPunchTransport::FakeTcp] {
            let armed = u8::from(proto == TcpPunchTransport::FakeTcp);
            let first = AtomicU8::new(armed);
            let next = Backup::default();
            next.progress.store(armed, Ordering::Relaxed);
            let start = TestInstant::now();
            let starts = Mutex::new(Vec::new());
            let active = AtomicUsize::new(0);
            let result = compete(
                Mode::Hybrid,
                [true, true],
                &first,
                Some((&next.progress, schedule::Order::Cross)),
                proto,
                |k| {
                    let first = &first;
                    let next = &next;
                    let active = &active;
                    let starts = &starts;
                    async move {
                        let _guard = Active(active);
                        assert!(active.fetch_add(1, Ordering::Relaxed) < 2);
                        starts
                            .lock()
                            .unwrap()
                            .push((k, start.elapsed().as_millis()));
                        if k == 1 {
                            next.started.store(true, Ordering::Release);
                        }
                        if k == 2 {
                            return Ok(Some((k, 7)));
                        }
                        let observed = if k == 0 { first } else { &next.progress };
                        let (_, early) = wait_for_dial(
                            std::future::pending::<()>(),
                            proto,
                            observed,
                            (k == 0).then_some(next),
                        )
                        .await;
                        assert!(early);
                        Ok(None)
                    }
                },
            )
            .await
            .unwrap();
            assert_eq!(result, Some((2, 7)));
            assert_eq!(active.load(Ordering::Relaxed), 0);
            let marks = starts.into_inner().unwrap();
            assert_eq!(marks.len(), 3);
            for (i, t) in [0, 600, 2400].into_iter().enumerate() {
                assert_eq!(marks[i].0, i);
                assert!((t..t + 4).contains(&marks[i].1));
            }
        }
    }
}
