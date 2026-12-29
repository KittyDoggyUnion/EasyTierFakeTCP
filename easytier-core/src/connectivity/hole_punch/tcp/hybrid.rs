//! Race raw sockets, never two peer admissions.
//! A branch is a borrowed future. Leaving the scope drops every unfinished
//! connect before the single winning socket can reach the handshake.
use super::*;
use crate::connectivity::hole_punch::diagnostics::PunchPolicy;
use std::{future::Future, sync::atomic::AtomicU8};

const STAGGER: Duration = Duration::from_millis(240);
const DIAL: Duration = Duration::from_secs(3);


type Outcome<T> = anyhow::Result<Option<(usize, T)>>;

async fn compete<T, F: Future<Output = Outcome<T>>>(
    mode: Mode,
    extra: [bool; 2],
    progress: &AtomicU8,
    protocol: TcpPunchTransport,
    start: impl Fn(usize) -> F,
) -> Outcome<T> {
    if !extra[0] {
        return start(0).await;
    }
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
            _ = tokio::time::sleep(STAGGER) => {}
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
                None => other.await,
            },
            b = &mut other => match b? {
                Some(hit) => Ok(Some(hit)),
                None => first.await,
            },
        }
    }
    .await?;
    if pair.is_none() && extra[1] {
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

async fn one<H: TcpHolePunchHost>(
    r: &Round,
    host: &H,
    context: &SocketContext,
    stun: &dyn StunInfoProvider,
    slot: usize,
    target: SocketAddr,
    progress: Arc<AtomicU8>,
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
    let pending = host.connect_tcp(options);
    let state = ACTIVE.with(|(expected, _, copy)| (*expected, progress.clone(), copy.clone()));
    let result = crate::foundation::time::timeout(DIAL, ACTIVE.scope(state, pending)).await;
    match result {
        Ok(Ok(socket)) => {
            scope.outcome = "socket";
            r.contacted.store(true, Ordering::Relaxed);
            Ok(Some((slot, socket)))
        }
        Err(_) if empty_dial(protocol, progress.load(Ordering::Relaxed)) => {
            scope.outcome = "silent";
            Ok(None)
        }
        Err(_) => {
            scope.outcome = "driver_timeout";
            r.contacted.store(true, Ordering::Relaxed);
            let progress = progress.load(Ordering::Relaxed);
            tracing::debug!(progress, "enhanced_tcp driver_timeout");
            anyhow::bail!("no capture or OS contact without session")
        }
        Ok(Err(error)) => {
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
    let [second, last] = decision.alternatives(r.mode, sample);
    anyhow::ensure!(
        r.number == 2 || (second.is_none() && last.is_none()),
        "illegal first-round competition"
    );
    let aims = [Some(decision.target), second, last];
    let protocol = r.session.protocol;
    let first = Arc::new(AtomicU8::new(0));
    let winner = compete(
        r.mode,
        [second.is_some(), last.is_some()],
        &first,
        protocol,
        |slot| {
            let state = if slot == 0 {
                first.clone()
            } else {
                Arc::new(AtomicU8::new(0))
            };
            one(
                r,
                host,
                context,
                stun,
                slot,
                aims[slot].expect("only planned lanes"),
                state,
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
    anyhow::ensure!(r.session.peers.paired(r.peer, protocol, r.role).await?, "TCP eligibility changed before admission");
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
    r.complete(admitted);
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
        let result = compete(mode, [true, true], &first, transport, |k| {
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
}
