//! Laboratory only. Compare two binding schedules without changing an RPC.
//! The first RPC records two *measured* endpoints but does not start a dial.
//! The second RPC completes the evidence. No third exchange is permitted.
use super::*;
use crate::connectivity::hole_punch::diagnostics::PunchPolicy;

pub(crate) struct Pair {
    round: Round,
    first: Sample,
    first_at: Instant,
    second: Sample,
}

pub(crate) fn front_loaded(round: &mut Round) -> bool {
    round.mode.front_loaded()
}

pub(crate) fn measure(
    mut round: Round,
    bound: u16,
    local: SocketAddr,
    remote: SocketAddr,
) -> anyhow::Result<Option<Pair>> {
    let sample = Sample {
        bound,
        local,
        remote,
    };
    let protocol = round.session.protocol.name();
    anyhow::ensure!(
        sample.isolated() && round.mode.front_loaded(),
        "invalid paired observation"
    );
    tracing::info!(
        "CDE_E stage=measure protocol={} role={} peer={} index={} bound={} local={} remote={}",
        protocol,
        round.role.name(),
        round.peer,
        round.number,
        bound,
        local,
        remote
    );
    if round.number == 1 {
        // This is a completed measurement only, never a synthetic timeout.
        let mut state = round.session.state.lock().unwrap();
        state.previous = Some((sample, round.reserved));
        state.budget.finish(true);
        round.finished = true;
        return Ok(None);
    }
    let (first, first_at) = round.previous.take().context("no paired observation")?;
    Ok(Some(Pair {
        round,
        first,
        first_at,
        second: sample,
    }))
}

impl Pair {
    async fn select(&mut self, retry: bool, stun: &dyn StunInfoProvider) -> anyhow::Result<()> {
        let r = &mut self.round;
        let t = r.session.protocol;
        anyhow::ensure!(
            r.session.peers.paired(r.peer, t, r.role).await?,
            "pair no longer eligible"
        );
        let info = stun.get_stun_info();
        let current = if retry { self.second } else { self.first };
        anyhow::ensure!(
            is_symmetric_tcp_nat(info.tcp_nat_type())
                && info.public_ip.contains(&current.local.ip().to_string()),
            "local observation changed"
        );
        let age = if retry {
            r.reserved.elapsed()
        } else {
            self.first_at.elapsed()
        };
        // The first decision includes both STUN calls and both RPCs. Later
        // checks cannot extend that five-second freshness window retroactively.
        let gap = if retry {
            r.reserved.duration_since(self.first_at)
        } else {
            age
        };
        let (target, why) = trial::paired_target(
            r.mode,
            r.role == Role::Initiator,
            self.first,
            self.second,
            gap,
            retry.then_some(age),
        )
        .context("inconsistent, expired or unsupported observations")?;
        r.current = Some((current, if retry { r.reserved } else { self.first_at }));
        r.target = Some(target);
        r.number = if retry { 2 } else { 1 };
        r.progress.store(0, Ordering::Relaxed);
        r.elapsed.store(false, Ordering::Relaxed);
        tracing::info!(
            "CDE_E stage=begin protocol={} role={} peer={} round={} mode={:?}",
            t.name(),
            r.role.name(),
            r.peer,
            r.number,
            r.mode
        );
        tracing::info!(
            "CDE_E stage=plan protocol={} role={} peer={} round={} mode={:?} bound={} local={} remote={} target={} age_ms={} evidence={:?}",
            t.name(),
            r.role.name(),
            r.peer,
            r.number,
            r.mode,
            current.bound,
            current.local,
            current.remote,
            target,
            age.as_millis(),
            why
        );
        Ok(())
    }

    pub(crate) async fn run<H: TcpHolePunchHost>(
        mut self,
        host: Arc<H>,
        sink: Arc<TcpHolePunchTransportSinkFor<H>>,
        context: SocketContext,
        policies: &dyn PunchPolicy,
        stun: &dyn StunInfoProvider,
    ) -> anyhow::Result<()> {
        for retry in [false, true] {
            self.select(retry, stun).await?;
            let r = &self.round;
            let dial = attempt(r, host.clone(), sink.clone(), context.clone());
            let result = guarded_attempt(r, policies, scoped(Some(r), dial)).await;
            if result.is_ok() || retry || !r.empty_timeout() {
                self.round.complete(result.is_ok());
                return result;
            }
            tracing::info!(
                "CDE_E stage=finish protocol={} role={} peer={} round=1 outcome=no_candidate saved=false",
                r.session.protocol.name(),
                r.role.name(),
                r.peer
            );
        }
        unreachable!("second attempt always terminates")
    }
}

async fn attempt<H: TcpHolePunchHost>(
    r: &Round,
    host: Arc<H>,
    sink: Arc<TcpHolePunchTransportSinkFor<H>>,
    context: SocketContext,
) -> anyhow::Result<()> {
    let protocol = r.session.protocol;
    let remote = r.target.context("missing paired target")?;
    let port = r.current.context("missing paired binding")?.0.bound;
    let initiator = r.role == Role::Initiator;
    let result = try_connect_to_remote(
        host.clone(),
        sink.clone(),
        remote,
        port,
        context.clone(),
        protocol,
        if initiator {
            TcpHolePunchAdmission::Server
        } else {
            TcpHolePunchAdmission::Client
        },
        if initiator { 1 } else { 5 },
        Some(r),
    )
    .await;
    if result.is_ok() || !initiator || !r.empty_timeout() {
        return result;
    }
    // A bind or accept error is terminal. A successful OS connection (even
    // without a usable FakeTCP payload) also stops all other hypotheses.
    r.elapsed.store(false, Ordering::Relaxed);
    let listener = host
        .bind_tcp(fallback_listener_options(
            context,
            bind_addr_for_port(port, false),
            protocol.listen_purpose(remote),
        ))
        .await?;
    match crate::foundation::time::timeout(
        Duration::from_secs(10),
        accept_connections(listener, sink, protocol, r.peer, Some(r)),
    )
    .await
    {
        Ok(result) => result,
        Err(error) => {
            r.elapsed.store(true, Ordering::Relaxed);
            Err(error.into())
        }
    }
}
