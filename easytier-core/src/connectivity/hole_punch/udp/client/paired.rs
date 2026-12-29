//! Keep the existing BothEasySym RPC contract. Only the initiator sees its
//! own ordered samples. The reply contains the responder's real base, not a
//! prediction, so a two-sided pool fit is deliberately impossible here.
use super::super::{
    lab::{self, Trial},
    study::{self, Sample},
};
use super::*;

#[derive(Clone, Copy, Debug, Default)]
pub(in super::super) struct Feedback {
    empty: Option<(SocketAddr, SocketAddr, Instant)>,
}

impl Feedback {
    fn permits_retry(&self, local: SocketAddr) -> bool {
        self.empty.is_some_and(|(old, _, when)| {
            old.ip() == local.ip() && when.elapsed() < Duration::from_secs(20)
        })
    }
}

fn baseline(addr: SocketAddr, nat: UdpNatType) -> Option<u16> {
    let port = if nat.get_inc_of_easy_sym() == Some(false) {
        addr.port().checked_sub(DST_PORT_OFFSET)?
    } else {
        addr.port().checked_add(DST_PORT_OFFSET)?
    };
    (port >= 1024).then_some(port)
}

fn choose(
    addr: SocketAddr,
    nat: UdpNatType,
    model: bool,
    guess: Option<study::Pick>,
) -> Option<study::Pick> {
    if model {
        if let Some(direction) = nat.get_inc_of_easy_sym() {
            return study::regular(addr, direction).map(|port| study::Pick {
                port,
                kind: "regular24",
            });
        }
        if let Some(guess) = guess {
            return Some(guess);
        }
    }
    baseline(addr, nat).map(|port| study::Pick {
        port,
        kind: "fixed20",
    })
}

impl<R: UdpHolePunchRuntime, S: UdpHolePunchSignaling + 'static> UdpBothEasySymPunchClient<R, S> {
    async fn observe(&self, start: Instant) -> anyhow::Result<Vec<Sample>> {
        let servers = self.stun.udp_prediction_servers();
        anyhow::ensure!(lab::reflectors(&servers), "not the isolated reflectors");
        let context = self.runtime.socket_context().with_ip_version(IpVersion::V4);
        let mut rows = Vec::new();
        let mut held = Vec::new();
        for batch in 0..8 {
            let socket = self
                .runtime
                .bind_udp(UdpBindOptions::hole_punch_candidate().with_context(context.clone()))
                .await?;
            let replies = sample_udp_mappings(socket.clone(), &servers).await;
            // Keep bindings alive across batches. Do not infer an order inside a batch.
            held.push(socket);
            let at_ms = start.elapsed().as_millis() as u64;
            for (target, mapped) in replies {
                anyhow::ensure!(lab::guest(mapped).is_some(), "unrecognized mapping");
                rows.push(Sample {
                    batch,
                    socket: batch,
                    target,
                    mapped,
                    at_ms,
                });
            }
        }
        Ok(rows)
    }

    pub(in super::super) async fn paired_trial(
        &self,
        params: Trial,
        task: super::super::UdpPunchTaskInfo,
        previous: Feedback,
        sink: &impl super::super::UdpHolePunchTransportSink,
    ) -> UdpHolePunchClientResult<(SymPunchResult, Feedback)> {
        let peer = task.dst_peer_id;
        let start = Instant::now();
        let rows = timeout(PORT_PREDICTION_TIMEOUT, self.observe(start))
            .await
            .map_err(|_| anyhow::anyhow!("sample budget"))??;
        let array = UdpSocketArray::new_with_context(
            UDP_ARRAY_SIZE_FOR_BOTH_EASY_SYM,
            self.runtime.clone(),
            self.runtime.socket_context(),
        );
        array.start().await?;
        let base = self.stun.get_udp_port_mapping(0).await?;
        let id = lab::guest(base).ok_or_else(|| anyhow::anyhow!("invalid guest"))?;
        let IpAddr::V4(public_ip) = base.ip() else {
            return Err(anyhow::anyhow!("expected IPv4").into());
        };
        let can_retry = previous.permits_retry(base);
        let local_guess = study::pick(
            &rows,
            base,
            None,
            start.elapsed().as_millis() as u64,
            UDP_ARRAY_SIZE_FOR_BOTH_EASY_SYM as u16,
            can_retry,
        );
        let ours = choose(base, task.my_nat_type, params.local_model, local_guess)
            .ok_or_else(|| anyhow::anyhow!("no in-range target"))?;
        if !self.runtime.enhanced_punch(peer) {
            return Err(anyhow::anyhow!("disabled").into());
        }
        let tid = rand::random();
        tracing::info!(
            peer,
            tid,
            ?base,
            local_port = ours.port,
            local_kind = ours.kind,
            ?local_guess,
            can_retry,
            samples = rows.len(),
            sample_ms = start.elapsed().as_millis() as u64,
            "CDE_U request"
        );
        for row in rows {
            tracing::debug!(tid, ?row, "CDE_U visible");
        }
        array.add_interest_tid(tid);
        defer! { array.remove_interest_tid(tid); }
        let response = self
            .signaling
            .send_punch_packet_both_easy_sym(
                peer,
                SendPunchPacketBothEasySym {
                    paired_peer: None,
                    transaction_id: tid,
                    public_ip,
                    dst_port_num: u32::from(ours.port),
                    udp_socket_count: UDP_ARRAY_SIZE_FOR_BOTH_EASY_SYM as u32,
                    wait_time_ms: REMOTE_WAIT_TIME_MS as u32,
                },
            )
            .await?;
        if response.is_busy {
            tracing::info!(tid, "CDE_U busy");
            return Ok((SymPunchResult::Pending(None), Feedback::default()));
        }
        let remote = response
            .base_mapped_addr
            .filter(|addr| lab::guest(*addr) == Some(3 - id))
            .ok_or_else(|| anyhow::anyhow!("invalid guest response"))?;
        let same = can_retry
            && previous
                .empty
                .is_some_and(|(_, old, _)| old.ip() == remote.ip());
        let adjacent = study::neighbor(remote, same).map(|port| study::Pick {
            port,
            kind: "single-anchor",
        });
        let guess = previous
            .empty
            .filter(|_| same && params.second_base)
            .and_then(|(_, old, _)| {
                lab::alternate_target(old, remote, UDP_ARRAY_SIZE_FOR_BOTH_EASY_SYM as u16)
            })
            .map(|port| study::Pick {
                port,
                kind: "two-anchors",
            })
            .or(adjacent);
        let theirs = choose(remote, task.dst_nat_type, params.peer_anchor, guess)
            .ok_or_else(|| anyhow::anyhow!("no in-range peer"))?;
        let target = SocketAddr::new(remote.ip(), theirs.port);
        tracing::info!(
            peer,
            tid,
            ?remote,
            ?target,
            remote_kind = theirs.kind,
            same,
            "CDE_U exchange"
        );
        let packet = new_hole_punch_packet(tid, HOLE_PUNCH_PACKET_BODY_LEN).into_bytes();
        let budget = Duration::from_millis(REMOTE_WAIT_TIME_MS + 1000);
        let now = Instant::now();
        let ret = timeout(
            budget,
            confirm_candidates(
                &self.runtime,
                &array,
                &packet,
                tid,
                target,
                || now.elapsed() < budget,
                Priming::KeepAlive,
                PeerAdmission { peer, sink },
            ),
        )
        .await
        .unwrap_or(Ok(SymPunchResult::Pending(None)))?;
        let empty = matches!(ret, SymPunchResult::Pending(None))
            && array.all_receivers_pending()
            && self.runtime.enhanced_punch(peer);
        tracing::info!(
            peer,
            tid,
            empty,
            admitted = matches!(ret, SymPunchResult::Admitted),
            "CDE_U outcome"
        );
        Ok((
            ret,
            Feedback {
                empty: empty.then_some((base, remote, now)),
            },
        ))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::proto::common::NatType;
    #[test]
    fn isolated_trial_never_infers_a_regular_peer_from_the_local_samples() {
        let addr = SocketAddr::from(([198, 18, 1, 2], 40222));
        let peer = SocketAddr::from(([198, 18, 2, 2], 32600));
        let guess = Some(study::Pick {
            port: 40224,
            kind: "synthetic",
        });
        let hard = NatType::Symmetric.into();
        let down = NatType::SymmetricEasyDec.into();
        assert_eq!(choose(addr, hard, false, guess).unwrap().port, 40242);
        assert_eq!(choose(addr, hard, true, guess).unwrap().port, 40224);
        assert_eq!(choose(addr, hard, true, None).unwrap().kind, "fixed20");
        assert_eq!(choose(addr, down, true, guess).unwrap().port, 40198);
        assert!(baseline(SocketAddr::new(addr.ip(), 65530), hard).is_none());
        assert!(baseline(SocketAddr::new(addr.ip(), 1025), down).is_none());
        let failed = Feedback {
            empty: Some((addr, peer, Instant::now())),
        };
        assert!(failed.permits_retry(addr));
        assert!(!failed.permits_retry(peer));
        assert!(!Feedback::default().permits_retry(addr));
    }
}
