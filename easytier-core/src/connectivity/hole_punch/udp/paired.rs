//! Consent and endpoint selection for the two combinations skipped by B2.
//! A route advertisement can schedule a check. It never grants admission.
use std::{
    collections::BTreeSet,
    net::{IpAddr, Ipv4Addr, SocketAddr},
    sync::Arc,
    time::Duration,
};

use super::{
    UdpHolePunchRuntime, UdpNatType, UdpPunchCandidate,
    sequence::{self, Sample},
};
use crate::{
    config::{P2pPolicyFlags, PeerId},
    connectivity::stun::{StunInfoProvider, sample_udp_mappings},
    foundation::time::timeout,
    proto::common::{Flags, NatType, StunInfo},
    socket::{IpVersion, udp::UdpBindOptions},
};
use quanta::Instant;

pub(super) const VERSION: u32 = 1;

pub(crate) fn advertised_version(flags: &Flags) -> Option<u32> {
    (flags.enable_enhanced_udp_punch
        && !flags.disable_udp_hole_punching
        && !flags.disable_sym_hole_punching
        && !flags.disable_p2p)
        .then_some(VERSION)
}

fn usable(ip: Ipv4Addr) -> bool {
    !ip.is_unspecified()
        && !ip.is_loopback()
        && !ip.is_multicast()
        && !ip.is_broadcast()
        && !ip.is_link_local()
}
pub(crate) fn mapped_ipv4(info: &StunInfo) -> Option<Ipv4Addr> {
    let mut ips = info
        .public_ip
        .iter()
        .filter_map(|value| value.parse::<Ipv4Addr>().ok());
    let ip = ips.next()?;
    (usable(ip) && ips.all(|v| v == ip)).then_some(ip)
}

/// Preserve the old unambiguous case. Resolve a mixed transport summary
/// only when the UDP collector can independently prove a single egress.
pub(crate) fn paired_egress(
    info: &StunInfo,
    stun: &(impl StunInfoProvider + ?Sized),
) -> Option<Ipv4Addr> {
    if let Some(ip) = mapped_ipv4(info) {
        return Some(ip);
    }
    let probe = info.udp_probe.as_ref()?;
    if probe.state() != crate::proto::common::nat_probe::State::Success
        || probe.observed_at <= 0
        || probe.observed_at != probe.last_success_at
    {
        return None;
    }
    let ip = stun.unique_udp_egress(probe.observed_at)?;
    let mut found = false;
    let mut different = false;
    for addr in info
        .public_ip
        .iter()
        .filter_map(|s| s.parse::<Ipv4Addr>().ok())
    {
        found |= addr == ip;
        different |= addr != ip;
    }
    (found && different && usable(ip)).then_some(ip)
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub(super) enum Kind {
    // The direction belongs to the one known regular side, whichever role we have.
    Mixed(bool),
    Interleaved,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct Route {
    pub(super) peer: PeerId,
    pub(super) local_ip: Ipv4Addr,
    // RoutePeerInfo carries the NAT type but normally no public address.
    // If an adapter supplies one, it must agree with the scoped RPC.
    remote_ip: Option<Ipv4Addr>,
    pub(super) initiator: bool,
    pub(super) kind: Kind,
}

impl Route {
    pub(super) fn from_candidate(
        me: PeerId,
        mine: UdpNatType,
        local_ip: Option<Ipv4Addr>,
        policy: P2pPolicyFlags,
        other: &UdpPunchCandidate,
    ) -> Option<Self> {
        let f = other.feature_flag.as_ref()?;
        if f.kdu_paired_udp_version != Some(VERSION)
            || f.overlay_owner_peer_id.is_some()
            || f.is_public_server
            || f.disable_p2p
            || policy.disable_p2p
            || policy.disable_sym_hole_punching
            || policy.disable_udp_hole_punching
            || other.has_direct_connection
            || other.paired_ip.is_some_and(|ip| !usable(ip))
            || me == other.peer_id
        {
            return None;
        }
        let theirs: UdpNatType = other.udp_nat_type.into();
        let hard = UdpNatType::HardSymmetric(NatType::Symmetric);
        let (initiator, kind) = if mine == hard && theirs == hard {
            (me < other.peer_id, Kind::Interleaved)
        } else if mine == hard {
            (true, Kind::Mixed(theirs.get_inc_of_easy_sym()?))
        } else if theirs == hard {
            (false, Kind::Mixed(mine.get_inc_of_easy_sym()?))
        } else {
            return None;
        };
        Some(Self {
            peer: other.peer_id,
            local_ip: local_ip?,
            remote_ip: other.paired_ip,
            initiator,
            kind,
        })
    }

    fn remote_matches(&self, ip: Ipv4Addr) -> bool {
        usable(ip) && self.remote_ip.is_none_or(|known| ip == known)
    }

    pub(super) fn accepts(&self, ip: Ipv4Addr, port: u32, count: u32, wait: u32) -> bool {
        !self.initiator
            && self.remote_matches(ip)
            && (1024..=65535).contains(&port)
            && count == super::client::UDP_ARRAY_SIZE_FOR_BOTH_EASY_SYM as u32
            && wait == super::client::REMOTE_WAIT_TIME_MS as u32
    }

    pub(super) fn response_target(
        self,
        base: SocketAddr,
        proposed: Option<u32>,
    ) -> Option<SocketAddr> {
        let IpAddr::V4(remote) = base.ip() else {
            return None;
        };
        if !self.initiator || !self.remote_matches(remote) || base.port() < 1024 {
            return None;
        }
        let port = match (self.kind, proposed) {
            (Kind::Mixed(increasing), None) => sequence::regular(base, increasing)?,
            (Kind::Interleaved, Some(p))
                if (1024..=65535).contains(&p) && p != u32::from(base.port()) =>
            {
                u16::try_from(p).ok()?
            }
            _ => return None,
        };
        Some(SocketAddr::new(base.ip(), port))
    }
}

pub(super) enum Measurement {
    Target(SocketAddr, u16),
    Incomplete,
    Stop,
}

// Only a Mixed initiator may use its existing second opportunity after an
// isolated missing reply. Never combine batches from separate attempts.
fn partial_stride(samples: &[Sample], expected: usize, received: usize) -> bool {
    received > 0
        && received + 1 == expected
        && samples.len() >= 3 * expected
        && sequence::progress(samples).is_some_and(|p| p.excess == 0)
}

// Obtain fresh samples using only the node's configured, responsive STUN
// servers. Batches are sequential. No order is inferred within a batch.
pub(super) async fn measured_target<R: UdpHolePunchRuntime>(
    runtime: &Arc<R>,
    stun: &dyn StunInfoProvider,
    route: Route,
    limit: Duration,
) -> anyhow::Result<Measurement> {
    timeout(limit, async {
        let start = Instant::now();
        let mut distinct = BTreeSet::new();
        let mut servers: Vec<_> = stun
            .udp_prediction_servers()
            .into_iter()
            .filter(|s| s.is_ipv4() && s.port() != 0 && distinct.insert(*s))
            .take(3)
            .collect();
        if servers.len() < 2 {
            return Ok(Measurement::Stop);
        }
        let context = runtime.socket_context().with_ip_version(IpVersion::V4);
        let mut samples = Vec::with_capacity(sequence::BATCHES * servers.len());
        let mut bindings = Vec::with_capacity(sequence::BATCHES);
        let mixed = route.initiator && matches!(route.kind, Kind::Mixed(_));
        for batch in 0..sequence::BATCHES {
            if !runtime.paired_allowed(route.peer) {
                return Ok(Measurement::Stop);
            }
            let socket = runtime
                .bind_udp(UdpBindOptions::hole_punch_candidate().with_context(context.clone()))
                .await?;
            // With exactly two reflectors, a fixed order can pin each
            // responder to a different lane. Cross their order every batch
            // to distinguish an alternating NAT from per-destination pools.
            if servers.len() == 2 && batch != 0 {
                servers.swap(0, 1);
            } else if mixed && batch >= 3 && sequence::motion(&samples).is_some() {
                // A truly alternating pair has both lanes in each batch,
                // so it keeps the original order. For a single moving lane,
                // rotate the targets to expose destination-pinned offsets.
                servers.rotate_left(1);
            }
            let replies = sample_udp_mappings(socket.clone(), &servers).await;
            bindings.push(socket);
            if replies.len() != servers.len() {
                if mixed
                    && partial_stride(&samples, servers.len(), replies.len())
                    && replies.iter().all(|(_, addr)| {
                        addr.ip() == IpAddr::V4(route.local_ip) && sequence::valid(*addr)
                    })
                    && runtime.paired_allowed(route.peer)
                    && !runtime.paired_connected(route.peer)
                {
                    tracing::debug!(peer = route.peer, batch, "paired UDP partial stride");
                    return Ok(Measurement::Incomplete);
                }
                return Ok(Measurement::Stop);
            }
            let at_ms = start.elapsed().as_millis() as u64;
            for (target, mapped) in replies {
                if mapped.ip() != IpAddr::V4(route.local_ip) {
                    return Ok(Measurement::Stop);
                }
                samples.push(Sample {
                    batch,
                    socket: batch,
                    target,
                    mapped,
                    at_ms,
                });
            }
        }
        if !runtime.paired_allowed(route.peer) {
            return Ok(Measurement::Stop);
        }
        let anchor = stun.get_udp_port_mapping(0).await?;
        drop(bindings);
        let age = start.elapsed().as_millis() as u64;
        let slots = super::client::UDP_ARRAY_SIZE_FOR_BOTH_EASY_SYM as u16;
        let strict = sequence::select(&samples, anchor, age, slots);
        let result = strict.or_else(|| {
            if mixed {
                sequence::single_track(&samples, anchor, age, slots)
            } else {
                None
            }
        });
        tracing::debug!(
            peer = route.peer,
            samples = samples.len(),
            age_ms = age,
            selected = result.is_some(),
            single_track = strict.is_none() && result.is_some(),
            "paired UDP measurement"
        );
        Ok(match result {
            Some(port) => Measurement::Target(anchor, port),
            None => Measurement::Stop,
        })
    })
    .await
    .map_err(|_| anyhow::anyhow!("paired UDP measurement timed out"))?
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::proto::common::PeerFeatureFlag;
    use prost::Message;
    const HERE: Ipv4Addr = Ipv4Addr::new(198, 18, 1, 2);
    const THERE: Ipv4Addr = Ipv4Addr::new(198, 18, 2, 2);

    #[test]
    fn only_one_missing_response_after_established_motion_can_retry() {
        let mut samples: Vec<_> = (0..9)
            .map(|i| Sample {
                batch: i / 3,
                socket: i / 3,
                at_ms: (i / 3) as u64,
                target: ([192, 0, 2, 10 + (i % 3) as u8], 3478).into(),
                mapped: (HERE, 31000 + 11 * i as u16).into(),
            })
            .collect();
        assert!(partial_stride(&samples, 3, 2));
        assert!(!partial_stride(&samples, 3, 1));
        assert!(!partial_stride(&samples, 3, 0));
        assert!(!partial_stride(&samples[..6], 3, 2));
        samples[5].mapped.set_port(45000);
        assert!(!partial_stride(&samples, 3, 2));
    }

    fn remote(id: PeerId, kind: NatType) -> UdpPunchCandidate {
        UdpPunchCandidate {
            peer_id: id,
            udp_nat_type: kind,
            paired_ip: Some(THERE),
            has_direct_connection: false,
            has_recent_traffic: false,
            feature_flag: Some(PeerFeatureFlag {
                kdu_paired_udp_version: Some(VERSION),
                ..Default::default()
            }),
        }
    }
    fn route(my_id: PeerId, mine: NatType, other: &UdpPunchCandidate) -> Option<Route> {
        Route::from_candidate(my_id, mine.into(), Some(HERE), Default::default(), other)
    }
    #[test]
    fn hard_side_initiates_in_either_order_and_interleaved_peers_do_not_race() {
        use NatType::*;
        for (us, them) in [(1, 2), (2, 1)] {
            for (regular, up) in [(SymmetricEasyInc, true), (SymmetricEasyDec, false)] {
                let a = route(us, Symmetric, &remote(them, regular)).unwrap();
                let b = route(them, regular, &remote(us, Symmetric)).unwrap();
                assert!(a.initiator && !b.initiator);
                assert_eq!(a.kind, Kind::Mixed(up));
                assert_eq!(b.kind, a.kind);
            }
            let a = route(us, Symmetric, &remote(them, Symmetric)).unwrap();
            assert_eq!(a.initiator, us < them);
            assert_eq!(a.kind, Kind::Interleaved);
        }
        for t in [
            Unknown,
            SymUdpFirewall,
            PortRestricted,
            FullCone,
            NoPat,
            OpenInternet,
        ] {
            assert!(route(1, t, &remote(2, Symmetric)).is_none());
            assert!(route(1, Symmetric, &remote(2, t)).is_none());
        }
        assert!(route(1, SymmetricEasyInc, &remote(2, SymmetricEasyDec)).is_none());
    }
    #[test]
    fn no_version_guessing_policy_override_or_existing_session_replacement() {
        let candidate = remote(2, NatType::Symmetric);
        let lookup = |c: &UdpPunchCandidate| route(1, NatType::Symmetric, c);
        assert!(lookup(&candidate).is_some());
        for v in [None, Some(0), Some(2), Some(u32::MAX)] {
            let mut c = candidate.clone();
            c.feature_flag.as_mut().unwrap().kdu_paired_udp_version = v;
            assert!(lookup(&c).is_none());
        }
        for mutator in [0, 1, 2, 3, 4, 5, 6] {
            let mut c = candidate.clone();
            match mutator {
                0 => c.feature_flag = None,
                1 => c.paired_ip = Some(Ipv4Addr::UNSPECIFIED),
                2 => c.peer_id = 1,
                3 => c.has_direct_connection = true,
                4 => c.feature_flag.as_mut().unwrap().disable_p2p = true,
                5 => c.feature_flag.as_mut().unwrap().is_public_server = true,
                _ => c.feature_flag.as_mut().unwrap().overlay_owner_peer_id = Some(3),
            }
            assert!(lookup(&c).is_none());
        }
        for flag in [0, 1, 2] {
            let mut p = P2pPolicyFlags {
                need_p2p: true,
                ..Default::default()
            };
            match flag {
                0 => p.disable_udp_hole_punching = true,
                1 => p.disable_sym_hole_punching = true,
                _ => p.disable_p2p = true,
            }
            assert!(
                Route::from_candidate(1, NatType::Symmetric.into(), Some(HERE), p, &candidate)
                    .is_none()
            );
        }
    }
    #[test]
    fn version_is_an_opt_in_and_disappears_when_disabled() {
        let enabled = Flags {
            enable_enhanced_udp_punch: true,
            ..Default::default()
        };
        assert_eq!(advertised_version(&enabled), Some(1));
        for flag in [0, 1, 2, 3] {
            let mut f = enabled.clone();
            match flag {
                0 => f.disable_udp_hole_punching = true,
                1 => f.disable_sym_hole_punching = true,
                2 => f.disable_p2p = true,
                _ => f.enable_enhanced_udp_punch = false,
            }
            assert_eq!(advertised_version(&f), None);
        }
        let old = PeerFeatureFlag {
            support_direct_rules: true,
            persistent_direct_identity: true,
            ..Default::default()
        };
        let now = PeerFeatureFlag {
            kdu_paired_udp_version: Some(VERSION),
            ..old
        };
        assert_eq!(now.encoded_len(), old.encoded_len() + 4);
        assert_eq!(
            PeerFeatureFlag::decode(old.encode_to_vec().as_slice())
                .unwrap()
                .kdu_paired_udp_version,
            None
        );
    }
    #[test]
    fn requester_cannot_move_the_egress_or_inflate_the_candidate_array() {
        let responder = route(2, NatType::Symmetric, &remote(1, NatType::Symmetric)).unwrap();
        assert!(responder.accepts(THERE, 30000, 25, 5000));
        assert!(!responder.accepts(HERE, 30000, 25, 5000));
        for (p, n, wait) in [
            (1023, 25, 5000),
            (65536, 25, 5000),
            (1500, 26, 5000),
            (1500, 25, 6000),
        ] {
            assert!(!responder.accepts(THERE, p, n, wait));
        }
        let a = route(1, NatType::Symmetric, &remote(2, NatType::Symmetric)).unwrap();
        assert!(!a.accepts(THERE, 30000, 25, 5000));
        let base = SocketAddr::from((THERE, 30_000));
        for v in [
            None,
            Some(30000),
            Some(0),
            Some(1023),
            Some(65536),
            Some(u32::MAX),
        ] {
            assert_eq!(a.response_target(base, v), None);
        }
        assert_eq!(
            a.response_target(base, Some(31_000)),
            Some(SocketAddr::from((THERE, 31_000)))
        );
        assert_eq!(
            a.response_target(SocketAddr::from((HERE, 30_000)), Some(31_000)),
            None
        );
        let mixed = route(2, NatType::Symmetric, &remote(1, NatType::SymmetricEasyDec)).unwrap();
        assert_eq!(mixed.response_target(base, None).unwrap().port(), 29976);
        assert_eq!(mixed.response_target(base, Some(31_000)), None);
    }
    #[test]
    fn only_one_measured_ipv4_egress_can_authorize_paired_punching() {
        let mut info = StunInfo::default();
        for ip in [
            "::1",
            "0.0.0.0",
            "127.0.0.1",
            "224.0.0.1",
            "255.255.255.255",
        ] {
            info.public_ip = vec![ip.into()];
            assert_eq!(mapped_ipv4(&info), None);
        }
        info.public_ip = vec![HERE.to_string(), "2001:db8::1".into(), HERE.to_string()];
        assert_eq!(mapped_ipv4(&info), Some(HERE));
        info.public_ip.push(THERE.to_string());
        assert!(mapped_ipv4(&info).is_none());
    }
    #[test]
    fn ospf_has_no_external_address_so_the_scoped_exchange_supplies_it() {
        let mut p = remote(2, NatType::Symmetric);
        p.paired_ip = None;
        let active = route(1, NatType::Symmetric, &p).unwrap();
        let passive = route(3, NatType::Symmetric, &p).unwrap();
        assert!(passive.accepts(THERE, 38_000, 25, 5000));
        assert_eq!(
            active.response_target(SocketAddr::from((THERE, 32_233)), Some(41_100)),
            Some(SocketAddr::from((THERE, 41_100)))
        );
        for ip in [
            Ipv4Addr::UNSPECIFIED,
            Ipv4Addr::LOCALHOST,
            Ipv4Addr::BROADCAST,
            Ipv4Addr::new(224, 0, 0, 1),
            Ipv4Addr::new(169, 254, 1, 2),
        ] {
            assert!(!passive.accepts(ip, 38_000, 25, 5000));
            assert!(
                active
                    .response_target(SocketAddr::from((ip, 32_233)), Some(41_100))
                    .is_none()
            );
        }
        assert!(
            active
                .response_target("[::1]:32333".parse().unwrap(), Some(41100))
                .is_none()
        );
        assert!(
            Route::from_candidate(1, NatType::Symmetric.into(), None, Default::default(), &p)
                .is_none()
        );
    }
}
