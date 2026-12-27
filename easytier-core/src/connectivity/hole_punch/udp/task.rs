use crate::{
    config::{P2pPolicyFlags, PeerId},
    proto::common::{NatType, PeerFeatureFlag},
};

use super::{
    super::policy::{should_background_p2p_with_peer, should_try_p2p_with_peer},
    UdpNatType,
};

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct UdpPunchCandidate {
    pub peer_id: PeerId,
    pub udp_nat_type: NatType,
    pub paired_ip: Option<std::net::Ipv4Addr>,
    pub feature_flag: Option<PeerFeatureFlag>,
    pub has_direct_connection: bool,
    pub has_recent_traffic: bool,
}

#[derive(Clone, Copy, Debug, Hash, Eq, PartialEq)]
pub struct UdpPunchTaskInfo {
    pub dst_peer_id: PeerId,
    pub dst_nat_type: UdpNatType,
    pub my_nat_type: UdpNatType,
    pub paired: Option<super::paired::Route>,
}

#[cfg(test)]
fn collect_udp_punch_tasks<I, F>(
    my_peer_id: PeerId,
    my_nat_type: UdpNatType,
    policy: P2pPolicyFlags,
    candidates: I,
    is_blacklisted: F,
) -> Vec<UdpPunchTaskInfo>
where
    I: IntoIterator<Item = UdpPunchCandidate>,
    F: Fn(PeerId) -> bool,
{
    collect_with_observations(
        my_peer_id,
        my_nat_type,
        policy,
        candidates,
        is_blacklisted,
        &Default::default(),
        None,
    )
}

use super::super::diagnostics::{PunchBook, Reason};

pub(super) fn collect_with_observations<I, F>(
    my_peer_id: PeerId,
    my_nat_type: UdpNatType,
    policy: P2pPolicyFlags,
    candidates: I,
    is_blacklisted: F,
    book: &PunchBook,
    local_ip: Option<std::net::Ipv4Addr>,
) -> Vec<UdpPunchTaskInfo>
where
    I: IntoIterator<Item = UdpPunchCandidate>,
    F: Fn(PeerId) -> bool,
{
    candidates
        .into_iter()
        .filter_map(|candidate| {
            let static_allowed = should_background_p2p_with_peer(
                candidate.feature_flag.as_ref(),
                false,
                policy.lazy_p2p,
                policy.disable_p2p,
                policy.need_p2p,
            );
            let dynamic_allowed = should_try_p2p_with_peer(
                candidate.feature_flag.as_ref(),
                false,
                policy.disable_p2p,
                policy.need_p2p,
            ) && candidate.has_recent_traffic;
            let peer_id = candidate.peer_id;
            if peer_id == my_peer_id {
                return None;
            }
            let peer_nat_type: UdpNatType = candidate.udp_nat_type.into();
            let reason = if !static_allowed && !dynamic_allowed {
                Reason::Policy
            } else if is_blacklisted(peer_id) {
                Reason::Retry
            } else if candidate.has_direct_connection {
                Reason::Connected
            } else if my_nat_type.is_open() {
                Reason::Waiting
            } else if my_nat_type.can_punch_hole_as_client(
                peer_nat_type,
                my_peer_id,
                peer_id,
                policy.disable_sym_hole_punching,
            ) {
                Reason::Scheduled
            } else if peer_nat_type.can_punch_hole_as_client(
                my_nat_type,
                peer_id,
                my_peer_id,
                policy.disable_sym_hole_punching,
            ) {
                Reason::Waiting
            } else {
                Reason::Ineligible
            };
            #[cfg(test)] // CDE-LAB
            let reason = if reason == Reason::Ineligible
                && !policy.disable_p2p
                && !policy.disable_sym_hole_punching
                && !policy.disable_udp_hole_punching
                && super::lab::Trial::active().is_some_and(|plan| {
                    plan.initiates(my_nat_type, peer_nat_type, my_peer_id, peer_id)
                }) {
                Reason::Scheduled
            } else {
                reason
            };
            let paired = (reason == Reason::Ineligible)
                .then(|| {
                    super::paired::Route::from_candidate(
                        my_peer_id,
                        my_nat_type,
                        local_ip,
                        policy,
                        &candidate,
                    )
                })
                .flatten();
            let reason = match paired {
                Some(route) if route.initiator => Reason::Scheduled,
                Some(_) => Reason::Waiting,
                None => reason,
            };
            book.decision(peer_id, "udp", reason);
            if reason != Reason::Scheduled {
                return None;
            }

            Some(UdpPunchTaskInfo {
                paired,
                dst_peer_id: peer_id,
                dst_nat_type: peer_nat_type,
                my_nat_type,
            })
        })
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::proto::common::PeerFeatureFlag;

    fn candidate(peer_id: PeerId, udp_nat_type: NatType) -> UdpPunchCandidate {
        UdpPunchCandidate {
            peer_id,
            udp_nat_type,
            paired_ip: None,
            feature_flag: Some(PeerFeatureFlag::default()),
            has_direct_connection: false,
            has_recent_traffic: false,
        }
    }

    fn collect(
        my_peer_id: PeerId,
        my_nat_type: NatType,
        policy: P2pPolicyFlags,
        candidates: Vec<UdpPunchCandidate>,
    ) -> Vec<UdpPunchTaskInfo> {
        collect_udp_punch_tasks(my_peer_id, my_nat_type.into(), policy, candidates, |_| {
            false
        })
    }

    #[test]
    fn open_nat_does_not_start_udp_punch_tasks() {
        let tasks = collect(
            1,
            NatType::OpenInternet,
            P2pPolicyFlags::default(),
            vec![candidate(2, NatType::PortRestricted)],
        );

        assert!(tasks.is_empty());
    }

    #[test]
    fn lazy_p2p_allows_recent_traffic_without_need_p2p_flag() {
        let mut idle = candidate(2, NatType::PortRestricted);
        idle.feature_flag = Some(PeerFeatureFlag {
            need_p2p: false,
            ..Default::default()
        });

        let mut active = idle.clone();
        active.peer_id = 3;
        active.has_recent_traffic = true;

        let tasks = collect(
            1,
            NatType::PortRestricted,
            P2pPolicyFlags {
                lazy_p2p: true,
                ..Default::default()
            },
            vec![idle, active],
        );

        assert_eq!(tasks.len(), 1);
        assert_eq!(tasks[0].dst_peer_id, 3);
    }

    #[test]
    fn skips_blacklisted_and_directly_connected_candidates() {
        let mut direct = candidate(2, NatType::PortRestricted);
        direct.has_direct_connection = true;

        let tasks = collect_udp_punch_tasks(
            1,
            NatType::PortRestricted.into(),
            P2pPolicyFlags::default(),
            vec![direct, candidate(3, NatType::PortRestricted)],
            |peer_id| peer_id == 3,
        );

        assert!(tasks.is_empty());
    }

    #[test]
    fn filters_candidates_by_udp_nat_method() {
        let tasks = collect(
            1,
            NatType::PortRestricted,
            P2pPolicyFlags::default(),
            vec![
                candidate(2, NatType::Symmetric),
                candidate(3, NatType::PortRestricted),
            ],
        );

        assert_eq!(tasks.len(), 1);
        assert_eq!(tasks[0].dst_peer_id, 3);
        assert_eq!(tasks[0].dst_nat_type, NatType::PortRestricted.into());
    }

    #[test]
    fn easy_symmetric_pair_uses_lower_peer_id_as_initiator() {
        let tasks = collect(
            1,
            NatType::SymmetricEasyInc,
            P2pPolicyFlags::default(),
            vec![candidate(2, NatType::SymmetricEasyDec)],
        );
        assert_eq!(tasks.len(), 1);

        let tasks = collect(
            2,
            NatType::SymmetricEasyInc,
            P2pPolicyFlags::default(),
            vec![candidate(1, NatType::SymmetricEasyDec)],
        );
        assert!(tasks.is_empty());
    }

    #[test]
    fn disabling_symmetric_hole_punch_keeps_sym_to_cone_as_cone_method() {
        let tasks = collect(
            1,
            NatType::Symmetric,
            P2pPolicyFlags {
                disable_sym_hole_punching: true,
                ..Default::default()
            },
            vec![candidate(2, NatType::PortRestricted)],
        );

        assert_eq!(tasks.len(), 1);
        assert_eq!(tasks[0].dst_peer_id, 2);
    }

    #[test]
    fn paired_scheduling_preserves_lazy_active_and_legacy_rules() {
        let mut c = candidate(2, NatType::SymmetricEasyInc);
        c.paired_ip = Some(std::net::Ipv4Addr::new(198, 18, 2, 2));
        let local = Some(std::net::Ipv4Addr::new(198, 18, 1, 2));
        let tasks = |c: UdpPunchCandidate, p: P2pPolicyFlags, blocked: bool| {
            collect_with_observations(
                1,
                NatType::Symmetric.into(),
                p,
                [c],
                |_| blocked,
                &Default::default(),
                local,
            )
        };
        let on = P2pPolicyFlags::default();
        assert!(tasks(c.clone(), on, false).is_empty());
        c.feature_flag.as_mut().unwrap().kdu_paired_udp_version = Some(1);
        let lazy = P2pPolicyFlags {
            lazy_p2p: true,
            ..on
        };
        assert!(tasks(c.clone(), lazy, false).is_empty());
        assert!(tasks(c.clone(), on, true).is_empty());
        c.has_recent_traffic = true;
        assert!(tasks(c.clone(), lazy, false)[0].paired.unwrap().initiator);
        c.has_direct_connection = true;
        assert!(tasks(c.clone(), on, false).is_empty());
        c.has_direct_connection = false;
        c.paired_ip = None;
        assert!(tasks(c.clone(), on, false)[0].paired.is_some());
        c.feature_flag.as_mut().unwrap().kdu_paired_udp_version = None;
        assert!(tasks(c, on, false).is_empty());
    }
}
