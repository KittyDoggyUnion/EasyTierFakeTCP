//! Paired C/D experiments. Only compiled in tests. The offline VM launcher
//! issues a permit after checking both binaries and both policies. Nothing on
//! the wire advertises support, so a real scheduler cannot infer that permit.
use super::UdpNatType;
use crate::{config::PeerId, proto::common::NatType};
use std::net::{IpAddr, SocketAddr};

#[derive(Debug, Copy, Clone, PartialEq, Eq)]
pub(super) struct Trial {
    pub local_model: bool,
    pub peer_anchor: bool,
    pub by_identity: bool,
    pub dual_hard: bool,
    pub second_base: bool,
}

impl Trial {
    pub fn active() -> Option<Self> {
        Self::from_label(&std::env::var("KDU_UDP_LAB").ok()?)
    }

    fn from_label(label: &str) -> Option<Self> {
        let (stage, arm) = label.split_once('.')?;
        let dual_hard = match stage {
            "C" => false,
            "D" => true,
            _ => return None,
        };
        let (local_model, peer_anchor, by_identity) = match arm {
            "fixed" => (false, false, false),
            "local" => (true, false, false),
            "peer" => (false, true, false),
            "model" => (true, true, false),
            "single" if dual_hard => (true, true, true),
            "identity" if !dual_hard => (true, true, true),
            "idfixed" if !dual_hard => (false, false, true),
            _ => return None,
        };
        Some(Self {
            local_model,
            peer_anchor,
            by_identity,
            dual_hard,
            second_base: dual_hard && peer_anchor && arm != "single",
        })
    }

    pub fn initiates(self, mine: UdpNatType, other: UdpNatType, us: PeerId, them: PeerId) -> bool {
        if us == them {
            return false;
        }
        let hard = UdpNatType::HardSymmetric(NatType::Symmetric);
        if self.dual_hard {
            return mine == hard && other == hard && us < them;
        }
        if !(mine == hard && other.is_easy_sym() || other == hard && mine.is_easy_sym()) {
            return false;
        }
        if self.by_identity {
            us < them
        } else {
            mine == hard
        }
    }
}

pub(super) fn guest(addr: SocketAddr) -> Option<u8> {
    match addr.ip() {
        IpAddr::V4(ip) if addr.port() >= 1024 => match ip.octets() {
            [198, 18, id @ (1 | 2), 2 | 3] => Some(id),
            _ => None,
        },
        _ => None,
    }
}

pub(super) fn reflectors(addrs: &[SocketAddr]) -> bool {
    let mut seen = std::collections::BTreeSet::new();
    (2..=3).contains(&addrs.len())
        && addrs.iter().all(|addr| {
            matches!(addr.ip(),IpAddr::V4(ip) if matches!(ip.octets(), [198,18,0,10..=12]))
                && addr.port() == 3478
                && seen.insert(*addr)
        })
}

// BEGIN two-anchor holdout
// A responder opens at most 25 candidate bindings after returning its base.
// The next real base can then be 26 assignments later. For two alternating
// counters those 26 assignments correspond to 13 changes on the same lane.
// Six inferred steps fit both the one- and two-counter hypotheses. This is
// a bounded alternative target, not a claim that a counter exists.
pub(super) fn alternate_target(old: SocketAddr, current: SocketAddr, slots: u16) -> Option<u16> {
    if !current.is_ipv4()
        || old.ip() != current.ip()
        || old.port() < 1024
        || current.port() < 1024
        || slots != 25
    {
        return None;
    }
    let half = (i32::from(slots) + 1) / 2;
    let gap = i32::from(current.port()) - i32::from(old.port());
    if gap == 0 || gap % half != 0 || (gap / half).abs() > 8 {
        return None;
    }
    let target = i32::from(current.port()) + (half / 2) * (gap / half);
    (1024..=65535).contains(&target).then_some(target as u16)
}
// END two-anchor holdout

#[cfg(test)]
mod tests {
    use super::*;
    use crate::proto::common::NatType::*;

    #[test]
    fn dual_retry_accepts_two_interleaved_counters_but_not_mixed_or_stale_bases() {
        let peer = |p| SocketAddr::from(([198, 18, 2, 2], p));
        let other = SocketAddr::from(([198, 18, 2, 3], 32974));
        assert_eq!(alternate_target(peer(33000), peer(32974), 25), Some(32962));
        assert_eq!(alternate_target(peer(33000), peer(33039), 25), Some(33057));
        assert!(alternate_target(peer(33000), peer(33039), 24).is_none());
        assert!(alternate_target(peer(33000), other, 25).is_none());
        for diff in [0, 1, 12, 14, 25, 27, 117, 130] {
            assert!(alternate_target(peer(33000), peer(33000 + diff), 25).is_none());
        }
        assert!(alternate_target(peer(65522), peer(65535), 25).is_none());
        assert!(alternate_target(peer(1037), peer(1024), 25).is_none());
        // Two blocks can differ by exactly 26. The same pair of bases then
        // yields a false positive; only the application check can disambiguate.
        let predicted = alternate_target(peer(33000), peer(33026), 25).unwrap();
        assert!(!(48000..48025).contains(&predicted));
    }
    #[test]
    fn lab_has_exactly_one_role_only_in_the_selected_matrix_cell() {
        for label in ["C.fixed", "C.model", "C.identity", "D.fixed", "D.model"] {
            let trial = Trial::from_label(label).unwrap();
            for a in [
                Symmetric,
                SymmetricEasyInc,
                SymmetricEasyDec,
                Unknown,
                SymUdpFirewall,
                FullCone,
            ] {
                for b in [
                    Symmetric,
                    SymmetricEasyInc,
                    SymmetricEasyDec,
                    Unknown,
                    SymUdpFirewall,
                    FullCone,
                ] {
                    let left = trial.initiates(a.into(), b.into(), 10, 20);
                    let right = trial.initiates(b.into(), a.into(), 20, 10);
                    let qualifies = if trial.dual_hard {
                        a == Symmetric && b == Symmetric
                    } else {
                        a == Symmetric && UdpNatType::from(b).is_easy_sym()
                            || b == Symmetric && UdpNatType::from(a).is_easy_sym()
                    };
                    assert_eq!(u8::from(left) + u8::from(right), u8::from(qualifies));
                    if qualifies {
                        assert_eq!(left, trial.by_identity || a == Symmetric);
                    }
                    assert!(!trial.initiates(a.into(), b.into(), 10, 10));
                }
            }
        }
        for label in ["", "C", "C.other", "D.identity", "U.fixed", "C.model.x"] {
            assert!(Trial::from_label(label).is_none());
        }
    }

    #[test]
    fn lab_refuses_out_of_fixture_addresses_and_duplicate_servers() {
        let addr = |a, b, p| SocketAddr::from(([198, 18, a, b], p));
        let s = [addr(0, 10, 3478), addr(0, 11, 3478), addr(0, 12, 3478)];
        assert!(reflectors(&s));
        assert!(!reflectors(&[s[0], s[0]]));
        assert!(!reflectors(&[s[0], addr(0, 12, 3499)]));
        assert!(!reflectors(&[s[0], addr(0, 13, 3478)]));
        assert_eq!(guest(addr(1, 3, 23000)), Some(1));
        assert_eq!(guest(addr(2, 2, 24000)), Some(2));
        assert!(guest(addr(2, 4, 24000)).is_none());
        assert!(guest(addr(1, 2, 80)).is_none());
        assert!(guest("[::1]:34000".parse().unwrap()).is_none());
    }
}

// The server runs on a spawned task. Carry only the current caller and
// its live rule view across that boundary; never extend the wire message.
#[derive(Clone)]
pub(super) struct Responder {
    pub peer: PeerId,
    pub policies: std::sync::Arc<dyn super::super::diagnostics::PunchPolicy>,
}

tokio::task_local! {
    pub(super) static CALLER: Responder;
}

impl Responder {
    pub fn enabled(&self, runtime: &impl super::UdpHolePunchRuntime) -> bool {
        runtime.enhanced_punch(self.peer) && self.policies.mode(self.peer).permits(Some("udp"))
    }
}
