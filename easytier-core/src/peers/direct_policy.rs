//! Resolve preferences from one network's persistent IDs to its current
//! route table. The sender never scans routes or parses IDs per packet.
use arc_swap::ArcSwap;
use parking_lot::Mutex;
use std::{collections::HashMap, sync::Arc};
use uuid::Uuid;

use crate::{
    config::{PeerId, direct::DirectMode},
    proto::common::DirectRules,
};

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub(crate) struct PairChoice {
    pub mode: DirectMode,
    pub ambiguous: bool,
    pub alternate: Option<PeerId>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct ObservedPeer {
    pub peer_id: PeerId,
    pub instance: Option<Uuid>,
    pub member: Option<Uuid>,
    pub alternate: Option<PeerId>,
}

#[derive(Default)]
struct Inputs {
    rules: Option<DirectRules>,
    peers: Vec<ObservedPeer>,
}

#[derive(Clone)]
pub(crate) struct PairPolicies {
    changes: tokio::sync::watch::Sender<u64>,
    inputs: Arc<Mutex<Inputs>>,
    current: Arc<ArcSwap<HashMap<PeerId, PairChoice>>>,
}

impl Default for PairPolicies {
    fn default() -> Self {
        Self {
            inputs: Arc::default(),
            current: Arc::default(),
            changes: tokio::sync::watch::channel(0).0,
        }
    }
}

impl PairPolicies {
    pub fn changes(&self) -> tokio::sync::watch::Receiver<u64> {
        self.changes.subscribe()
    }

    pub fn notify(&self) {
        self.changes.send_modify(|v| *v = v.wrapping_add(1));
    }

    pub fn new(config: Option<&DirectRules>) -> Self {
        let policies = Self::default();
        policies.configure(config);
        policies
    }

    pub fn get(&self, peer_id: PeerId) -> PairChoice {
        self.current
            .load()
            .get(&peer_id)
            .copied()
            .unwrap_or_default()
    }

    pub fn configure(&self, config: Option<&DirectRules>) {
        let mut inputs = self.inputs.lock();
        if inputs.rules.as_ref() == config {
            return;
        }
        inputs.rules = config.cloned();
        self.resolve(&inputs);
    }

    pub fn observe(&self, peers: Vec<ObservedPeer>) {
        let mut inputs = self.inputs.lock();
        if inputs.peers == peers {
            return;
        }
        inputs.peers = peers;
        if inputs.rules.is_some() {
            self.resolve(&inputs);
        }
    }

    fn resolve(&self, inputs: &Inputs) {
        let mut resolved = HashMap::new();
        if let Some(config) = &inputs.rules {
            let mut members: HashMap<Uuid, Vec<&ObservedPeer>> = HashMap::new();
            for peer in &inputs.peers {
                let identity = if config.member_id.is_some() {
                    peer.member
                } else if peer.member.is_none() {
                    peer.instance
                } else {
                    None
                };
                if let Some(identifier) = identity.filter(|id| !id.is_nil()) {
                    members.entry(identifier).or_default().push(peer);
                }
            }
            for rule in &config.rules {
                let Ok(id) = Uuid::parse_str(&rule.target) else {
                    continue;
                };
                let Some(matches) = members.get(&id) else {
                    continue;
                };
                let Ok(mode) = DirectMode::parse(&rule.mode) else {
                    continue;
                };
                for peer in matches {
                    let choice = if matches.len() == 1 {
                        PairChoice {
                            mode,
                            alternate: peer.alternate,
                            ambiguous: false,
                        }
                    } else {
                        PairChoice {
                            ambiguous: true,
                            ..Default::default()
                        }
                    };
                    resolved.insert(peer.peer_id, choice);
                }
            }
        }
        if *self.current.load_full() != resolved {
            self.current.store(Arc::new(resolved));
            self.notify();
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::proto::common::DirectRule;

    fn policy(member_id: Option<Uuid>, target: Uuid) -> DirectRules {
        DirectRules {
            member_id: member_id.map(|id| id.to_string()),
            rules: vec![DirectRule {
                target: target.to_string(),
                mode: "only_faketcp".into(),
            }],
        }
    }

    #[test]
    fn stable_target_tracks_new_peer_ids_and_refuses_ambiguous_or_missing_ids() {
        let a = Uuid::new_v4();
        let b = Uuid::new_v4();
        let shared = Uuid::new_v4();
        let table = PairPolicies::default();
        table.configure(Some(&policy(Some(a), b)));
        table.observe(vec![member(2, shared, Some(b)), member(3, shared, None)]);
        assert_eq!(table.get(2).mode, DirectMode::Only("faketcp"));
        assert_eq!(table.get(3).mode, DirectMode::Auto);
        table.observe(vec![member(2, shared, None), member(9, shared, Some(b))]);
        assert_eq!(table.get(2).mode, DirectMode::Auto);
        assert_eq!(table.get(9).mode, DirectMode::Only("faketcp"));
        table.observe(vec![member(2, shared, Some(b)), member(9, shared, Some(b))]);
        assert!(table.get(2).ambiguous);
        assert_eq!(table.get(9).mode, DirectMode::Auto);
        table.configure(None);
        assert_eq!(table.get(9), PairChoice::default());
    }

    fn member(peer_id: u32, instance: Uuid, member: Option<Uuid>) -> ObservedPeer {
        ObservedPeer {
            peer_id,
            instance: Some(instance),
            member,
            alternate: None,
        }
    }

    #[test]
    fn standalone_binding_uses_only_a_unique_instance_and_never_a_central_id() {
        let target = Uuid::new_v4();
        let table = PairPolicies::default();
        table.observe(vec![member(2, target, None)]);
        table.configure(Some(&policy(None, target)));
        assert_eq!(table.get(2).mode, DirectMode::Only("faketcp"));
        table.observe(vec![member(2, target, None), member(3, target, None)]);
        assert!(table.get(2).ambiguous);
        table.observe(vec![member(3, Uuid::new_v4(), Some(target))]);
        assert_eq!(table.get(3), PairChoice::default());
    }
}
