//! Bounded flow bindings retained until idle or their connection closes.

use std::{
    collections::{HashMap, hash_map::RandomState},
    hash::BuildHasher,
    time::{Duration, Instant},
};

use crate::{config::direct::DirectMode, packet::FlowHash};

use super::peer_conn::PeerConnId;

pub(super) struct FlowBinding {
    pub flow: FlowHash,
    pub mode: DirectMode,
    pub conn_id: PeerConnId,
    pub last_active: Instant,
}

#[derive(Default)]
pub(super) struct FlowBindings {
    hash: RandomState,
    last_sweep: Option<Instant>,
    has_auto_aliases: bool,
    pub buckets: HashMap<usize, FlowBinding>,
    pub collisions: HashMap<FlowHash, FlowBinding>,
}

impl FlowBindings {
    pub const BUCKETS: usize = 4096;
    pub const IDLE_TIMEOUT: Duration = Duration::from_secs(120);

    pub fn bucket(&self, key: FlowHash) -> usize {
        self.hash.hash_one(key) as usize % Self::BUCKETS
    }

    fn len(&self) -> usize {
        self.buckets.len() + self.collisions.len()
    }

    // Leave the legacy Auto bucket in place even at capacity. An exact
    // alias can give up its slot only if Auto would select the same live
    // owner. No packet in a restricted mode ever borrows that owner.
    fn reclaim_auto_alias(&mut self) {
        let redundant = self.collisions.iter().find_map(|(key, binding)| {
            let owner = self.buckets.get(&self.bucket(*key))?;
            (binding.mode == DirectMode::Auto
                && owner.mode == DirectMode::Auto
                && owner.conn_id == binding.conn_id)
                .then_some((*key, binding.last_active))
        });
        if let Some((key, last_active)) = redundant {
            let bucket = self.bucket(key);
            if let Some(owner) = self.buckets.get_mut(&bucket) {
                owner.last_active = owner.last_active.max(last_active);
            }
            self.collisions.remove(&key);
        } else {
            self.has_auto_aliases = false;
        }
    }

    pub fn bind(&mut self, bucket: usize, flow: FlowHash, mode: DirectMode, conn_id: PeerConnId) {
        let now = Instant::now();
        if self.len() >= Self::BUCKETS {
            // Avoid scanning all 4,096 entries for every untracked packet.
            if self
                .last_sweep
                .is_none_or(|at| now.duration_since(at) >= Duration::from_secs(1))
            {
                self.last_sweep = Some(now);
                let active = |binding: &FlowBinding| {
                    now.duration_since(binding.last_active) < Self::IDLE_TIMEOUT
                };
                self.collisions.retain(|_, entry| active(entry));
                self.buckets.retain(|_, entry| active(entry));
            }
            if self.len() >= Self::BUCKETS
                && mode == DirectMode::Auto
                && self.has_auto_aliases
                && !self.buckets.contains_key(&bucket)
            {
                self.reclaim_auto_alias();
            }
            if self.len() >= Self::BUCKETS {
                return;
            }
        }
        let binding = FlowBinding {
            flow,
            mode,
            conn_id,
            last_active: now,
        };
        match self.buckets.entry(bucket) {
            std::collections::hash_map::Entry::Vacant(entry) => {
                entry.insert(binding);
            }
            std::collections::hash_map::Entry::Occupied(_) => {
                self.has_auto_aliases |= mode == DirectMode::Auto;
                self.collisions.insert(flow, binding);
            }
        }
    }
}
