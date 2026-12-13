//! Read-only cache inspection, physical allocation policy and explicit cache faults.
use crate::{Bytes, OrderedServer, Reply, ws_wake::bound_observation};

impl OrderedServer {
    /// Inspect an admitted row without changing its lifetime or discovery order.
    pub fn cached_peer(&self, own: &[u8]) -> Option<&Bytes> {
        self.rows.get(own).map(|row| &row.peer_xid)
    }

    /// Actionable reply to a standing request, without publishing again.
    pub fn observation(&self, own: &Bytes, target: &[u8]) -> Option<Reply> {
        let bound = self.cached_peer(own)?;
        if !target.is_empty() {
            return bound_observation(own, self.rows.get(target)?);
        }
        let peer = if bound.is_empty() {
            self.discover(own)
        } else {
            bound.clone()
        };
        (!peer.is_empty()).then(|| Reply {
            self_xid: own.clone(),
            peer_xid: peer,
            ..Reply::default()
        })
    }

    pub fn capacity(&self) -> usize {
        self.rows.capacity()
    }

    /// Check for a cached XID without refreshing it or changing discovery order.
    pub fn contains_xid(&self, self_xid: &[u8]) -> bool {
        self.rows.contains_key(self_xid)
    }

    pub fn evict_opening(&mut self) {
        self.rows.retain(|_, row| !row.peer_xid.is_empty());
    }

    /// Release substantially excess storage without changing protocol rows.
    pub fn compact(&mut self) {
        if self.rows.capacity() > self.rows.len().saturating_mul(4).max(32) {
            self.rows.shrink_to_fit();
        }
    }
}
