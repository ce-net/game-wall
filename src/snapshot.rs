//! Replication — periodic authoritative room snapshots to **content-addressed blobs**, for
//! crash-recovery and room-owner failover.
//!
//! A room's authoritative log lives in one host's [`Wall`]. If that host crashes or the room is
//! re-sharded onto another node (an owner left/joined), the live messages would be lost — unless
//! they were **replicated**. CE's content-addressed object store ([`ce_rs::CeClient::put_object`] /
//! [`get_object`](ce_rs::CeClient::get_object)) is the perfect substrate: the host serializes the
//! wall to a [`WallSnapshot`] every few seconds and `put_object`s it; the returned CID is a durable,
//! verifiable handle that any node which fetches it then caches — so **every holder is a CDN edge**
//! and the new owner can pull the latest CID from any of them and resume with bounded loss.
//!
//! [`WallSnapshot`] is a faithful, deterministic capture: `restore(&capture(w))` reproduces the same
//! observable wall (messages, append counter, rate-limit clocks, contributions), which makes
//! failover seamless and the rate limit un-resettable by a malicious re-host. Pure; the
//! snapshot-every-N-ticks I/O lives in [`crate::director`] / [`crate::lib`].

use std::collections::{HashSet, VecDeque};

use serde::{Deserialize, Serialize};

use crate::log::{Message, Wall};

/// Format version so a future field change can be migrated rather than mis-read.
pub const SNAPSHOT_VERSION: u32 = 1;

/// A full, deterministic snapshot of one room's wall. Stored as a content-addressed object; its CID
/// is the failover handle. Round-trips faithfully so a new owner resumes the exact state — crucially
/// including `last_post_ms`, so a re-host cannot be tricked into clearing everyone's rate limit.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct WallSnapshot {
    pub version: u32,
    pub room: String,
    pub now_ms: u64,
    pub tick: u64,
    pub next_seq: u64,
    pub capacity: usize,
    /// The live messages, oldest-first (already a deterministic order).
    pub messages: Vec<Message>,
    /// Per-identity last-post times (sorted by id) — preserved so the rate limit survives failover.
    pub last_post_ms: Vec<(String, u64)>,
    /// Per-identity contribution counts (sorted by id).
    pub contributions: Vec<(String, u64)>,
}

impl WallSnapshot {
    /// Capture the full authoritative state of `wall`. All vectors are sorted/ordered so identical
    /// state yields identical bytes (and thus the same `put_object` CID).
    pub fn capture(wall: &Wall) -> Self {
        let messages: Vec<Message> = wall.messages.iter().cloned().collect();

        let mut last_post_ms: Vec<(String, u64)> =
            wall.last_post_ms.iter().map(|(k, v)| (k.clone(), *v)).collect();
        last_post_ms.sort();

        let mut contributions: Vec<(String, u64)> =
            wall.contributions.iter().map(|(k, v)| (k.clone(), *v)).collect();
        contributions.sort();

        WallSnapshot {
            version: SNAPSHOT_VERSION,
            room: wall.room.clone(),
            now_ms: wall.now_ms,
            tick: wall.tick,
            next_seq: wall.next_seq,
            capacity: wall.capacity,
            messages,
            last_post_ms,
            contributions,
        }
    }

    /// Rebuild a [`Wall`] from this snapshot — what a new owner calls after fetching the latest CID,
    /// so the room resumes from replicated state instead of an empty log and a reset rate limit.
    pub fn restore(&self) -> Wall {
        let mut wall = Wall::new(self.room.clone(), self.capacity);
        wall.now_ms = self.now_ms;
        wall.tick = self.tick;
        wall.next_seq = self.next_seq;
        wall.messages = VecDeque::from(self.messages.clone());
        wall.last_post_ms = self.last_post_ms.iter().cloned().collect();
        wall.contributions = self.contributions.iter().cloned().collect();
        // Rebuild the live nonce set from the surviving messages, so exactly-once still holds.
        wall.seen = self.messages.iter().map(|m| (m.by.clone(), m.nonce)).collect::<HashSet<_>>();
        wall
    }

    pub fn encode(&self) -> anyhow::Result<Vec<u8>> {
        Ok(serde_json::to_vec(self)?)
    }

    pub fn decode(bytes: &[u8]) -> anyhow::Result<Self> {
        let snap: WallSnapshot = serde_json::from_slice(bytes)?;
        if snap.version != SNAPSHOT_VERSION {
            anyhow::bail!("unsupported wall snapshot version {}", snap.version);
        }
        Ok(snap)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn busy_wall() -> Wall {
        let mut w = Wall::new("main", 50);
        w.post("alice", "A", "hello", 1, 1000).unwrap();
        w.advance(100);
        w.post("bob", "B", "world", 1, 1000).unwrap();
        w.advance(1000); // let alice's rate limit drain before she posts again
        w.post("alice", "A", "again", 2, 1000).unwrap();
        w
    }

    #[test]
    fn capture_then_restore_is_faithful() {
        let original = busy_wall();
        let restored = WallSnapshot::capture(&original).restore();
        assert_eq!(restored, original, "restore reproduces the exact wall");
        assert_eq!(restored.now_ms, original.now_ms);
        assert_eq!(restored.next_seq, original.next_seq);
        // Total order preserved.
        let seqs: Vec<u64> = restored.ordered().iter().map(|m| m.seq).collect();
        assert_eq!(seqs, vec![0, 1, 2]);
    }

    #[test]
    fn rate_limit_survives_failover() {
        // The keystone: a re-host must NOT clear an identity's rate limit.
        let mut w = Wall::new("r", 10);
        w.post("alice", "A", "x", 1, 5000).unwrap();
        let restored = WallSnapshot::capture(&w).restore();
        assert_eq!(restored.rate_remaining("alice", 5000), 5000);
    }

    #[test]
    fn exactly_once_survives_failover() {
        // A duplicate nonce replayed after failover must still be rejected.
        let mut w = busy_wall();
        let mut restored = WallSnapshot::capture(&w).restore();
        assert_eq!(restored.post("alice", "A", "hello", 1, 0), Err(crate::log::Reject::Duplicate));
        // And the original would reject it too.
        assert_eq!(w.post("alice", "A", "hello", 1, 0), Err(crate::log::Reject::Duplicate));
    }

    #[test]
    fn restored_wall_continues_deterministically() {
        let original = busy_wall();
        let mut restored = WallSnapshot::capture(&original).restore();
        let mut original = original;
        for i in 0..10u64 {
            original.advance(100);
            restored.advance(100);
            let _ = original.post("writer", "W", &format!("m{i}"), 100 + i, 50);
            let _ = restored.post("writer", "W", &format!("m{i}"), 100 + i, 50);
        }
        assert_eq!(WallSnapshot::capture(&original), WallSnapshot::capture(&restored));
    }

    #[test]
    fn encode_roundtrips_and_cid_is_stable() {
        let snap = WallSnapshot::capture(&busy_wall());
        let bytes = snap.encode().unwrap();
        assert_eq!(WallSnapshot::decode(&bytes).unwrap(), snap);
        // Same state -> same bytes -> same put_object CID.
        let again = WallSnapshot::capture(&snap.restore());
        assert_eq!(again.encode().unwrap(), bytes);
    }

    #[test]
    fn decode_rejects_wrong_version() {
        let mut snap = WallSnapshot::capture(&busy_wall());
        snap.version = 999;
        assert!(WallSnapshot::decode(&snap.encode().unwrap()).is_err());
    }
}
