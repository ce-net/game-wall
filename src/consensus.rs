//! Consensus — a **tamper-proof guestbook commitment + contribution ledger** anchored to the PoW
//! chain.
//!
//! Each room is hosted authoritatively, which means the single writer assigns a **total order** to
//! the message log that every reader agrees on. That is a property a CRDT provably cannot give: a
//! grow-only set or LWW map *converges on the set of messages* but cannot agree a single global
//! order for concurrent appends — and "who posted first / in what order" is the whole point of a
//! guestbook feed. But the single-writer total order alone does **not** stop a dishonest **host**
//! from rewriting the log or inflating a contribution count, nor give a stranger a way to verify
//! "this is the real, ordered history of room `main` and these are the real per-author counts".
//!
//! That is exactly what CE's PoW chain provides — global ordering and tamper-evidence. The
//! mechanism is a **content-addressed, beacon-anchored commitment**:
//!
//! 1. Reduce a room to a canonical, deterministic [`LogCommit`] (its ordered messages, hashed into
//!    a chained digest, plus per-identity contribution totals, in a fixed order).
//! 2. Serialize it; its CID (sha256, via [`ce_rs::CeClient::put_object`]) *is* a tamper-evident
//!    fingerprint — reorder one message or inflate one count and the CID changes.
//! 3. Bind that CID to the current **PoW beacon** ([`ce_rs::CeClient::beacon`] — tip height + hash,
//!    globally agreed and unpredictable) to form a [`Seal`]. The beacon proves *against which global
//!    chain state* the log was sealed; the CID proves *what*.
//!
//! A [`Seal`] is published on the room's `seal` topic. Anyone can re-fetch the object by CID,
//! recompute the digest, and check the height/hash against the chain — so the guestbook and its
//! contribution credits are **verifiable by a stranger and unforgeable by the host**. Pure and
//! unit-tested; the I/O is in [`crate::director`].

use serde::{Deserialize, Serialize};

use crate::log::Wall;
use crate::shard::fnv1a64;

/// One painter's tamper-evident contribution credit for a room.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Contribution {
    /// Author NodeId (hex) — the unit of one-per-identity accounting.
    pub id: String,
    /// Number of messages this identity has authoritatively posted to the room.
    pub count: u64,
}

/// A canonical, deterministically-ordered commitment of one room's authoritative state. Built with
/// [`LogCommit::from_wall`] so two honest hosts of the same room produce **identical** bytes (hence
/// the identical CID). The `chain_digest` folds the ordered (seq, by, body) tuples into one rolling
/// hash, so any reorder or edit of the history changes it.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct LogCommit {
    pub room: String,
    /// Authoritative tick at which this was taken.
    pub tick: u64,
    /// Length of the global timeline (the next seq), including evicted-from-ring messages.
    pub head: u64,
    /// Seq of the oldest message still live in the ring (so a verifier knows what window is covered).
    pub tail: u64,
    /// A rolling digest over the ordered live messages — order-sensitive and edit-sensitive.
    pub chain_digest: u64,
    /// Contributions, ordered by count desc then id asc — the canonical contribution leaderboard.
    pub contributions: Vec<Contribution>,
}

impl LogCommit {
    /// Build a canonical commitment from a wall. Deterministic ordering (messages already in total
    /// order; contributions by count desc then id asc) is what makes the serialized bytes — and thus
    /// the CID commitment — reproducible by any honest party.
    pub fn from_wall(wall: &Wall) -> Self {
        // Rolling chain digest over the ordered history. Each step mixes the prior digest with the
        // message's (seq, by, body) so the order is load-bearing: swap two messages and it changes.
        let mut chain: u64 = 0xcbf29ce484222325;
        for m in wall.ordered() {
            chain ^= m.seq;
            chain = chain.wrapping_mul(0x100000001b3);
            chain ^= fnv1a64(m.by.as_bytes());
            chain = chain.wrapping_mul(0x100000001b3);
            chain ^= fnv1a64(m.body.as_bytes());
            chain = chain.wrapping_mul(0x100000001b3);
        }

        let mut contributions: Vec<Contribution> = wall
            .contributions
            .iter()
            .map(|(id, &count)| Contribution { id: id.clone(), count })
            .collect();
        contributions.sort_by(|a, b| b.count.cmp(&a.count).then_with(|| a.id.cmp(&b.id)));

        let tail = wall.ordered().first().map(|m| m.seq).unwrap_or(wall.next_seq);

        LogCommit {
            room: wall.room.clone(),
            tick: wall.tick,
            head: wall.next_seq,
            tail,
            chain_digest: chain,
            contributions,
        }
    }

    /// Canonical bytes for `put_object`. Deterministic: field order fixed, vectors pre-sorted.
    pub fn encode(&self) -> anyhow::Result<Vec<u8>> {
        Ok(serde_json::to_vec(self)?)
    }

    pub fn decode(bytes: &[u8]) -> anyhow::Result<Self> {
        Ok(serde_json::from_slice(bytes)?)
    }

    /// A cheap, stable FNV-1a/64 digest of the canonical bytes — a human fingerprint two parties can
    /// compare without fetching the whole object. The CID is the cryptographic commitment.
    pub fn digest(&self) -> u64 {
        fnv1a64(&self.encode().unwrap_or_default())
    }

    /// The top contributor to the room, if any.
    pub fn top_contributor(&self) -> Option<&Contribution> {
        self.contributions.first()
    }
}

/// A log commit **sealed against the PoW chain**: the object CID of the canonical commit, bound to
/// the chain tip it was sealed at. Published so anyone can verify the guestbook + credits.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Seal {
    #[serde(rename = "t")]
    pub t: SealTag,
    pub room: String,
    pub tick: u64,
    pub head: u64,
    /// Content id (sha256) of the canonical [`LogCommit`] bytes — the tamper-evident fingerprint.
    pub cid: String,
    /// Cheap FNV digest of the same bytes (display / quick mismatch detection).
    pub digest: u64,
    /// PoW chain tip height the log was sealed at (the global ordering anchor).
    pub height: u64,
    /// PoW tip block hash (64 hex) — proves *which* global chain state sealed it.
    pub beacon_hash: String,
    /// Host NodeId that produced the seal (authenticated by the mesh on delivery).
    pub host: String,
}

/// The single seal tag value.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, Default)]
pub enum SealTag {
    #[serde(rename = "seal")]
    #[default]
    Seal,
}

impl Seal {
    /// Seal `commit` against a beacon `(height, hash)` and the object `cid` it was stored under.
    #[allow(clippy::self_named_constructors)]
    pub fn seal(commit: &LogCommit, cid: &str, height: u64, beacon_hash: &str, host: &str) -> Self {
        Seal {
            t: SealTag::Seal,
            room: commit.room.clone(),
            tick: commit.tick,
            head: commit.head,
            cid: cid.to_string(),
            digest: commit.digest(),
            height,
            beacon_hash: beacon_hash.to_string(),
            host: host.to_string(),
        }
    }

    /// Verify that `commit` is the one this seal commits to: same room, same tick, byte-identical
    /// (same digest). A mismatching digest means the log or a contribution count was altered after
    /// sealing — tamper detected.
    pub fn verifies(&self, commit: &LogCommit) -> bool {
        self.room == commit.room && self.tick == commit.tick && self.digest == commit.digest()
    }

    pub fn encode(&self) -> anyhow::Result<Vec<u8>> {
        Ok(serde_json::to_vec(self)?)
    }

    pub fn decode(bytes: &[u8]) -> anyhow::Result<Self> {
        Ok(serde_json::from_slice(bytes)?)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn busy_wall() -> Wall {
        let mut w = Wall::new("main", 50);
        // alice posts 3, bob posts 1.
        for i in 0..3u64 {
            w.advance(100);
            w.post("alice", "A", &format!("a{i}"), i, 0).unwrap();
        }
        w.advance(100);
        w.post("bob", "B", "hi", 0, 0).unwrap();
        w
    }

    #[test]
    fn commit_is_canonical_and_orders_contributions() {
        let c = LogCommit::from_wall(&busy_wall());
        let order: Vec<(&str, u64)> = c.contributions.iter().map(|x| (x.id.as_str(), x.count)).collect();
        assert_eq!(order, vec![("alice", 3), ("bob", 1)]);
        assert_eq!(c.top_contributor().unwrap().id, "alice");
        assert_eq!(c.head, 4);
        assert_eq!(c.tail, 0);
    }

    #[test]
    fn commit_is_reproducible_across_honest_hosts() {
        let a = LogCommit::from_wall(&busy_wall());
        let b = LogCommit::from_wall(&busy_wall());
        assert_eq!(a, b);
        assert_eq!(a.encode().unwrap(), b.encode().unwrap());
        assert_eq!(a.digest(), b.digest());
    }

    #[test]
    fn digest_changes_when_history_is_reordered() {
        // The keystone: reordering messages (which a CRDT cannot prevent) changes the chain digest.
        let honest = LogCommit::from_wall(&busy_wall());
        let mut w = busy_wall();
        // Swap the order of the two oldest live messages -> different chain digest.
        w.messages.swap(0, 1);
        let tampered = LogCommit::from_wall(&w);
        assert_ne!(honest.chain_digest, tampered.chain_digest, "reorder must be detectable");
        assert_ne!(honest.digest(), tampered.digest());
    }

    #[test]
    fn digest_changes_when_a_message_is_edited() {
        let honest = LogCommit::from_wall(&busy_wall());
        let mut w = busy_wall();
        w.messages[0].body.push('!');
        let tampered = LogCommit::from_wall(&w);
        assert_ne!(honest.chain_digest, tampered.chain_digest);
    }

    #[test]
    fn digest_changes_when_a_contribution_is_inflated() {
        let honest = LogCommit::from_wall(&busy_wall());
        let mut tampered = honest.clone();
        tampered.contributions[0].count += 100;
        assert_ne!(honest.digest(), tampered.digest(), "credit inflation must be detectable");
    }

    #[test]
    fn seal_verifies_only_the_sealed_commit() {
        let commit = LogCommit::from_wall(&busy_wall());
        let s = Seal::seal(&commit, "cid_abc", 1000, &"ff".repeat(32), "hostX");
        assert!(s.verifies(&commit));
        assert_eq!(s.height, 1000);

        let mut bad = commit.clone();
        bad.contributions[0].count += 1;
        assert!(!s.verifies(&bad));
        let mut other = commit.clone();
        other.room = "other".into();
        assert!(!s.verifies(&other));
    }

    #[test]
    fn seal_roundtrips_and_tags() {
        let commit = LogCommit::from_wall(&busy_wall());
        let s = Seal::seal(&commit, "cidZ", 77, &"ab".repeat(32), "h");
        let bytes = s.encode().unwrap();
        assert_eq!(Seal::decode(&bytes).unwrap(), s);
        let v: serde_json::Value = serde_json::from_slice(&bytes).unwrap();
        assert_eq!(v["t"], "seal", "frontend switches on t === 'seal'");
        assert_eq!(v["height"], 77);
    }

    #[test]
    fn empty_room_seals() {
        let commit = LogCommit::from_wall(&Wall::new("main", 10));
        assert!(commit.top_contributor().is_none());
        let s = Seal::seal(&commit, "cid0", 1, &"00".repeat(32), "h");
        assert!(s.verifies(&commit));
    }
}
