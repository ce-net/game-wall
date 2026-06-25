//! The authoritative append-only **message log** for one **room** (a shard of the whole wall).
//!
//! This is the deterministic core — no mesh I/O, fully unit-tested. A room owns one append-only
//! log of messages. The host that owns a room (by rendezvous hash, see [`crate::shard`]) runs this
//! as the **single authoritative writer** for that shard. That single-writer property is what gives
//! the guarantees a shared message wall genuinely needs and a CRDT provably cannot:
//!
//! * **Total order** — every accepted message gets a strictly monotonic `seq`. The log *is* the
//!   order; two clients posting "at the same time" resolve to one deterministic sequence, identical
//!   on every reader, forever. A last-write-wins/grow-set CRDT converges on the *set* of messages
//!   but cannot agree a single global order (concurrent appends are unordered), which is exactly
//!   what a guestbook/feed needs ("who posted first").
//!
//! * **Exactly-once append** — each post carries a client-chosen `nonce`; the authority de-dups on
//!   `(identity, nonce)`, so a retried/duplicated publish appends the message **once**. A CRDT set
//!   would silently coalesce *identical* messages but cannot dedupe two posts with the same intent
//!   yet different bytes, and cannot stop a replayed frame from double-counting a rate-limited slot.
//!
//! * **Per-identity rate limit** — a post from a NodeId is rejected if that identity posted more
//!   recently than `rate_ms`. Because one authority serializes every append, a client cannot beat
//!   the limit by racing two posts. The limit is measured against the authoritative clock the host
//!   advances each tick, so it is reproducible across hosts and survives failover.
//!
//! Players are CE **NodeIds**, delivered authenticated by the node, so `by` cannot be spoofed and
//! the rate limit cannot be evaded by claiming another identity.
//!
//! The log is a bounded ring (`capacity` newest messages kept live) so a room stays cheap; the
//! monotonic `next_seq` keeps growing regardless, so order and the sealed digest remain stable.

use std::collections::{HashMap, HashSet, VecDeque};

use serde::{Deserialize, Serialize};

/// Default number of newest messages a room keeps live in the ring.
pub const DEFAULT_CAPACITY: usize = 200;

/// Maximum bytes of a single message body (longer is rejected).
pub const MAX_BODY: usize = 280;

/// Maximum bytes of a display name (longer is truncated by the author client; the authority also
/// clamps it so the wire stays bounded).
pub const MAX_NAME: usize = 24;

/// One accepted, totally-ordered message in a room's log.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Message {
    /// Monotonic, gap-free order assigned by the authority. The log *is* this sequence.
    pub seq: u64,
    /// Authenticated NodeId of the author (hex). Unspoofable — the node verifies the sender.
    pub by: String,
    /// Author-chosen display name (clamped to [`MAX_NAME`] bytes). Cosmetic; identity is `by`.
    pub name: String,
    /// The message body (<= [`MAX_BODY`] bytes).
    pub body: String,
    /// Authoritative tick at which the message was accepted (display / audit).
    pub at_tick: u64,
    /// Author-chosen dedup nonce — the unit of exactly-once. Not rendered.
    pub nonce: u64,
}

/// Why a post was not accepted. Surfaced so the host can answer the author precisely (and so the
/// tests can assert the exact rule that fired).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Reject {
    /// The body was empty after trimming.
    Empty,
    /// The body exceeded [`MAX_BODY`] bytes.
    TooLong,
    /// The identity is still rate-limited; the value is the remaining milliseconds.
    RateLimited(u64),
    /// This `(identity, nonce)` was already appended — an exactly-once duplicate, ignored.
    Duplicate,
}

/// The authoritative state of one room's wall: the bounded ring of recent messages, the global
/// append counter, per-identity last-post times (rate limit), seen nonces (exactly-once), and
/// per-identity contribution counts. Deterministic: equal states evolve identically.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Wall {
    /// The room name this wall belongs to (its shard key).
    pub room: String,
    /// Authoritative clock in milliseconds — advanced by [`Wall::advance`] every tick. The rate
    /// limit is measured against this, not wall-clock, so it is reproducible and survives failover.
    pub now_ms: u64,
    /// Authoritative tick counter.
    pub tick: u64,
    /// The next append sequence to assign. Strictly increasing across every accepted message — even
    /// after old messages are evicted from the ring, so the order is a stable global timeline.
    pub next_seq: u64,
    /// How many newest messages the ring keeps live.
    pub capacity: usize,
    /// The bounded ring of recent messages, oldest-first.
    pub messages: VecDeque<Message>,
    /// Per-identity last-accepted-post time (ms on the authoritative clock), for the rate limit.
    pub last_post_ms: HashMap<String, u64>,
    /// Accepted `(identity, nonce)` pairs, for exactly-once append. Bounded by eviction with the ring.
    pub seen: HashSet<(String, u64)>,
    /// Count of messages accepted from each identity — the substrate for a per-room contribution
    /// score the consensus layer seals against the chain.
    pub contributions: HashMap<String, u64>,
}

impl Wall {
    /// A fresh, empty wall for `room` with the given ring `capacity`.
    pub fn new(room: impl Into<String>, capacity: usize) -> Self {
        Wall {
            room: room.into(),
            now_ms: 0,
            tick: 0,
            next_seq: 0,
            capacity: capacity.max(1),
            messages: VecDeque::new(),
            last_post_ms: HashMap::new(),
            seen: HashSet::new(),
            contributions: HashMap::new(),
        }
    }

    /// Advance the authoritative clock by `dt_ms`. Called once per tick by the host loop so the rate
    /// limit drains deterministically (no dependence on wall-clock between hosts).
    pub fn advance(&mut self, dt_ms: u64) {
        self.now_ms = self.now_ms.saturating_add(dt_ms);
        self.tick = self.tick.saturating_add(1);
    }

    /// Milliseconds remaining on `by`'s rate limit given a `rate_ms` policy, or 0 if ready.
    pub fn rate_remaining(&self, by: &str, rate_ms: u64) -> u64 {
        match self.last_post_ms.get(by) {
            Some(&last) => {
                let elapsed = self.now_ms.saturating_sub(last);
                rate_ms.saturating_sub(elapsed)
            }
            None => 0,
        }
    }

    /// Number of live messages in the ring.
    pub fn len(&self) -> usize {
        self.messages.len()
    }

    pub fn is_empty(&self) -> bool {
        self.messages.is_empty()
    }

    /// Try to append `body` on behalf of authenticated identity `by`, enforcing **non-empty**,
    /// **length**, **per-identity rate limit**, **exactly-once `(by, nonce)`**, and assigning the
    /// next **total-order** `seq`.
    ///
    /// On success the message takes a fresh monotonic `seq`, the identity's rate limit is armed, the
    /// nonce is remembered, and the returned `Ok(seq)` is the assigned order. On failure nothing
    /// mutates and the precise [`Reject`] reason is returned — the single-writer authority is the
    /// sole arbiter, so two racing posts from one identity cannot both win a slot.
    pub fn post(
        &mut self,
        by: &str,
        name: &str,
        body: &str,
        nonce: u64,
        rate_ms: u64,
    ) -> Result<u64, Reject> {
        let body = body.trim();
        if body.is_empty() {
            return Err(Reject::Empty);
        }
        if body.len() > MAX_BODY {
            return Err(Reject::TooLong);
        }
        // Exactly-once: a retried publish of the same (identity, nonce) appends once.
        if self.seen.contains(&(by.to_string(), nonce)) {
            return Err(Reject::Duplicate);
        }
        let remaining = self.rate_remaining(by, rate_ms);
        if remaining > 0 {
            return Err(Reject::RateLimited(remaining));
        }

        let seq = self.next_seq;
        self.next_seq += 1;
        let name = clamp_name(name);
        self.messages.push_back(Message {
            seq,
            by: by.to_string(),
            name,
            body: body.to_string(),
            at_tick: self.tick,
            nonce,
        });
        self.seen.insert((by.to_string(), nonce));
        self.last_post_ms.insert(by.to_string(), self.now_ms);
        *self.contributions.entry(by.to_string()).or_insert(0) += 1;
        self.evict();
        Ok(seq)
    }

    /// Evict the oldest messages (and their nonces) until the ring is within `capacity`. The
    /// monotonic `next_seq` is untouched, so order stays a stable global timeline.
    fn evict(&mut self) {
        while self.messages.len() > self.capacity {
            if let Some(old) = self.messages.pop_front() {
                self.seen.remove(&(old.by, old.nonce));
            }
        }
    }

    /// The live messages, oldest-first — the deterministic order used to build wire snapshots and
    /// the canonical sealed log. Equal walls produce identical bytes (hence the same CID).
    pub fn ordered(&self) -> Vec<&Message> {
        self.messages.iter().collect()
    }

    /// The newest accepted seq, if any.
    pub fn head_seq(&self) -> Option<u64> {
        self.messages.back().map(|m| m.seq)
    }
}

/// Clamp a display name to [`MAX_NAME`] bytes on a char boundary, defaulting to "anon".
pub fn clamp_name(name: &str) -> String {
    let name = name.trim();
    if name.is_empty() {
        return "anon".to_string();
    }
    if name.len() <= MAX_NAME {
        return name.to_string();
    }
    let mut end = MAX_NAME;
    while end > 0 && !name.is_char_boundary(end) {
        end -= 1;
    }
    name[..end].to_string()
}

#[cfg(test)]
mod tests {
    use super::*;

    fn wall() -> Wall {
        Wall::new("main", DEFAULT_CAPACITY)
    }

    #[test]
    fn post_appends_and_assigns_monotonic_seq() {
        let mut w = wall();
        let s0 = w.post("alice", "Alice", "hi", 1, 0).unwrap();
        let s1 = w.post("bob", "Bob", "yo", 1, 0).unwrap();
        assert_eq!(s0, 0);
        assert_eq!(s1, 1);
        assert!(s1 > s0, "seq is strictly monotonic — the log IS the total order");
        assert_eq!(w.len(), 2);
        assert_eq!(w.ordered()[0].body, "hi");
        assert_eq!(w.ordered()[1].by, "bob");
    }

    #[test]
    fn total_order_is_deterministic_across_replays() {
        // Two honest hosts applying the same accepted sequence produce identical order.
        let inputs = [("alice", "a", 1u64), ("bob", "b", 1), ("alice", "c", 2), ("carol", "d", 1)];
        let build = || {
            let mut w = wall();
            for (by, body, nonce) in inputs {
                w.advance(10_000); // clear any rate limit between posts
                let _ = w.post(by, by, body, nonce, 0);
            }
            w
        };
        let a = build();
        let b = build();
        let order_a: Vec<(u64, &str)> = a.ordered().iter().map(|m| (m.seq, m.body.as_str())).collect();
        let order_b: Vec<(u64, &str)> = b.ordered().iter().map(|m| (m.seq, m.body.as_str())).collect();
        assert_eq!(order_a, order_b);
        assert_eq!(order_a, vec![(0, "a"), (1, "b"), (2, "c"), (3, "d")]);
    }

    #[test]
    fn exactly_once_dedups_same_identity_and_nonce() {
        let mut w = wall();
        assert_eq!(w.post("alice", "A", "hello", 7, 0).unwrap(), 0);
        // Same (identity, nonce) replayed -> appended once.
        assert_eq!(w.post("alice", "A", "hello", 7, 0), Err(Reject::Duplicate));
        assert_eq!(w.len(), 1, "a duplicate must not double-append");
        // A different nonce is a real new post.
        assert_eq!(w.post("alice", "A", "hello again", 8, 0).unwrap(), 1);
        assert_eq!(w.len(), 2);
        // A DIFFERENT identity reusing the same nonce is unaffected.
        assert_eq!(w.post("bob", "B", "hi", 7, 0).unwrap(), 2);
    }

    #[test]
    fn rate_limit_blocks_a_second_post_from_the_same_identity() {
        let mut w = wall();
        assert!(w.post("alice", "A", "one", 1, 5000).is_ok());
        match w.post("alice", "A", "two", 2, 5000) {
            Err(Reject::RateLimited(rem)) => assert_eq!(rem, 5000),
            other => panic!("expected rate limit, got {other:?}"),
        }
        // A DIFFERENT identity is unaffected (rate limit is per-identity).
        assert!(w.post("bob", "B", "two", 2, 5000).is_ok());
        // After enough authoritative time passes, alice can post again.
        w.advance(5000);
        assert!(w.post("alice", "A", "three", 3, 5000).is_ok());
    }

    #[test]
    fn rate_remaining_drains_with_the_authoritative_clock() {
        let mut w = wall();
        w.post("alice", "A", "x", 1, 1000).unwrap();
        assert_eq!(w.rate_remaining("alice", 1000), 1000);
        w.advance(400);
        assert_eq!(w.rate_remaining("alice", 1000), 600);
        w.advance(600);
        assert_eq!(w.rate_remaining("alice", 1000), 0);
        assert_eq!(w.rate_remaining("never", 1000), 0);
    }

    #[test]
    fn rejects_empty_and_too_long() {
        let mut w = wall();
        assert_eq!(w.post("a", "a", "   ", 1, 0), Err(Reject::Empty));
        let huge = "x".repeat(MAX_BODY + 1);
        assert_eq!(w.post("a", "a", &huge, 2, 0), Err(Reject::TooLong));
        assert_eq!(w.len(), 0, "no rejected post mutates state");
        assert_eq!(w.next_seq, 0, "rejected posts do not consume a sequence number");
    }

    #[test]
    fn body_is_trimmed_before_storage() {
        let mut w = wall();
        w.post("a", "a", "  spaced  ", 1, 0).unwrap();
        assert_eq!(w.ordered()[0].body, "spaced");
    }

    #[test]
    fn ring_evicts_oldest_but_seq_keeps_growing() {
        let mut w = Wall::new("r", 3);
        for i in 0..6u64 {
            w.advance(10);
            w.post("writer", "W", &format!("m{i}"), i, 0).unwrap();
        }
        // Only the 3 newest survive in the ring.
        let bodies: Vec<&str> = w.ordered().iter().map(|m| m.body.as_str()).collect();
        assert_eq!(bodies, vec!["m3", "m4", "m5"]);
        // But next_seq advanced past every append — the global timeline is stable.
        assert_eq!(w.next_seq, 6);
        assert_eq!(w.head_seq(), Some(5));
        // The oldest nonces were evicted, so they can be reused (bounded memory) without breaking
        // exactly-once for live messages.
        assert!(!w.seen.contains(&("writer".to_string(), 0)));
    }

    #[test]
    fn contributions_track_accepted_posts_only() {
        let mut w = wall();
        w.post("alice", "A", "a", 1, 0).unwrap();
        w.advance(1);
        w.post("alice", "A", "b", 2, 0).unwrap();
        let _ = w.post("alice", "A", "", 3, 0); // rejected: empty
        assert_eq!(*w.contributions.get("alice").unwrap(), 2);
    }

    #[test]
    fn name_is_clamped() {
        assert_eq!(clamp_name(""), "anon");
        assert_eq!(clamp_name("  bob "), "bob");
        let long = "x".repeat(MAX_NAME + 10);
        assert_eq!(clamp_name(&long).len(), MAX_NAME);
    }
}
