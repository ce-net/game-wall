//! Sharding & placement — how CE Wall spreads many rooms across **many nodes**.
//!
//! The wall is partitioned into **rooms** (named feeds: `main`, `tokyo`, a topic hashtag, ...). A
//! room name is the **shard key**. This module is the pure decision layer that answers, with no
//! coordinator:
//!
//! * **Which node owns a room?** [`room_owner`] is a **rendezvous hash** (highest-random-weight) of
//!   the room name over the candidate hosts. Every node computes the same winner, so a busy wall's
//!   rooms spread evenly across the mesh and only `~1/N` rooms move when a node joins/leaves. This is
//!   the **distribution + concurrency** substrate: each room is an independent authoritative log, so
//!   the whole wall is hosted by many nodes at once with zero shared write state.
//!
//! * **Where should a room's log cell be placed, latency-first?** When several hosts are capable,
//!   [`best_host`] folds measured RTT and capacity into one score and prefers the lowest-latency
//!   one. A client symmetrically uses [`nearest_owner`] to find the closest live owner to post to.
//!
//! Everything here is pure (no mesh I/O) so the math is unit-tested without a node; the I/O that
//! gathers the atlas/netgraph and calls `mesh_deploy` lives in [`crate::director`].

use std::collections::HashMap;

/// A room identity — the named feed clients post to and the unit a backend instance hosts.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct RoomId(pub String);

impl std::fmt::Display for RoomId {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{}", self.0)
    }
}

impl RoomId {
    pub fn new(name: impl Into<String>) -> Self {
        RoomId(name.into())
    }

    /// The wire-safe shard name for a room: lowercase, only `[a-z0-9_-]`, bounded length. A
    /// collision-resistant suffix keeps two distinct raw names from colliding after sanitizing.
    pub fn shard_name(&self) -> String {
        let mut s: String = self
            .0
            .chars()
            .map(|c| {
                let c = c.to_ascii_lowercase();
                if c.is_ascii_alphanumeric() || c == '_' || c == '-' { c } else { '_' }
            })
            .collect();
        s.truncate(40);
        if s.is_empty() {
            s.push('_');
        }
        // Disambiguate names that sanitize to the same string (e.g. "a.b" vs "a/b").
        format!("{s}{:04x}", (fnv1a64(self.0.as_bytes()) & 0xffff))
    }
}

/// FNV-1a/64 over bytes — the crate's one hash family, so sharding and the log all hash consistently.
pub fn fnv1a64(bytes: &[u8]) -> u64 {
    let mut h: u64 = 0xcbf29ce484222325;
    for b in bytes {
        h ^= *b as u64;
        h = h.wrapping_mul(0x100000001b3);
    }
    h
}

/// Rendezvous weight of placing `room` on `node_id`. The node with the highest weight owns the room.
/// We hash the room name and node id separately then mix, so a node id close in bytes to another
/// does not produce a close weight (good spread).
pub fn rendezvous_weight(room: &str, node_id: &str) -> u64 {
    let a = fnv1a64(room.as_bytes());
    let b = fnv1a64(node_id.as_bytes());
    let mut h = a ^ b.wrapping_mul(0x9e3779b97f4a7c15);
    h ^= h >> 33;
    h = h.wrapping_mul(0xff51afd7ed558ccd);
    h ^= h >> 33;
    h
}

/// Rendezvous-hash shard assignment: of `candidates`, the node id that should own `room`.
/// Deterministic and coordinator-free; `None` only if `candidates` is empty.
pub fn room_owner<'a>(room: &str, candidates: &'a [String]) -> Option<&'a str> {
    candidates
        .iter()
        .max_by(|x, y| {
            rendezvous_weight(room, x)
                .cmp(&rendezvous_weight(room, y))
                // Tie-break deterministically by smaller id, so all nodes agree on exact ties.
                .then_with(|| y.as_str().cmp(x.as_str()))
        })
        .map(String::as_str)
}

/// A candidate host with the inputs that decide placement: capacity and distance.
#[derive(Debug, Clone, PartialEq)]
pub struct HostCandidate {
    pub node_id: String,
    pub cpu_cores: u32,
    pub mem_mb: u32,
    pub running_jobs: u32,
    /// Round-trip latency in ms, if the local node has a measurement; `None` = unknown.
    pub rtt_ms: Option<f64>,
    /// True if the node advertises it can host a Wall room cell.
    pub can_host: bool,
}

impl HostCandidate {
    pub fn is_capable(&self, min_cores: u32, min_mem_mb: u32) -> bool {
        self.can_host && self.cpu_cores >= min_cores && self.mem_mb >= min_mem_mb
    }

    /// Placement score — **higher is better**, latency-first. A room's authoritative log should run
    /// where posters feel it least, so latency dominates; spare capacity and idleness break ties.
    pub fn score(&self) -> f64 {
        let rtt = self.rtt_ms.unwrap_or(120.0).max(0.0);
        let latency = 1000.0 / (40.0 + rtt);
        let capacity = 1.0 + (self.cpu_cores as f64).min(32.0) / 32.0;
        let idle = 1.0 / (1.0 + self.running_jobs as f64 * 0.25);
        latency * capacity * idle
    }
}

/// Pick the best host to **place** a room's authoritative cell on: among capable candidates, the
/// highest [`HostCandidate::score`] (latency-first); ties broken by the lexicographically smallest
/// id so the choice is deterministic. `None` if no candidate is capable.
pub fn best_host(candidates: &[HostCandidate], min_cores: u32, min_mem_mb: u32) -> Option<&HostCandidate> {
    candidates
        .iter()
        .filter(|c| c.is_capable(min_cores, min_mem_mb))
        .max_by(|a, b| a.score().total_cmp(&b.score()).then_with(|| b.node_id.cmp(&a.node_id)))
}

/// A client's view: of the nodes currently advertising a room, the **nearest** one to post to, by
/// lowest measured RTT; unmeasured hosts fall back to the smallest id. `None` if `owners` empty.
pub fn nearest_owner<'a>(owners: &'a [String], rtt: &HashMap<String, f64>) -> Option<&'a str> {
    if owners.is_empty() {
        return None;
    }
    let measured = owners
        .iter()
        .filter_map(|h| rtt.get(h).map(|r| (h, *r)))
        .min_by(|a, b| a.1.total_cmp(&b.1).then_with(|| a.0.cmp(b.0)));
    if let Some((h, _)) = measured {
        return Some(h.as_str());
    }
    owners.iter().min().map(String::as_str)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn cand(id: &str, cores: u32, mem: u32, jobs: u32, rtt: Option<f64>, host: bool) -> HostCandidate {
        HostCandidate { node_id: id.into(), cpu_cores: cores, mem_mb: mem, running_jobs: jobs, rtt_ms: rtt, can_host: host }
    }

    #[test]
    fn shard_name_is_safe_and_disambiguates() {
        // Sanitized to the wire-safe alphabet, but distinct raw names stay distinct.
        let a = RoomId::new("a.b").shard_name();
        let b = RoomId::new("a/b").shard_name();
        assert_ne!(a, b, "names that sanitize alike must not collide");
        assert!(a.chars().all(|c| c.is_ascii_alphanumeric() || c == '_' || c == '-'));
        assert_eq!(RoomId::new("Main").shard_name(), RoomId::new("Main").shard_name());
    }

    #[test]
    fn rendezvous_is_deterministic_and_key_sensitive() {
        assert_eq!(rendezvous_weight("tokyo", "nodeA"), rendezvous_weight("tokyo", "nodeA"));
        assert_ne!(rendezvous_weight("tokyo", "nodeA"), rendezvous_weight("tokyo", "nodeB"));
        assert_ne!(rendezvous_weight("tokyo", "nodeA"), rendezvous_weight("paris", "nodeA"));
    }

    #[test]
    fn rooms_spread_across_nodes() {
        let nodes: Vec<String> = (0..6).map(|i| format!("node{i}")).collect();
        let mut used = std::collections::HashSet::new();
        for r in 0..64 {
            used.insert(room_owner(&format!("room{r}"), &nodes).unwrap().to_string());
        }
        assert!(used.len() >= 5, "rooms should spread across most nodes, used {}", used.len());
    }

    #[test]
    fn rooms_distribute_roughly_evenly() {
        let nodes: Vec<String> = (0..4).map(|i| format!("n{i}")).collect();
        let mut counts: HashMap<String, u32> = HashMap::new();
        let mut total = 0;
        for r in 0..400 {
            *counts.entry(room_owner(&format!("r{r}"), &nodes).unwrap().to_string()).or_default() += 1;
            total += 1;
        }
        let ideal = total / nodes.len() as u32;
        for (n, c) in &counts {
            assert!(*c > ideal / 2 && *c < ideal * 2, "node {n} owns {c} rooms, ideal ~{ideal}");
        }
    }

    #[test]
    fn shard_is_minimally_disruptive_on_node_removal() {
        let full: Vec<String> = (0..8).map(|i| format!("n{i}")).collect();
        let removed = "n3";
        let reduced: Vec<String> = full.iter().filter(|n| *n != removed).cloned().collect();
        let mut moved = 0;
        let total = 400;
        for k in 0..total {
            let room = format!("room{k}");
            let before = room_owner(&room, &full).unwrap().to_string();
            let after = room_owner(&room, &reduced).unwrap().to_string();
            if before != after {
                moved += 1;
                assert_eq!(before, removed, "only rooms on the removed node should move");
            }
        }
        assert!(moved < total / 3, "HRW should move ~1/N rooms, moved {moved}/{total}");
    }

    #[test]
    fn best_host_prefers_low_latency_capable_node() {
        let cands = vec![
            cand("fardc", 32, 64000, 0, Some(220.0), true),
            cand("nearby", 4, 8000, 1, Some(15.0), true),
            cand("tiny", 1, 256, 0, Some(10.0), true),
        ];
        assert_eq!(best_host(&cands, 2, 1000).unwrap().node_id, "nearby");
    }

    #[test]
    fn best_host_excludes_incapable_and_non_hosts() {
        let cands = vec![
            cand("nothost", 32, 64000, 0, Some(5.0), false),
            cand("ok", 2, 2000, 0, Some(80.0), true),
        ];
        assert_eq!(best_host(&cands, 2, 1000).unwrap().node_id, "ok");
        assert!(best_host(&[cand("x", 1, 100, 0, Some(1.0), true)], 4, 8000).is_none());
    }

    #[test]
    fn nearest_owner_picks_closest_then_falls_back() {
        let owners: Vec<String> = ["h1", "h2", "h3"].iter().map(|s| s.to_string()).collect();
        let mut rtt = HashMap::new();
        rtt.insert("h1".to_string(), 90.0);
        rtt.insert("h2".to_string(), 12.0);
        rtt.insert("h3".to_string(), 45.0);
        assert_eq!(nearest_owner(&owners, &rtt), Some("h2"));
        let unmeasured: Vec<String> = ["zeta", "alpha"].iter().map(|s| s.to_string()).collect();
        assert_eq!(nearest_owner(&unmeasured, &HashMap::new()), Some("alpha"));
        assert_eq!(nearest_owner(&[], &HashMap::new()), None);
    }
}
