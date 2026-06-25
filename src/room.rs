//! Room glue: topic naming, the authenticated-message -> log-append pipeline, and wall -> wire
//! snapshot. Pure (no mesh I/O) so the whole `input -> authority -> snapshot` path is unit-tested.

use crate::log::{Reject, Wall};
use crate::shard::RoomId;
use crate::wire::{ClientMsg, MsgView, StateTag, WallState};

/// Topic naming. A room is the shard unit; each room's authoritative host owns a disjoint pair of
/// topics, so many rooms run across the mesh with no shared write state.
pub mod topics {
    use crate::shard::RoomId;

    /// The game namespace (also the frontend's app id).
    pub const GAME: &str = "wall";

    /// Input topic a client publishes post intents on, for one room.
    pub fn input(room: &RoomId) -> String {
        format!("ce-game/{GAME}/{}/in", room.shard_name())
    }

    /// State topic the room's host broadcasts authoritative snapshots on.
    pub fn state(room: &RoomId) -> String {
        format!("ce-game/{GAME}/{}/state", room.shard_name())
    }

    /// DHT service name the room's host advertises so clients can discover the live owner.
    pub fn service(room: &RoomId) -> String {
        format!("ce-game/{GAME}/{}", room.shard_name())
    }
}

/// Derive a stable, unspoofable hue (0..360) from an author's NodeId. Matches the frontend's hash so
/// a client's locally-rendered color agrees with what every other client renders for that author.
pub fn hue_for(node_id: &str) -> u32 {
    let mut h: u32 = 2166136261;
    for b in node_id.bytes() {
        h ^= b as u32;
        h = h.wrapping_mul(16777619);
    }
    h % 360
}

/// The outcome of applying one client message to a room — surfaced so the host loop can decide
/// whether to broadcast a fresh snapshot and (optionally) answer the author.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Applied {
    /// A post was accepted at this total-order seq; the host should broadcast and mirror it.
    Posted(u64),
    /// A post was rejected (rate-limit/duplicate/length/etc.) — nothing changed.
    Rejected(Reject),
    /// A liveness ping (`Hello`): the author should be counted live.
    Hello,
    /// A `Bye`: drop the author's liveness.
    Bye,
}

/// Apply one authenticated client message from `from` (the verified sender NodeId) to `wall`, under
/// the given `rate_ms`. Identity is taken from `from`, never the payload, so a client cannot post as
/// another or evade its own rate limit.
pub fn apply_client_msg(wall: &mut Wall, from: &str, msg: ClientMsg, rate_ms: u64) -> Applied {
    match msg {
        ClientMsg::Hello => Applied::Hello,
        ClientMsg::Bye => Applied::Bye,
        ClientMsg::Post { name, body, nonce } => match wall.post(from, &name, &body, nonce, rate_ms) {
            Ok(seq) => Applied::Posted(seq),
            Err(r) => Applied::Rejected(r),
        },
    }
}

/// Build the wire snapshot for a room's current authoritative state.
pub fn build_snapshot(wall: &Wall, host: &str, posters: u32, now_ms: u64) -> WallState {
    let messages = wall.ordered().into_iter().map(MsgView::from).collect();
    WallState {
        tag: StateTag::Wall,
        host: host.to_string(),
        room: wall.room.clone(),
        tick: wall.tick,
        head: wall.next_seq,
        messages,
        posters,
        ts: now_ms,
    }
}

/// Convenience: the [`RoomId`] a wall struct represents.
pub fn room_id(wall: &Wall) -> RoomId {
    RoomId::new(wall.room.clone())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::log::DEFAULT_CAPACITY;

    #[test]
    fn topic_names_are_room_keyed_and_distinct() {
        let a = RoomId::new("main");
        let b = RoomId::new("tokyo");
        assert!(topics::input(&a).starts_with("ce-game/wall/main"));
        assert!(topics::input(&a).ends_with("/in"));
        assert!(topics::state(&a).ends_with("/state"));
        assert_ne!(topics::input(&a), topics::input(&b));
        // input and state for the same room share the service prefix.
        assert!(topics::input(&a).starts_with(&topics::service(&a)));
    }

    #[test]
    fn hue_is_stable_and_bounded() {
        let a = hue_for("deadbeef");
        assert_eq!(a, hue_for("deadbeef"));
        assert!(a < 360);
        assert_ne!(hue_for("aaaa"), hue_for("bbbb"));
    }

    #[test]
    fn apply_post_uses_authenticated_identity() {
        let mut w = Wall::new("main", DEFAULT_CAPACITY);
        let r = apply_client_msg(&mut w, "alice", ClientMsg::Post { name: "x".into(), body: "hi".into(), nonce: 1 }, 1000);
        assert_eq!(r, Applied::Posted(0));
        assert_eq!(w.ordered()[0].by, "alice");
        // Immediately again -> rate-limit rejection (single authority, can't be raced).
        let r2 = apply_client_msg(&mut w, "alice", ClientMsg::Post { name: "x".into(), body: "yo".into(), nonce: 2 }, 1000);
        assert!(matches!(r2, Applied::Rejected(Reject::RateLimited(_))));
    }

    #[test]
    fn hello_and_bye_do_not_post() {
        let mut w = Wall::new("r", DEFAULT_CAPACITY);
        assert_eq!(apply_client_msg(&mut w, "a", ClientMsg::Hello, 0), Applied::Hello);
        assert_eq!(apply_client_msg(&mut w, "a", ClientMsg::Bye, 0), Applied::Bye);
        assert_eq!(w.len(), 0);
    }

    #[test]
    fn snapshot_reflects_authority_and_total_order() {
        let mut w = Wall::new("main", DEFAULT_CAPACITY);
        apply_client_msg(&mut w, "z", ClientMsg::Post { name: "Z".into(), body: "first".into(), nonce: 1 }, 0);
        w.advance(1);
        apply_client_msg(&mut w, "a", ClientMsg::Post { name: "A".into(), body: "second".into(), nonce: 1 }, 0);
        let snap = build_snapshot(&w, "hostX", 2, 777);
        assert_eq!(snap.host, "hostX");
        assert_eq!(snap.room, "main");
        assert_eq!(snap.posters, 2);
        assert_eq!(snap.ts, 777);
        assert_eq!(snap.head, 2);
        let seqs: Vec<u64> = snap.messages.iter().map(|m| m.seq).collect();
        assert_eq!(seqs, vec![0, 1], "snapshot preserves total order");
    }
}
