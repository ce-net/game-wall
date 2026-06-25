//! Distributed state via **ce-coord** — mirror a room's authoritative append-only message log into a
//! single-writer replicated log ([`ce_coord::RVec`]) that any other node can follow.
//!
//! The authoritative [`Wall`](crate::log::Wall) (in [`crate::lib::run_room`]) is the source of truth
//! for *order and admission* — it is where the total order, exactly-once and rate limit are decided.
//! This module additionally publishes that order into a **`ce-coord` single-writer replicated log**
//! so the wall's state is genuine *distributed coordination state*, not just pubsub frames:
//!
//! * `RVec<Message>` is exactly an append-only log with a **single writer** (the room host) and many
//!   **readers** (other backends, dashboards, standby hosts). The writer `push`es each accepted
//!   message in total order; every reader replays the same ops and catches up via the version
//!   watch — the writer-log version *is* the consensus order ce-coord gives for one writer.
//! * Readers open a [`reader`](RoomLog::reader) against the host's NodeId and `await_version` to
//!   block until a specific message is durably visible — the distributed-state read path.
//! * ce-coord snapshots/compacts the log to blobs underneath, so a late reader catches up from a
//!   checkpoint instead of replaying from zero — the same replication substrate as [`crate::snapshot`].
//!
//! This is the **STATE** capability wired for real: the host's writes go through `RVec::push`, so the
//! message wall is a live ce-coord collection a second process can subscribe to and read.

use anyhow::{Context, Result};
use ce_coord::{Coord, RVec};

use crate::log::Message;
use crate::shard::RoomId;

/// The ce-coord collection name a room's replicated message log lives under. Keyed by the room's
/// shard name so distinct rooms are distinct logs.
pub fn log_name(room: &RoomId) -> String {
    format!("wall/{}", room.shard_name())
}

/// A handle to a room's replicated message log over ce-coord. The host holds the **writer**; other
/// nodes hold **readers** that follow it.
pub struct RoomLog {
    inner: RVec<Message>,
    room: RoomId,
}

impl RoomLog {
    /// Open the **writer** side for a room — the authoritative host calls this and is the single
    /// writer to the log. Every accepted message is [`append`](Self::append)ed in total order.
    pub async fn writer(coord: &Coord, room: &RoomId) -> Result<Self> {
        let inner = coord
            .vec_writer::<Message>(&log_name(room))
            .await
            .with_context(|| format!("open RVec writer for room {room}"))?;
        Ok(RoomLog { inner, room: room.clone() })
    }

    /// Open a **read replica** for a room published by `writer` (the host's NodeId). A dashboard or a
    /// standby host follows the live log this way and reads it with [`entries`](Self::entries).
    pub async fn reader(coord: &Coord, room: &RoomId, writer: &str) -> Result<Self> {
        let inner = coord
            .vec_reader::<Message>(&log_name(room), writer)
            .await
            .with_context(|| format!("open RVec reader for room {room} writer {writer}"))?;
        Ok(RoomLog { inner, room: room.clone() })
    }

    /// Append an accepted message to the replicated log (writer side). Returns the ce-coord version
    /// the op landed at — the writer-log order, which mirrors the wall's total order.
    pub async fn append(&self, msg: &Message) -> Result<u64> {
        let v = self
            .inner
            .push(msg.clone())
            .await
            .with_context(|| format!("RVec push to room {}", self.room))?;
        Ok(v)
    }

    /// The number of messages currently in the replicated log.
    pub fn len(&self) -> usize {
        self.inner.len()
    }

    pub fn is_empty(&self) -> bool {
        self.inner.is_empty()
    }

    /// A snapshot of the replicated messages, oldest-first — the reader's view of the room.
    pub fn entries(&self) -> Vec<Message> {
        self.inner.entries()
    }

    /// Block until the replica has caught up to ce-coord version `v` — the distributed-state read
    /// barrier a reader uses to wait for a specific message to become visible.
    pub async fn await_version(&self, v: u64) {
        self.inner.await_version(v).await
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn log_name_is_room_keyed_and_distinct() {
        let a = RoomId::new("main");
        let b = RoomId::new("tokyo");
        assert!(log_name(&a).starts_with("wall/"));
        assert_ne!(log_name(&a), log_name(&b));
        // Stable for the same room.
        assert_eq!(log_name(&a), log_name(&RoomId::new("main")));
    }
}
