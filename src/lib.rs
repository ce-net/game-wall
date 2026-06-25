//! game-wall — an authoritative, distributed mesh backend for **CE Wall**, a shared
//! message/graffiti wall whose append-only message log is **sharded across the mesh by room**.
//!
//! ## How the wall becomes a global supercomputer
//!
//! The wall is partitioned into **rooms** (named feeds). Each room is a **shard**, rendezvous-hashed
//! to an owner node ([`shard::room_owner`]). The owner runs [`run_room`] — the authoritative
//! **single writer** for that shard:
//!
//! 1. subscribes to the room's input topic `ce-game/wall/<room>/in` and receives post intents as
//!    authenticated mesh pubsub messages (each carries the verified author NodeId);
//! 2. enforces, deterministically, **total order** (a gap-free monotonic `seq` per accepted post),
//!    **exactly-once** ((identity, nonce) dedup) and a **per-identity rate limit** — the three
//!    guarantees a CRDT provably cannot give for an ordered feed;
//! 3. **mirrors** every accepted message into a `ce-coord` single-writer replicated log
//!    ([`coord::RoomLog`] over [`ce_coord::RVec`]) so the wall is genuine distributed-coordination
//!    state a second process can follow;
//! 4. broadcasts an authoritative [`wire::WallState`] on `ce-game/wall/<room>/state` (SSE-realtime
//!    to browsers via the node bridge) whenever the room changes;
//! 5. **replicates** the room to a content-addressed object every few seconds (failover), and
//! 6. periodically **seals** a canonical log commit against the PoW chain (tamper-proof guestbook +
//!    contribution credits).
//!
//! Because each room owns a disjoint topic set and a disjoint ce-coord log, many rooms / many
//! backend processes host one logical wall across the whole mesh with no shared write state — the
//! horizontal-scale substrate. A client posts to the room owner **nearest** it (latency), discovered
//! via the DHT service record.
//!
//! The library half (`log`, `shard`, `wire`, `room`, `snapshot`, `consensus`) is pure and fully
//! unit-tested; this module adds the thin mesh I/O loop the binary drives.

pub mod consensus;
pub mod coord;
pub mod director;
pub mod log;
pub mod room;
pub mod shard;
pub mod snapshot;
pub mod wire;

use std::collections::HashMap;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use anyhow::{anyhow, Result};
use ce_coord::Coord;
use ce_rs::CeClient;

pub use log::{Wall, DEFAULT_CAPACITY};
pub use room::topics;
pub use shard::RoomId;

/// Default per-identity post rate limit in milliseconds. The authoritative clock (not wall-clock)
/// measures it, so it is reproducible across hosts and survives failover.
pub const DEFAULT_RATE_MS: u64 = 6000;

/// Configuration for hosting one room's authoritative cell.
#[derive(Debug, Clone)]
pub struct RoomConfig {
    /// Which room this cell owns.
    pub room: RoomId,
    /// Authoritative tick rate (Hz) — drives the clock that drains rate limits and paces broadcasts.
    pub hz: u32,
    /// Per-identity post rate limit (ms).
    pub rate_ms: u64,
    /// Ring capacity — newest messages kept live in the room.
    pub capacity: usize,
    /// How often (ticks) to re-advertise the room service in the DHT.
    pub advertise_every: u64,
    /// **Replication:** how often (ticks) to snapshot the room to a content-addressed object. `0`
    /// disables. At 10 Hz, `50` is ~5s.
    pub snapshot_every: u64,
    /// **Consensus:** how often (ticks) to seal the log commit against the chain. `0` disables. At
    /// 10 Hz, `300` is ~30s.
    pub seal_every: u64,
    /// How long (ms) an author is considered "live" after its last message, for the poster count.
    pub liveness_ms: u64,
    /// **State:** mirror accepted messages into a ce-coord `RVec` replicated log. Best-effort; if the
    /// coordination layer is unavailable the authoritative pubsub path still runs.
    pub mirror_coord: bool,
}

impl Default for RoomConfig {
    fn default() -> Self {
        RoomConfig {
            room: RoomId::new("main"),
            hz: 10,
            rate_ms: DEFAULT_RATE_MS,
            capacity: DEFAULT_CAPACITY,
            advertise_every: 50,
            snapshot_every: 50,
            seal_every: 300,
            liveness_ms: 8000,
            mirror_coord: true,
        }
    }
}

fn now_ms() -> u64 {
    SystemTime::now().duration_since(UNIX_EPOCH).map(|d| d.as_millis() as u64).unwrap_or(0)
}

/// Host a room's authoritative cell until `shutdown` resolves.
///
/// The real single-writer loop: subscribe to the room's input topic, advertise the room for
/// discovery, drain the node's inbound stream applying each authenticated post to the [`Wall`] (the
/// only place total order, exactly-once and rate limit are decided), mirror each accepted message
/// into the ce-coord replicated log, broadcast a fresh snapshot when the room changes, and on timers
/// replicate + seal. The stream is reconnected with backoff and I/O failures are logged but never
/// crash the loop — a transient mesh hiccup must not drop a room.
pub async fn run_room(
    ce: &CeClient,
    cfg: RoomConfig,
    shutdown: impl std::future::Future<Output = ()>,
) -> Result<()> {
    use futures_util::StreamExt as _;

    let host_id = ce.status().await.map(|s| s.node_id).unwrap_or_else(|_| "local".to_string());
    let in_topic = topics::input(&cfg.room);
    let state_topic = topics::state(&cfg.room);
    let service = topics::service(&cfg.room);

    ce.subscribe(&in_topic).await?;
    if let Err(e) = ce.advertise_service(&service).await {
        tracing::warn!(error = %e, "initial advertise_service failed (continuing)");
    }

    // STATE: open the ce-coord single-writer replicated log for this room (best-effort).
    let room_log = if cfg.mirror_coord {
        match Coord::with_client(ce.clone()).await {
            Ok(coord) => match coord::RoomLog::writer(&coord, &cfg.room).await {
                Ok(rl) => {
                    tracing::info!(room = %cfg.room, "opened ce-coord RVec replicated log (writer)");
                    Some(rl)
                }
                Err(e) => {
                    tracing::warn!(error = %e, "ce-coord RVec writer unavailable; pubsub path only");
                    None
                }
            },
            Err(e) => {
                tracing::warn!(error = %e, "ce-coord connect failed; pubsub path only");
                None
            }
        }
    } else {
        None
    };

    let hz = cfg.hz.max(1);
    let dt_ms = (1000 / hz as u64).max(1);

    // REPLICATION / FAILOVER: adopt a prior owner's latest replicated snapshot, so the room resumes
    // from that state (and its rate limits) instead of an empty log. Best-effort.
    let mut wall = match adopt_latest_snapshot(ce, &cfg.room).await {
        Ok(Some(w)) => {
            tracing::info!(room = %cfg.room, tick = w.tick, messages = w.len(), "adopted replicated room snapshot on startup");
            w
        }
        Ok(None) => Wall::new(cfg.room.0.clone(), cfg.capacity),
        Err(e) => {
            tracing::debug!(error = %e, "snapshot adoption failed; starting fresh");
            Wall::new(cfg.room.0.clone(), cfg.capacity)
        }
    };

    // Liveness tracking for the "N here now" indicator (author NodeId -> last-seen wall-clock ms).
    let mut seen: HashMap<String, u64> = HashMap::new();

    let mut tick_timer = tokio::time::interval(Duration::from_millis(dt_ms));
    tick_timer.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);

    let mut backoff = Duration::from_millis(250);
    tokio::pin!(shutdown);

    tracing::info!(room = %cfg.room, host = %host_id, hz, rate_ms = cfg.rate_ms, "wall room hosting started");

    loop {
        let stream = match ce.messages_stream().await {
            Ok(s) => s,
            Err(e) => {
                tracing::warn!(error = %e, "messages_stream open failed; backing off");
                tokio::select! {
                    _ = &mut shutdown => return Ok(()),
                    _ = tokio::time::sleep(backoff) => {}
                }
                backoff = (backoff * 2).min(Duration::from_secs(10));
                continue;
            }
        };
        backoff = Duration::from_millis(250);
        tokio::pin!(stream);

        loop {
            tokio::select! {
                _ = &mut shutdown => {
                    tracing::info!(room = %cfg.room, "shutdown requested; stopping room");
                    return Ok(());
                }

                // Fixed-rate authoritative clock tick.
                _ = tick_timer.tick() => {
                    wall.advance(dt_ms);

                    // Periodic re-advertise (DHT provider records expire).
                    if wall.tick.is_multiple_of(cfg.advertise_every)
                        && let Err(e) = ce.advertise_service(&service).await
                    {
                        tracing::debug!(error = %e, "re-advertise failed (transient)");
                    }

                    // REPLICATION: snapshot off the tick on a clone so blob I/O never stalls the loop.
                    if cfg.snapshot_every > 0 && wall.tick.is_multiple_of(cfg.snapshot_every) && !wall.is_empty() {
                        let ce2 = ce.clone();
                        let snap_wall = wall.clone();
                        tokio::spawn(async move {
                            if let Err(e) = director::replicate_snapshot(&ce2, &snap_wall).await {
                                tracing::debug!(error = %e, "snapshot replication failed (transient)");
                            }
                        });
                    }

                    // CONSENSUS: periodically seal the log commit against the PoW chain.
                    if cfg.seal_every > 0 && wall.tick.is_multiple_of(cfg.seal_every) && !wall.is_empty() {
                        let ce2 = ce.clone();
                        let seal_wall = wall.clone();
                        let host2 = host_id.clone();
                        tokio::spawn(async move {
                            if let Err(e) = director::seal_log(&ce2, &seal_wall, &host2).await {
                                tracing::debug!(error = %e, "log seal failed (transient)");
                            }
                        });
                    }
                }

                // Inbound mesh messages: authenticated post intents.
                item = stream.next() => match item {
                    Some(Ok(m)) => {
                        if m.topic != in_topic {
                            continue;
                        }
                        let payload = match m.payload() {
                            Ok(p) => p,
                            Err(e) => { tracing::debug!(error = %e, "bad payload hex"); continue; }
                        };
                        let msg = match wire::ClientMsg::decode(&payload) {
                            Ok(msg) => msg,
                            Err(e) => { tracing::debug!(error = %e, from = %m.from, "undecodable client msg"); continue; }
                        };
                        seen.insert(m.from.clone(), now_ms());
                        match room::apply_client_msg(&mut wall, &m.from, msg, cfg.rate_ms) {
                            room::Applied::Bye => { seen.remove(&m.from); }
                            room::Applied::Posted(seq) => {
                                tracing::debug!(from = %m.from, seq, "accepted post; mirroring + broadcasting");
                                // STATE: mirror the accepted message into the ce-coord replicated log.
                                if let Some(rl) = &room_log
                                    && let Some(msg) = wall.messages.back()
                                    && let Err(e) = rl.append(msg).await
                                {
                                    tracing::debug!(error = %e, "ce-coord append failed (transient)");
                                }
                                broadcast(ce, &state_topic, &wall, &host_id, live_count(&seen, cfg.liveness_ms)).await;
                            }
                            // Hello / rejected -> still send a snapshot so a new joiner (or a rejected
                            // author learning its rate limit) immediately sees authoritative state.
                            room::Applied::Hello | room::Applied::Rejected(_) => {
                                broadcast(ce, &state_topic, &wall, &host_id, live_count(&seen, cfg.liveness_ms)).await;
                            }
                        }
                    }
                    Some(Err(e)) => { tracing::warn!(error = %e, "message stream error; reconnecting"); break; }
                    None => { tracing::warn!("message stream ended; reconnecting"); break; }
                }
            }
        }
    }
}

/// Count authors seen within `liveness_ms` of now.
fn live_count(seen: &HashMap<String, u64>, liveness_ms: u64) -> u32 {
    let now = now_ms();
    seen.values().filter(|&&t| now.saturating_sub(t) <= liveness_ms).count() as u32
}

/// Build and publish an authoritative snapshot of the room (best-effort).
async fn broadcast(ce: &CeClient, state_topic: &str, wall: &Wall, host: &str, posters: u32) {
    let snap = room::build_snapshot(wall, host, posters, now_ms());
    match snap.encode() {
        Ok(bytes) => {
            if let Err(e) = ce.publish(state_topic, &bytes).await {
                tracing::debug!(error = %e, "snapshot publish failed (transient)");
            }
        }
        Err(e) => tracing::warn!(error = %e, "snapshot encode failed"),
    }
}

/// Discover the NodeId of a backend currently owning `room`, if any (via the DHT service record).
pub async fn discover_owner(ce: &CeClient, room: &RoomId) -> Result<Option<String>> {
    let owners = ce.find_service(&topics::service(room)).await?;
    Ok(owners.into_iter().next())
}

/// **Replication / failover:** find the freshest replicated snapshot for `room` and restore its
/// [`Wall`], or `None` if no replica is announced in a short listening window.
pub async fn adopt_latest_snapshot(ce: &CeClient, room: &RoomId) -> Result<Option<Wall>> {
    use futures_util::StreamExt as _;

    let topic = director::snapshot_topic(room);
    ce.subscribe(&topic).await?;

    let mut best: Option<director::SnapshotAnnounce> = None;
    let listen = async {
        if let Ok(stream) = ce.messages_stream().await {
            tokio::pin!(stream);
            while let Some(Ok(m)) = stream.next().await {
                if m.topic != topic {
                    continue;
                }
                if let Ok(bytes) = m.payload()
                    && let Ok(ann) = serde_json::from_slice::<director::SnapshotAnnounce>(&bytes)
                    && best.as_ref().map(|b| ann.head > b.head).unwrap_or(true)
                {
                    best = Some(ann);
                }
            }
        }
    };
    let _ = tokio::time::timeout(Duration::from_secs(6), listen).await;

    match best {
        Some(ann) => Ok(Some(director::restore_snapshot(ce, &ann.cid).await?)),
        None => Ok(None),
    }
}

/// Convenience: connect to the local node and host `room` forever (until ctrl-c).
pub async fn host_local(room: RoomId, hz: u32, rate_ms: u64) -> Result<()> {
    let ce = CeClient::local();
    if !ce.health().await.unwrap_or(false) {
        return Err(anyhow!(
            "local CE node is not reachable at {} — start it with `ce start`",
            ce.base_url()
        ));
    }
    let cfg = RoomConfig { room, hz, rate_ms, ..Default::default() };
    run_room(&ce, cfg, async {
        let _ = tokio::signal::ctrl_c().await;
    })
    .await
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn topic_names_are_room_keyed() {
        let r = RoomId::new("main");
        assert!(topics::input(&r).ends_with("/in"));
        assert!(topics::state(&r).ends_with("/state"));
        assert_ne!(topics::input(&RoomId::new("a")), topics::input(&RoomId::new("b")));
    }

    #[test]
    fn default_config_is_sane() {
        let c = RoomConfig::default();
        assert_eq!(c.hz, 10);
        assert!(c.rate_ms > 0);
        assert!(c.advertise_every > 0);
        assert!(c.mirror_coord);
        assert!(c.capacity > 0);
    }

    #[test]
    fn live_count_respects_liveness_window() {
        let mut seen = HashMap::new();
        let now = now_ms();
        seen.insert("fresh".to_string(), now);
        seen.insert("stale".to_string(), now.saturating_sub(20_000));
        assert_eq!(live_count(&seen, 8000), 1);
    }

    #[test]
    fn now_ms_is_nonzero() {
        assert!(now_ms() > 0);
    }
}
