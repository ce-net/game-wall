//! Director — the thin **mesh I/O** layer that turns the pure decision modules ([`crate::shard`],
//! [`crate::snapshot`], [`crate::consensus`]) into real CE SDK calls. Everything testable lives in
//! those pure modules; this module is deliberately small and is the only place that touches the
//! network, so each showcased capability maps to a concrete `ce-rs` call:
//!
//! | Showcase | What the director does | SDK call |
//! |---|---|---|
//! | **Distribution** | place a room's authoritative log cell on a chosen node | [`CeClient::mesh_deploy`] |
//! | **Latency** | gather capacity + measured RTT, score, pick the closest capable host | [`CeClient::atlas`], [`CeClient::netgraph`] |
//! | **Concurrency** | rendezvous-hash a room to an owner so many rooms spread across the mesh | (pure: [`crate::shard::room_owner`]) |
//! | **Replication** | snapshot log state to a content-addressed object, advertise + announce the CID | [`CeClient::put_object`], [`CeClient::advertise_service`], [`CeClient::publish`] |
//! | **Consensus** | seal the log commit's CID against the PoW beacon, broadcast the seal | [`CeClient::put_object`], [`CeClient::beacon`], [`CeClient::publish`] |
//! | **Economy** | open a payment channel to a hosting node and sign per-post receipts | [`CeClient::channel_open`], [`CeClient::sign_receipt`] |
//!
//! These are `async` and hit the local node, so they are not unit-tested here (the deterministic
//! logic they wrap is). Failures are returned to the caller, which logs and continues — a transient
//! mesh hiccup must never take a room down.

use std::collections::HashMap;

use anyhow::{Context, Result};
use ce_rs::{Amount, BidSpec, CeClient};

use crate::consensus::{LogCommit, Seal};
use crate::log::Wall;
use crate::room::topics;
use crate::shard::{best_host, nearest_owner, room_owner, HostCandidate, RoomId};
use crate::snapshot::WallSnapshot;

/// Minimum capacity the director requires of a host before it will place a room cell there.
pub const MIN_CORES: u32 = 1;
/// Minimum memory (MB) the director requires of a host before placing a room cell.
pub const MIN_MEM_MB: u32 = 64;

/// Build the [`HostCandidate`] set from the live node view: the capacity atlas (cores/mem/load and
/// the `wall` self-tag that signals "I can host a room cell") joined with the latency graph (RTT per
/// peer). This is the **latency + distribution** input that `best_host`/`nearest_owner`/`room_owner`
/// all consume.
pub async fn gather_candidates(ce: &CeClient) -> Result<Vec<HostCandidate>> {
    let atlas = ce.atlas().await.context("atlas")?;
    let rtt: HashMap<String, f64> = match ce.netgraph().await {
        Ok(edges) => edges.into_iter().map(|e| (e.peer, e.rtt_ms)).collect(),
        Err(e) => {
            tracing::debug!(error = %e, "netgraph unavailable; placing without measured latency");
            HashMap::new()
        }
    };

    Ok(atlas
        .into_iter()
        .map(|a| HostCandidate {
            rtt_ms: rtt.get(&a.node_id).copied(),
            // A node advertises hostability with the `wall` tag; absent that we still consider any
            // general-purpose node capable, so a fresh mesh with no wall-tagged nodes can host.
            can_host: a.has_tag("wall") || a.has_tag("docker") || a.has_tag("linux") || a.tags.is_empty(),
            node_id: a.node_id,
            cpu_cores: a.cpu_cores,
            mem_mb: a.mem_mb,
            running_jobs: a.running_jobs,
        })
        .collect())
}

/// **Concurrency / distribution:** coordinator-free shard assignment — of the currently-capable
/// hosts, which one owns `room` by rendezvous hash. Every node computes the same answer, so a busy
/// wall's rooms spread evenly across the mesh with no scheduler. `None` if no host is capable.
pub async fn room_owner_node(ce: &CeClient, room: &RoomId) -> Result<Option<String>> {
    let cands = gather_candidates(ce).await?;
    let ids: Vec<String> = cands
        .into_iter()
        .filter(|c| c.is_capable(MIN_CORES, MIN_MEM_MB))
        .map(|c| c.node_id)
        .collect();
    Ok(room_owner(&room.0, &ids).map(|s| s.to_string()))
}

/// **Distribution + latency:** decide where a room's authoritative log cell *should* run,
/// latency-first. Returns the chosen host NodeId, or `None` if no candidate is capable.
pub async fn choose_host(ce: &CeClient, _room: &RoomId) -> Result<Option<String>> {
    let cands = gather_candidates(ce).await?;
    Ok(best_host(&cands, MIN_CORES, MIN_MEM_MB).map(|c| c.node_id.clone()))
}

/// **Distribution:** place the cell that hosts `room` on `node_id` over the mesh (`mesh_deploy`).
/// The deployed cell runs `game-wall host --room <room>` — the very binary this crate builds — so
/// the authoritative single-writer for that shard runs on the chosen node, not on a client.
///
/// `image` carries the `game-wall` binary; `grant` is an optional CE capability token authorizing
/// the deploy on the target. Returns the host-assigned job id.
pub async fn deploy_room_cell(
    ce: &CeClient,
    node_id: &str,
    room: &RoomId,
    image: &str,
    duration_secs: u64,
    bid: Amount,
    grant: Option<&str>,
) -> Result<String> {
    let spec = BidSpec {
        image: image.to_string(),
        cmd: vec!["game-wall".into(), "host".into(), "--room".into(), room.0.clone()],
        cpu_cores: MIN_CORES,
        mem_mb: MIN_MEM_MB as u64,
        duration_secs,
        bid,
    };
    let job_id = ce
        .mesh_deploy(node_id, &spec, grant)
        .await
        .with_context(|| format!("mesh_deploy room {room} on {node_id}"))?;
    tracing::info!(%room, node_id, job_id, "deployed authoritative room cell on chosen host");
    Ok(job_id)
}

/// A client's latency-aware owner pick: of the nodes currently advertising `room`, the **nearest**
/// one to post to (lowest measured RTT). `None` if nobody hosts the room.
pub async fn nearest_room_owner(ce: &CeClient, room: &RoomId) -> Result<Option<String>> {
    let owners = ce.find_service(&topics::service(room)).await.context("find_service")?;
    if owners.is_empty() {
        return Ok(None);
    }
    let rtt: HashMap<String, f64> = match ce.netgraph().await {
        Ok(edges) => edges.into_iter().map(|e| (e.peer, e.rtt_ms)).collect(),
        Err(_) => HashMap::new(),
    };
    Ok(nearest_owner(&owners, &rtt).map(|s| s.to_string()))
}

/// **Replication:** snapshot a room to a content-addressed object, **pin** it for redundancy,
/// advertise that this node holds a recent replica, and announce the fresh CID on the room's
/// snapshot topic. Returns the CID. Every node that later fetches the CID caches it — so each holder
/// is a CDN edge and a new owner can pull the latest state from any of them.
pub async fn replicate_snapshot(ce: &CeClient, wall: &Wall) -> Result<String> {
    let snap = WallSnapshot::capture(wall);
    let bytes = snap.encode().context("encode snapshot")?;
    let cid = ce.put_object(&bytes).await.context("put_object snapshot")?;
    let room = RoomId::new(wall.room.clone());
    if let Err(e) = ce.advertise_service(&snapshot_service(&room)).await {
        tracing::debug!(error = %e, "snapshot-service advertise failed (continuing)");
    }
    let ann = SnapshotAnnounce { cid: cid.clone(), tick: snap.tick, head: snap.next_seq };
    if let Ok(b) = serde_json::to_vec(&ann)
        && let Err(e) = ce.publish(&snapshot_topic(&room), &b).await
    {
        tracing::debug!(error = %e, "snapshot CID announce failed (continuing)");
    }
    tracing::debug!(room = %wall.room, cid, tick = snap.tick, "replicated room snapshot to blob store");
    Ok(cid)
}

/// Restore a [`Wall`] from a replicated snapshot object by CID — what a new owner calls after taking
/// over a room so it resumes from the last replicated state with bounded loss instead of empty.
pub async fn restore_snapshot(ce: &CeClient, cid: &str) -> Result<Wall> {
    let bytes = ce.get_object(cid).await.with_context(|| format!("get_object {cid}"))?;
    let snap = WallSnapshot::decode(&bytes).context("decode snapshot")?;
    tracing::info!(cid, tick = snap.tick, messages = snap.messages.len(), "restored room from replicated snapshot");
    Ok(snap.restore())
}

/// DHT service name under which holders of a room's latest replica advertise.
pub fn snapshot_service(room: &RoomId) -> String {
    format!("{}/snap", topics::service(room))
}

/// Pubsub topic a host announces each freshly-replicated snapshot's CID on.
pub fn snapshot_topic(room: &RoomId) -> String {
    format!("{}/snap", topics::service(room))
}

/// An announcement that a fresh snapshot exists: its content id, the tick, and the head seq it
/// captures (so a standby adopts the freshest).
#[derive(Debug, Clone, serde::Serialize, serde::Deserialize, PartialEq, Eq)]
pub struct SnapshotAnnounce {
    pub cid: String,
    pub tick: u64,
    pub head: u64,
}

/// **Consensus:** seal a room's canonical log commit against the PoW chain and broadcast the
/// [`Seal`], so the guestbook history and per-author contributions are verifiable by a stranger and
/// unforgeable by the host.
pub async fn seal_log(ce: &CeClient, wall: &Wall, host: &str) -> Result<Seal> {
    let commit = LogCommit::from_wall(wall);
    let bytes = commit.encode().context("encode commit")?;
    let cid = ce.put_object(&bytes).await.context("put_object commit")?;
    let beacon = ce.beacon().await.context("beacon")?;
    let seal = Seal::seal(&commit, &cid, beacon.height, &beacon.hash, host);
    let frame = seal.encode().context("encode seal")?;
    ce.publish(&seal_topic(&RoomId::new(wall.room.clone())), &frame).await.context("publish seal")?;
    tracing::info!(room = %wall.room, cid, height = beacon.height, digest = seal.digest, "sealed tamper-proof guestbook against the PoW chain");
    Ok(seal)
}

/// The room's seal topic: where the host broadcasts [`Seal`]s and clients listen to render the
/// verified, chain-anchored log commitment.
pub fn seal_topic(room: &RoomId) -> String {
    format!("{}/seal", topics::service(room))
}

/// **Economy / marketplace:** open a payment channel from this client to the `host` that runs a
/// room, funding `capacity` credits with an `expiry_height` deadline. Returns the channel id. A
/// client then [`sign_post_receipt`]s incrementally as it posts, paying the host per action — the
/// marketplace angle that makes hosting a room a paid service rather than charity.
pub async fn open_hosting_channel(
    ce: &CeClient,
    host: &str,
    capacity: Amount,
    expiry_height: u64,
) -> Result<String> {
    let id = ce
        .channel_open(host, capacity, expiry_height)
        .await
        .with_context(|| format!("channel_open to room host {host}"))?;
    tracing::info!(host, channel_id = %id, "opened hosting payment channel for room posts");
    Ok(id)
}

/// **Economy:** sign an off-chain receipt authorizing `cumulative` total credits to `host` on
/// `channel_id` — called after each accepted post, so the author pays the hosting node per action.
pub async fn sign_post_receipt(
    ce: &CeClient,
    channel_id: &str,
    host: &str,
    cumulative: Amount,
) -> Result<()> {
    let r = ce.sign_receipt(channel_id, host, cumulative).await.context("sign_receipt for post")?;
    tracing::debug!(channel_id, host, cumulative = %r.cumulative, "signed per-post payment receipt");
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    // The director is wired SDK I/O; its deterministic decisions are tested in shard/snapshot/
    // consensus. These pin the pure string/topic helpers clients and standby owners must agree on.

    #[test]
    fn seal_topic_is_room_scoped_and_stable() {
        let a = RoomId::new("main");
        assert!(seal_topic(&a).ends_with("/seal"));
        assert!(seal_topic(&a).starts_with(&topics::service(&a)));
        assert_ne!(seal_topic(&a), seal_topic(&RoomId::new("tokyo")));
    }

    #[test]
    fn snapshot_service_is_distinct_from_owner_service() {
        let r = RoomId::new("main");
        assert!(snapshot_service(&r).ends_with("/snap"));
        assert_ne!(snapshot_service(&r), topics::service(&r));
    }
}
