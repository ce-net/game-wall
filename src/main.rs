//! game-wall binary — host CE Wall rooms over the mesh, or **place** a room's authoritative cell on
//! the best mesh node. Connects to the local CE node (`http://127.0.0.1:8844`, the libp2p mesh).
//!
//! ```text
//! ce start                                  # the local node must be running
//! game-wall host --room main                # host one room here (authoritative single writer)
//! game-wall host --room main --room tokyo   # host several rooms (shards) from one process
//! game-wall place --room tokyo --image ce-net/game-wall:latest
//!                                           # atlas-guided: pick the best host and deploy the cell
//! game-wall owner --room tokyo              # which node rendezvous-hash assigns this room to
//! game-wall nearest --room tokyo            # the nearest live owner of this room (client view)
//! ```

use anyhow::{anyhow, Result};
use ce_rs::{Amount, CeClient};
use clap::{Parser, Subcommand};
use game_wall::{director, run_room, RoomConfig, RoomId, DEFAULT_RATE_MS};

#[derive(Parser, Debug)]
#[command(name = "game-wall", about = "Authoritative, distributed mesh backend for CE Wall")]
struct Args {
    /// Override the local node base URL (defaults to the SDK's 127.0.0.1:8844).
    #[arg(long, env = "CE_BASE_URL", global = true)]
    base_url: Option<String>,

    #[command(subcommand)]
    cmd: Option<Cmd>,

    /// Back-compat: `game-wall --room main` with no subcommand hosts the room(s) locally.
    #[arg(long = "room", global = true)]
    rooms: Vec<String>,

    /// Authoritative tick rate (Hz). Used by `host`.
    #[arg(long, default_value_t = 10, global = true)]
    hz: u32,
}

#[derive(Subcommand, Debug)]
enum Cmd {
    /// Host one or more rooms locally (authoritative single-writer log runs in this process).
    Host {
        /// Room(s) to host. Repeat to host several shards from one process.
        #[arg(long = "room", default_values_t = vec!["main".to_string()])]
        rooms: Vec<String>,
        /// Authoritative tick rate (Hz).
        #[arg(long, default_value_t = 10)]
        hz: u32,
        /// Per-identity post rate limit (ms).
        #[arg(long, default_value_t = DEFAULT_RATE_MS)]
        rate_ms: u64,
    },
    /// DISTRIBUTION + LATENCY: pick the best mesh host (lowest latency, capable) and deploy the
    /// room's authoritative cell there over the mesh.
    Place {
        /// Room to place.
        #[arg(long)]
        room: String,
        /// Container image carrying the `game-wall` binary to run as the cell.
        #[arg(long, default_value = "ce-net/game-wall:latest")]
        image: String,
        /// How long the deployed cell should run (seconds).
        #[arg(long, default_value_t = 3600)]
        duration_secs: u64,
        /// Credits to fund the deploy with.
        #[arg(long, default_value_t = 100)]
        bid: u64,
        /// Optional CE capability token authorizing the deploy on the target host.
        #[arg(long)]
        grant: Option<String>,
    },
    /// CONCURRENCY: print the node that rendezvous-hash assigns this room to (coordinator-free).
    Owner {
        #[arg(long)]
        room: String,
    },
    /// LATENCY (client view): print the nearest live owner of this room.
    Nearest {
        #[arg(long)]
        room: String,
    },
}

#[tokio::main]
async fn main() -> Result<()> {
    tracing_subscriber::fmt()
        .with_env_filter(
            tracing_subscriber::EnvFilter::try_from_default_env()
                .unwrap_or_else(|_| tracing_subscriber::EnvFilter::new("info")),
        )
        .init();

    let args = Args::parse();
    let ce = match &args.base_url {
        Some(url) => CeClient::new(url.clone()),
        None => CeClient::local(),
    };

    if !ce.health().await.unwrap_or(false) {
        return Err(anyhow!(
            "local CE node is not reachable at {} — start it with `ce start` first",
            ce.base_url()
        ));
    }

    match args.cmd {
        None => {
            let rooms = if args.rooms.is_empty() { vec!["main".to_string()] } else { args.rooms.clone() };
            host_rooms(&ce, rooms, args.hz, DEFAULT_RATE_MS).await
        }
        Some(Cmd::Host { rooms, hz, rate_ms }) => host_rooms(&ce, rooms, hz, rate_ms).await,
        Some(Cmd::Place { room, image, duration_secs, bid, grant }) => {
            let room = RoomId::new(room);
            let host = director::choose_host(&ce, &room)
                .await?
                .ok_or_else(|| anyhow!("no capable host found in the atlas for room {room}"))?;
            let job_id = director::deploy_room_cell(
                &ce,
                &host,
                &room,
                &image,
                duration_secs,
                Amount::from_credits(bid),
                grant.as_deref(),
            )
            .await?;
            println!("placed room {room} on host {host} (job {job_id})");
            Ok(())
        }
        Some(Cmd::Owner { room }) => {
            let room = RoomId::new(room);
            match director::room_owner_node(&ce, &room).await? {
                Some(owner) => println!("room {room} -> shard owner {owner}"),
                None => println!("room {room}: no capable host in the atlas"),
            }
            Ok(())
        }
        Some(Cmd::Nearest { room }) => {
            let room = RoomId::new(room);
            match director::nearest_room_owner(&ce, &room).await? {
                Some(owner) => println!("room {room}: nearest live owner {owner}"),
                None => println!("room {room}: no live owner advertising the room"),
            }
            Ok(())
        }
    }
}

/// Host every requested room concurrently; ctrl-c shuts all of them down. Each room runs its own
/// authoritative single-writer log (an independent shard), mirrors to ce-coord, replicates, seals.
async fn host_rooms(ce: &CeClient, rooms: Vec<String>, hz: u32, rate_ms: u64) -> Result<()> {
    let shutdown = tokio_shutdown();
    let mut handles = Vec::new();
    for room in rooms {
        let ce = ce.clone();
        let mut sd = shutdown.clone();
        handles.push(tokio::spawn(async move {
            let cfg = RoomConfig { room: RoomId::new(room.clone()), hz, rate_ms, ..Default::default() };
            if let Err(e) = run_room(&ce, cfg, async move { sd.changed().await.ok(); }).await {
                tracing::error!(room = %room, error = %e, "room exited with error");
            }
        }));
    }
    for h in handles {
        let _ = h.await;
    }
    Ok(())
}

/// A broadcast that fires once on ctrl-c, so every room task can await its own receiver.
fn tokio_shutdown() -> tokio::sync::watch::Receiver<bool> {
    let (tx, rx) = tokio::sync::watch::channel(false);
    tokio::spawn(async move {
        let _ = tokio::signal::ctrl_c().await;
        let _ = tx.send(true);
    });
    rx
}
