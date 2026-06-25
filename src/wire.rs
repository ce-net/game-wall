//! JSON wire types exchanged between the browser client and a room's authoritative host over the
//! mesh (gossipsub pubsub via the local node). Two directions:
//!
//! * client -> host on `ce-game/wall/<room>/in`: [`ClientMsg`] (a post intent or hello/bye).
//! * host -> all on `ce-game/wall/<room>/state`: a [`WallState`] snapshot of the room log.
//!
//! The wire **never carries the author's id**: the node delivers the authenticated sender NodeId
//! with every message, so the host trusts identity from the mesh, not the payload. A client cannot
//! post as someone else or dodge its own rate limit by claiming another id.

use serde::{Deserialize, Serialize};

use crate::log::Message;

/// A message a client publishes to a room's input topic. Tagged by `t` so the host can switch.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "t")]
pub enum ClientMsg {
    /// "I'm here" — lets the host count live posters and re-send a snapshot to a new joiner.
    #[serde(rename = "hello")]
    Hello,
    /// Post `body` under display `name`, with a client-chosen `nonce` for exactly-once dedup.
    #[serde(rename = "post")]
    Post { name: String, body: String, nonce: u64 },
    /// Leaving — drop my liveness.
    #[serde(rename = "bye")]
    Bye,
}

impl ClientMsg {
    /// Decode from raw payload bytes (the node carries payloads hex-encoded; the SDK decodes the
    /// hex, these are the resulting bytes).
    pub fn decode(bytes: &[u8]) -> anyhow::Result<Self> {
        Ok(serde_json::from_slice(bytes)?)
    }

    /// Encode to raw payload bytes.
    pub fn encode(&self) -> anyhow::Result<Vec<u8>> {
        Ok(serde_json::to_vec(self)?)
    }
}

/// One message in a wire snapshot — the author NodeId is authenticated; the client derives a hue.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct MsgView {
    pub seq: u64,
    pub by: String,
    pub name: String,
    pub body: String,
    #[serde(rename = "at")]
    pub at_tick: u64,
}

impl From<&Message> for MsgView {
    fn from(m: &Message) -> Self {
        MsgView { seq: m.seq, by: m.by.clone(), name: m.name.clone(), body: m.body.clone(), at_tick: m.at_tick }
    }
}

/// The authoritative snapshot of one room that the host broadcasts. Tagged `t:"wall"` so the
/// frontend can switch on the frame.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct WallState {
    #[serde(rename = "t")]
    pub tag: StateTag,
    /// Host NodeId that produced this snapshot (the room's current authority).
    pub host: String,
    /// Room name.
    pub room: String,
    /// Authoritative tick.
    pub tick: u64,
    /// The next seq to be assigned — the length of the global timeline (including evicted messages).
    pub head: u64,
    /// The live messages, oldest-first (the room keeps a bounded ring).
    pub messages: Vec<MsgView>,
    /// Number of live posters the host has seen recently (for the "N here now" indicator).
    pub posters: u32,
    /// Host wall-clock ms, so a client can estimate RTT to the authority.
    pub ts: u64,
}

/// The single state-frame tag.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, Default)]
pub enum StateTag {
    #[serde(rename = "wall")]
    #[default]
    Wall,
}

impl WallState {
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

    #[test]
    fn client_msg_roundtrips_and_tags() {
        for m in [
            ClientMsg::Hello,
            ClientMsg::Post { name: "Bob".into(), body: "hi".into(), nonce: 42 },
            ClientMsg::Bye,
        ] {
            let bytes = m.encode().unwrap();
            assert_eq!(ClientMsg::decode(&bytes).unwrap(), m);
        }
        let v: serde_json::Value =
            serde_json::from_slice(&ClientMsg::Post { name: "n".into(), body: "b".into(), nonce: 9 }.encode().unwrap())
                .unwrap();
        assert_eq!(v["t"], "post");
        assert_eq!(v["nonce"], 9);
    }

    #[test]
    fn wall_state_roundtrips_and_tags() {
        let s = WallState {
            tag: StateTag::Wall,
            host: "hostX".into(),
            room: "main".into(),
            tick: 9,
            head: 3,
            messages: vec![MsgView { seq: 2, by: "alice".into(), name: "A".into(), body: "hi".into(), at_tick: 1 }],
            posters: 4,
            ts: 123,
        };
        let bytes = s.encode().unwrap();
        assert_eq!(WallState::decode(&bytes).unwrap(), s);
        let v: serde_json::Value = serde_json::from_slice(&bytes).unwrap();
        assert_eq!(v["t"], "wall", "frontend switches on t === 'wall'");
        assert_eq!(v["head"], 3);
    }
}
