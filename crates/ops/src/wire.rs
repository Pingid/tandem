//! What travels between client and server. Every request has an id; the reply
//! echoes it, which is how `Client::receive` knows what a reply is for.
//! TODO: fold into sqlite_sync's protocol so ops and sync share one transport.

use serde::{Deserialize, Serialize};

pub type ReqId = u64;

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct ClientMsg {
    pub id: ReqId,
    pub op: String,
    pub args: serde_json::Value,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum ServerMsg {
    Reply {
        id: ReqId,
        output: serde_json::Value,
    },
    Error {
        id: ReqId,
        message: String,
    },
    /// Unsolicited, no id: data this client syncs changed elsewhere, so sync
    /// now. For transports that can push (WebSocket, SSE).
    Changed,
}
