//! The LiveKit transport of MSC4195.

use base64::Engine as _;
use base64::engine::general_purpose::STANDARD_NO_PAD;
use sha2::{Digest, Sha256};

use crate::Transport;

/// The transport type of the MSC.
pub const TRANSPORT_TYPE: &str = "m.livekit";

/// The transport type deployed clients and servers actually use. Some clients
/// reject a whole membership that carries [`TRANSPORT_TYPE`] instead, so this
/// is the one to send in the room-state format.
pub const LEGACY_TRANSPORT_TYPE: &str = "livekit";

/// A LiveKit SFU as a homeserver advertises it or a member publishes on it.
///
/// At least one of `url` and `service_url` is present.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct LivekitTransport<'a> {
    /// The WebSocket URL of the SFU. Tokens for it come from the homeserver.
    pub url: Option<&'a str>,
    /// The base URL of a standalone token service, from before homeservers
    /// handed out tokens themselves.
    pub service_url: Option<&'a str>,
    /// The homeserver that operates the SFU at `url`, when it is not that of
    /// the member publishing there.
    pub server_name: Option<&'a str>,
}

impl<'a> LivekitTransport<'a> {
    /// Reads a transport as a LiveKit one. `None` if it is of another type or
    /// lacks what a LiveKit transport needs.
    pub fn from_transport(transport: &'a Transport) -> Option<Self> {
        if transport.kind != TRANSPORT_TYPE && transport.kind != LEGACY_TRANSPORT_TYPE {
            return None;
        }
        let string = |name: &str| match transport.properties.get(name) {
            None => Some(None),
            Some(value) => value.as_str().map(Some),
        };
        let url = string("url")?;
        let service_url = string("livekit_service_url")?;
        let server_name = string("server_name")?;
        if url.is_none() && (service_url.is_none() || server_name.is_some()) {
            return None;
        }
        Some(Self {
            url,
            service_url,
            server_name,
        })
    }
}

/// Picks the LiveKit transport to use out of a list: the first of the MSC's
/// type, otherwise the first of the legacy type.
pub fn select(transports: &[Transport]) -> Option<&Transport> {
    let mut livekit = transports
        .iter()
        .filter(|t| LivekitTransport::from_transport(t).is_some());
    let first = livekit.next()?;
    if first.kind == TRANSPORT_TYPE {
        return Some(first);
    }
    Some(livekit.find(|t| t.kind == TRANSPORT_TYPE).unwrap_or(first))
}

/// The identity a member has on an SFU reached through its `url`: a hash of
/// the sender and the member id, so that the SFU learns neither.
pub fn participant_identity(sender: &str, member_id: &str) -> String {
    hashed_pair(sender, member_id)
}

/// The identity a member has on an SFU reached through a standalone token
/// service: the user and device ids in the clear.
pub fn legacy_participant_identity(sender: &str, device_id: &str) -> String {
    format!("{sender}:{device_id}")
}

/// The identities a member may have on the SFUs of the transports it
/// publishes on. Which one depends on how the member got its token, so look
/// for any.
pub fn identities(
    transports: &[Transport],
    user_id: &str,
    device_id: &str,
    member_id: &str,
) -> Vec<String> {
    let livekit = || {
        transports
            .iter()
            .filter_map(LivekitTransport::from_transport)
    };
    let mut identities = Vec::new();
    if livekit().any(|t| t.url.is_some()) {
        identities.push(participant_identity(user_id, member_id));
    }
    if livekit().any(|t| t.service_url.is_some()) {
        identities.push(legacy_participant_identity(user_id, device_id));
    }
    identities
}

/// Unpadded base64 of the SHA-256 of the canonical JSON array of two strings.
fn hashed_pair(first: &str, second: &str) -> String {
    // For an array of strings serde_json's compact output is canonical JSON.
    let canonical = serde_json::json!([first, second]).to_string();
    STANDARD_NO_PAD.encode(Sha256::digest(canonical.as_bytes()))
}

#[cfg(test)]
mod tests {
    use serde_json::json;

    use super::*;

    fn transport(value: serde_json::Value) -> Transport {
        serde_json::from_value(value).unwrap()
    }

    #[test]
    fn hashes_match_the_test_vectors_of_the_msc() {
        assert_eq!(
            hashed_pair("!roomid:example.com", "slot1234"),
            "O8437W3+jmzMVjoIP3tNwbm+XxHQk2iKpOA7aqw3qSc"
        );
        assert_eq!(
            participant_identity("@alice:example.com", "memberABC"),
            "M3VnsLXrkbxIDINXO64u8PZzFyD9ZYFiQULR2dshWYs"
        );
    }

    #[test]
    fn reads_the_transport_variants() {
        let both = transport(json!({
            "type": "livekit",
            "url": "wss://sfu.example.com",
            "livekit_service_url": "https://jwt.example.com",
        }));
        assert_eq!(
            LivekitTransport::from_transport(&both),
            Some(LivekitTransport {
                url: Some("wss://sfu.example.com"),
                service_url: Some("https://jwt.example.com"),
                server_name: None,
            })
        );

        for invalid in [
            json!({ "type": "livekit" }),
            json!({ "type": "other", "url": "wss://sfu.example.com" }),
            json!({ "type": "m.livekit", "url": 1 }),
            json!({ "type": "livekit", "livekit_service_url": "https://j", "server_name": "a" }),
        ] {
            assert_eq!(LivekitTransport::from_transport(&transport(invalid)), None);
        }
    }

    #[test]
    fn selection_prefers_the_type_of_the_msc() {
        let transports = [
            transport(json!({ "type": "other" })),
            transport(json!({ "type": "livekit", "url": "wss://legacy" })),
            transport(json!({ "type": "m.livekit", "url": "wss://stable" })),
        ];
        assert_eq!(select(&transports), Some(&transports[2]));
        assert_eq!(select(&transports[..2]), Some(&transports[1]));
        assert_eq!(select(&transports[..1]), None);
    }
}
