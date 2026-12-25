//! The LiveKit transport of MSC4195.

use base64::Engine as _;
use base64::engine::general_purpose::STANDARD_NO_PAD;
use serde::Serialize;
use serde_json::Value;
use sha2::{Digest, Sha256};

use crate::{Slot, Transport};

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

/// What to ask a homeserver for to get into the LiveKit room of a call on
/// one SFU: the body of a `get_token` request. The token that comes back is
/// good for publishing there, if the SFU allows us to, and for subscribing.
#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
pub struct TokenRequest {
    /// The WebSocket URL of the SFU.
    pub url: String,
    /// The room the call is in.
    pub room_id: String,
    /// The slot of the call: see [`Slot::slot_id`].
    pub slot_id: String,
    /// The id our own membership goes by.
    pub member_id: String,
    /// The homeserver the SFU belongs to, when it is not our own.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub server_name: Option<String>,
}

impl TokenRequest {
    /// The request for the SFU a member publishes on, which is where to
    /// find its media. `None` if the member's transport is not an SFU that
    /// hands out tokens this way.
    ///
    /// `publisher` is the Matrix ID of that member, and `user_id` and
    /// `member_id` are our own: the latter is the id of our membership. For
    /// our own SFU the two users are the same.
    pub fn new(
        transport: &Transport,
        publisher: &str,
        room_id: &str,
        slot: &Slot,
        user_id: &str,
        member_id: &str,
    ) -> Option<Self> {
        let livekit = LivekitTransport::from_transport(transport)?;
        let server_of = |user: &str| user.split_once(':').map(|(_, server)| server.to_owned());
        let server_name = match livekit.server_name {
            Some(server_name) => Some(server_name.to_owned()),
            None => server_of(publisher),
        };
        Some(Self {
            url: livekit.url?.to_owned(),
            room_id: room_id.to_owned(),
            slot_id: slot.slot_id(),
            member_id: member_id.to_owned(),
            // Our own homeserver is what a homeserver assumes.
            server_name: server_name.filter(|server| Some(server) != server_of(user_id).as_ref()),
        })
    }
}

/// What to ask a standalone token service for, the way of getting into an
/// SFU from before homeservers handed out tokens: the body to `POST` to
/// `sfu/get` under the transport's `livekit_service_url`. The answer has the
/// `url` of the SFU and the `jwt` that lets us in.
///
/// `openid_token` is what the homeserver's `openid/request_token` gave (see
/// [`openid_token_request`]), by which the service checks who we are.
pub fn legacy_token_request(room_id: &str, device_id: &str, openid_token: &Value) -> Value {
    serde_json::json!({
        "room": room_id,
        "device_id": device_id,
        "openid_token": openid_token,
    })
}

/// The field that says which token service an OpenID token is for: see
/// [`openid_token_request`].
pub const OPENID_AUDIENCE: &str = "net.oele.openid_audience";

/// What to `POST` to the homeserver's `openid/request_token` for a token to
/// show to the standalone token service at `service_url`.
///
/// An OpenID token of Matrix does not say who it is for, so a service that
/// is shown one can pass for us at another. This says it in a field of our
/// own, [`OPENID_AUDIENCE`]: the URL of the service, without a slash at the
/// end. A homeserver that knows the field gives it back in its
/// `openid/userinfo`, by which a service can turn away a token that was meant
/// for another. Other homeservers pass over it.
pub fn openid_token_request(service_url: &str) -> Value {
    serde_json::json!({ OPENID_AUDIENCE: service_url.trim_end_matches('/') })
}

/// The standalone token services a homeserver vouches for in its
/// `/.well-known/matrix/client`: the `livekit_service_url` of each LiveKit
/// focus there.
pub fn vouched_service_urls(well_known: &Value) -> Vec<&str> {
    ["m.rtc_foci", "org.matrix.msc4143.rtc_foci"]
        .into_iter()
        .filter_map(|name| well_known[name].as_array())
        .flatten()
        .filter(|focus| {
            matches!(
                focus["type"].as_str(),
                Some(TRANSPORT_TYPE | LEGACY_TRANSPORT_TYPE)
            )
        })
        .filter_map(|focus| focus["livekit_service_url"].as_str())
        .collect()
}

/// Whether a standalone token service may see our OpenID token, which
/// proves to whoever holds it, for a while, that they are us. The service
/// of another member's transport is named by that member, who may be anyone
/// in the room; so it gets the token only if it is one of `own`, the
/// transports of our own homeserver, or, over HTTPS, one that the
/// homeserver of that member vouches for (`vouched`, see
/// [`vouched_service_urls`]). A member who runs that homeserver can have it
/// vouch for anything: to show the token to nobody like that, pass nothing
/// for `vouched`.
pub fn may_show_openid_token(service_url: &str, own: &[Transport], vouched: &[&str]) -> bool {
    let same = |other: &str| other.trim_end_matches('/') == service_url.trim_end_matches('/');
    let ours = own.iter().any(|transport| {
        LivekitTransport::from_transport(transport)
            .and_then(|livekit| livekit.service_url)
            .is_some_and(same)
    });
    let https = service_url
        .get(..8)
        .is_some_and(|scheme| scheme.eq_ignore_ascii_case("https://"));
    ours || (https && vouched.iter().copied().any(same))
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
    fn reads_the_token_services_a_homeserver_vouches_for() {
        let well_known = json!({
            "m.homeserver": { "base_url": "https://matrix.example.org" },
            "m.rtc_foci": [{ "type": "m.livekit", "livekit_service_url": "https://a.example.org" }],
            "org.matrix.msc4143.rtc_foci": [
                { "type": "livekit", "livekit_service_url": "https://b.example.org" },
                { "type": "other", "livekit_service_url": "https://c.example.org" },
                { "type": "livekit" },
            ],
        });
        assert_eq!(
            vouched_service_urls(&well_known),
            ["https://a.example.org", "https://b.example.org"]
        );
        assert_eq!(vouched_service_urls(&json!([])), [] as [&str; 0]);
    }

    #[test]
    fn shows_our_openid_token_only_to_services_someone_vouches_for() {
        let own = [transport(json!({
            "type": "livekit",
            "livekit_service_url": "http://localhost:8080/",
        }))];
        let vouched = ["https://jwt.example.org/", "http://plain.example.org"];
        // Our own homeserver's, whatever its scheme.
        assert!(may_show_openid_token("http://localhost:8080", &own, &[]));
        // One the member's homeserver names, over HTTPS only.
        assert!(may_show_openid_token(
            "https://jwt.example.org",
            &own,
            &vouched
        ));
        assert!(may_show_openid_token(
            "HTTPS://jwt.example.org/",
            &own,
            &["HTTPS://jwt.example.org"]
        ));
        assert!(!may_show_openid_token(
            "http://plain.example.org",
            &own,
            &vouched
        ));
        // One the member made up.
        assert!(!may_show_openid_token(
            "https://evil.example.org",
            &own,
            &vouched
        ));
        assert!(!may_show_openid_token("https://jwt.example.org", &[], &[]));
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
    fn asks_for_a_token_for_the_sfu_of_a_member() {
        let room_call = Slot::room_call();
        let request = |transport, publisher| {
            TokenRequest::new(
                &transport,
                publisher,
                "!r:a.org",
                &room_call,
                "@me:a.org",
                "@me:a.org:DEV",
            )
        };
        let ours = transport(json!({ "type": "livekit", "url": "wss://sfu.a.org" }));
        assert_eq!(
            serde_json::to_value(request(ours.clone(), "@me:a.org")).unwrap(),
            json!({
                "url": "wss://sfu.a.org",
                "room_id": "!r:a.org",
                "slot_id": "m.call#ROOM",
                "member_id": "@me:a.org:DEV",
            })
        );

        // The SFU of a member from elsewhere belongs to its homeserver,
        // unless the member says whose it is.
        let theirs = request(ours, "@them:b.org:8448").unwrap();
        assert_eq!(theirs.server_name.as_deref(), Some("b.org:8448"));
        let borrowed = transport(json!({
            "type": "m.livekit",
            "url": "wss://sfu.c.org",
            "server_name": "c.org",
        }));
        let theirs = request(borrowed, "@them:b.org").unwrap();
        assert_eq!(theirs.server_name.as_deref(), Some("c.org"));

        let service_only =
            transport(json!({ "type": "livekit", "livekit_service_url": "https://j" }));
        assert_eq!(request(service_only, "@me:a.org"), None);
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
