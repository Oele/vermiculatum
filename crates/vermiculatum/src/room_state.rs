//! Call membership kept in room state, the format deployed clients use.
//!
//! Every device in a call has one state event of type [`EVENT_TYPE`], under
//! a state key of its own ([`state_key`]). While joined, its content is a
//! [`MemberContent`]; an empty content means the device has left. A joined
//! membership also lapses by itself once its `expires` has run out, which
//! bounds how long a device that vanished stays visible in the call.

use serde::{Deserialize, Serialize};
use serde_json::{Map, Value};

use crate::livekit::{self, LivekitTransport};
use crate::{Slot, Transport};

/// The type of the membership state event.
pub const EVENT_TYPE: &str = "org.matrix.msc3401.call.member";

/// How long a membership stays valid when it does not say so itself, and
/// what we ask for by default: four hours.
pub const DEFAULT_EXPIRES_MS: u64 = 4 * 60 * 60 * 1000;

/// The content of the membership event of a joined device.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct MemberContent {
    /// The application of the slot, `m.call` for calls.
    pub application: String,
    /// The id of the slot. Empty for the call of the room itself.
    pub call_id: String,
    /// The device this membership is of.
    pub device_id: String,
    /// How the member picks an SFU. Nobody reads it anymore but clients
    /// reject memberships without it.
    pub focus_active: FocusActive,
    /// The transports the member publishes on.
    #[serde(default)]
    pub foci_preferred: Vec<Transport>,
    /// When the member joined, on events that update a membership. Absent on
    /// the event that started it, whose own timestamp counts.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub created_ts: Option<u64>,
    /// How long after the join the membership stops being valid.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub expires: Option<u64>,
    /// Whether the call belongs to the room or a user. Always `m.room`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub scope: Option<String>,
    /// What kind of call the member means this to be: `audio` or `video`.
    #[serde(
        rename = "m.call.intent",
        default,
        skip_serializing_if = "Option::is_none"
    )]
    pub intent: Option<String>,
    /// The id the member goes by on the media backend.
    #[serde(
        rename = "membershipID",
        default,
        skip_serializing_if = "Option::is_none"
    )]
    pub membership_id: Option<String>,
    /// Anything else, which is the application's own.
    #[serde(flatten)]
    pub other: Map<String, Value>,
}

/// The `focus_active` of a [`MemberContent`].
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct FocusActive {
    /// The transport type the selection is about.
    #[serde(rename = "type")]
    pub kind: String,
    /// The properties specific to the type.
    #[serde(flatten)]
    pub properties: Map<String, Value>,
}

impl MemberContent {
    /// The content with which a device joins a slot, or with `created_ts`
    /// updates the membership it has had since then.
    ///
    /// LiveKit transports are published under the legacy type whatever type
    /// they were advertised as: see [`livekit::LEGACY_TRANSPORT_TYPE`].
    pub fn new(
        user_id: &str,
        device_id: &str,
        slot: &Slot,
        transports: &[Transport],
        expires_ms: u64,
        created_ts: Option<u64>,
    ) -> Self {
        let foci_preferred = transports
            .iter()
            .cloned()
            .map(|mut transport| {
                if LivekitTransport::from_transport(&transport).is_some() {
                    livekit::LEGACY_TRANSPORT_TYPE.clone_into(&mut transport.kind);
                }
                transport
            })
            .collect();
        let mut focus_properties = Map::new();
        focus_properties.insert("focus_selection".to_owned(), "multi_sfu".into());
        Self {
            application: slot.application.clone(),
            call_id: slot.id.clone(),
            device_id: device_id.to_owned(),
            focus_active: FocusActive {
                kind: livekit::LEGACY_TRANSPORT_TYPE.to_owned(),
                properties: focus_properties,
            },
            foci_preferred,
            created_ts,
            expires: Some(expires_ms),
            scope: Some("m.room".to_owned()),
            intent: None,
            membership_id: Some(livekit::legacy_participant_identity(user_id, device_id)),
            other: Map::new(),
        }
    }

    /// Reads the content of a membership event. `None` for the empty content
    /// of a device that has left.
    pub fn parse(content: &Value) -> Result<Option<Self>, serde_json::Error> {
        if content.as_object().is_some_and(Map::is_empty) {
            return Ok(None);
        }
        Self::deserialize(content).map(Some)
    }
}

/// The state key under which a device keeps its membership of a slot.
///
/// Room versions without owned state keys do not let a user send a state key
/// that starts with their own ID plus more, hence the underscore in front
/// for those: see [`has_owned_state_keys`].
pub fn state_key(user_id: &str, device_id: &str, slot: &Slot, owned_state_keys: bool) -> String {
    let prefix = if owned_state_keys { "" } else { "_" };
    format!(
        "{prefix}{user_id}_{device_id}_{}{}",
        slot.application, slot.id
    )
}

/// Whether a room version lets users own the state keys that start with
/// their ID (MSC3757, MSC3779).
pub fn has_owned_state_keys(room_version: &str) -> bool {
    ["org.matrix.msc3757", "org.matrix.msc3779"]
        .iter()
        .filter_map(|prefix| room_version.strip_prefix(prefix))
        .any(|rest| !rest.starts_with(|c: char| c.is_ascii_alphanumeric() || c == '_'))
}

/// A membership state event as it is in the room.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct MemberEvent {
    /// The ID of the event.
    pub event_id: String,
    /// The user who sent it.
    pub sender: String,
    /// When the sender's homeserver says it was sent, in milliseconds.
    pub origin_server_ts: u64,
    /// Its content.
    pub content: Value,
}

/// A device that has joined a slot, as read from its membership event.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Membership {
    /// The event this was read from.
    pub event_id: String,
    /// The user in the call.
    pub user_id: String,
    /// When the device joined, in milliseconds.
    pub created_ts: u64,
    /// The content of the event.
    pub content: MemberContent,
}

impl Membership {
    /// Reads a membership event. `None` if the device has left.
    pub fn from_event(event: &MemberEvent) -> Result<Option<Self>, serde_json::Error> {
        Ok(MemberContent::parse(&event.content)?.map(|content| Self {
            event_id: event.event_id.clone(),
            user_id: event.sender.clone(),
            created_ts: content.created_ts.unwrap_or(event.origin_server_ts),
            content,
        }))
    }

    /// The device in the call.
    pub fn device_id(&self) -> &str {
        &self.content.device_id
    }

    /// The slot the device has joined.
    pub fn slot(&self) -> Slot {
        Slot {
            application: self.content.application.clone(),
            id: self.content.call_id.clone(),
        }
    }

    /// The moment the membership stops being valid, in milliseconds.
    pub fn expires_ts(&self) -> u64 {
        self.created_ts
            .saturating_add(self.content.expires.unwrap_or(DEFAULT_EXPIRES_MS))
    }

    /// Whether the membership has lapsed, going by our own clock.
    pub fn is_expired(&self, now_ms: u64) -> bool {
        self.expires_ts() <= now_ms
    }

    /// The transports the member publishes on.
    pub fn transports(&self) -> &[Transport] {
        &self.content.foci_preferred
    }

    /// The transport to find the member's media on: the LiveKit one if there
    /// is one, otherwise the first.
    pub fn transport(&self) -> Option<&Transport> {
        livekit::select(self.transports()).or_else(|| self.transports().first())
    }

    /// The identities the member may have on the SFUs of its transports.
    /// Which one depends on how the member got its token, so look for any.
    pub fn livekit_identities(&self) -> Vec<String> {
        let legacy = livekit::legacy_participant_identity(&self.user_id, self.device_id());
        let livekit = || {
            self.transports()
                .iter()
                .filter_map(LivekitTransport::from_transport)
        };
        let mut identities = Vec::new();
        if livekit().any(|t| t.url.is_some()) {
            let member_id = self.content.membership_id.as_deref().unwrap_or(&legacy);
            identities.push(livekit::participant_identity(&self.user_id, member_id));
        }
        if livekit().any(|t| t.service_url.is_some()) {
            identities.push(legacy);
        }
        identities
    }
}

/// The devices that are in a slot at `now_ms`, longest in the call first,
/// given the membership events of the room. Events that cannot be read count
/// as not joined.
pub fn memberships<'a>(
    events: impl IntoIterator<Item = &'a MemberEvent>,
    slot: &Slot,
    now_ms: u64,
) -> Vec<Membership> {
    let mut joined: Vec<_> = events
        .into_iter()
        .filter_map(|event| Membership::from_event(event).ok().flatten())
        .filter(|m| m.content.application == slot.application && m.content.call_id == slot.id)
        .filter(|m| !m.is_expired(now_ms))
        .collect();
    joined.sort_by_key(|m| m.created_ts);
    joined
}

#[cfg(test)]
mod tests {
    use serde_json::json;

    use super::*;

    fn livekit_transport() -> Transport {
        serde_json::from_value(json!({
            "type": "m.livekit",
            "url": "wss://sfu.example.com",
            "livekit_service_url": "https://jwt.example.com",
        }))
        .unwrap()
    }

    fn event(sender: &str, ts: u64, content: Value) -> MemberEvent {
        MemberEvent {
            event_id: format!("${sender}{ts}"),
            sender: sender.to_owned(),
            origin_server_ts: ts,
            content,
        }
    }

    #[test]
    fn join_content_is_what_other_clients_expect() {
        let content = MemberContent::new(
            "@alice:example.com",
            "DEVICE",
            &Slot::room_call(),
            &[livekit_transport()],
            1000,
            None,
        );
        assert_eq!(
            serde_json::to_value(&content).unwrap(),
            json!({
                "application": "m.call",
                "call_id": "",
                "device_id": "DEVICE",
                "focus_active": { "type": "livekit", "focus_selection": "multi_sfu" },
                "foci_preferred": [{
                    "type": "livekit",
                    "url": "wss://sfu.example.com",
                    "livekit_service_url": "https://jwt.example.com",
                }],
                "expires": 1000,
                "scope": "m.room",
                "membershipID": "@alice:example.com:DEVICE",
            })
        );
    }

    #[test]
    fn state_keys() {
        let slot = Slot::room_call();
        assert_eq!(
            state_key("@alice:example.com", "DEVICE", &slot, false),
            "_@alice:example.com_DEVICE_m.call"
        );
        assert_eq!(
            state_key("@alice:example.com", "DEVICE", &slot, true),
            "@alice:example.com_DEVICE_m.call"
        );
        assert!(has_owned_state_keys("org.matrix.msc3757.11"));
        assert!(has_owned_state_keys("org.matrix.msc3779"));
        assert!(!has_owned_state_keys("org.matrix.msc37570"));
        assert!(!has_owned_state_keys("12"));
    }

    #[test]
    fn reads_who_is_in_the_call() {
        let join = |device: &str, extra: Value| {
            let mut content = json!({
                "application": "m.call",
                "call_id": "",
                "device_id": device,
                "focus_active": { "type": "livekit", "focus_selection": "multi_sfu" },
                "foci_preferred": [{ "type": "livekit", "livekit_service_url": "https://j" }],
            });
            content
                .as_object_mut()
                .unwrap()
                .extend(extra.as_object().unwrap().clone());
            content
        };
        let events = [
            event("@late:x", 300, join("L", json!({}))),
            event("@left:x", 100, json!({})),
            event("@early:x", 400, join("E", json!({ "created_ts": 100 }))),
            event("@expired:x", 100, join("X", json!({ "expires": 50 }))),
            event(
                "@elsewhere:x",
                100,
                join("O", json!({ "call_id": "other" })),
            ),
            event("@broken:x", 100, json!({ "application": "m.call" })),
        ];

        let joined = memberships(&events, &Slot::room_call(), 200);
        let users: Vec<_> = joined.iter().map(|m| m.user_id.as_str()).collect();
        assert_eq!(users, ["@early:x", "@late:x"]);
        assert_eq!(joined[1].expires_ts(), 300 + DEFAULT_EXPIRES_MS);
        assert_eq!(joined[1].livekit_identities(), ["@late:x:L"]);
        assert_eq!(joined[1].transport(), joined[1].transports().first());
    }

    #[test]
    fn a_member_with_an_sfu_url_also_has_the_hashed_identity() {
        let content = MemberContent::new(
            "@a:x",
            "D",
            &Slot::room_call(),
            &[livekit_transport()],
            1,
            None,
        );
        let event = event("@a:x", 1, serde_json::to_value(content).unwrap());
        let membership = Membership::from_event(&event).unwrap().unwrap();
        assert_eq!(
            membership.livekit_identities(),
            [
                livekit::participant_identity("@a:x", "@a:x:D"),
                "@a:x:D".to_owned()
            ]
        );
    }
}
