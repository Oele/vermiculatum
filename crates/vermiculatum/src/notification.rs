//! Telling the other members of a room that a call has started (MSC4075).
//!
//! The first device in a call sends one event of type [`EVENT_TYPE`] to the
//! room. Clients of the users it mentions ring, or just notify, for as long
//! as its lifetime lasts. The [`crate::call`] driver sends it when asked to;
//! what is here is for that and for clients that want to ring themselves.

use serde::{Deserialize, Serialize};
use serde_json::Value;

use crate::Slot;

/// The type of the notification event, an ordinary room event.
pub const EVENT_TYPE: &str = "org.matrix.msc4075.rtc.notification";

/// How long a notification is good for unless it says otherwise.
pub const DEFAULT_LIFETIME_MS: u64 = 90_000;

/// The longest a notification is good for, whatever it says.
pub const MAX_LIFETIME_MS: u64 = 2 * 60 * 1000;

/// How far the sender's clock may be ahead of its homeserver's before the
/// homeserver's time counts instead.
const MAX_SENDER_TS_AHEAD_MS: u64 = 20_000;

/// How insistent a notification is meant to be.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Kind {
    /// Ring, as for a phone call.
    Ring,
    /// Notify, as for a message.
    Notification,
}

/// Who a notification is for.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct Mentions {
    /// Everyone in the room.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub room: bool,
    /// These users.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub user_ids: Vec<String>,
}

/// The content of a notification event.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Notification {
    /// The slot of the call: see [`Slot::slot_id`]. Older clients leave it
    /// out and only refer to their membership.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub slot_id: Option<String>,
    /// Who it is for.
    #[serde(rename = "m.mentions")]
    pub mentions: Mentions,
    /// How insistent it is meant to be: see [`Notification::kind`]. Newer
    /// clients decide that for themselves, older ones do not ring without.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub notification_type: Option<String>,
    /// What kind of call it is: `audio` or `video`.
    #[serde(
        rename = "m.call.intent",
        default,
        skip_serializing_if = "Option::is_none"
    )]
    pub intent: Option<String>,
    /// When the sender made the event, by its own clock.
    pub sender_ts: u64,
    /// How long after that the notification is good for.
    pub lifetime: u64,
    /// The membership event of the sender, as an `m.reference` relation.
    #[serde(
        rename = "m.relates_to",
        default,
        skip_serializing_if = "Option::is_none"
    )]
    pub relates_to: Option<Value>,
}

impl Notification {
    /// A notification for everyone in the room that the device with the
    /// given membership event has started a call.
    pub fn new(
        slot: &Slot,
        kind: Kind,
        intent: Option<String>,
        membership_event_id: &str,
        now_ms: u64,
    ) -> Self {
        Self {
            slot_id: Some(slot.slot_id()),
            mentions: Mentions {
                room: true,
                user_ids: Vec::new(),
            },
            notification_type: Some(
                match kind {
                    Kind::Ring => "ring",
                    Kind::Notification => "notification",
                }
                .to_owned(),
            ),
            intent,
            sender_ts: now_ms,
            lifetime: DEFAULT_LIFETIME_MS,
            relates_to: Some(serde_json::json!({
                "rel_type": "m.reference",
                "event_id": membership_event_id,
            })),
        }
    }

    /// Reads the content of a notification event.
    pub fn parse(content: &Value) -> Result<Self, serde_json::Error> {
        Self::deserialize(content)
    }

    /// How insistent the notification is meant to be, if it says so in a
    /// way we know.
    pub fn kind(&self) -> Option<Kind> {
        match self.notification_type.as_deref()? {
            "ring" => Some(Kind::Ring),
            "notification" => Some(Kind::Notification),
            _ => None,
        }
    }

    /// The membership event the notification refers to, if it says.
    pub fn membership_event_id(&self) -> Option<&str> {
        let relation = self.relates_to.as_ref()?;
        (relation["rel_type"] == "m.reference").then_some(())?;
        relation["event_id"].as_str()
    }

    /// When the notification stops being good, given when the sender's
    /// homeserver says the event was sent.
    pub fn expires_ts(&self, origin_server_ts: u64, now_ms: u64) -> u64 {
        let ahead = self.sender_ts.saturating_sub(origin_server_ts);
        let basis = if ahead > MAX_SENDER_TS_AHEAD_MS {
            origin_server_ts
        } else {
            self.sender_ts
        };
        basis
            .saturating_add(self.lifetime.min(MAX_LIFETIME_MS))
            .min(now_ms.saturating_add(MAX_LIFETIME_MS))
    }

    /// Whether the notification is one to act on now for the given user:
    /// it is from someone else, has not run out, and mentions the user or
    /// the room. Whether the user is in the call already, or has declined,
    /// is for the caller to know.
    pub fn is_for(&self, user_id: &str, sender: &str, origin_server_ts: u64, now_ms: u64) -> bool {
        sender != user_id
            && now_ms < self.expires_ts(origin_server_ts, now_ms)
            && (self.mentions.room || self.mentions.user_ids.iter().any(|id| id == user_id))
    }
}

#[cfg(test)]
mod tests {
    use serde_json::json;

    use super::*;

    #[test]
    fn rings_the_room_about_our_membership() {
        let notification = Notification::new(
            &Slot::room_call(),
            Kind::Ring,
            Some("video".to_owned()),
            "$membership",
            1000,
        );
        assert_eq!(
            serde_json::to_value(&notification).unwrap(),
            json!({
                "slot_id": "m.call#ROOM",
                "m.mentions": { "room": true },
                "notification_type": "ring",
                "m.call.intent": "video",
                "sender_ts": 1000,
                "lifetime": 90_000,
                "m.relates_to": { "rel_type": "m.reference", "event_id": "$membership" },
            })
        );
        assert_eq!(notification.membership_event_id(), Some("$membership"));
    }

    #[test]
    fn knows_who_a_notification_is_for_and_until_when() {
        let content = json!({
            "m.mentions": { "user_ids": ["@me:x"] },
            "sender_ts": 1000,
            "lifetime": 600_000,
        });
        let notification = Notification::parse(&content).unwrap();
        assert!(notification.is_for("@me:x", "@them:x", 1000, 2000));
        assert!(!notification.is_for("@other:x", "@them:x", 1000, 2000));
        assert!(!notification.is_for("@me:x", "@me:x", 1000, 2000));
        // Never good for more than two minutes, whatever it says.
        assert_eq!(notification.expires_ts(1000, 2000), 121_000);
        assert!(notification.is_for("@me:x", "@them:x", 1000, 120_000));
        assert!(!notification.is_for("@me:x", "@them:x", 1000, 121_000));
        // A kind we do not know is no reason to ignore it.
        assert_eq!(notification.kind(), None);
        let mut odd = content.clone();
        odd["notification_type"] = json!("shout");
        assert_eq!(Notification::parse(&odd).unwrap().kind(), None);
        odd["notification_type"] = json!("ring");
        assert_eq!(Notification::parse(&odd).unwrap().kind(), Some(Kind::Ring));
        // A sender whose clock runs ahead is held to its homeserver's.
        let early = Notification {
            sender_ts: 500_000,
            lifetime: 10_000,
            ..notification
        };
        assert_eq!(early.expires_ts(1000, 2000), 11_000);

        assert!(Notification::parse(&json!({ "sender_ts": 1, "lifetime": 1 })).is_err());
    }
}
