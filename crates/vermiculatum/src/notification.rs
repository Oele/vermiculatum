//! Telling the other members of a room that a call has started (MSC4075).
//!
//! The first device in a call sends one event of type [`EVENT_TYPE`] to the
//! room. Clients of the users it mentions ring, or just notify, for as long
//! as its lifetime lasts. The [`crate::call`] driver sends it when asked to;
//! what is here is for that and for clients that want to ring themselves.
//!
//! MSC4075 now calls the event an invite, of type [`STABLE_EVENT_TYPE`]: a
//! sticky event keyed on its slot, which its sender takes back by sending
//! one with nothing but that key, and which a user turns down with a sticky
//! event of type [`STABLE_DECLINE_EVENT_TYPE`]. It has no
//! `notification_type` any more: whether to ring is the receiving client's
//! choice, such as ringing in a direct chat and notifying in a group. Until
//! the MSC is accepted, [`EVENT_TYPE`] is its unstable name, so content of
//! the newer shape may come under it, and newer clients already send it
//! sticky. [`Received::parse`] reads both names and both shapes, and also
//! [`EARLIER_STABLE_EVENT_TYPE`], under which a client built on ruma sends
//! it. What a call sends stays an ordinary [`EVENT_TYPE`] event with a
//! `notification_type`, since that is what Element X rings for.
//!
//! [`Invite::decline`] makes the event that turns an invite down, and
//! [`Invite::slot_allows`] says whether what the room says of its slot
//! leaves it to act on.

use serde::de::Error as _;
use serde::{Deserialize, Serialize};
use serde_json::Value;

use crate::{Slot, SlotState};

/// The type of the notification event, as deployed clients send it: an
/// ordinary room event from older ones, a sticky one from newer ones.
pub const EVENT_TYPE: &str = "org.matrix.msc4075.rtc.notification";

/// The type MSC4075 gives the notification, which it calls an invite: a
/// sticky event whose sticky key is its slot. Read, but not sent.
pub const STABLE_EVENT_TYPE: &str = "m.rtc.invite";

/// The stable name an earlier iteration of MSC4075 gave the notification.
/// Ruma still sends it under this name, so clients built on matrix-rust-sdk
/// may too. It is read as [`EVENT_TYPE`] is.
pub const EARLIER_STABLE_EVENT_TYPE: &str = "m.rtc.notification";

/// The type of the event that turns a notification down, as deployed clients
/// send it (from MSC4310).
pub const DECLINE_EVENT_TYPE: &str = "org.matrix.msc4310.rtc.decline";

/// The type MSC4075 gives the event that turns a notification down.
pub const STABLE_DECLINE_EVENT_TYPE: &str = "m.rtc.decline";

/// How long a notification is good for unless it says otherwise.
pub const DEFAULT_LIFETIME_MS: u64 = 90_000;

/// The longest a notification is good for, whatever it says.
pub const MAX_LIFETIME_MS: u64 = 2 * 60 * 1000;

/// How long to keep a decline sticky. MSC4075 asks for no less than the
/// lifetime of the invite it declines, which is never more than this, and
/// matrix-js-sdk sends its declines for as long.
pub const DECLINE_STICKY_DURATION_MS: u64 = MAX_LIFETIME_MS;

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
            && self.mentions(user_id)
    }

    fn mentions(&self, user_id: &str) -> bool {
        self.mentions.room || self.mentions.user_ids.iter().any(|id| id == user_id)
    }
}

/// What an event of type [`EVENT_TYPE`], [`STABLE_EVENT_TYPE`] or
/// [`EARLIER_STABLE_EVENT_TYPE`] says.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Received {
    /// A notification that a call has started, or an invite to it.
    Invite(Invite),
    /// Its sender takes back what it sent under this sticky key, which is
    /// the slot of the call. A notification that was redacted is taken back
    /// as well.
    Withdrawn {
        /// The sticky key, which is the slot ID.
        sticky_key: String,
    },
}

impl Received {
    /// Reads an event of type [`EVENT_TYPE`], [`STABLE_EVENT_TYPE`] or
    /// [`EARLIER_STABLE_EVENT_TYPE`].
    ///
    /// Content of either shape is read under any of these names. The older
    /// shape has a `notification_type` and may refer to the sender's
    /// membership instead of its slot; the newer one has a sticky key equal
    /// to its slot ID, which [`STABLE_EVENT_TYPE`] requires. The other two
    /// names are read by the same rules. A notification has to mention the
    /// room or at least one user.
    ///
    /// # Errors
    ///
    /// If the event is of another type, or its content is not one of these.
    pub fn parse(event_type: &str, content: &Value) -> Result<Self, serde_json::Error> {
        let stable = match event_type {
            EVENT_TYPE | EARLIER_STABLE_EVENT_TYPE => false,
            STABLE_EVENT_TYPE => true,
            _ => return Err(invalid("not a call notification")),
        };
        let fields = content
            .as_object()
            .ok_or_else(|| invalid("not an object"))?;
        let sticky_key = sticky_key(content)?.map(ToOwned::to_owned);
        if let Some(sticky_key) = &sticky_key
            && fields.keys().all(|key| STICKY_KEYS.contains(&key.as_str()))
        {
            return Ok(Self::Withdrawn {
                sticky_key: sticky_key.clone(),
            });
        }
        let notification = Notification::parse(content)?;
        if !notification.mentions.room && notification.mentions.user_ids.is_empty() {
            return Err(invalid("mentions neither the room nor anyone"));
        }
        match (&notification.slot_id, &sticky_key) {
            (Some(slot_id), Some(key)) if slot_id != key => {
                return Err(invalid("the sticky key is not the slot ID"));
            }
            (None, _) | (_, None) if stable => {
                return Err(invalid("an invite needs a slot ID and a sticky key"));
            }
            _ => {}
        }
        Ok(Self::Invite(Invite {
            notification,
            sticky_key,
            stable,
        }))
    }
}

/// A notification that a call has started, read from an event of either
/// name: see [`Received::parse`].
///
/// Whether to ring for it or just notify is for the client to decide, as
/// MSC4075 has it now, such as ringing in a direct chat and notifying in a
/// group. [`kind`](Self::kind) says what an older sender asked for.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Invite {
    notification: Notification,
    sticky_key: Option<String>,
    stable: bool,
}

impl Invite {
    /// What it says.
    pub fn notification(&self) -> &Notification {
        &self.notification
    }

    /// The slot of the call, if it says. An older sender may only refer to
    /// its membership: see [`membership_event_id`](Self::membership_event_id).
    pub fn slot_id(&self) -> Option<&str> {
        self.notification
            .slot_id
            .as_deref()
            .or(self.sticky_key.as_deref())
    }

    /// The key it was sent sticky under, if it was: its slot ID. A later
    /// event of its sender under the same key takes its place.
    pub fn sticky_key(&self) -> Option<&str> {
        self.sticky_key.as_deref()
    }

    /// Whether it came under [`STABLE_EVENT_TYPE`].
    pub fn is_stable(&self) -> bool {
        self.stable
    }

    /// How insistent the sender meant it to be, if it is an older one that
    /// says. Otherwise it is for the client to decide.
    pub fn kind(&self) -> Option<Kind> {
        self.notification.kind()
    }

    /// The membership event it refers to, if it says.
    pub fn membership_event_id(&self) -> Option<&str> {
        self.notification.membership_event_id()
    }

    /// When it stops being good, given when the sender's homeserver says the
    /// event was sent. Under [`EVENT_TYPE`] and [`EARLIER_STABLE_EVENT_TYPE`]
    /// the sender's clock may run up to twenty seconds ahead of its
    /// homeserver's, as the reference client allows; under
    /// [`STABLE_EVENT_TYPE`] the earlier of the two counts, as MSC4075 has
    /// it. Never more than two minutes from now.
    pub fn expires_ts(&self, origin_server_ts: u64, now_ms: u64) -> u64 {
        if !self.stable {
            return self.notification.expires_ts(origin_server_ts, now_ms);
        }
        self.notification
            .sender_ts
            .min(origin_server_ts)
            .saturating_add(self.notification.lifetime.min(MAX_LIFETIME_MS))
            .min(now_ms.saturating_add(MAX_LIFETIME_MS))
    }

    /// Whether it is one to act on now for the given user: it is from
    /// someone else, has not run out, and mentions the user or the room.
    /// Whether the state of its slot allows it is for
    /// [`slot_allows`](Self::slot_allows) to say. Whether the sender may
    /// mention the room, whether the user is in the call already or has
    /// turned it down, and whether a later event of its sender took its
    /// place, is for the caller to know.
    pub fn is_for(&self, user_id: &str, sender: &str, origin_server_ts: u64, now_ms: u64) -> bool {
        sender != user_id
            && now_ms < self.expires_ts(origin_server_ts, now_ms)
            && self.notification.mentions(user_id)
    }

    /// Whether what the room says of its slot leaves it to act on: the one
    /// [`slot_id`](Self::slot_id) names, or, for an older sender that only
    /// refers to its membership, the slot of that membership. A closed slot
    /// stops it under any name. A room without a slot event stops it only
    /// under [`STABLE_EVENT_TYPE`], as MSC4075 has it: under the older
    /// names Element X and the reference client ring for calls in rooms
    /// that have none.
    pub fn slot_allows(&self, slot: SlotState) -> bool {
        match slot {
            SlotState::Open => true,
            SlotState::Closed => false,
            SlotState::Missing => !self.stable,
        }
    }

    /// The type and content of the event with which a user turns this
    /// invite down, given its event ID: [`STABLE_DECLINE_EVENT_TYPE`] for
    /// an invite under [`STABLE_EVENT_TYPE`], [`DECLINE_EVENT_TYPE`] for
    /// one under an older name. It refers to the invite and has its event
    /// ID for a sticky key, under both names of that key, as memberships
    /// have. [`declined_event_id`] reads it.
    ///
    /// MSC4075 has it sent as a sticky event for at least the invite's
    /// lifetime, as [`MatrixClient::send_sticky_event`] does with
    /// [`DECLINE_STICKY_DURATION_MS`], and encrypted in an encrypted room.
    /// Where the homeserver has no sticky events, that fails as
    /// [`ErrorKind::Unsupported`]; the reference client then sends the
    /// same content as an ordinary event, with
    /// [`MatrixClient::send_room_event`]. That one still counts by its
    /// relation, but only for devices that see it in their timeline.
    ///
    /// [`MatrixClient::send_sticky_event`]: crate::MatrixClient::send_sticky_event
    /// [`MatrixClient::send_room_event`]: crate::MatrixClient::send_room_event
    /// [`ErrorKind::Unsupported`]: crate::ErrorKind::Unsupported
    pub fn decline(&self, event_id: &str) -> (&'static str, Value) {
        let event_type = if self.stable {
            STABLE_DECLINE_EVENT_TYPE
        } else {
            DECLINE_EVENT_TYPE
        };
        let mut content = serde_json::json!({
            "m.relates_to": { "rel_type": "m.reference", "event_id": event_id },
        });
        crate::sticky::set_sticky_key(&mut content, event_id);
        (event_type, content)
    }
}

/// The ID of the notification event that the content of an event of type
/// [`DECLINE_EVENT_TYPE`] or [`STABLE_DECLINE_EVENT_TYPE`] turns down: the
/// one its `m.reference` relation points at, which is also its sticky key
/// when it was sent sticky. `None` if it says neither, or the two differ.
pub fn declined_event_id(content: &Value) -> Option<&str> {
    let relation = &content["m.relates_to"];
    let related = (relation["rel_type"] == "m.reference")
        .then(|| relation["event_id"].as_str())
        .flatten();
    match (related, sticky_key(content).ok()?) {
        (Some(related), Some(key)) if related != key => None,
        (related, key) => related.or(key),
    }
}

/// The names of the sticky key in an event's content: MSC4354's and its
/// unstable one.
const STICKY_KEYS: [&str; 2] = ["sticky_key", "msc4354_sticky_key"];

/// The sticky key in an event's content, if it has one.
fn sticky_key(content: &Value) -> Result<Option<&str>, serde_json::Error> {
    let mut keys = STICKY_KEYS.iter().map(|name| &content[name]);
    match keys.find(|key| !key.is_null()) {
        None => Ok(None),
        Some(Value::String(key)) => Ok(Some(key)),
        Some(_) => Err(invalid("the sticky key is not a string")),
    }
}

fn invalid(message: &str) -> serde_json::Error {
    serde_json::Error::custom(message)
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

    fn read_invite(event_type: &str, content: &Value) -> Invite {
        match Received::parse(event_type, content).unwrap() {
            Received::Invite(invite) => invite,
            withdrawn @ Received::Withdrawn { .. } => panic!("expected an invite: {withdrawn:?}"),
        }
    }

    #[test]
    fn reads_an_invite_of_msc4075() {
        let content = json!({
            "slot_id": "m.call#room",
            "sender_ts": 1000,
            "lifetime": 90_000,
            "m.mentions": { "user_ids": ["@me:x"] },
            "sticky_key": "m.call#room",
        });
        let invite = read_invite(STABLE_EVENT_TYPE, &content);
        assert!(invite.is_stable());
        assert_eq!(invite.slot_id(), Some("m.call#room"));
        assert_eq!(invite.sticky_key(), Some("m.call#room"));
        // Whether to ring is up to the client.
        assert_eq!(invite.kind(), None);
        assert_eq!(invite.membership_event_id(), None);
        assert!(invite.is_for("@me:x", "@them:x", 1000, 2000));
        assert!(!invite.is_for("@other:x", "@them:x", 1000, 2000));
        assert!(!invite.is_for("@me:x", "@me:x", 1000, 2000));
        assert_eq!(invite.expires_ts(1000, 2000), 91_000);
        assert!(!invite.is_for("@me:x", "@them:x", 1000, 91_000));
        // A sender whose clock runs ahead is held to its homeserver's, by
        // however little: under this name there is no leeway.
        let ahead = with(&content, "sender_ts", json!(6000));
        assert_eq!(
            read_invite(STABLE_EVENT_TYPE, &ahead).expires_ts(1000, 2000),
            91_000
        );
        // Under the older name, five seconds ahead is still allowed.
        assert_eq!(
            read_invite(EVENT_TYPE, &ahead).expires_ts(1000, 2000),
            96_000
        );
        // Never more than two minutes from now, whatever it says.
        let long = with(&content, "lifetime", json!(600_000));
        assert_eq!(
            read_invite(STABLE_EVENT_TYPE, &long).expires_ts(1000, 2000),
            121_000
        );
    }

    fn with(content: &Value, field: &str, value: Value) -> Value {
        let mut content = content.clone();
        content[field] = value;
        content
    }

    fn without(content: &Value, field: &str) -> Value {
        let mut content = content.clone();
        content.as_object_mut().unwrap().remove(field);
        content
    }

    #[test]
    fn reads_either_shape_under_the_older_name() {
        // As the reference client sends it now: sticky, with a slot.
        let sticky = json!({
            "slot_id": "m.call#ROOM",
            "m.mentions": { "user_ids": [], "room": true },
            "notification_type": "ring",
            "m.relates_to": { "rel_type": "m.reference", "event_id": "$membership" },
            "sender_ts": 1000,
            "lifetime": 90_000,
            "msc4354_sticky_key": "m.call#ROOM",
        });
        let invite = read_invite(EVENT_TYPE, &sticky);
        assert!(!invite.is_stable());
        assert_eq!(invite.kind(), Some(Kind::Ring));
        assert_eq!(invite.slot_id(), Some("m.call#ROOM"));
        assert_eq!(invite.sticky_key(), Some("m.call#ROOM"));
        assert_eq!(invite.membership_event_id(), Some("$membership"));
        assert!(invite.is_for("@me:x", "@them:x", 1000, 2000));

        // As older clients send it, and as we do: no slot and not sticky.
        let ours = Notification::new(&Slot::room_call(), Kind::Ring, None, "$m", 1000);
        let invite = read_invite(EVENT_TYPE, &serde_json::to_value(&ours).unwrap());
        assert_eq!(invite.notification(), &ours);
        assert_eq!(invite.sticky_key(), None);
        let older = without(&serde_json::to_value(&ours).unwrap(), "slot_id");
        let invite = read_invite(EVENT_TYPE, &older);
        assert_eq!(invite.slot_id(), None);
        assert_eq!(invite.membership_event_id(), Some("$m"));

        // The newer shape under the older name.
        let newer = json!({
            "slot_id": "m.call#room",
            "sender_ts": 1000,
            "lifetime": 90_000,
            "m.mentions": { "room": true },
            "sticky_key": "m.call#room",
        });
        let invite = read_invite(EVENT_TYPE, &newer);
        assert_eq!(invite.kind(), None);
        assert_eq!(invite.slot_id(), Some("m.call#room"));
    }

    #[test]
    fn reads_the_earlier_stable_name_as_the_older_one() {
        // As ruma sends it.
        let content = json!({
            "sender_ts": 1000,
            "lifetime": 30_000,
            "m.mentions": { "room": true },
            "m.relates_to": { "rel_type": "m.reference", "event_id": "$m" },
            "notification_type": "ring",
        });
        let invite = read_invite(EARLIER_STABLE_EVENT_TYPE, &content);
        assert!(!invite.is_stable());
        assert_eq!(invite.kind(), Some(Kind::Ring));
        assert_eq!(invite.slot_id(), None);
        assert_eq!(invite.membership_event_id(), Some("$m"));
        assert!(invite.is_for("@me:x", "@them:x", 1000, 2000));
        // Five seconds ahead is allowed, as under the older name.
        let ahead = with(&content, "sender_ts", json!(6000));
        assert_eq!(
            read_invite(EARLIER_STABLE_EVENT_TYPE, &ahead).expires_ts(1000, 2000),
            36_000
        );
        // Without a slot event it still counts, and a decline goes by the
        // older name.
        assert!(invite.slot_allows(SlotState::Missing));
        assert_eq!(invite.decline("$invite").0, DECLINE_EVENT_TYPE);
        assert!(
            Received::parse(
                EARLIER_STABLE_EVENT_TYPE,
                &with(&content, "m.mentions", json!({}))
            )
            .is_err()
        );
    }

    #[test]
    fn reads_an_invite_taken_back() {
        for (event_type, content, key) in [
            (
                STABLE_EVENT_TYPE,
                json!({ "sticky_key": "m.call#room" }),
                "m.call#room",
            ),
            (
                EVENT_TYPE,
                json!({ "msc4354_sticky_key": "m.call#ROOM" }),
                "m.call#ROOM",
            ),
            (
                EARLIER_STABLE_EVENT_TYPE,
                json!({ "sticky_key": "m.call#room", "msc4354_sticky_key": "m.call#room" }),
                "m.call#room",
            ),
        ] {
            assert_eq!(
                Received::parse(event_type, &content).unwrap(),
                Received::Withdrawn {
                    sticky_key: key.to_owned()
                }
            );
        }
    }

    #[test]
    fn refuses_what_is_not_an_invite() {
        let fine = json!({
            "slot_id": "m.call#room",
            "sender_ts": 1000,
            "lifetime": 90_000,
            "m.mentions": { "user_ids": ["@me:x"] },
            "sticky_key": "m.call#room",
        });
        assert!(Received::parse(STABLE_EVENT_TYPE, &fine).is_ok());
        let without = |field: &str| without(&fine, field);
        let with = |field: &str, value: Value| with(&fine, field, value);
        for (event_type, content) in [
            ("m.room.message", fine.clone()),
            (STABLE_EVENT_TYPE, json!("ring")),
            // A redacted one has nothing left to say.
            (STABLE_EVENT_TYPE, json!({})),
            (STABLE_EVENT_TYPE, without("slot_id")),
            (STABLE_EVENT_TYPE, without("sticky_key")),
            (STABLE_EVENT_TYPE, without("sender_ts")),
            (STABLE_EVENT_TYPE, without("lifetime")),
            (STABLE_EVENT_TYPE, without("m.mentions")),
            (STABLE_EVENT_TYPE, with("sticky_key", json!("m.call#other"))),
            (STABLE_EVENT_TYPE, with("sticky_key", json!(7))),
            (STABLE_EVENT_TYPE, with("m.mentions", json!({}))),
            (
                STABLE_EVENT_TYPE,
                with("m.mentions", json!({ "room": false, "user_ids": [] })),
            ),
            (EVENT_TYPE, with("sticky_key", json!("m.call#other"))),
            (EVENT_TYPE, with("m.mentions", json!({}))),
        ] {
            assert!(
                Received::parse(event_type, &content).is_err(),
                "{event_type} {content}"
            );
        }
        // The older name needs no sticky key, nor a slot.
        assert!(Received::parse(EVENT_TYPE, &without("sticky_key")).is_ok());
        assert!(Received::parse(EVENT_TYPE, &without("slot_id")).is_ok());
    }

    #[test]
    fn reads_which_invite_a_decline_turns_down() {
        // As MSC4075 has it, and as the reference client sends it.
        for sticky_key in ["sticky_key", "msc4354_sticky_key"] {
            let content = json!({
                "m.relates_to": { "rel_type": "m.reference", "event_id": "$invite" },
                sticky_key: "$invite",
            });
            assert_eq!(declined_event_id(&content), Some("$invite"));
        }
        // Without stickiness, from a homeserver that has none.
        let content =
            json!({ "m.relates_to": { "rel_type": "m.reference", "event_id": "$invite" } });
        assert_eq!(declined_event_id(&content), Some("$invite"));
        assert_eq!(
            declined_event_id(&json!({ "sticky_key": "$invite" })),
            Some("$invite")
        );
        // Two answers that differ are none.
        let content = json!({
            "m.relates_to": { "rel_type": "m.reference", "event_id": "$invite" },
            "sticky_key": "$other",
        });
        assert_eq!(declined_event_id(&content), None);
        let content = json!({ "m.relates_to": { "rel_type": "m.thread", "event_id": "$invite" } });
        assert_eq!(declined_event_id(&content), None);
        assert_eq!(declined_event_id(&json!({})), None);
    }

    fn stable_invite() -> Invite {
        read_invite(
            STABLE_EVENT_TYPE,
            &json!({
                "slot_id": "m.call#room",
                "sender_ts": 1000,
                "lifetime": 90_000,
                "m.mentions": { "user_ids": ["@me:x"] },
                "sticky_key": "m.call#room",
            }),
        )
    }

    fn older_invite() -> Invite {
        let ours = Notification::new(&Slot::room_call(), Kind::Ring, None, "$m", 1000);
        read_invite(EVENT_TYPE, &serde_json::to_value(&ours).unwrap())
    }

    #[test]
    fn declines_an_invite_under_the_name_it_came_by() {
        let (event_type, content) = stable_invite().decline("$invite");
        assert_eq!(event_type, STABLE_DECLINE_EVENT_TYPE);
        assert_eq!(
            content,
            json!({
                "m.relates_to": { "rel_type": "m.reference", "event_id": "$invite" },
                "sticky_key": "$invite",
                "msc4354_sticky_key": "$invite",
            })
        );
        assert_eq!(declined_event_id(&content), Some("$invite"));

        let (event_type, content) = older_invite().decline("$older");
        assert_eq!(event_type, DECLINE_EVENT_TYPE);
        assert_eq!(declined_event_id(&content), Some("$older"));
        assert_eq!(content["msc4354_sticky_key"], "$older");
    }

    #[test]
    fn a_closed_slot_stops_any_invite_and_a_missing_one_only_a_stable_one() {
        let stable = stable_invite();
        let older = older_invite();
        assert!(stable.slot_allows(SlotState::Open));
        assert!(older.slot_allows(SlotState::Open));
        assert!(!stable.slot_allows(SlotState::Closed));
        assert!(!older.slot_allows(SlotState::Closed));
        assert!(!stable.slot_allows(SlotState::Missing));
        assert!(older.slot_allows(SlotState::Missing));
    }
}
