//! Call membership in sticky events (MSC4354), the format of MSC4143 that
//! is to replace the one in room state.
//!
//! A member announces itself with an ordinary room event of the chosen
//! [`EventType`] that the homeserver keeps delivering for as long as it is
//! "sticky", at most an hour. Every such event has a sticky key, and of the
//! events of one sender under one key only one counts: see [`StickyMap`].
//! A member is in the call while the event that counts for its key is a
//! join and still sticky.
//!
//! [`Roster`] reads the format and [`join_content`] and [`leave_content`]
//! write it; [`crate::upkeep`] decides when to send them.

use std::collections::HashMap;

use serde::{Deserialize, Serialize};
use serde_json::{Map, Value};

use crate::livekit::{self, LivekitTransport};
use crate::member::Member;
use crate::surplus::surplus;
use crate::{Slot, Transport};

/// The MSC-prefixed type for sticky membership events.
pub const EVENT_TYPE: &str = "org.matrix.msc4143.rtc.member";

/// The unprefixed type for sticky membership events.
pub const STABLE_EVENT_TYPE: &str = "m.rtc.member";

/// Which event type to send for a sticky membership. Both names can be read.
///
/// The default is [`EventType::Stable`]: matrix-js-sdk 45.3 and later, and
/// with it Element Web 1.12.37 and later and Element Call 0.30 and later
/// (also inside Element X), read and send sticky memberships only under
/// `m.rtc.member`. Older versions read only `org.matrix.msc4143.rtc.member`.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum EventType {
    /// `org.matrix.msc4143.rtc.member`, the original MSC4143 name.
    Msc4143,
    /// `m.rtc.member`.
    #[default]
    Stable,
}

impl EventType {
    /// The type of the event.
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Msc4143 => EVENT_TYPE,
            Self::Stable => STABLE_EVENT_TYPE,
        }
    }

    /// Which of the two an event of type `event_type` is, if either.
    pub fn of(event_type: &str) -> Option<Self> {
        match event_type {
            EVENT_TYPE => Some(Self::Msc4143),
            STABLE_EVENT_TYPE => Some(Self::Stable),
            _ => None,
        }
    }
}

/// The longest an event stays sticky, whatever it asks for.
pub const MAX_STICKY_MS: u64 = 60 * 60 * 1000;

/// How many events a [`StickyMap`] keeps, and how many of those may be of
/// one user. That is every membership in the last hour, of each device,
/// also those that ended.
const MAX_ENTRIES: usize = 4096;
const MAX_ENTRIES_OF_USER: usize = 64;

/// A sticky event as it came from the homeserver.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct StickyEvent {
    /// The ID of the event.
    pub event_id: String,
    /// The name it came under. A member reads media keys by the same
    /// names it sends its membership by: see [`crate::keys`].
    pub event_type: EventType,
    /// The user who sent it.
    pub sender: String,
    /// When the sender's homeserver says it was sent, in milliseconds.
    pub origin_server_ts: u64,
    /// How long the event asks to be sticky: its `sticky.duration_ms`.
    pub sticky_duration_ms: u64,
    /// When it stops being sticky by our own clock: the time it came in
    /// plus what the homeserver said then was left of its stickiness.
    pub sticky_until: u64,
    /// Its content, decrypted if it was encrypted.
    pub content: Value,
}

/// A sticky event that could not be read: one encrypted with a key that
/// the device does not have, or not yet. What it is stays unknown until
/// then, but in a room where a call is going it is likely a membership.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Unreadable {
    /// The ID of the event.
    pub event_id: String,
    /// The user who sent it.
    pub sender: String,
    /// When the sender's homeserver says it was sent, in milliseconds.
    pub origin_server_ts: u64,
    /// When it stops being sticky by our own clock, as for a
    /// [`StickyEvent`].
    pub sticky_until: u64,
}

impl StickyEvent {
    /// The key under which the event goes into a [`StickyMap`], if it has
    /// one.
    pub fn sticky_key(&self) -> Option<&str> {
        [
            &self.content["sticky_key"],
            &self.content["msc4354_sticky_key"],
        ]
        .into_iter()
        .find_map(Value::as_str)
    }

    /// When the sender's homeserver means the event to stop being sticky,
    /// which decides between events under the same key.
    fn intended_expiry(&self) -> u64 {
        self.origin_server_ts
            .saturating_add(self.sticky_duration_ms.min(MAX_STICKY_MS))
    }
}

/// The sticky events of one type in one room that count: for every sender
/// and sticky key the one that its homeserver means to expire last. Of a
/// user with very many only the last ones count.
#[derive(Clone, Debug, Default)]
pub struct StickyMap {
    entries: HashMap<(String, String), StickyEvent>,
}

impl StickyMap {
    /// Takes in an event. Returns whether it counts now, which it does not
    /// when it has no sticky key, loses to the event already there or is
    /// older than the many that its sender has.
    pub fn insert(&mut self, event: StickyEvent) -> bool {
        let Some(sticky_key) = event.sticky_key() else {
            return false;
        };
        let key = (event.sender.clone(), sticky_key.to_owned());
        let rank = |event: &StickyEvent| (event.intended_expiry(), event.event_id.clone());
        // The same event again replaces itself: what the homeserver says
        // of it is better than what its sender guessed when sending it.
        if let Some(current) = self.entries.get(&key)
            && current.event_id != event.event_id
            && rank(current) >= rank(&event)
        {
            return false;
        }
        self.entries.insert(key.clone(), event);
        let entries = self.entries.iter();
        let entries = entries.map(|(key, event)| (key, &*event.sender, event.origin_server_ts));
        let oldest = surplus(&entries, &key.0, MAX_ENTRIES_OF_USER, MAX_ENTRIES).cloned();
        if let Some(oldest) = &oldest {
            self.entries.remove(oldest);
        }
        oldest != Some(key)
    }

    /// Forgets an event that was redacted, if it is the one that counts.
    pub fn redact(&mut self, event_id: &str) {
        self.entries.retain(|_, event| event.event_id != event_id);
    }

    /// Forgets the events that are no longer sticky at `now_ms`.
    pub fn expire(&mut self, now_ms: u64) {
        self.entries.retain(|_, event| event.sticky_until > now_ms);
    }

    /// The events that count and are still sticky at `now_ms`.
    pub fn events(&self, now_ms: u64) -> impl Iterator<Item = &StickyEvent> {
        self.entries
            .values()
            .filter(move |event| event.sticky_until > now_ms)
    }

    /// The moment the next event stops being sticky, if there are any.
    pub fn next_expiry(&self) -> Option<u64> {
        self.entries.values().map(|event| event.sticky_until).min()
    }
}

/// The `member` of a membership event.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct MemberInfo {
    /// The id of this membership, made up anew for every join.
    pub id: String,
    /// `join` or `leave`. Events from before this existed are joins.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub membership: Option<String>,
    /// The user, which deployed clients repeat here.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub user_id: Option<String>,
    /// The device, which is not part of the MSC but which deployed clients
    /// send and need to address their keys.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub device_id: Option<String>,
}

/// The `transports` of a membership event.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct Transports {
    /// The transports the member publishes on.
    #[serde(default)]
    pub published: Vec<Transport>,
    /// The transport types the member can subscribe to.
    #[serde(default)]
    pub can_subscribe: Vec<String>,
}

/// The `application` of a membership event.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Application {
    /// The application's identifier, `m.call` for calls.
    #[serde(rename = "type")]
    pub kind: String,
    /// What the application adds of its own.
    #[serde(flatten)]
    pub properties: Map<String, Value>,
}

/// The content of the membership event of a joined member.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct MemberContent {
    /// The slot the member is in, `{application}#{id}`.
    pub slot_id: String,
    /// Who the member is.
    pub member: MemberInfo,
    /// The application running in the slot.
    pub application: Application,
    /// How to reach the member's media.
    #[serde(default)]
    pub transports: Transports,
}

/// What a membership event says.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Membership {
    /// The member is in the slot.
    Joined(Box<MemberContent>),
    /// The member has left the slot, or the event is not one that puts a
    /// member in it.
    Left,
}

impl Membership {
    /// Reads a membership event that counts in its [`StickyMap`].
    ///
    /// An event that does not add up is a member that is not there, as is
    /// one that names another user than its sender.
    pub fn from_event(event: &StickyEvent) -> Self {
        let content = &event.content;
        if content["member"]["membership"] == "leave" {
            return Self::Left;
        }
        let Ok(joined) = MemberContent::deserialize(content) else {
            return Self::Left;
        };
        let is_join = joined
            .member
            .membership
            .as_deref()
            .is_none_or(|m| m == "join");
        let own_slot = joined
            .slot_id
            .strip_prefix(&joined.application.kind)
            .is_some_and(|rest| rest.starts_with('#') && !rest[1..].contains('#'));
        let own_user = joined
            .member
            .user_id
            .as_ref()
            .is_none_or(|user| *user == event.sender);
        let own_key = event.sticky_key() == Some(joined.member.id.as_str());
        if is_join && own_slot && own_user && own_key && !joined.application.kind.contains('#') {
            Self::Joined(Box::new(joined))
        } else {
            Self::Left
        }
    }
}

impl MemberContent {
    /// The identities the member may have on the SFUs of its transports.
    pub fn livekit_identities(&self, sender: &str) -> Vec<String> {
        let device_id = self.member.device_id.as_deref().unwrap_or_default();
        livekit::identities(
            &self.transports.published,
            sender,
            device_id,
            &self.member.id,
        )
    }
}

/// The content with which a device joins a slot, and with which it later
/// renews that membership before its event stops being sticky.
///
/// LiveKit transports are published under both the legacy type and the
/// MSC's, legacy first: clients that only know the former take the first
/// transport they find. `intent` is `audio` or `video`.
pub fn join_content(
    user_id: &str,
    device_id: &str,
    member_id: &str,
    slot: &Slot,
    transports: &[Transport],
    intent: Option<&str>,
) -> Value {
    let mut application = Map::new();
    if let Some(intent) = intent {
        // The name from before the MSC settled on one, and the one it
        // settled on.
        let plain = intent.strip_prefix("m.").unwrap_or(intent);
        application.insert("m.call.intent".to_owned(), plain.into());
        application.insert("intent".to_owned(), format!("m.{plain}").into());
    }
    let published = transports
        .iter()
        .flat_map(|transport| {
            let kinds = if LivekitTransport::from_transport(transport).is_some() {
                vec![livekit::LEGACY_TRANSPORT_TYPE, livekit::TRANSPORT_TYPE]
            } else {
                vec![transport.kind.as_str()]
            };
            kinds.into_iter().map(|kind| Transport {
                kind: kind.to_owned(),
                properties: transport.properties.clone(),
            })
        })
        .collect();
    let content = MemberContent {
        slot_id: slot.slot_id(),
        member: MemberInfo {
            id: member_id.to_owned(),
            membership: Some("join".to_owned()),
            user_id: Some(user_id.to_owned()),
            device_id: Some(device_id.to_owned()),
        },
        application: Application {
            kind: slot.application.clone(),
            properties: application,
        },
        transports: Transports {
            published,
            can_subscribe: vec![
                livekit::LEGACY_TRANSPORT_TYPE.to_owned(),
                livekit::TRANSPORT_TYPE.to_owned(),
            ],
        },
    };
    let mut content = serde_json::to_value(content).expect("a membership is plain JSON");
    set_sticky_key(&mut content, member_id);
    content
}

/// The content with which the member of that id leaves a slot.
pub fn leave_content(slot: &Slot, member_id: &str) -> Value {
    let mut content = serde_json::json!({
        "slot_id": slot.slot_id(),
        "member": { "id": member_id, "membership": "leave" },
    });
    set_sticky_key(&mut content, member_id);
    content
}

/// Readers go by either name of the key, so give both.
pub(crate) fn set_sticky_key(content: &mut Value, key: &str) {
    content["sticky_key"] = key.into();
    content["msc4354_sticky_key"] = key.into();
}

/// A member id for a new membership: random, as the MSC wants it, so that
/// what is derived from it gives nothing away.
pub fn new_member_id() -> String {
    use std::fmt::Write as _;

    let mut random = [0; 16];
    getrandom::getrandom(&mut random).expect("the system has randomness");
    random.iter().fold(String::new(), |mut id, byte| {
        let _ = write!(id, "{byte:02x}");
        id
    })
}

/// Who is in the calls of a room going by its sticky membership events.
#[derive(Clone, Debug, Default)]
pub struct Roster {
    map: StickyMap,
    /// When each membership that is there now was first seen to start, by
    /// sender and sticky key: renewing it must not make it look new.
    joined_since: HashMap<(String, String), u64>,
}

impl Roster {
    /// Takes in a membership event, of type [`EVENT_TYPE`] or
    /// [`STABLE_EVENT_TYPE`], in whatever order they come.
    pub fn insert(&mut self, event: StickyEvent) {
        self.map.insert(event);
    }

    /// Takes in several membership events.
    pub fn extend(&mut self, events: impl IntoIterator<Item = StickyEvent>) {
        for event in events {
            self.insert(event);
        }
    }

    /// Forgets an event that was redacted.
    pub fn redact(&mut self, event_id: &str) {
        self.map.redact(event_id);
    }

    /// The devices in a slot at `now_ms`, longest in the call first.
    pub fn members(&mut self, slot: &Slot, now_ms: u64) -> Vec<Member> {
        self.map.expire(now_ms);
        let mut joined = HashMap::new();
        let mut members = Vec::new();
        for event in self.map.events(now_ms) {
            let Membership::Joined(content) = Membership::from_event(event) else {
                continue;
            };
            let key = (event.sender.clone(), content.member.id.clone());
            let since = self.joined_since.get(&key).copied();
            let since = since.map_or(event.origin_server_ts, |ts| ts.min(event.origin_server_ts));
            joined.insert(key, since);
            if slot.matches_slot_id(&content.slot_id) {
                members.push(Member::from_sticky(event, &content, since));
            }
        }
        self.joined_since = joined;
        members.sort_by(|a, b| (a.created_ts, &a.event_id).cmp(&(b.created_ts, &b.event_id)));
        members
    }

    /// The moment the next event stops being sticky, if there are any.
    pub fn next_expiry(&self) -> Option<u64> {
        self.map.next_expiry()
    }

    /// The sticky key of a membership event, while it is what counts.
    pub fn sticky_key_of(&self, event_id: &str) -> Option<&str> {
        let mut events = self.map.entries.values();
        events
            .find(|event| event.event_id == event_id)?
            .sticky_key()
    }

    /// When the event `event_id` of `sender` stopped counting: when the
    /// event that took its place under the same sticky key was sent, such as
    /// a leave. `None` while it still counts, or when nothing does any more.
    pub fn replaced_at(&self, sender: &str, sticky_key: &str, event_id: &str) -> Option<u64> {
        let key = (sender.to_owned(), sticky_key.to_owned());
        let current = self.map.entries.get(&key)?;
        (current.event_id != event_id).then_some(current.origin_server_ts)
    }

    /// Whether someone left `slot` at `since_ms` or after, going by the
    /// leaves that count at `now_ms`: then they were in it at that moment,
    /// whether we saw them join or not. The leave of `own_key`, our own
    /// membership, says nothing of others. A leave that names no slot may
    /// be of any.
    pub fn left_since(&self, slot: &Slot, own_key: &str, since_ms: u64, now_ms: u64) -> bool {
        self.map.events(now_ms).any(|event| {
            let content = &event.content;
            let leave =
                content["member"]["membership"] == "leave" || content.get("member").is_none();
            leave
                && event.origin_server_ts >= since_ms
                && event.sticky_key() != Some(own_key)
                && content["slot_id"]
                    .as_str()
                    .is_none_or(|slot_id| slot.matches_slot_id(slot_id))
        })
    }

    /// Whether `event` is likely no longer what counts of its sender:
    /// there is a later membership event of theirs here, such as a leave,
    /// which this crate sends in the clear, or a join sent again for us
    /// to read.
    pub fn overtakes(&self, event: &Unreadable, now_ms: u64) -> bool {
        self.overtaken_at(event, now_ms).is_some()
    }

    /// When the latest of the later membership events of the sender of
    /// `event` was sent, if there is one (see [`Self::overtakes`]).
    pub fn overtaken_at(&self, event: &Unreadable, now_ms: u64) -> Option<u64> {
        self.map
            .events(now_ms)
            .filter(|later| {
                later.sender == event.sender && later.origin_server_ts > event.origin_server_ts
            })
            .map(|later| later.origin_server_ts)
            .max()
    }
}

#[cfg(test)]
mod tests {
    use serde_json::json;

    use super::*;

    fn event(id: &str, sender: &str, ts: u64, duration: u64, content: Value) -> StickyEvent {
        StickyEvent {
            event_id: id.to_owned(),
            event_type: EventType::Msc4143,
            sender: sender.to_owned(),
            origin_server_ts: ts,
            sticky_duration_ms: duration,
            sticky_until: ts.saturating_add(duration),
            content,
        }
    }

    fn join(member_id: &str) -> Value {
        json!({
            "slot_id": "m.call#ROOM",
            "member": { "id": member_id, "membership": "join", "device_id": "DEVICE" },
            "application": { "type": "m.call" },
            "transports": {
                "published": [{ "type": "m.livekit", "url": "wss://sfu.example.com" }],
                "can_subscribe": ["m.livekit"],
            },
            "sticky_key": member_id,
        })
    }

    #[test]
    fn nobody_can_fill_the_call() {
        let mut roster = Roster::default();
        roster.insert(event("$bob", "@bob:x", 1, 1_000_000, join("bob")));
        for n in 0..1_000 {
            let content = join(&format!("eve{n}"));
            roster.insert(event(
                &format!("$eve{n}"),
                "@eve:elsewhere",
                2 + n,
                1_000_000,
                content,
            ));
        }
        let members = roster.members(&Slot::room_call(), 2_000);
        assert_eq!(members.len(), 1 + MAX_ENTRIES_OF_USER);
        assert_eq!(members[0].user_id, "@bob:x");
        // Of one user the last ones stay, and one from before stays out.
        assert_eq!(members[1].event_id, "$eve936");
        let old = event("$old", "@eve:elsewhere", 5, 1_000_000, join("old"));
        assert!(!roster.map.insert(old));
        assert_eq!(roster.members(&Slot::room_call(), 2_000), members);
    }

    #[test]
    fn the_event_meant_to_expire_last_counts() {
        let mut map = StickyMap::default();
        assert!(map.insert(event("$b", "@a:x", 100, 1000, json!({ "sticky_key": "k" }))));
        // Sent later but meant to expire sooner: it loses.
        assert!(!map.insert(event("$c", "@a:x", 200, 500, json!({ "sticky_key": "k" }))));
        // A tie goes to the higher event ID.
        assert!(!map.insert(event("$a", "@a:x", 100, 1000, json!({ "sticky_key": "k" }))));
        assert!(map.insert(event("$z", "@a:x", 100, 1000, json!({ "sticky_key": "k" }))));
        // Other senders and other keys are other entries, and an event
        // without a key is none.
        assert!(map.insert(event(
            "$d",
            "@b:x",
            100,
            10,
            json!({ "msc4354_sticky_key": "k" })
        )));
        assert!(map.insert(event(
            "$e",
            "@a:x",
            100,
            10,
            json!({ "sticky_key": "other" })
        )));
        assert!(!map.insert(event("$f", "@a:x", 100, 10, json!({}))));
        // No more than an hour counts towards the expiry.
        assert!(map.insert(event(
            "$y",
            "@a:x",
            100,
            MAX_STICKY_MS,
            json!({ "sticky_key": "other" })
        )));
        assert!(!map.insert(event(
            "$x",
            "@a:x",
            100,
            u64::MAX,
            json!({ "sticky_key": "other" })
        )));

        assert_eq!(map.events(105).count(), 3);
        assert_eq!(map.next_expiry(), Some(110));
        map.expire(110);
        let left: Vec<_> = map
            .events(110)
            .map(|event| event.event_id.as_str())
            .collect();
        assert!(left.contains(&"$z") && !left.contains(&"$d"));
        map.redact("$z");
        assert!(map.events(110).all(|event| event.event_id != "$z"));
    }

    #[test]
    fn reads_joins_and_leaves() {
        let joined = event("$1", "@alice:example.com", 1, 10, join("abc"));
        let Membership::Joined(content) = Membership::from_event(&joined) else {
            panic!("expected a join");
        };
        assert_eq!(content.member.id, "abc");
        assert_eq!(
            content.livekit_identities("@alice:example.com"),
            [livekit::participant_identity("@alice:example.com", "abc")]
        );

        let leave = json!({
            "slot_id": "m.call#ROOM",
            "member": { "id": "abc", "membership": "leave" },
            "sticky_key": "abc",
        });
        let left = event("$2", "@alice:example.com", 2, 10, leave);
        assert_eq!(Membership::from_event(&left), Membership::Left);
        // The way of leaving from before `membership`: nothing but the keys.
        let emptied = event(
            "$3",
            "@alice:example.com",
            2,
            10,
            json!({ "sticky_key": "abc" }),
        );
        assert_eq!(Membership::from_event(&emptied), Membership::Left);
    }

    #[test]
    fn a_join_that_does_not_add_up_is_no_join() {
        let with = |pointer: &str, value: Value| {
            let mut content = join("abc");
            *content.pointer_mut(pointer).unwrap() = value;
            event("$1", "@alice:example.com", 1, 10, content)
        };
        for broken in [
            with("/slot_id", json!("m.other#ROOM")),
            with("/slot_id", json!("m.call#a#b")),
            with("/sticky_key", json!("another")),
            with("/member/membership", json!("knock")),
            with(
                "/member",
                json!({ "id": "abc", "user_id": "@mallory:example.com" }),
            ),
            with("/application", json!({})),
        ] {
            assert_eq!(
                Membership::from_event(&broken),
                Membership::Left,
                "{broken:?}"
            );
        }
    }

    #[test]
    fn what_we_write_reads_back() {
        let transport: Transport =
            serde_json::from_value(json!({ "type": "livekit", "url": "wss://sfu.example.com" }))
                .unwrap();
        let slot = Slot::room_call();
        let content = join_content("@a:x", "DEVICE", "abc", &slot, &[transport], Some("video"));
        assert_eq!(content["slot_id"], "m.call#ROOM");
        assert_eq!(content["sticky_key"], "abc");
        assert_eq!(content["msc4354_sticky_key"], "abc");
        assert_eq!(content["application"]["intent"], "m.video");
        assert_eq!(content["application"]["m.call.intent"], "video");
        assert_eq!(content["transports"]["published"][0]["type"], "livekit");
        assert_eq!(content["transports"]["published"][1]["type"], "m.livekit");

        let mut roster = Roster::default();
        roster.insert(event("$1", "@a:x", 1_000, 10_000, content.clone()));
        let members = roster.members(&slot, 2_000);
        assert_eq!(members.len(), 1);
        assert_eq!(members[0].device_id, "DEVICE");
        assert_eq!(members[0].member_id, "abc");
        assert_eq!(members[0].expires_ts, 11_000);
        assert_eq!(
            members[0].livekit_identities(),
            [livekit::participant_identity("@a:x", "abc")]
        );
        // Another slot has nobody.
        let other = Slot {
            application: "m.call".to_owned(),
            id: "other".to_owned(),
        };
        assert_eq!(roster.members(&other, 2_000), []);

        // Renewed: still the membership from back then, valid for longer.
        roster.insert(event("$2", "@a:x", 9_000, 10_000, content));
        let members = roster.members(&slot, 9_500);
        assert_eq!(
            (members[0].created_ts, members[0].expires_ts),
            (1_000, 19_000)
        );
        assert_eq!(members[0].event_id, "$2");

        roster.insert(event(
            "$3",
            "@a:x",
            9_600,
            10_000,
            leave_content(&slot, "abc"),
        ));
        assert_eq!(roster.members(&slot, 9_700), []);
        assert_ne!(new_member_id(), new_member_id());
    }

    #[test]
    fn a_membership_ends_when_its_event_stops_being_sticky_or_is_redacted() {
        let slot = Slot::room_call();
        let mut roster = Roster::default();
        roster.insert(event("$1", "@a:x", 1_000, 10_000, join("abc")));
        roster.insert(event("$2", "@b:x", 2_000, 10_000, join("def")));
        assert_eq!(roster.next_expiry(), Some(11_000));
        assert_eq!(roster.members(&slot, 10_999).len(), 2);
        assert_eq!(roster.members(&slot, 11_000).len(), 1);
        roster.redact("$2");
        assert_eq!(roster.members(&slot, 11_000), []);
    }

    #[test]
    fn both_room_slot_spellings_share_a_roster_and_leave_independently() {
        let slot = Slot::room_call();
        let mut roster = Roster::default();
        for (member, sender, slot_id) in [
            ("legacy", "@alice:x", "m.call#ROOM"),
            ("stable", "@bob:x", "m.call#room"),
            ("mixed", "@carol:x", "m.call#Room"),
            ("other", "@dan:x", "m.call#other"),
        ] {
            let mut content = join(member);
            content["slot_id"] = slot_id.into();
            roster.insert(event(
                &format!("$join-{member}"),
                sender,
                1_000,
                10_000,
                content,
            ));
        }
        let members = roster.members(&slot, 2_000);
        let ids: Vec<_> = members.iter().map(|m| m.member_id.as_str()).collect();
        assert_eq!(ids, ["legacy", "stable"]);

        roster.insert(event(
            "$leave",
            "@alice:x",
            2_000,
            10_000,
            leave_content(&slot, "legacy"),
        ));
        let members = roster.members(&slot, 2_000);
        assert_eq!(members.len(), 1);
        assert_eq!(members[0].member_id, "stable");
    }
}
