//! The media keys of a call: handing out our own and taking in those of the
//! other members.
//!
//! Every member encrypts its media with a key of its own, which it sends to
//! the devices of the other members in to-device messages encrypted with
//! Olm. [`KeyManager`] decides when our key is replaced and who gets which
//! key, and matches the keys that come in to the members they are of. Like
//! [`crate::upkeep::Upkeep`] it does no I/O and has no clock: see
//! [`KeyManager::poll`].
//!
//! Our key is replaced whenever a member leaves, so that it cannot read what
//! comes after, and when a member joins, so that it cannot read what came
//! before — except when the key is so new that it is not worth it.
//!
//! Keys travel under two names. MSC4143 calls the message
//! [`STABLE_EVENT_TYPE`]; deployed clients send and read [`EVENT_TYPE`],
//! with a few more fields. Both are read. A member gets its key under the
//! name that goes with the name of its membership, as in matrix-js-sdk
//! since 45.3: the stable one if it is an `m.rtc.member` event, and
//! otherwise the older one, which is all that clients with memberships
//! under the older names read.

use std::collections::VecDeque;

use base64::Engine as _;
use base64::alphabet;
use base64::engine::DecodePaddingMode;
use base64::engine::general_purpose::{
    GeneralPurpose, GeneralPurposeConfig, STANDARD, STANDARD_NO_PAD,
};
use serde_json::{Value, json};

use crate::client::Device;
use crate::{Member, Slot, sticky};

/// The type of the to-device message that carries a key, as deployed
/// clients send it.
pub const EVENT_TYPE: &str = "io.element.call.encryption_keys";

/// The type of the to-device message that carries a key, as MSC4143 has it.
pub const STABLE_EVENT_TYPE: &str = "m.rtc.encryption_key";

/// The length of the keys we make, which is what LiveKit asks for.
pub const KEY_LENGTH: usize = 32;

/// Keys arrive in whatever base64 their sender prefers.
const LENIENT: GeneralPurpose = GeneralPurpose::new(
    &alphabet::STANDARD,
    GeneralPurposeConfig::new()
        .with_decode_padding_mode(DecodePaddingMode::Indifferent)
        .with_decode_allow_trailing_bits(true),
);

/// The longest to wait before trying again to send a key.
const MAX_RETRY_MS: u64 = 60_000;

/// How many keys to hold on to for members we have not seen join yet.
const MAX_UNMATCHED: usize = 256;

/// How many of those may be of one user. Anyone can send us keys, so none
/// may take the room of others.
const MAX_UNMATCHED_OF_USER: usize = 16;

/// How to hand out keys.
#[derive(Clone, Debug)]
pub struct Config {
    /// How long after sending a new key we start using it, to give it time
    /// to arrive.
    pub use_key_delay_ms: u64,
    /// A key younger than this is shared with a member that joins instead of
    /// being replaced.
    pub rotation_grace_ms: u64,
    /// How long to wait after failing to send a key before trying again.
    pub retry_ms: u64,
    /// How old our key gets before it is replaced even though nobody came
    /// or went, while there is anyone to share it with. `None` for never.
    pub rotation_interval_ms: Option<u64>,
    /// Whether key messages also say what session they are for and when
    /// they were sent. The reference client's do not, but some clients do
    /// not take a key without.
    pub with_session: bool,
}

impl Default for Config {
    fn default() -> Self {
        Self {
            use_key_delay_ms: 1_000,
            rotation_grace_ms: 10_000,
            retry_ms: 3_000,
            rotation_interval_ms: Some(60 * 60 * 1000),
            with_session: true,
        }
    }
}

/// A key to hand to the media layer.
#[derive(Clone, PartialEq, Eq)]
pub struct MediaKey {
    /// The user whose media the key is for.
    pub user_id: String,
    /// The device whose media the key is for.
    pub device_id: String,
    /// The identities that device may have on a LiveKit SFU.
    pub livekit_identities: Vec<String>,
    /// The index of the key, which media encrypted with it carries.
    pub index: u8,
    /// The key material.
    pub key: Vec<u8>,
    /// Whether this is our own key, to encrypt with from now on.
    pub own: bool,
}

impl std::fmt::Debug for MediaKey {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("MediaKey")
            .field("user_id", &self.user_id)
            .field("device_id", &self.device_id)
            .field("livekit_identities", &self.livekit_identities)
            .field("index", &self.index)
            .field("own", &self.own)
            .finish_non_exhaustive()
    }
}

/// Our key, to send to the devices of other members.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SendKey {
    /// The messages that carry it, one per name, each to the devices that
    /// read it under that name.
    pub messages: Vec<KeyMessage>,
}

impl SendKey {
    /// Every device the key goes to, each once.
    pub fn recipients(&self) -> Vec<Device> {
        let mut recipients: Vec<Device> = Vec::new();
        for device in self.messages.iter().flat_map(|m| &m.recipients) {
            if !recipients.contains(device) {
                recipients.push(device.clone());
            }
        }
        recipients
    }
}

/// A to-device message that carries our key.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct KeyMessage {
    /// Its type: [`EVENT_TYPE`] or [`STABLE_EVENT_TYPE`].
    pub event_type: &'static str,
    /// The devices to send it to, each encrypted with Olm.
    pub recipients: Vec<Device>,
    /// Its content.
    pub content: Value,
}

/// What [`KeyManager::poll`] wants to happen next.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Poll {
    /// Send this and report with [`KeyManager::sent`] how that went.
    Send(SendKey),
    /// Hand this key to the media layer, and poll again.
    Key(MediaKey),
    /// Nothing to do until this time, or at all until something changes when
    /// there is no time.
    Wait(Option<u64>),
}

/// A member's device and the membership it has now: a device that leaves and
/// comes back is a different recipient, and so is one whose membership
/// changes names, since it reads keys under the other name now.
#[derive(Clone, Debug, PartialEq, Eq)]
struct Recipient {
    device: Device,
    created_ts: u64,
    /// Whether it reads keys as [`STABLE_EVENT_TYPE`].
    stable: bool,
}

struct Outbound {
    key: Vec<u8>,
    index: u8,
    created_at: u64,
    shared_with: Vec<Recipient>,
    /// Whether the media layer has been told to encrypt with it.
    in_use: bool,
}

struct Received {
    user_id: String,
    device_id: String,
    member_id: String,
    index: u8,
    key: Vec<u8>,
    delivered: bool,
}

/// The state machine for the media keys of one call.
pub struct KeyManager {
    config: Config,
    room_id: String,
    slot: Slot,
    own: Device,
    own_member_id: String,
    own_identities: Vec<String>,
    joined: bool,
    members: Vec<Member>,
    outbound: Option<Outbound>,
    sending: Option<Vec<Recipient>>,
    use_at: Option<u64>,
    retry_at: u64,
    /// How many sends in a row did not reach everyone.
    failures: u32,
    /// The next key that goes out has to be a new one.
    rotate_next: bool,
    received: Vec<Received>,
    ready: VecDeque<MediaKey>,
}

impl KeyManager {
    /// `own_member_id` is the id our membership goes by, and
    /// `own_identities` are the identities our device has on the SFUs it
    /// publishes on: see [`crate::livekit::identities`].
    pub fn new(
        config: Config,
        room_id: impl Into<String>,
        slot: Slot,
        own: Device,
        own_member_id: String,
        own_identities: Vec<String>,
    ) -> Self {
        Self {
            config,
            room_id: room_id.into(),
            slot,
            own,
            own_member_id,
            own_identities,
            joined: false,
            members: Vec::new(),
            outbound: None,
            sending: None,
            use_at: None,
            retry_at: 0,
            failures: 0,
            rotate_next: false,
            received: Vec::new(),
            ready: VecDeque::new(),
        }
    }

    /// Tells the manager whether our own membership is in place. Keys are
    /// only handed out while it is.
    pub fn set_joined(&mut self, joined: bool) {
        if joined && !self.joined && self.outbound.is_some() {
            // Whoever had our key may have dropped it when we went away,
            // and who left meanwhile must not keep one that works.
            self.rotate_next = true;
        }
        self.joined = joined;
    }

    /// Tells the manager who is in the call now. Our own membership may be
    /// among them; it is ignored.
    pub fn set_memberships(&mut self, memberships: &[Member]) {
        // New faces, new chances for what could not be sent before.
        self.failures = 0;
        self.retry_at = 0;
        self.members = memberships
            .iter()
            .filter(|m| !(m.user_id == self.own.user_id && m.device_id() == self.own.device_id))
            .cloned()
            .collect();
        // Keys of members that left are of no more use.
        let members = &self.members;
        self.received
            .retain(|key| !key.delivered || members.iter().any(|m| key.is_of(m)));
        self.deliver();
    }

    /// Takes in the content of a key message of type [`EVENT_TYPE`].
    ///
    /// Only pass messages that arrived encrypted with Olm. `sender` is the
    /// user it came from, and `sender_device` the device if the client knows
    /// which one it was encrypted by; the message itself only claims one.
    pub fn receive(&mut self, sender: &str, sender_device: Option<&str>, content: &Value) {
        if content["room_id"].as_str() != Some(&self.room_id) {
            return;
        }
        let Some(device_id) = content["member"]["claimed_device_id"].as_str() else {
            return;
        };
        if sender_device.is_some_and(|device| device != device_id) {
            return;
        }
        // The newer names first, then what they used to be called.
        let Some((index, key)) = [&content["media_key"], &content["keys"]]
            .into_iter()
            .find_map(parse_media_key)
        else {
            return;
        };
        let member_id = match [&content["member_id"], &content["member"]["id"]]
            .into_iter()
            .find(|id| !id.is_null())
        {
            Some(Value::String(id)) => id.clone(),
            Some(_) => return,
            None => crate::livekit::legacy_participant_identity(sender, device_id),
        };
        self.take(sender, device_id, member_id, index, key);
    }

    /// Takes in the content of a key message of type [`STABLE_EVENT_TYPE`].
    ///
    /// Only pass messages that arrived encrypted with Olm. `sender` is the
    /// user it came from, and `sender_device` the device it was encrypted
    /// by, if the client knows. MSC4143 has the message say only which
    /// membership it is of, so without `sender_device` it is taken only
    /// when it claims a device as the older kind does, which matrix-js-sdk
    /// still has it do.
    pub fn receive_stable(&mut self, sender: &str, sender_device: Option<&str>, content: &Value) {
        if content["room_id"].as_str() != Some(&self.room_id) {
            return;
        }
        let Some((index, key)) = parse_media_key(&content["media_key"]) else {
            return;
        };
        let Some(member_id) = content["member_id"].as_str() else {
            return;
        };
        let claimed = match &content["member"]["claimed_device_id"] {
            Value::Null => None,
            Value::String(device) => Some(device.as_str()),
            _ => return,
        };
        let device_id = match (sender_device, claimed) {
            (Some(device), Some(claimed)) if device != claimed => return,
            (Some(device), _) | (None, Some(device)) => device,
            (None, None) => return,
        };
        self.take(sender, device_id, member_id.to_owned(), index, key);
    }

    /// Keeps a key that came in, and hands it over once its member is known.
    fn take(&mut self, sender: &str, device_id: &str, member_id: String, index: u8, key: Vec<u8>) {
        // A newer key under the same index takes the place of the older.
        self.received.retain(|key| {
            !(key.user_id == sender
                && key.device_id == device_id
                && key.member_id == member_id
                && key.index == index)
        });
        self.received.push(Received {
            user_id: sender.to_owned(),
            device_id: device_id.to_owned(),
            member_id,
            index,
            key,
            delivered: false,
        });
        self.deliver();
        self.drop_surplus(sender);
    }

    /// Makes room after `sender` sent a key. A key that comes before the
    /// membership it belongs to is kept, but not without bound: what goes is
    /// the oldest of whoever has the most waiting.
    fn drop_surplus(&mut self, sender: &str) {
        let mut waiting: Vec<(&str, usize)> = Vec::new();
        for key in self.received.iter().filter(|key| !key.delivered) {
            match waiting.iter_mut().find(|(user, _)| *user == key.user_id) {
                Some((_, count)) => *count += 1,
                None => waiting.push((&key.user_id, 1)),
            }
        }
        let of_sender = waiting.iter().find(|(user, _)| *user == sender);
        let total: usize = waiting.iter().map(|(_, count)| count).sum();
        let user = if of_sender.is_some_and(|(_, count)| *count > MAX_UNMATCHED_OF_USER) {
            sender
        } else if total > MAX_UNMATCHED {
            let most = waiting.iter().map(|(_, count)| *count).max();
            let first = waiting.iter().find(|(_, count)| Some(*count) == most);
            first.expect("there are unmatched keys").0
        } else {
            return;
        };
        let oldest = self
            .received
            .iter()
            .position(|key| !key.delivered && key.user_id == user);
        self.received
            .remove(oldest.expect("the user has unmatched keys"));
    }

    /// Queues the received keys whose member we know for the media layer.
    fn deliver(&mut self) {
        for key in self.received.iter_mut().filter(|key| !key.delivered) {
            if let Some(member) = self.members.iter().find(|m| key.is_of(m)) {
                key.delivered = true;
                self.ready.push_back(MediaKey {
                    user_id: key.user_id.clone(),
                    device_id: key.device_id.clone(),
                    livekit_identities: member.livekit_identities(),
                    index: key.index,
                    key: key.key.clone(),
                    own: false,
                });
            }
        }
    }

    /// What to do at `now_ms`.
    pub fn poll(&mut self, now_ms: u64) -> Poll {
        if let Some(key) = self.ready.pop_front() {
            return Poll::Key(key);
        }
        if self.use_at.is_some_and(|at| now_ms >= at) {
            self.use_at = None;
            if let Some(key) = self.use_own_key() {
                return Poll::Key(key);
            }
        }
        if !self.joined || self.sending.is_some() {
            return Poll::Wait(self.use_at);
        }
        if now_ms < self.retry_at {
            let until = self
                .use_at
                .map_or(self.retry_at, |at| at.min(self.retry_at));
            return Poll::Wait(Some(until));
        }
        if self.outbound.is_none() {
            // Nobody has seen our media yet, so the first key is used at once.
            self.rotate(now_ms);
            return Poll::Key(self.use_own_key().expect("there is a key now"));
        }

        let everyone: Vec<_> = self
            .members
            .iter()
            // A member that does not say what device it is cannot be sent
            // anything.
            .filter(|member| !member.device_id.is_empty())
            .map(|member| Recipient {
                device: Device {
                    user_id: member.user_id.clone(),
                    device_id: member.device_id().to_owned(),
                },
                created_ts: member.created_ts,
                stable: member.event_type == sticky::STABLE_EVENT_TYPE,
            })
            .collect();
        let outbound = self.outbound.as_ref().expect("there is a key");
        let someone_left = outbound.shared_with.iter().any(|r| !everyone.contains(r));
        let newcomers: Vec<_> = everyone
            .iter()
            .filter(|r| !outbound.shared_with.contains(r))
            .cloned()
            .collect();
        let is_fresh = now_ms.saturating_sub(outbound.created_at) < self.config.rotation_grace_ms;

        // A key grows old only while others have it.
        let old_at = self
            .config
            .rotation_interval_ms
            .filter(|_| !everyone.is_empty())
            .map(|interval| outbound.created_at.saturating_add(interval));
        let is_old = old_at.is_some_and(|at| now_ms >= at);

        let rotate_next = std::mem::take(&mut self.rotate_next);
        let recipients =
            if someone_left || rotate_next || is_old || !(newcomers.is_empty() || is_fresh) {
                self.rotate(now_ms);
                if everyone.is_empty() {
                    // Nobody to wait for.
                    self.use_at = Some(now_ms);
                    return self.poll(now_ms);
                }
                everyone
            } else if newcomers.is_empty() {
                if !outbound.in_use && self.use_at.is_none() {
                    // A key that was never sent to anyone who is still here.
                    self.use_at = Some(now_ms);
                    return self.poll(now_ms);
                }
                let until = [self.use_at, old_at].into_iter().flatten().min();
                return Poll::Wait(until);
            } else {
                newcomers
            };

        let (stable, older): (Vec<_>, Vec<_>) = recipients.iter().partition(|r| r.stable);
        let devices = |recipients: Vec<&Recipient>| -> Vec<Device> {
            recipients.into_iter().map(|r| r.device.clone()).collect()
        };
        let mut messages = Vec::new();
        if !older.is_empty() {
            messages.push(KeyMessage {
                event_type: EVENT_TYPE,
                recipients: devices(older),
                content: self.content(now_ms),
            });
        }
        if !stable.is_empty() {
            messages.push(KeyMessage {
                event_type: STABLE_EVENT_TYPE,
                recipients: devices(stable),
                content: self.stable_content(),
            });
        }
        self.sending = Some(recipients);
        Poll::Send(SendKey { messages })
    }

    /// The content of a message of type [`EVENT_TYPE`] with our key.
    fn content(&self, now_ms: u64) -> Value {
        let outbound = self.outbound.as_ref().expect("there is a key");
        let media_key = json!({ "index": outbound.index, "key": STANDARD.encode(&outbound.key) });
        let mut content = json!({
            "room_id": self.room_id,
            "member_id": self.own_member_id,
            "media_key": media_key,
            // What deployed clients read instead of the two above.
            "keys": media_key,
            "member": { "claimed_device_id": self.own.device_id, "id": self.own_member_id },
        });
        if self.config.with_session {
            content["session"] = json!({
                "application": self.slot.application,
                "call_id": self.slot.id,
                "scope": "m.room",
            });
            content["sent_ts"] = now_ms.into();
        }
        content
    }

    /// The content of a message of type [`STABLE_EVENT_TYPE`] with our key.
    fn stable_content(&self) -> Value {
        let outbound = self.outbound.as_ref().expect("there is a key");
        json!({
            "room_id": self.room_id,
            "member_id": self.own_member_id,
            "media_key": { "index": outbound.index, "key": STANDARD_NO_PAD.encode(&outbound.key) },
            // Not in MSC4143, but matrix-js-sdk takes no key without: inside
            // Element Call it cannot see what device a message came from.
            "member": { "claimed_device_id": self.own.device_id },
        })
    }

    /// Reports how sending the key message [`poll`](Self::poll) asked for
    /// went: the recipients it did not reach, or `None` if it reached
    /// nobody because the sending itself failed.
    pub fn sent(&mut self, now_ms: u64, undelivered: Option<&[Device]>) {
        let (Some(recipients), Some(outbound)) = (self.sending.take(), &mut self.outbound) else {
            return;
        };
        let reached = recipients
            .into_iter()
            .filter(|r| undelivered.is_some_and(|missed| !missed.contains(&r.device)));
        outbound.shared_with.extend(reached);
        if undelivered.is_some_and(<[Device]>::is_empty) {
            self.failures = 0;
        } else {
            // Those it did not reach are tried again, ever more patiently.
            let wait = self.config.retry_ms << self.failures.min(5);
            self.retry_at = now_ms + wait.min(MAX_RETRY_MS);
            self.failures += 1;
        }
        // The key is put to use even when it did not get everywhere: the
        // one before it is in hands it should not be in.
        if !outbound.in_use && self.use_at.is_none() {
            self.use_at = Some(now_ms + self.config.use_key_delay_ms);
        }
    }

    /// Replaces our key by a new one, which nobody has yet.
    fn rotate(&mut self, now_ms: u64) {
        let mut key = vec![0; KEY_LENGTH];
        getrandom::getrandom(&mut key).expect("the system has randomness");
        let index = self
            .outbound
            .as_ref()
            .map_or(0, |o| o.index.wrapping_add(1));
        self.outbound = Some(Outbound {
            key,
            index,
            created_at: now_ms,
            shared_with: Vec::new(),
            in_use: false,
        });
        self.use_at = None;
    }

    /// Our current key for the media layer, if it does not have it yet.
    fn use_own_key(&mut self) -> Option<MediaKey> {
        let outbound = self.outbound.as_mut().filter(|o| !o.in_use)?;
        outbound.in_use = true;
        Some(MediaKey {
            user_id: self.own.user_id.clone(),
            device_id: self.own.device_id.clone(),
            livekit_identities: self.own_identities.clone(),
            index: outbound.index,
            key: outbound.key.clone(),
            own: true,
        })
    }
}

impl Received {
    fn is_of(&self, member: &Member) -> bool {
        self.user_id == member.user_id
            && self.device_id == member.device_id()
            && self.member_id == member.member_id
    }
}

fn parse_media_key(media_key: &Value) -> Option<(u8, Vec<u8>)> {
    let index = u8::try_from(media_key["index"].as_u64()?).ok()?;
    let encoded = media_key["key"].as_str()?;
    let standard: String = encoded
        .trim_end_matches('=')
        .chars()
        .map(|c| match c {
            '-' => '+',
            '_' => '/',
            c => c,
        })
        .collect();
    let key = LENIENT.decode(standard).ok()?;
    (!key.is_empty()).then_some((index, key))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::room_state::MemberEvent;

    fn member(user: &str, device: &str, created_ts: u64) -> Member {
        let event = MemberEvent {
            event_id: "$e".to_owned(),
            sender: user.to_owned(),
            origin_server_ts: created_ts,
            content: json!({
                "application": "m.call",
                "call_id": "",
                "device_id": device,
                "focus_active": { "type": "livekit", "focus_selection": "multi_sfu" },
                "foci_preferred": [{ "type": "livekit", "livekit_service_url": "https://j" }],
            }),
        };
        crate::room_state::Membership::from_event(&event)
            .unwrap()
            .unwrap()
            .into()
    }

    /// A member whose membership is a sticky `m.rtc.member` event, going by
    /// `member_id`.
    fn sticky_member(user: &str, device: &str, created_ts: u64, member_id: &str) -> Member {
        Member {
            format: crate::Format::Sticky,
            event_type: sticky::STABLE_EVENT_TYPE,
            member_id: member_id.to_owned(),
            ..member(user, device, created_ts)
        }
    }

    /// The same under the name MSC4143 gave the event before it was stable.
    fn unstable_sticky_member(
        user: &str,
        device: &str,
        created_ts: u64,
        member_id: &str,
    ) -> Member {
        Member {
            event_type: sticky::EVENT_TYPE,
            ..sticky_member(user, device, created_ts, member_id)
        }
    }

    fn device(user: &str, device: &str) -> Device {
        Device {
            user_id: user.to_owned(),
            device_id: device.to_owned(),
        }
    }

    /// The message of a send under the name deployed clients use.
    fn legacy(send: &SendKey) -> &KeyMessage {
        let mut found = send.messages.iter().filter(|m| m.event_type == EVENT_TYPE);
        let (Some(message), None) = (found.next(), found.next()) else {
            panic!("expected one message of type {EVENT_TYPE}, got {send:?}");
        };
        message
    }

    /// The message of a send under the name MSC4143 gives it, if any.
    fn stable(send: &SendKey) -> Option<&KeyMessage> {
        let mut found = send
            .messages
            .iter()
            .filter(|m| m.event_type == STABLE_EVENT_TYPE);
        let message = found.next();
        assert!(
            found.next().is_none(),
            "expected one stable message at most, got {send:?}"
        );
        message
    }

    fn manager() -> KeyManager {
        manager_with(Config {
            rotation_interval_ms: None,
            ..Config::default()
        })
    }

    fn manager_with(config: Config) -> KeyManager {
        let mut manager = KeyManager::new(
            config,
            "!room:x",
            crate::Slot::room_call(),
            device("@me:x", "ME"),
            "@me:x:ME".to_owned(),
            vec!["@me:x:ME".to_owned()],
        );
        manager.set_joined(true);
        manager
    }

    fn own_key(manager: &mut KeyManager, now_ms: u64) -> MediaKey {
        match manager.poll(now_ms) {
            Poll::Key(key) if key.own => key,
            other => panic!("expected our own key, got {other:?}"),
        }
    }

    fn send(manager: &mut KeyManager, now_ms: u64) -> SendKey {
        match manager.poll(now_ms) {
            Poll::Send(send) => send,
            other => panic!("expected a key to send, got {other:?}"),
        }
    }

    #[test]
    fn does_nothing_before_we_have_joined() {
        let mut manager = manager();
        manager.set_joined(false);
        manager.set_memberships(&[member("@a:x", "A", 1)]);
        assert_eq!(manager.poll(0), Poll::Wait(None));
    }

    #[test]
    fn shares_a_fresh_key_with_those_who_join() {
        let mut manager = manager();
        let first = own_key(&mut manager, 0);
        assert_eq!((first.index, first.key.len()), (0, KEY_LENGTH));
        assert_eq!(first.livekit_identities, ["@me:x:ME"]);
        assert_eq!(manager.poll(0), Poll::Wait(None));

        manager.set_memberships(&[member("@a:x", "A", 1), member("@me:x", "ME", 1)]);
        let message = send(&mut manager, 100);
        assert_eq!(message.recipients(), [device("@a:x", "A")]);
        let encoded = STANDARD.encode(&first.key);
        assert_eq!(
            legacy(&message).content,
            json!({
                "room_id": "!room:x",
                "member_id": "@me:x:ME",
                "media_key": { "index": 0, "key": encoded },
                "keys": { "index": 0, "key": encoded },
                "member": { "claimed_device_id": "ME", "id": "@me:x:ME" },
                "session": { "application": "m.call", "call_id": "", "scope": "m.room" },
                "sent_ts": 100,
            })
        );
        // A member in the room state reads only the older kind.
        assert_eq!(stable(&message), None);
        assert_eq!(manager.poll(100), Poll::Wait(None));
        manager.sent(150, Some(&[]));
        assert_eq!(manager.poll(150), Poll::Wait(None));

        // Only the newcomer gets it.
        manager.set_memberships(&[member("@a:x", "A", 1), member("@b:x", "B", 2)]);
        assert_eq!(send(&mut manager, 200).recipients(), [device("@b:x", "B")]);
    }

    #[test]
    fn replaces_an_older_key_when_someone_joins() {
        let mut manager = manager();
        let first = own_key(&mut manager, 0);
        manager.set_memberships(&[member("@a:x", "A", 1)]);
        send(&mut manager, 0);
        manager.sent(0, Some(&[]));

        manager.set_memberships(&[member("@a:x", "A", 1), member("@b:x", "B", 2)]);
        let message = send(&mut manager, 20_000);
        assert_eq!(message.recipients().len(), 2);
        assert_eq!(legacy(&message).content["media_key"]["index"], 1);
        // The new key is used a little after it was sent.
        manager.sent(20_100, Some(&[]));
        assert_eq!(manager.poll(20_100), Poll::Wait(Some(21_100)));
        let second = own_key(&mut manager, 21_100);
        assert_eq!(second.index, 1);
        assert_ne!(second.key, first.key);
        assert_eq!(manager.poll(21_100), Poll::Wait(None));
    }

    #[test]
    fn replaces_the_key_when_someone_leaves() {
        let mut manager = manager();
        own_key(&mut manager, 0);
        manager.set_memberships(&[member("@a:x", "A", 1), member("@b:x", "B", 2)]);
        send(&mut manager, 0);
        manager.sent(0, Some(&[]));

        manager.set_memberships(&[member("@a:x", "A", 1)]);
        let message = send(&mut manager, 100);
        assert_eq!(message.recipients(), [device("@a:x", "A")]);
        assert_eq!(legacy(&message).content["media_key"]["index"], 1);

        // With the last one gone there is nobody to send the next key to.
        manager.sent(100, Some(&[]));
        manager.set_memberships(&[]);
        assert_eq!(own_key(&mut manager, 200).index, 2);
        assert_eq!(manager.poll(200), Poll::Wait(None));
    }

    #[test]
    fn a_device_that_comes_back_is_a_newcomer() {
        let mut manager = manager();
        own_key(&mut manager, 0);
        manager.set_memberships(&[member("@a:x", "A", 1)]);
        send(&mut manager, 0);
        manager.sent(0, Some(&[]));

        manager.set_memberships(&[member("@a:x", "A", 50)]);
        let message = send(&mut manager, 100);
        assert_eq!(legacy(&message).content["media_key"]["index"], 1);
    }

    #[test]
    fn tries_again_when_sending_fails() {
        let mut manager = manager();
        own_key(&mut manager, 0);
        manager.set_memberships(&[member("@a:x", "A", 1)]);
        send(&mut manager, 0);
        manager.sent(10, None);
        assert_eq!(manager.poll(10), Poll::Wait(Some(3_010)));
        assert_eq!(
            send(&mut manager, 3_010).recipients(),
            [device("@a:x", "A")]
        );
    }

    #[test]
    fn sends_again_to_the_devices_a_key_did_not_reach() {
        let mut manager = manager();
        own_key(&mut manager, 0);
        manager.set_memberships(&[member("@a:x", "A", 1), member("@b:x", "B", 2)]);
        assert_eq!(send(&mut manager, 0).recipients().len(), 2);
        manager.sent(10, Some(&[device("@b:x", "B")]));
        assert_eq!(manager.poll(10), Poll::Wait(Some(3_010)));
        assert_eq!(
            send(&mut manager, 3_010).recipients(),
            [device("@b:x", "B")]
        );
        // Ever more patiently.
        manager.sent(3_020, Some(&[device("@b:x", "B")]));
        assert_eq!(manager.poll(3_020), Poll::Wait(Some(9_020)));
    }

    #[test]
    fn uses_a_new_key_even_if_it_reached_nobody_who_is_still_there() {
        let mut manager = manager();
        own_key(&mut manager, 0);
        manager.set_memberships(&[member("@a:x", "A", 1), member("@b:x", "B", 2)]);
        send(&mut manager, 0);
        manager.sent(0, Some(&[]));

        // B leaves, the new key does not get through to A, and A leaves.
        manager.set_memberships(&[member("@a:x", "A", 1)]);
        assert_eq!(
            legacy(&send(&mut manager, 100)).content["media_key"]["index"],
            1
        );
        manager.sent(110, None);
        manager.set_memberships(&[]);
        assert_eq!(own_key(&mut manager, 1_110).index, 1);
    }

    #[test]
    fn replaces_the_key_after_having_been_away() {
        let mut manager = manager();
        own_key(&mut manager, 0);
        manager.set_memberships(&[member("@a:x", "A", 1), member("@b:x", "B", 2)]);
        send(&mut manager, 0);
        manager.sent(0, Some(&[]));

        // Our membership drops and comes back, and B is gone meanwhile.
        manager.set_joined(false);
        manager.set_memberships(&[member("@a:x", "A", 1)]);
        assert_eq!(manager.poll(100), Poll::Wait(None));
        manager.set_joined(true);
        let message = send(&mut manager, 200);
        assert_eq!(message.recipients(), [device("@a:x", "A")]);
        assert_eq!(legacy(&message).content["media_key"]["index"], 1);
    }

    #[test]
    fn hands_over_received_keys_once_their_member_is_known() {
        let mut manager = manager();
        own_key(&mut manager, 0);
        let content = json!({
            "room_id": "!room:x",
            "keys": { "index": 3, "key": "AQID" },
            "member": { "claimed_device_id": "A" },
        });
        manager.receive("@a:x", Some("A"), &content);
        assert_eq!(manager.poll(0), Poll::Wait(None));

        manager.set_memberships(&[member("@a:x", "A", 1)]);
        let Poll::Key(key) = manager.poll(0) else {
            panic!("expected the key");
        };
        assert_eq!(
            (key.user_id.as_str(), key.device_id.as_str()),
            ("@a:x", "A")
        );
        assert_eq!(
            (key.index, key.key.as_slice(), key.own),
            (3, &[1, 2, 3][..], false)
        );
        assert_eq!(key.livekit_identities, ["@a:x:A"]);
        // Only once.
        manager.set_memberships(&[member("@a:x", "A", 1)]);
        assert!(matches!(manager.poll(0), Poll::Send(_)));
    }

    #[test]
    fn ignores_keys_that_do_not_add_up() {
        let mut manager = manager();
        own_key(&mut manager, 0);
        manager.set_memberships(&[member("@a:x", "A", 1)]);
        send(&mut manager, 0);
        let good = json!({
            "room_id": "!room:x",
            "member_id": "@a:x:A",
            "media_key": { "index": 0, "key": "AQID" },
            "member": { "claimed_device_id": "A" },
        });
        let with = |pointer: &str, value: Value| {
            let mut content = good.clone();
            *content.pointer_mut(pointer).unwrap() = value;
            content
        };

        manager.receive("@a:x", Some("A"), &with("/room_id", json!("!other:x")));
        manager.receive("@a:x", Some("A"), &with("/media_key/index", json!(256)));
        manager.receive("@a:x", Some("A"), &with("/media_key/key", json!("")));
        manager.receive("@a:x", Some("A"), &with("/member_id", json!(5)));
        manager.receive("@a:x", Some("A"), &with("/member", json!({})));
        // Encrypted by another device than the one it claims to be from.
        manager.receive("@a:x", Some("B"), &good);
        // From another user than the member it names.
        manager.receive("@b:x", None, &good);
        assert_eq!(manager.poll(0), Poll::Wait(None));

        manager.receive("@a:x", None, &good);
        assert!(matches!(manager.poll(0), Poll::Key(_)));
    }

    #[test]
    fn leaves_the_session_out_when_told_to() {
        let mut manager = manager_with(Config {
            with_session: false,
            ..Config::default()
        });
        own_key(&mut manager, 0);
        manager.set_memberships(&[member("@a:x", "A", 1)]);
        let content = legacy(&send(&mut manager, 100)).content.clone();
        let mut fields: Vec<_> = content.as_object().unwrap().keys().collect();
        fields.sort();
        assert_eq!(
            fields,
            ["keys", "media_key", "member", "member_id", "room_id"]
        );
    }

    #[test]
    fn replaces_a_key_that_has_grown_old() {
        let hour = 60 * 60 * 1000;
        let mut manager = manager_with(Config::default());
        let first = own_key(&mut manager, 0);
        // Alone, a key does not age.
        assert_eq!(manager.poll(0), Poll::Wait(None));
        assert_eq!(manager.poll(2 * hour), Poll::Wait(None));

        // The other came after the grace of the first key: a second one.
        manager.set_memberships(&[member("@a:x", "A", 1)]);
        assert_eq!(
            legacy(&send(&mut manager, 2 * hour)).content["media_key"]["index"],
            1
        );
        manager.sent(2 * hour, Some(&[]));
        let second = own_key(&mut manager, 2 * hour + 1_000);
        assert_eq!(manager.poll(2 * hour + 1_000), Poll::Wait(Some(3 * hour)));

        // An hour on it is replaced, though nobody came or went.
        let message = send(&mut manager, 3 * hour);
        assert_eq!(message.recipients(), [device("@a:x", "A")]);
        assert_eq!(legacy(&message).content["media_key"]["index"], 2);
        manager.sent(3 * hour, Some(&[]));
        assert_eq!(manager.poll(3 * hour), Poll::Wait(Some(3 * hour + 1_000)));
        let third = own_key(&mut manager, 3 * hour + 1_000);
        assert_eq!((first.index, second.index, third.index), (0, 1, 2));
        assert_ne!(second.key, third.key);
        assert_eq!(manager.poll(3 * hour + 1_000), Poll::Wait(Some(4 * hour)));
    }

    #[test]
    fn each_member_gets_the_key_under_the_name_of_its_membership() {
        let mut manager = manager();
        let first = own_key(&mut manager, 0);
        manager.set_memberships(&[
            member("@a:x", "A", 1),
            sticky_member("@b:x", "B", 2, "mb"),
            unstable_sticky_member("@c:x", "C", 3, "mc"),
        ]);
        let message = send(&mut manager, 100);
        assert_eq!(
            message.recipients(),
            [
                device("@a:x", "A"),
                device("@c:x", "C"),
                device("@b:x", "B")
            ]
        );
        assert_eq!(
            legacy(&message).recipients,
            [device("@a:x", "A"), device("@c:x", "C")]
        );
        let stable = stable(&message).expect("a stable message");
        assert_eq!(stable.recipients, [device("@b:x", "B")]);
        // MSC4143's fields, unpadded base64, and the device matrix-js-sdk
        // asks for.
        assert_eq!(
            stable.content,
            json!({
                "room_id": "!room:x",
                "member_id": "@me:x:ME",
                "media_key": { "index": 0, "key": STANDARD_NO_PAD.encode(&first.key) },
                "member": { "claimed_device_id": "ME" },
            })
        );
        assert!(
            !stable.content["media_key"]["key"]
                .as_str()
                .unwrap()
                .ends_with('=')
        );
    }

    #[test]
    fn a_member_that_takes_the_stable_name_gets_the_key_under_it() {
        let mut manager = manager();
        own_key(&mut manager, 0);
        manager.set_memberships(&[unstable_sticky_member("@a:x", "A", 1, "ma")]);
        assert_eq!(stable(&send(&mut manager, 0)), None);
        manager.sent(0, Some(&[]));

        manager.set_memberships(&[sticky_member("@a:x", "A", 1, "ma")]);
        let message = send(&mut manager, 100);
        assert_eq!(message.messages.len(), 1);
        let stable = stable(&message).expect("a stable message");
        assert_eq!(stable.recipients, [device("@a:x", "A")]);
    }

    #[test]
    fn a_key_goes_around_under_either_name() {
        let mut ours = manager();
        let own = own_key(&mut ours, 0);
        ours.set_memberships(&[
            unstable_sticky_member("@a:x", "A", 1, "ma"),
            sticky_member("@b:x", "B", 1, "mb"),
        ]);
        let message = send(&mut ours, 100);

        let theirs = |receive: &dyn Fn(&mut KeyManager)| {
            let mut theirs = KeyManager::new(
                Config::default(),
                "!room:x",
                crate::Slot::room_call(),
                device("@a:x", "A"),
                "ma".to_owned(),
                vec![],
            );
            theirs.set_memberships(&[sticky_member("@me:x", "ME", 1, "@me:x:ME")]);
            receive(&mut theirs);
            match theirs.poll(100) {
                Poll::Key(key) => key,
                other => panic!("expected our key, got {other:?}"),
            }
        };
        let legacy_content = &legacy(&message).content;
        let stable_content = &stable(&message).expect("a stable message").content;
        let by_legacy = theirs(&|t| t.receive("@me:x", Some("ME"), legacy_content));
        let by_stable = theirs(&|t| t.receive_stable("@me:x", Some("ME"), stable_content));
        for key in [by_legacy, by_stable] {
            assert_eq!(
                (key.user_id.as_str(), key.device_id.as_str(), key.own),
                ("@me:x", "ME", false)
            );
            assert_eq!((key.index, &key.key), (own.index, &own.key));
        }
    }

    #[test]
    fn takes_keys_under_the_stable_name() {
        let mut manager = manager();
        own_key(&mut manager, 0);
        // As MSC4143 has it: no device, and the key without padding.
        let content = json!({
            "room_id": "!room:x",
            "member_id": "mb",
            "media_key": { "index": 3, "key": "AQIDBA" },
        });
        manager.receive_stable("@b:x", Some("B"), &content);
        assert_eq!(manager.poll(0), Poll::Wait(None));

        manager.set_memberships(&[sticky_member("@b:x", "B", 1, "mb")]);
        let Poll::Key(key) = manager.poll(0) else {
            panic!("expected the key");
        };
        assert_eq!(
            (key.user_id.as_str(), key.device_id.as_str()),
            ("@b:x", "B")
        );
        assert_eq!(
            (key.index, key.key.as_slice(), key.own),
            (3, &[1, 2, 3, 4][..], false)
        );
    }

    #[test]
    fn ignores_stable_keys_that_do_not_add_up() {
        let mut manager = manager();
        own_key(&mut manager, 0);
        manager.set_memberships(&[sticky_member("@b:x", "B", 1, "mb")]);
        send(&mut manager, 0);
        let good = json!({
            "room_id": "!room:x",
            "member_id": "mb",
            "media_key": { "index": 0, "key": "AQID" },
            "member": { "claimed_device_id": "B" },
        });
        let with = |pointer: &str, value: Value| {
            let mut content = good.clone();
            *content.pointer_mut(pointer).unwrap() = value;
            content
        };
        let without = |field: &str| {
            let mut content = good.clone();
            content.as_object_mut().unwrap().remove(field);
            content
        };

        manager.receive_stable("@b:x", Some("B"), &with("/room_id", json!("!other:x")));
        manager.receive_stable("@b:x", Some("B"), &with("/media_key/index", json!(256)));
        manager.receive_stable("@b:x", Some("B"), &with("/media_key/key", json!("")));
        manager.receive_stable("@b:x", Some("B"), &with("/member_id", json!(5)));
        manager.receive_stable(
            "@b:x",
            Some("B"),
            &with("/member/claimed_device_id", json!(5)),
        );
        manager.receive_stable("@b:x", Some("B"), &without("member_id"));
        // The older name of the key is not read here.
        let mut renamed = without("media_key");
        renamed["keys"] = good["media_key"].clone();
        manager.receive_stable("@b:x", Some("B"), &renamed);
        // Encrypted by another device than the one it claims to be from.
        manager.receive_stable("@b:x", Some("C"), &good);
        // No device to go by at all.
        manager.receive_stable("@b:x", None, &without("member"));
        // Of a membership that is not the sender's.
        manager.receive_stable("@b:x", Some("B"), &with("/member_id", json!("other")));
        manager.receive_stable("@c:x", None, &good);
        assert_eq!(manager.poll(0), Poll::Wait(None));

        // The device it claims will do when the client cannot tell.
        manager.receive_stable("@b:x", None, &good);
        assert!(matches!(manager.poll(0), Poll::Key(_)));
    }

    /// A manager in a call without others, that was sent these keys: each of
    /// a user, for a membership of theirs that is not there yet.
    fn sent_early<'a>(keys: impl IntoIterator<Item = (&'a str, &'a str)>) -> KeyManager {
        let own = Device {
            user_id: "@me:x".to_owned(),
            device_id: "ME".to_owned(),
        };
        let slot = Slot::room_call();
        let mut manager = KeyManager::new(
            Config::default(),
            "!r:x",
            slot,
            own,
            "me".to_owned(),
            vec![],
        );
        for (user, member_id) in keys {
            let content = json!({
                "room_id": "!r:x",
                "member_id": member_id,
                "media_key": { "index": 0, "key": "c2VjcmV0" },
                "member": { "claimed_device_id": "DEV" },
            });
            manager.receive(user, Some("DEV"), &content);
        }
        manager
    }

    fn hears(mut manager: KeyManager, user: &str, member_id: &str) -> bool {
        manager.set_memberships(&[sticky_member(user, "DEV", 1_000, member_id)]);
        !manager.ready.is_empty()
    }

    #[test]
    fn nobody_can_push_out_the_early_key_of_another() {
        let ids: Vec<String> = (0..1_000).map(|n| n.to_string()).collect();
        let flood = ids.iter().map(|id| ("@eve:elsewhere", &**id));
        let keys = sent_early([("@bob:x", "bob")].into_iter().chain(flood.clone()));
        assert_eq!(keys.received.len(), 1 + MAX_UNMATCHED_OF_USER);
        assert!(hears(keys, "@bob:x", "bob"));
        // Of one user the last ones stay.
        assert!(!hears(sent_early(flood.clone()), "@eve:elsewhere", "983"));
        assert!(hears(sent_early(flood), "@eve:elsewhere", "984"));
    }

    #[test]
    fn many_together_push_out_their_own_early_keys_first() {
        let users: Vec<String> = (0..200).map(|n| format!("@eve{n}:elsewhere")).collect();
        let ids: Vec<String> = (0..10).map(|n| n.to_string()).collect();
        let flood = users
            .iter()
            .flat_map(|user| ids.iter().map(move |id| (&**user, &**id)));
        let keys = sent_early([("@bob:x", "bob")].into_iter().chain(flood));
        assert_eq!(keys.received.len(), MAX_UNMATCHED);
        assert!(hears(keys, "@bob:x", "bob"));
    }
}
