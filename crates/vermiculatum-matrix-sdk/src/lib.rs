//! Lets [`vermiculatum`] signal calls through matrix-rust-sdk.
//!
//! [`join`] is all most applications need: it puts the device in the call of
//! a room and keeps it there, wiring the call up to the client's sync.
//!
//! Underneath, [`SdkClient`] wraps a logged-in [`matrix_sdk::Client`] into
//! the [`vermiculatum::MatrixClient`] the core asks for, and [`SdkRuntime`] gives the core
//! its clock.

mod client;

use std::collections::HashMap;
use std::future::ready;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use matrix_sdk::Room;
use matrix_sdk::deserialized_responses::{
    EncryptionInfo, RawAnySyncOrStrippedState, VerificationLevel, VerificationState,
};
use matrix_sdk::event_handler::{EventHandlerDropGuard, HandlerKind, SyncEvent};
use matrix_sdk::executor::{JoinHandle, spawn};
use matrix_sdk::ruma::events::room::encrypted::OriginalSyncRoomEncryptedEvent;
use matrix_sdk::ruma::events::room::member::{MembershipState, SyncRoomMemberEvent};
use matrix_sdk::ruma::events::room::redaction::SyncRoomRedactionEvent;
use matrix_sdk::ruma::events::{False, StateEventType};
use matrix_sdk::ruma::serde::Raw;
use matrix_sdk::ruma::{MilliSecondsSinceUnixEpoch, UserId};
use serde::Deserialize;
use serde_json::Value;
use tracing::{debug, warn};
use vermiculatum::call::{self, Config, Events, Handle, Runtime};
use vermiculatum::livekit::{self, LivekitTransport, TokenRequest};
use vermiculatum::room_state::{self, MemberEvent};
use vermiculatum::sticky::{self, StickyEvent};
use vermiculatum::{ClientError, ErrorKind, MatrixClient, Member, Slot, Transport, keys};

pub use vermiculatum::Format;

pub use client::{Error, SdkClient};
pub use matrix_sdk_base::crypto::CollectStrategy;

/// The clock and timer of the platform matrix-rust-sdk runs on.
#[derive(Clone, Copy, Debug, Default)]
pub struct SdkRuntime;

impl Runtime for SdkRuntime {
    fn now_ms(&self) -> u64 {
        MilliSecondsSinceUnixEpoch::now().get().into()
    }

    async fn sleep(&self, duration_ms: u64) {
        matrix_sdk::sleep::sleep(Duration::from_millis(duration_ms)).await;
    }
}

/// Why a call ended other than by leaving it.
pub type CallError = call::Error<Error>;

/// Our device in the call of a room, for as long as this is kept.
///
/// Dropping it leaves the call as well, but [`Call::leave`] also waits for
/// that to be done.
#[derive(Debug)]
pub struct Call {
    client: SdkClient,
    room_id: String,
    slot: Slot,
    transports: Vec<Transport>,
    handle: Handle,
    events: Events,
    task: JoinHandle<Result<(), CallError>>,
    _handlers: Vec<EventHandlerDropGuard>,
}

impl Call {
    /// What happens in the call: our status, the members, and the keys for
    /// the media layer. The stream ends when the call does.
    pub fn events(&mut self) -> &mut Events {
        &mut self.events
    }

    /// The id our own membership goes by: the device's in room state, one
    /// made up for this call in sticky events.
    pub fn member_id(&self) -> &str {
        self.handle.member_id()
    }

    /// How to get into the SFU our own media goes to.
    pub async fn own_sfu(&self) -> Result<SfuAccess, Error> {
        let transport = livekit::select(&self.transports).ok_or(Error::NoSfu)?;
        let access = self.access(transport, self.client.user_id()).await?;
        access.ok_or(Error::NoSfu)
    }

    /// How to get into the SFU the media of a member comes from. `None` if
    /// the member does not publish on an SFU that we can get a token for.
    ///
    /// Members of one homeserver are usually on the same SFU, which takes
    /// one connection for all of them: compare the URLs.
    pub async fn sfu_of(&self, member: &Member) -> Result<Option<SfuAccess>, Error> {
        match member.transport() {
            Some(transport) => self.access(transport, &member.user_id).await,
            None => Ok(None),
        }
    }

    async fn access(
        &self,
        transport: &Transport,
        publisher: &str,
    ) -> Result<Option<SfuAccess>, Error> {
        let request = TokenRequest::new(
            transport,
            publisher,
            &self.room_id,
            &self.slot,
            self.client.user_id(),
            self.handle.member_id(),
        );
        // The homeserver is the one to ask. Where it does not hand out
        // tokens, or the member does not say where its SFU is, there may
        // still be a token service from before homeservers did.
        let refusal = match request {
            Some(request) => match self.client.livekit_token(&request).await {
                Ok(jwt) => {
                    let url = request.url;
                    return Ok(Some(SfuAccess { url, jwt }));
                }
                Err(error) if error.kind() == ErrorKind::Unsupported => Some(error),
                Err(error) => return Err(error),
            },
            None => None,
        };
        let service_url = LivekitTransport::from_transport(transport)
            .and_then(|livekit| livekit.service_url.map(ToOwned::to_owned));
        match (service_url, refusal) {
            (Some(service_url), _) => {
                let (url, jwt) = self
                    .client
                    .legacy_livekit_token(&service_url, &self.room_id)
                    .await?;
                Ok(Some(SfuAccess { url, jwt }))
            }
            (None, Some(refusal)) => Err(refusal),
            (None, None) => Ok(None),
        }
    }

    /// Leaves the call, and tells how it ended.
    pub async fn leave(self) -> Result<(), CallError> {
        self.handle.leave();
        self.ended().await
    }

    /// Waits for the call to end by itself, which it only does when it
    /// fails, and tells how.
    pub async fn ended(self) -> Result<(), CallError> {
        match self.task.await {
            Ok(end) => end,
            Err(_) => Err(call::Error::Aborted),
        }
    }
}

/// What it takes to connect to the LiveKit room of a call on an SFU.
#[derive(Clone, Debug)]
pub struct SfuAccess {
    /// The WebSocket URL of the SFU.
    pub url: String,
    /// The token that lets us in. It does not last: get a new one for each
    /// connection.
    pub jwt: String,
}

/// A membership event as sync delivers it.
#[derive(Deserialize)]
struct SyncMemberEvent {
    event_id: String,
    sender: String,
    origin_server_ts: u64,
    state_key: String,
    content: Value,
}

impl SyncEvent for SyncMemberEvent {
    const KIND: HandlerKind = HandlerKind::State;
    const TYPE: Option<&'static str> = Some(room_state::EVENT_TYPE);
    type IsPrefix = False;
}

impl SyncMemberEvent {
    fn into_parts(self) -> (String, MemberEvent) {
        let event = MemberEvent {
            event_id: self.event_id,
            sender: self.sender,
            origin_server_ts: self.origin_server_ts,
            content: self.content,
        };
        (self.state_key, event)
    }
}

/// A slot event as sync delivers it.
#[derive(Deserialize)]
struct SyncSlotEvent {
    state_key: String,
    content: Value,
}

/// The event under the name it has until MSC4143 is part of the spec.
#[derive(Deserialize)]
#[serde(transparent)]
struct UnstableSlot(SyncSlotEvent);

impl SyncEvent for UnstableSlot {
    const KIND: HandlerKind = HandlerKind::State;
    const TYPE: Option<&'static str> = Some(vermiculatum::SLOT_EVENT_TYPE);
    type IsPrefix = False;
}

/// The event under the name it has after.
#[derive(Deserialize)]
#[serde(transparent)]
struct StableSlot(SyncSlotEvent);

impl SyncEvent for StableSlot {
    const KIND: HandlerKind = HandlerKind::State;
    const TYPE: Option<&'static str> = Some(vermiculatum::STABLE_SLOT_EVENT_TYPE);
    type IsPrefix = False;
}

/// The content of the slot event of a slot as the client has it from sync,
/// under either name of the event. `None` if the room has none.
async fn slot_event(room: &Room, slot: &Slot) -> Result<Option<Value>, Error> {
    for event_type in [
        vermiculatum::SLOT_EVENT_TYPE,
        vermiculatum::STABLE_SLOT_EVENT_TYPE,
    ] {
        let event_type = StateEventType::from(event_type);
        let event = room.get_state_event(event_type, &slot.slot_id()).await?;
        if let Some(RawAnySyncOrStrippedState::Sync(raw)) = event
            && let Ok(event) = raw.deserialize_as_unchecked::<SyncSlotEvent>()
        {
            return Ok(Some(event.content));
        }
    }
    Ok(None)
}

/// Opens a slot in a room, which is what lets memberships in sticky events
/// count there for clients that go by slots. `encrypted` says whether media
/// in it is to be encrypted with a key per member.
///
/// Takes the power level for state events of
/// [`vermiculatum::SLOT_EVENT_TYPE`], which ordinary members do not have
/// unless the room gives it to them.
pub async fn open_slot(room: &Room, slot: &Slot, encrypted: bool) -> Result<(), Error> {
    send_slot_event(room, slot, slot.open_content(encrypted)).await
}

/// Closes a slot in a room: memberships in sticky events no longer count
/// there.
pub async fn close_slot(room: &Room, slot: &Slot) -> Result<(), Error> {
    send_slot_event(room, slot, slot.closed_content()).await
}

async fn send_slot_event(room: &Room, slot: &Slot, content: Value) -> Result<(), Error> {
    let client = SdkClient::new(room.client()).ok_or(Error::NotLoggedIn)?;
    let event_type = vermiculatum::SLOT_EVENT_TYPE;
    client
        .send_state_event(
            room.room_id().as_str(),
            event_type,
            &slot.slot_id(),
            content,
        )
        .await?;
    Ok(())
}

/// A sticky membership event as sync delivers it, in the timeline or in the
/// section of its own.
#[derive(Deserialize)]
struct SyncStickyEvent {
    #[serde(rename = "type")]
    kind: String,
    event_id: String,
    sender: String,
    origin_server_ts: u64,
    content: Value,
    #[serde(default, alias = "msc4354_sticky")]
    sticky: Option<StickyInfo>,
    #[serde(default)]
    unsigned: StickyUnsigned,
}

#[derive(Deserialize)]
struct StickyInfo {
    duration_ms: u64,
}

#[derive(Default, Deserialize)]
struct StickyUnsigned {
    #[serde(default, alias = "msc4354_sticky_duration_ttl_ms")]
    sticky_duration_remaining_ms: Option<u64>,
}

/// The event under the name it has until MSC4143 is part of the spec.
#[derive(Deserialize)]
#[serde(transparent)]
struct UnstableSticky(SyncStickyEvent);

impl SyncEvent for UnstableSticky {
    const KIND: HandlerKind = HandlerKind::MessageLike;
    const TYPE: Option<&'static str> = Some(sticky::EVENT_TYPE);
    type IsPrefix = False;
}

/// The event under the name it has after.
#[derive(Deserialize)]
#[serde(transparent)]
struct StableSticky(SyncStickyEvent);

impl SyncEvent for StableSticky {
    const KIND: HandlerKind = HandlerKind::MessageLike;
    const TYPE: Option<&'static str> = Some(sticky::STABLE_EVENT_TYPE);
    type IsPrefix = False;
}

impl SyncStickyEvent {
    /// The event for the call, if it is a membership that is sticky still.
    fn into_sticky(self, now_ms: u64) -> Option<StickyEvent> {
        if self.kind != sticky::EVENT_TYPE && self.kind != sticky::STABLE_EVENT_TYPE {
            return None;
        }
        let remaining_ms = self.unsigned.sticky_duration_remaining_ms;
        let started = self.origin_server_ts.min(now_ms);
        // What the homeserver says is left of it counts. Where it does not
        // say, go by the event itself, which cannot have started later
        // than now.
        let sticky_until = match (remaining_ms, &self.sticky) {
            (Some(remaining_ms), _) => now_ms.saturating_add(remaining_ms),
            (None, Some(sticky)) => {
                started.saturating_add(sticky.duration_ms.min(sticky::MAX_STICKY_MS))
            }
            (None, None) => return None,
        };
        // An event that matrix-rust-sdk decrypted comes without what was
        // around it, which is where its duration is. What is left of it
        // tells nearly as much.
        let duration_ms = match self.sticky {
            Some(sticky) => sticky.duration_ms,
            None => (sticky_until - started).min(sticky::MAX_STICKY_MS),
        };
        (sticky_until > now_ms).then_some(StickyEvent {
            event_id: self.event_id,
            sender: self.sender,
            origin_server_ts: self.origin_server_ts,
            sticky_duration_ms: duration_ms,
            sticky_until,
            content: self.content,
        })
    }
}

/// Reads a sticky event as the homeserver gave it, decrypting it if it is
/// encrypted. `None` if it cannot be read, which is what an encrypted event
/// is to a device that was not in the room yet when it was sent.
async fn read_sticky(room: &Room, mut event: Value) -> Option<SyncStickyEvent> {
    if event["type"] == "m.room.encrypted" {
        let encrypted = Raw::<OriginalSyncRoomEncryptedEvent>::from_json_string(event.to_string());
        let decrypted = match room.decrypt_event(&encrypted.ok()?, None).await {
            Ok(decrypted) => decrypted,
            Err(error) => {
                debug!(%error, event_id = %event["event_id"], "a sticky event we cannot decrypt");
                return None;
            }
        };
        let decrypted: Value = decrypted.raw().deserialize_as_unchecked().ok()?;
        if decrypted["type"] == "m.room.encrypted" {
            // Nobody sent this device the key: it was not in the room yet.
            debug!(event_id = %event["event_id"], "a sticky event we have no key for");
            return None;
        }
        // What was encrypted is the type and the content. The rest, with
        // how long the event is sticky, is around it.
        event["type"] = decrypted["type"].clone();
        event["content"] = decrypted["content"].clone();
    }
    serde_json::from_value(event).ok()
}

/// Whether a user is known not to be in a room anymore. Not knowing a
/// member is no sign of anything: the client may just not have loaded it.
async fn has_left(room: &Room, user_id: &str) -> bool {
    match <&UserId>::try_from(user_id) {
        Ok(user_id) => matches!(
            room.get_member_no_sync(user_id).await,
            Ok(Some(member)) if *member.membership() != MembershipState::Join
        ),
        Err(_) => true,
    }
}

/// Hands a call sticky membership events that sync brought, all at once
/// so that the call does not see a member come and go that an event
/// further on has leaving.
async fn feed_sticky(room: &Room, handle: &Handle, events: Vec<SyncStickyEvent>) {
    let now_ms = SdkRuntime.now_ms();
    let mut counting = Vec::new();
    for event in events.into_iter().filter_map(|e| e.into_sticky(now_ms)) {
        if !has_left(room, &event.sender).await {
            counting.push(event);
        }
    }
    if !counting.is_empty() {
        handle.sticky_events(counting);
    }
}

/// A key message as sync delivers it.
#[derive(Deserialize)]
struct SyncKeyEvent {
    sender: String,
    content: Value,
}

impl SyncEvent for SyncKeyEvent {
    const KIND: HandlerKind = HandlerKind::ToDevice;
    const TYPE: Option<&'static str> = Some(keys::EVENT_TYPE);
    type IsPrefix = False;
}

/// How to be in a call in a room when nothing else is asked for: with media
/// keys if the room is encrypted, and everything else as usual. A starting
/// point for a configuration of one's own.
pub async fn default_config(room: &Room) -> Result<Config, Error> {
    let encrypted = room.latest_encryption_state().await?.is_encrypted();
    Ok(Config {
        keys: encrypted.then(Default::default),
        ..Config::default()
    })
}

/// Whose media keys to take.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum KeyTrust {
    /// Those of any device of a member, as long as they came encrypted.
    #[default]
    Any,
    /// Only those of devices that their owner has signed, which keeps out a
    /// device that a homeserver added to an account by itself.
    CrossSigned,
    /// Only those of devices of users whose identity we have verified.
    Verified,
}

impl KeyTrust {
    fn takes(self, state: &VerificationState) -> bool {
        match (self, state) {
            (Self::Any, _) | (_, VerificationState::Verified) => true,
            (Self::CrossSigned, VerificationState::Unverified(level)) => {
                *level == VerificationLevel::UnverifiedIdentity
            }
            (Self::Verified, VerificationState::Unverified(_)) => false,
        }
    }
}

/// Which devices to exchange media keys with.
#[derive(Clone, Debug, Default)]
pub struct Trust {
    /// Which devices of the other members get our keys. By default all of
    /// them do.
    pub share_with: CollectStrategy,
    /// Whose keys we take.
    pub accept_from: KeyTrust,
}

/// Joins the call of a slot in a room, and stays in it in the background.
///
/// The client has to be syncing for the call to see who else is there and
/// to receive their keys. Without a `config`, [`default_config`] is used.
pub async fn join(room: &Room, slot: Slot, config: Option<Config>) -> Result<Call, Error> {
    Box::pin(join_with(room, slot, config, Trust::default())).await
}

/// Like [`join`], with a say in which devices to exchange media keys with.
pub async fn join_with(
    room: &Room,
    slot: Slot,
    config: Option<Config>,
    trust: Trust,
) -> Result<Call, Error> {
    let client = room.client();
    let sdk_client = SdkClient::new(client.clone())
        .ok_or(Error::NotLoggedIn)?
        .with_share_strategy(trust.share_with);
    let mut config = match config {
        Some(config) => config,
        None => default_config(room).await?,
    };
    if config.transports.is_empty() {
        config.transports = sdk_client.rtc_transports().await?;
    }
    let transports = config.transports.clone();
    let owned_state_keys = room
        .version()
        .is_some_and(|version| room_state::has_owned_state_keys(version.as_str()));
    let (handle, events, call) = call::start(
        sdk_client.clone(),
        SdkRuntime,
        room.room_id().to_string(),
        slot.clone(),
        owned_state_keys,
        config,
    );

    // The handlers go in first, so that nothing falls between what the
    // store has now and what sync brings next.
    let members = Arc::new(Mutex::new(HashMap::new()));
    let handlers = watch(room, &slot, &members, &handle, trust.accept_from);
    handle.slot_event(slot_event(room, &slot).await?);
    // The sticky events from before what sync shows of the room. A
    // homeserver without them has none to give.
    match sdk_client.sticky_events(room.room_id().as_str()).await {
        Ok(events) => {
            debug!(count = events.len(), "sticky events from before our sync");
            let mut readable = Vec::new();
            for event in events {
                readable.extend(read_sticky(room, event).await);
            }
            feed_sticky(room, &handle, readable).await;
        }
        Err(error) => debug!(%error, "could not ask for the sticky events of the room"),
    }
    for (state_key, event) in member_state(room).await? {
        // What sync brought in the meantime is newer.
        lock(&members).entry(state_key).or_insert(event);
    }
    feed(room, &members, &handle).await;

    Ok(Call {
        client: sdk_client,
        room_id: room.room_id().to_string(),
        slot,
        transports,
        handle,
        events,
        task: spawn(call),
        _handlers: handlers,
    })
}

/// Has sync tell a call what it needs to know of its room, for as long as
/// what this returns is kept.
fn watch(
    room: &Room,
    slot: &Slot,
    members: &Arc<MemberState>,
    handle: &Handle,
    accept_from: KeyTrust,
) -> Vec<EventHandlerDropGuard> {
    let client = room.client();
    // The membership events of the room by state key, kept up by sync.
    let member_handler = client.add_room_event_handler(room.room_id(), {
        let (room, members, handle) = (room.clone(), members.clone(), handle.clone());
        move |event: SyncMemberEvent| {
            let (state_key, event) = event.into_parts();
            lock(&members).insert(state_key, event);
            let (room, members, handle) = (room.clone(), members.clone(), handle.clone());
            async move { feed(&room, &members, &handle).await }
        }
    });
    // Who is in the room decides whose membership of the call counts.
    let room_member_handler = client.add_room_event_handler(room.room_id(), {
        let (room, members, handle) = (room.clone(), members.clone(), handle.clone());
        move |_: SyncRoomMemberEvent| {
            let (room, members, handle) = (room.clone(), members.clone(), handle.clone());
            async move { feed(&room, &members, &handle).await }
        }
    });
    let key_handler = client.add_event_handler({
        let handle = handle.clone();
        move |event: SyncKeyEvent, encryption_info: Option<EncryptionInfo>| {
            // Without this the message came in the clear, and is not to be
            // trusted with anything.
            if let Some(info) = encryption_info {
                if !accept_from.takes(&info.verification_state) {
                    let state = &info.verification_state;
                    warn!(sender = %event.sender, ?state, "not taking a media key");
                    return ready(());
                }
                let device = info.sender_device.as_ref().map(|device| device.as_str());
                handle.key_message(&event.sender, device, event.content);
            }
            ready(())
        }
    });
    let unstable_sticky_handler = client.add_room_event_handler(room.room_id(), {
        let (room, handle) = (room.clone(), handle.clone());
        move |event: UnstableSticky| {
            let (room, handle) = (room.clone(), handle.clone());
            async move { feed_sticky(&room, &handle, vec![event.0]).await }
        }
    });
    let stable_sticky_handler = client.add_room_event_handler(room.room_id(), {
        let (room, handle) = (room.clone(), handle.clone());
        move |event: StableSticky| {
            let (room, handle) = (room.clone(), handle.clone());
            async move { feed_sticky(&room, &handle, vec![event.0]).await }
        }
    });
    let redaction_handler = client.add_room_event_handler(room.room_id(), {
        let handle = handle.clone();
        move |event: SyncRoomRedactionEvent| {
            if let SyncRoomRedactionEvent::Original(event) = &event
                && let Some(redacts) = event.redacts.as_ref().or(event.content.redacts.as_ref())
            {
                handle.redacted(redacts.as_str());
            }
            async {}
        }
    });
    let unstable_slot_handler = client.add_room_event_handler(room.room_id(), {
        let (slot_id, handle) = (slot.slot_id(), handle.clone());
        move |event: UnstableSlot| {
            if event.0.state_key == slot_id {
                handle.slot_event(Some(event.0.content));
            }
            ready(())
        }
    });
    let stable_slot_handler = client.add_room_event_handler(room.room_id(), {
        let (slot_id, handle) = (slot.slot_id(), handle.clone());
        move |event: StableSlot| {
            if event.0.state_key == slot_id {
                handle.slot_event(Some(event.0.content));
            }
            ready(())
        }
    });
    [
        unstable_slot_handler,
        stable_slot_handler,
        member_handler,
        room_member_handler,
        key_handler,
        unstable_sticky_handler,
        stable_sticky_handler,
        redaction_handler,
    ]
    .map(|handler| client.event_handler_drop_guard(handler))
    .into()
}

type MemberState = Mutex<HashMap<String, MemberEvent>>;

fn lock(members: &MemberState) -> std::sync::MutexGuard<'_, HashMap<String, MemberEvent>> {
    members.lock().expect("no panic while this is held")
}

/// Tells a call the membership events of the room, without those of users
/// who are known not to be in the room anymore: a kick or a leave does not
/// take the call membership along.
async fn feed(room: &Room, members: &MemberState, handle: &Handle) {
    let events: Vec<_> = lock(members).values().cloned().collect();
    let mut counting = Vec::new();
    for event in events {
        if !has_left(room, &event.sender).await {
            counting.push(event);
        }
    }
    handle.room_state(counting);
}

/// The call membership events in the state of a room, as the client has them
/// from sync.
pub async fn member_events(room: &Room) -> Result<Vec<MemberEvent>, Error> {
    let state = member_state(room).await?;
    Ok(state.into_iter().map(|(_, event)| event).collect())
}

async fn member_state(room: &Room) -> Result<Vec<(String, MemberEvent)>, Error> {
    let events = room
        .get_state_events(StateEventType::from(room_state::EVENT_TYPE))
        .await?;
    Ok(events
        .iter()
        .filter_map(|event| match event {
            RawAnySyncOrStrippedState::Sync(raw) => {
                raw.deserialize_as_unchecked::<SyncMemberEvent>().ok()
            }
            // The state shown to an invited user has no IDs or timestamps.
            RawAnySyncOrStrippedState::Stripped(_) => None,
        })
        .map(SyncMemberEvent::into_parts)
        .collect())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn takes_keys_as_far_as_it_trusts() {
        let verified = VerificationState::Verified;
        let signed = VerificationState::Unverified(VerificationLevel::UnverifiedIdentity);
        let unsigned = VerificationState::Unverified(VerificationLevel::UnsignedDevice);
        let changed = VerificationState::Unverified(VerificationLevel::VerificationViolation);
        let takes = |trust: KeyTrust| {
            [&verified, &signed, &unsigned, &changed].map(|state| trust.takes(state))
        };
        assert_eq!(takes(KeyTrust::Any), [true, true, true, true]);
        assert_eq!(takes(KeyTrust::CrossSigned), [true, true, false, false]);
        assert_eq!(takes(KeyTrust::Verified), [true, false, false, false]);
    }
}
