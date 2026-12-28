//! Lets [`vermiculatum`] signal calls through matrix-rust-sdk.
//!
//! [`join`] is all most applications need: it puts the device in the call of
//! a room and keeps it there, wiring the call up to the client's sync.
//!
//! Underneath, [`SdkClient`] wraps a logged-in [`matrix_sdk::Client`] into
//! the [`vermiculatum::MatrixClient`] the core asks for, and [`SdkRuntime`] gives the core
//! its clock.

mod client;
#[cfg(test)]
#[path = "../tests/common/mod.rs"]
mod common;
mod in_room;

use std::collections::{BTreeSet, HashMap};
use std::future::ready;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use futures_util::{Stream, StreamExt, future};
use matrix_sdk::Room;
use matrix_sdk::deserialized_responses::{
    EncryptionInfo, RawAnySyncOrStrippedState, VerificationLevel, VerificationState,
};
use matrix_sdk::event_handler::{EventHandlerDropGuard, HandlerKind, RawEvent, SyncEvent};
use matrix_sdk::executor::{AbortOnDrop, JoinHandle, JoinHandleExt, spawn};
use matrix_sdk::ruma::events::room::encrypted::OriginalSyncRoomEncryptedEvent;
use matrix_sdk::ruma::events::room::member::SyncRoomMemberEvent;
use matrix_sdk::ruma::events::room::redaction::SyncRoomRedactionEvent;
use matrix_sdk::ruma::events::{False, StateEventType};
use matrix_sdk::ruma::serde::Raw;
use matrix_sdk::ruma::{MilliSecondsSinceUnixEpoch, OwnedEventId};
use matrix_sdk::sleep::sleep;
use matrix_sdk::timeout::timeout;
use matrix_sdk_base::crypto::store::types::RoomKeyInfo;
use matrix_sdk_base::sticky::StickyEventsUpdate;
use serde::Deserialize;
use serde_json::Value;
use tokio::sync::broadcast::{self, error::RecvError};
use tracing::{debug, warn};
use vermiculatum::call::{self, Config, Events, Handle, Runtime};
use vermiculatum::livekit::{self, LivekitTransport, TokenRequest};
use vermiculatum::room_state::{self, MemberEvent};
use vermiculatum::sticky::{self, StickyEvent, Unreadable};
use vermiculatum::surplus::surplus;
use vermiculatum::{ClientError, ErrorKind, MatrixClient, Member, Slot, Transport, keys};

pub use vermiculatum::Format;
pub use vermiculatum::sticky::EventType as StickyEventType;

pub use client::{Error, SdkClient};
pub use matrix_sdk_base::crypto::CollectStrategy;

use in_room::InRoom;

/// The clock and timer of the platform matrix-rust-sdk runs on.
#[derive(Clone, Copy, Debug, Default)]
pub struct SdkRuntime;

impl Runtime for SdkRuntime {
    fn now_ms(&self) -> u64 {
        MilliSecondsSinceUnixEpoch::now().get().into()
    }

    async fn sleep(&self, duration_ms: u64) {
        sleep(Duration::from_millis(duration_ms)).await;
    }
}

/// How long after a homeserver could not say how to get into our own SFU it
/// is asked again. Each time after that is twice as long.
const ASK_AGAIN_AFTER: Duration = Duration::from_millis(500);

/// How long we go on asking. An application may have the user wait for the
/// answer.
const ASK_AGAIN_FOR: Duration = Duration::from_secs(8);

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
    /// The spelling used by this call's membership and SFU token requests.
    wire_slot: Slot,
    transports: Vec<Transport>,
    /// The token services that the homeservers of members vouch for, by
    /// server name, as far as we looked.
    vouched: Mutex<HashMap<String, Vec<String>>>,
    handle: Handle,
    events: Events,
    task: JoinHandle<Result<(), CallError>>,
    _handlers: Vec<EventHandlerDropGuard>,
    _background: AbortOnDrop<()>,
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
    ///
    /// There is no call without it. So a homeserver that cannot tell just
    /// then, as while it restarts, is asked again for some seconds before
    /// this fails.
    pub async fn own_sfu(&self) -> Result<SfuAccess, Error> {
        let transport = livekit::select(&self.transports).ok_or(Error::NoSfu)?;
        let mut refusal = match self.access(transport, self.client.user_id()).await {
            Ok(access) => return access.ok_or(Error::NoSfu),
            Err(error) => error,
        };
        let asking_again = async {
            let mut wait = ASK_AGAIN_AFTER;
            loop {
                match refusal.kind() {
                    ErrorKind::Transient => {}
                    ErrorKind::RateLimited { retry_after_ms } => {
                        wait = wait.max(Duration::from_millis(retry_after_ms.unwrap_or(0)));
                    }
                    _ => return None,
                }
                if wait >= ASK_AGAIN_FOR {
                    return None;
                }
                debug!(error = %refusal, ?wait, "no way into our own SFU yet");
                sleep(wait).await;
                match self.access(transport, self.client.user_id()).await {
                    Ok(access) => return Some(access),
                    Err(error) => refusal = error,
                }
                wait *= 2;
            }
        };
        match timeout(asking_again, ASK_AGAIN_FOR).await {
            Ok(Some(access)) => access.ok_or(Error::NoSfu),
            Ok(None) | Err(_) => Err(refusal),
        }
    }

    /// How to get into the SFU the media of a member comes from. `None` if
    /// the member does not publish on an SFU that we can get a token for.
    ///
    /// Members of one homeserver are usually on the same SFU, which takes
    /// one connection for all of them: compare the URLs.
    ///
    /// If our homeserver has no tokens for that SFU, this shows our OpenID
    /// token to the token service that the homeserver of the member vouches
    /// for: see [`livekit::may_show_openid_token`].
    ///
    /// This asks once: whether to ask again, and when, is for the
    /// application, as the call goes on without this member meanwhile.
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
            &self.wire_slot,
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
                if !self.may_show_openid_token(&service_url, publisher).await {
                    warn!(
                        %publisher, %service_url,
                        "not showing our OpenID token to a token service nobody vouches for"
                    );
                    return Ok(None);
                }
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

    /// Whether the standalone token service at `service_url`, where
    /// `publisher` publishes, may see our OpenID token: see
    /// [`livekit::may_show_openid_token`]. The homeserver of `publisher` is
    /// asked what it vouches for unless the service is one of ours.
    async fn may_show_openid_token(&self, service_url: &str, publisher: &str) -> bool {
        if livekit::may_show_openid_token(service_url, &self.transports, &[]) {
            return true;
        }
        let Some((_, server)) = publisher.split_once(':') else {
            return false;
        };
        let known = lock(&self.vouched).get(server).cloned();
        let vouched = match known {
            Some(vouched) => vouched,
            None => match self.client.well_known_of(server).await {
                Ok(well_known) => {
                    let vouched: Vec<String> = livekit::vouched_service_urls(&well_known)
                        .into_iter()
                        .map(ToOwned::to_owned)
                        .collect();
                    lock(&self.vouched).insert(server.to_owned(), vouched.clone());
                    vouched
                }
                Err(error) => {
                    debug!(%server, %error, "could not read the well-known of a member's homeserver");
                    Vec::new()
                }
            },
        };
        let vouched: Vec<&str> = vouched.iter().map(String::as_str).collect();
        livekit::may_show_openid_token(service_url, &[], &vouched)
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

/// State keys in order of preference. Only the default room call has an alias.
fn slot_state_keys(slot: &Slot, wire_slot: &Slot) -> Vec<String> {
    let mut keys = vec![wire_slot.slot_id()];
    if slot.is_room_call() {
        let other = if wire_slot.is_room_call() {
            "m.call#room"
        } else {
            "m.call#ROOM"
        };
        keys.push(other.to_owned());
    }
    keys
}

struct SlotWatch {
    room: Room,
    handle: Handle,
    keys: Vec<String>,
    refresh_lock: tokio::sync::Mutex<()>,
}

impl SlotWatch {
    /// Use the same state-store snapshot selection after sync as on initial
    /// join. A stale alias must not close a call with an open preferred slot.
    async fn refresh(&self) -> Result<(), Error> {
        let _guard = self.refresh_lock.lock().await;
        for key in &self.keys {
            for ty in [
                vermiculatum::SLOT_EVENT_TYPE,
                vermiculatum::STABLE_SLOT_EVENT_TYPE,
            ] {
                let event = self
                    .room
                    .get_state_event(StateEventType::from(ty), key)
                    .await?;
                if let Some(RawAnySyncOrStrippedState::Sync(raw)) = event
                    && let Ok(event) = raw.deserialize_as_unchecked::<SyncSlotEvent>()
                {
                    self.handle.slot_event(Some(event.content));
                    return Ok(());
                }
            }
        }
        self.handle.slot_event(None);
        Ok(())
    }

    async fn updated(self: Arc<Self>, event: SyncSlotEvent) {
        if self.keys.contains(&event.state_key)
            && let Err(error) = self.refresh().await
        {
            warn!(%error, "could not read the call's slot state after sync");
        }
    }
}

/// Opens a slot in a room, which is what lets memberships in sticky events
/// count there for clients that go by slots. `encrypted` says whether media
/// in it is to be encrypted with a key per member.
/// Use [`Config::wire_slot`] for the state key chosen by a call configuration.
///
/// Takes the power level for state events of
/// [`vermiculatum::SLOT_EVENT_TYPE`], which ordinary members do not have
/// unless the room gives it to them.
pub async fn open_slot(room: &Room, slot: &Slot, encrypted: bool) -> Result<(), Error> {
    send_slot_event(room, slot, slot.open_content(encrypted)).await
}

/// Closes a slot in a room: memberships in sticky events no longer count
/// there. Pass the same wire slot that was used to open it.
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

/// An event that sync could not decrypt.
#[derive(Deserialize)]
struct Undecrypted {}

impl SyncEvent for Undecrypted {
    const KIND: HandlerKind = HandlerKind::MessageLike;
    const TYPE: Option<&'static str> = Some(ENCRYPTED);
    type IsPrefix = False;
}

const ENCRYPTED: &str = "m.room.encrypted";

/// How long to listen for room keys before listening anew, and how long to
/// wait with that when listening came to an end by itself.
const LISTEN_ANEW: Duration = Duration::from_secs(10);
const LISTEN_PAUSE: Duration = Duration::from_millis(100);

/// How many sticky events to keep that we cannot read, and how many of
/// those may be of one user. Anyone in the room can send them, so none may
/// take the room of others.
const MAX_UNREAD: usize = 256;
const MAX_UNREAD_OF_USER: usize = 16;

impl SyncStickyEvent {
    /// When the event stops being sticky by our clock, if it is sticky at
    /// all. What the homeserver says is left of it counts. Where it does
    /// not say, go by the event itself, which cannot have started later
    /// than now.
    fn sticky_until(&self, now_ms: u64) -> Option<u64> {
        let started = self.origin_server_ts.min(now_ms);
        match (self.unsigned.sticky_duration_remaining_ms, &self.sticky) {
            (Some(remaining_ms), _) => Some(now_ms.saturating_add(remaining_ms)),
            (None, Some(sticky)) => {
                Some(started.saturating_add(sticky.duration_ms.min(sticky::MAX_STICKY_MS)))
            }
            (None, None) => None,
        }
    }

    /// The event for the call, if it is a membership that is sticky still.
    fn into_sticky(self, now_ms: u64) -> Option<StickyEvent> {
        let event_type = sticky::EventType::of(&self.kind)?;
        let sticky_until = self.sticky_until(now_ms)?;
        let started = self.origin_server_ts.min(now_ms);
        // An event that matrix-rust-sdk decrypted comes without what was
        // around it, which is where its duration is. What is left of it
        // tells nearly as much.
        let duration_ms = match self.sticky {
            Some(sticky) => sticky.duration_ms,
            None => (sticky_until.saturating_sub(started)).min(sticky::MAX_STICKY_MS),
        };
        (sticky_until > now_ms).then_some(StickyEvent {
            event_id: self.event_id,
            event_type,
            sender: self.sender,
            origin_server_ts: self.origin_server_ts,
            sticky_duration_ms: duration_ms,
            sticky_until,
            content: self.content,
        })
    }

    /// The same as `self` with `sticky_until` for when it stops being
    /// sticky, for an event that came in earlier than now.
    fn sticky_until_then(mut self, sticky_until: u64, now_ms: u64) -> Self {
        self.unsigned.sticky_duration_remaining_ms = Some(sticky_until.saturating_sub(now_ms));
        self
    }
}

/// A sticky event that came encrypted with a key that the device does not
/// have, kept until the key comes or the event stops being sticky.
#[derive(Clone)]
struct Unread {
    /// What the call is told of it.
    about: Unreadable,
    /// The Megolm session it was encrypted in, whose key it waits for.
    session_id: String,
    /// The event as it came.
    event: Value,
}

/// What a sticky event that the homeserver gave turned out to be.
enum Read {
    /// One in the clear, or decrypted.
    Event(SyncStickyEvent),
    /// One that is encrypted, with a key that the device does not have.
    Encrypted(Unread),
    /// Not one that is sticky still, or not one that could ever be read.
    Neither,
}

impl Read {
    /// Reads an event as the homeserver gave it, encrypted or not. It is
    /// decrypted only later, by [`decrypt`].
    fn from_homeserver(event: Value, now_ms: u64) -> Self {
        let Ok(outer) = serde_json::from_value::<SyncStickyEvent>(event.clone()) else {
            return Self::Neither;
        };
        let Some(sticky_until) = outer.sticky_until(now_ms).filter(|&until| until > now_ms) else {
            return Self::Neither;
        };
        if outer.kind != ENCRYPTED {
            return Self::Event(outer);
        }
        match event["content"]["session_id"].as_str() {
            Some(session_id) => Self::Encrypted(Unread {
                about: Unreadable {
                    event_id: outer.event_id,
                    sender: outer.sender,
                    origin_server_ts: outer.origin_server_ts,
                    sticky_until,
                },
                session_id: session_id.to_owned(),
                event,
            }),
            None => Self::Neither,
        }
    }
}

/// Decrypts a sticky event, if the device has the key by now.
async fn decrypt(room: &Room, unread: Unread, now_ms: u64) -> Read {
    let json = unread.event.to_string();
    let Ok(encrypted) = Raw::<OriginalSyncRoomEncryptedEvent>::from_json_string(json) else {
        return Read::Neither;
    };
    let decrypted = match room.decrypt_event(&encrypted, None).await {
        Ok(decrypted) => decrypted,
        Err(error) => {
            debug!(%error, event_id = unread.about.event_id, "a sticky event we cannot decrypt");
            return Read::Encrypted(unread);
        }
    };
    let Ok(decrypted) = decrypted.raw().deserialize_as_unchecked::<Value>() else {
        return Read::Neither;
    };
    if decrypted["type"] == ENCRYPTED {
        debug!(
            event_id = unread.about.event_id,
            "a sticky event we have no key for (yet)"
        );
        return Read::Encrypted(unread);
    }
    // What was encrypted is the type and the content. The rest, with how
    // long the event is sticky, is around it.
    let mut event = unread.event;
    event["type"] = decrypted["type"].clone();
    event["content"] = decrypted["content"].clone();
    match serde_json::from_value::<SyncStickyEvent>(event) {
        Ok(event) => Read::Event(event.sticky_until_then(unread.about.sticky_until, now_ms)),
        Err(_) => Read::Neither,
    }
}

/// Hands a call the sticky membership events of its room, and keeps those
/// that it cannot read until it can: their key may come later than they
/// do, by a sync or more.
///
/// The call is told of an event that cannot be read before anything else
/// happens to it, and that it can no longer be read only once it has
/// what it was. Otherwise it could see nobody in between, and ring.
#[derive(Clone)]
struct StickyFeed {
    room: Room,
    handle: Handle,
    in_room: Arc<InRoom>,
    unread: Arc<Mutex<HashMap<String, Unread>>>,
}

impl StickyFeed {
    fn new(room: &Room, handle: &Handle, in_room: &Arc<InRoom>) -> Self {
        Self {
            room: room.clone(),
            handle: handle.clone(),
            in_room: in_room.clone(),
            unread: Arc::default(),
        }
    }

    fn unread(&self) -> std::sync::MutexGuard<'_, HashMap<String, Unread>> {
        self.unread.lock().expect("no panic while this is held")
    }

    /// Keeps an event that cannot be read, for which another may have to go.
    fn keep(&self, unread: Unread) {
        let sender = unread.about.sender.clone();
        let mut all = self.unread();
        all.insert(unread.about.event_id.clone(), unread);
        let events = all.values().map(|unread| &unread.about);
        let events = events.map(|e| (&e.event_id, &*e.sender, e.origin_server_ts));
        let oldest = surplus(&events, &sender, MAX_UNREAD_OF_USER, MAX_UNREAD).cloned();
        if let Some(oldest) = oldest {
            all.remove(&oldest);
        }
    }

    /// Takes sticky events as the homeserver gave them, encrypted or not.
    async fn take(&self, events: Vec<Value>) {
        let now_ms = SdkRuntime.now_ms();
        let mut readable = Vec::new();
        let mut sessions = BTreeSet::new();
        let mut senders = BTreeSet::new();
        for event in events {
            match Read::from_homeserver(event, now_ms) {
                Read::Event(event) => readable.push(event),
                Read::Encrypted(unread) => {
                    sessions.insert(unread.session_id.clone());
                    senders.insert(unread.about.sender.clone());
                    self.keep(unread);
                }
                Read::Neither => {}
            }
        }
        if !sessions.is_empty() {
            self.in_room.introduce(senders).await;
            self.tell_unread();
        }
        self.feed(readable).await;
        // Sync may have tried and failed to decrypt them before their key
        // came. Once they wait, a key that comes is sure to find them.
        if !sessions.is_empty() {
            self.retry(Some(&sessions)).await;
        }
    }

    /// Tries again to read the events that wait for a key of one of
    /// `session_ids`, or for any key.
    async fn retry(&self, session_ids: Option<&BTreeSet<String>>) {
        let waiting: Vec<Unread> = self
            .unread()
            .values()
            .filter(|u| session_ids.is_none_or(|ids| ids.contains(&u.session_id)))
            .cloned()
            .collect();
        let now_ms = SdkRuntime.now_ms();
        let mut readable = Vec::new();
        let mut never = Vec::new();
        for unread in waiting {
            let event_id = unread.about.event_id.clone();
            match decrypt(&self.room, unread, now_ms).await {
                Read::Event(event) => readable.push(event),
                Read::Encrypted(_) => {}
                Read::Neither => never.push(event_id),
            }
        }
        if !readable.is_empty() {
            debug!(count = readable.len(), "sticky events we can read now");
        }
        self.feed(readable).await;
        if !never.is_empty() {
            let mut unread = self.unread();
            for event_id in &never {
                unread.remove(event_id);
            }
            drop(unread);
            self.tell_unread();
        }
    }

    /// Hands the call sticky events that could be read, all at once so
    /// that it does not see a member come and go that an event further on
    /// has leaving.
    async fn feed(&self, events: Vec<SyncStickyEvent>) {
        let ids: Vec<String> = events.iter().map(|e| e.event_id.clone()).collect();
        let now_ms = SdkRuntime.now_ms();
        let sticky = events.into_iter().filter_map(|e| e.into_sticky(now_ms));
        let sticky: Vec<StickyEvent> = sticky.collect();
        if !sticky.is_empty() {
            let senders = sticky.iter().map(|event| event.sender.clone());
            self.in_room.introduce(senders.collect::<Vec<_>>()).await;
            self.handle.sticky_events(sticky);
        }
        let read = {
            let mut unread = self.unread();
            ids.iter().filter(|id| unread.remove(*id).is_some()).count()
        };
        if read > 0 {
            self.tell_unread();
        }
    }

    /// Tells the call what it cannot read, as far as that is sticky still.
    fn tell_unread(&self) {
        let now_ms = SdkRuntime.now_ms();
        let mut unread = self.unread();
        unread.retain(|_, u| u.about.sticky_until > now_ms);
        let events = unread.values().map(|u| u.about.clone());
        // Told while the lock is held, so that what the call is told last
        // is what is so now.
        self.handle.unreadable_sticky_events(events.collect());
    }

    /// Follows the sticky events that matrix-rust-sdk keeps of the room,
    /// which it does with sliding sync, and the room keys that come in, for
    /// as long as the call lasts.
    async fn follow(self, updates: broadcast::Receiver<StickyEventsUpdate>) {
        future::join(self.follow_keys(), self.follow_sdk(updates)).await;
    }

    /// Tries again to read what waits for a room key as they come in.
    ///
    /// matrix-rust-sdk starts over with its keys when another process has
    /// used them, as the one that shows notifications on iOS does. What
    /// listened until then hears nothing more. It ends, but not as long as
    /// anything holds on to what was there before, so this listens anew
    /// every so often as well.
    async fn follow_keys(&self) {
        let encryption = self.room.client().encryption();
        while let Some(keys) = encryption.room_keys_received_stream().await {
            // Some may have come while nobody listened.
            self.retry(None).await;
            if timeout(self.hear_keys(keys), LISTEN_ANEW).await.is_ok() {
                sleep(LISTEN_PAUSE).await;
            }
        }
    }

    /// Tries again to read what waits for one of `keys`, until those end.
    async fn hear_keys<E>(&self, keys: impl Stream<Item = Result<Vec<RoomKeyInfo>, E>>) {
        let room_id = self.room.room_id();
        let mut keys = std::pin::pin!(keys);
        while let Some(keys) = keys.next().await {
            match keys {
                Ok(keys) => {
                    let sessions: BTreeSet<String> = keys
                        .into_iter()
                        .filter(|key| key.room_id == room_id)
                        .map(|key| key.session_id)
                        .collect();
                    if !sessions.is_empty() {
                        self.retry(Some(&sessions)).await;
                    }
                }
                // Some went by unseen.
                Err(_) => self.retry(None).await,
            }
        }
    }

    async fn follow_sdk(&self, mut updates: broadcast::Receiver<StickyEventsUpdate>) {
        loop {
            let events = match updates.recv().await {
                Ok(update) => {
                    let removals = update.removed.into_iter().filter_map(|r| r.tombstone);
                    update
                        .added
                        .into_iter()
                        .chain(update.updated)
                        .chain(removals)
                        .collect()
                }
                Err(RecvError::Lagged(_)) => self.room.sticky_events().unexpired(),
                Err(RecvError::Closed) => return,
            };
            self.feed(from_sdk(&events)).await;
        }
    }
}

/// The sticky events that matrix-rust-sdk has decrypted, as sync gave them.
fn from_sdk(events: &[matrix_sdk_base::sticky::StickyEvent]) -> Vec<SyncStickyEvent> {
    let now_ms = SdkRuntime.now_ms();
    let read = |event: &matrix_sdk_base::sticky::StickyEvent| {
        let read = event
            .raw()
            .deserialize_as_unchecked::<SyncStickyEvent>()
            .ok()?;
        Some(read.sticky_until_then(event.expires_at.get().into(), now_ms))
    };
    events.iter().filter_map(read).collect()
}

/// The event that a redaction takes away in this room. Where the redaction
/// names it goes by the version of the room, and only there has a homeserver
/// checked that its sender may take that event away.
fn redacted_by(room: &Room, event: &SyncRoomRedactionEvent) -> Option<OwnedEventId> {
    let SyncRoomRedactionEvent::Original(event) = event else {
        return None;
    };
    let rules = room.clone_info().room_version_rules_or_default();
    let redacts = if rules.redaction.content_field_redacts {
        &event.content.redacts
    } else {
        &event.redacts
    };
    redacts.clone()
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

/// A key message under the name MSC4143 gives it.
#[derive(Deserialize)]
#[serde(transparent)]
struct StableKeyEvent(SyncKeyEvent);

impl SyncEvent for StableKeyEvent {
    const KIND: HandlerKind = HandlerKind::ToDevice;
    const TYPE: Option<&'static str> = Some(keys::STABLE_EVENT_TYPE);
    type IsPrefix = False;
}

/// Hands a call a key message if it came encrypted by a device whose keys
/// are taken. Without encryption the message came in the clear, and is not
/// to be trusted with anything.
fn take_key(
    handle: &Handle,
    accept_from: KeyTrust,
    event: SyncKeyEvent,
    encryption_info: Option<EncryptionInfo>,
    stable: bool,
) {
    let Some(info) = encryption_info else {
        return;
    };
    if !accept_from.takes(&info.verification_state) {
        let state = &info.verification_state;
        warn!(sender = %event.sender, ?state, "not taking a media key");
        return;
    }
    let device = info.sender_device.as_ref().map(|device| device.as_str());
    if stable {
        handle.stable_key_message(&event.sender, device, event.content);
    } else {
        handle.key_message(&event.sender, device, event.content);
    }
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
///
/// Only users who are in the room count as members of the call. With
/// [`Config::keys`] that takes the member list of the room. If the client
/// does not have it, joining waits for it for up to ten seconds, and whoever
/// the client does not know to be in the room follows once it is there.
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
    let hands_out_keys = config.keys.is_some();
    let wire_slot = config.wire_slot(&slot);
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
    let in_room = Arc::new(InRoom::new(room, &handle, hands_out_keys));
    let sticky = StickyFeed::new(room, &handle, &in_room);
    let sdk_sticky = room.sticky_events().subscribe();
    let slots = Arc::new(SlotWatch {
        room: room.clone(),
        handle: handle.clone(),
        keys: slot_state_keys(&slot, &wire_slot),
        refresh_lock: tokio::sync::Mutex::new(()),
    });
    let handlers = watch(room, &slots, &in_room, &handle, &sticky, trust.accept_from);
    let gaps = room.subscribe_to_updates();
    let background = spawn({
        let (sticky, in_room) = (sticky.clone(), in_room.clone());
        async move {
            let sticky = Box::pin(sticky.follow(sdk_sticky));
            future::join3(sticky, in_room.keep_list(), in_room.watch_gaps(gaps)).await;
        }
    })
    .abort_on_drop();
    slots.refresh().await?;
    // The sticky events that matrix-rust-sdk has of the room, which it
    // does with sliding sync, and those from before what sync shows of the
    // room. A homeserver without them has none to give.
    let earlier = async {
        sticky
            .feed(from_sdk(&room.sticky_events().unexpired()))
            .await;
        match sdk_client.sticky_events(room.room_id().as_str()).await {
            Ok(events) => {
                debug!(count = events.len(), "sticky events from before our sync");
                sticky.take(events).await;
            }
            Err(error) => debug!(%error, "could not ask for the sticky events of the room"),
        }
    };
    future::join(in_room.wait_for_list(), earlier).await;
    in_room.earlier_state(member_state(room).await?);
    in_room.tell().await;

    Ok(Call {
        client: sdk_client,
        room_id: room.room_id().to_string(),
        wire_slot,
        transports,
        vouched: Mutex::default(),
        handle,
        events,
        task: spawn(call),
        _handlers: handlers,
        _background: background,
    })
}

/// Has sync tell a call what it needs to know of its room, for as long as
/// what this returns is kept.
fn watch(
    room: &Room,
    slots: &Arc<SlotWatch>,
    in_room: &Arc<InRoom>,
    handle: &Handle,
    sticky: &StickyFeed,
    accept_from: KeyTrust,
) -> Vec<EventHandlerDropGuard> {
    let client = room.client();
    let member_handler = client.add_room_event_handler(room.room_id(), {
        let in_room = in_room.clone();
        move |event: SyncMemberEvent| {
            let (state_key, event) = event.into_parts();
            let in_room = in_room.clone();
            async move { in_room.state_event(state_key, event).await }
        }
    });
    // Who is in the room decides whose membership of the call counts.
    let room_member_handler = client.add_room_event_handler(room.room_id(), {
        let in_room = in_room.clone();
        move |_: SyncRoomMemberEvent| {
            let in_room = in_room.clone();
            async move { in_room.tell().await }
        }
    });
    let key_handler = client.add_event_handler({
        let handle = handle.clone();
        move |event: SyncKeyEvent, encryption_info: Option<EncryptionInfo>| {
            take_key(&handle, accept_from, event, encryption_info, false);
            ready(())
        }
    });
    let stable_key_handler = client.add_event_handler({
        let handle = handle.clone();
        move |event: StableKeyEvent, encryption_info: Option<EncryptionInfo>| {
            take_key(&handle, accept_from, event.0, encryption_info, true);
            ready(())
        }
    });
    let unstable_sticky_handler = client.add_room_event_handler(room.room_id(), {
        let sticky = sticky.clone();
        move |event: UnstableSticky| {
            let sticky = sticky.clone();
            async move { sticky.feed(vec![event.0]).await }
        }
    });
    let stable_sticky_handler = client.add_room_event_handler(room.room_id(), {
        let sticky = sticky.clone();
        move |event: StableSticky| {
            let sticky = sticky.clone();
            async move { sticky.feed(vec![event.0]).await }
        }
    });
    // A sticky membership that came before its key. Sync does not try it
    // again when the key comes.
    let undecrypted_handler = client.add_room_event_handler(room.room_id(), {
        let sticky = sticky.clone();
        move |_: Undecrypted, raw: RawEvent| {
            let sticky = sticky.clone();
            async move {
                if let Ok(event) = serde_json::from_str(raw.get()) {
                    sticky.take(vec![event]).await;
                }
            }
        }
    });
    let redaction_handler = client.add_room_event_handler(room.room_id(), {
        let (room, handle) = (room.clone(), handle.clone());
        move |event: SyncRoomRedactionEvent| {
            if let Some(redacted) = redacted_by(&room, &event) {
                handle.redacted(redacted.as_str());
            }
            async {}
        }
    });
    let unstable_slot_handler = client.add_room_event_handler(room.room_id(), {
        let slots = slots.clone();
        move |event: UnstableSlot| slots.clone().updated(event.0)
    });
    let stable_slot_handler = client.add_room_event_handler(room.room_id(), {
        let slots = slots.clone();
        move |event: StableSlot| slots.clone().updated(event.0)
    });
    [
        unstable_slot_handler,
        stable_slot_handler,
        member_handler,
        room_member_handler,
        key_handler,
        stable_key_handler,
        unstable_sticky_handler,
        stable_sticky_handler,
        undecrypted_handler,
        redaction_handler,
    ]
    .map(|handler| client.event_handler_drop_guard(handler))
    .into()
}

fn lock<T>(mutex: &Mutex<T>) -> std::sync::MutexGuard<'_, T> {
    mutex.lock().expect("no panic while this is held")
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
