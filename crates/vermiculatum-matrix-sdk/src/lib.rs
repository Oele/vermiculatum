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
use std::sync::{Arc, Mutex};
use std::time::Duration;

use matrix_sdk::Room;
use matrix_sdk::deserialized_responses::{EncryptionInfo, RawAnySyncOrStrippedState};
use matrix_sdk::event_handler::{EventHandlerDropGuard, HandlerKind, SyncEvent};
use matrix_sdk::executor::{JoinHandle, spawn};
use matrix_sdk::ruma::events::room::member::{MembershipState, SyncRoomMemberEvent};
use matrix_sdk::ruma::events::{False, StateEventType};
use matrix_sdk::ruma::{MilliSecondsSinceUnixEpoch, UserId};
use serde::Deserialize;
use serde_json::Value;
use vermiculatum::call::{self, Config, Events, Handle, Runtime};
use vermiculatum::livekit::{self, LivekitTransport, TokenRequest};
use vermiculatum::room_state::{self, MemberEvent, Membership};
use vermiculatum::{ClientError, ErrorKind, MatrixClient, Slot, Transport, keys};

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
    _handlers: [EventHandlerDropGuard; 3],
}

impl Call {
    /// What happens in the call: our status, the members, and the keys for
    /// the media layer. The stream ends when the call does.
    pub fn events(&mut self) -> &mut Events {
        &mut self.events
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
    pub async fn sfu_of(&self, member: &Membership) -> Result<Option<SfuAccess>, Error> {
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
            self.client.device_id(),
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

/// Joins the call of a slot in a room, and stays in it in the background.
///
/// The client has to be syncing for the call to see who else is there and
/// to receive their keys. Without a `config`, [`default_config`] is used.
pub async fn join(room: &Room, slot: Slot, config: Option<Config>) -> Result<Call, Error> {
    let client = room.client();
    let sdk_client = SdkClient::new(client.clone()).ok_or(Error::NotLoggedIn)?;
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

    // The membership events of the room by state key, kept up by sync. The
    // handlers go in first, so that nothing falls between what the store
    // has now and what sync brings next.
    let members = Arc::new(Mutex::new(HashMap::new()));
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
                let device = info.sender_device.as_ref().map(|device| device.as_str());
                handle.key_message(&event.sender, device, event.content);
            }
            async {}
        }
    });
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
        _handlers: [
            client.event_handler_drop_guard(member_handler),
            client.event_handler_drop_guard(room_member_handler),
            client.event_handler_drop_guard(key_handler),
        ],
    })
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
        let gone = match <&UserId>::try_from(event.sender.as_str()) {
            // Not knowing a member is no sign of anything: the client may
            // just not have loaded it.
            Ok(user_id) => matches!(
                room.get_member_no_sync(user_id).await,
                Ok(Some(member)) if *member.membership() != MembershipState::Join
            ),
            Err(_) => true,
        };
        if !gone {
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
