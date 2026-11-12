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
use matrix_sdk::ruma::MilliSecondsSinceUnixEpoch;
use matrix_sdk::ruma::events::{False, StateEventType};
use serde::Deserialize;
use serde_json::Value;
use vermiculatum::call::{self, Config, Events, Handle, Runtime};
use vermiculatum::room_state::{self, MemberEvent};
use vermiculatum::{Slot, keys};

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
    handle: Handle,
    events: Events,
    task: JoinHandle<Result<(), CallError>>,
    _handlers: [EventHandlerDropGuard; 2],
}

impl Call {
    /// What happens in the call: our status, the members, and the keys for
    /// the media layer. The stream ends when the call does.
    pub fn events(&mut self) -> &mut Events {
        &mut self.events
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
            // The executor is shutting down, and takes the call with it.
            Err(_) => Ok(()),
        }
    }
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

/// Joins the call of a slot in a room, and stays in it in the background.
///
/// The client has to be syncing for the call to see who else is there and
/// to receive their keys. Without a `config`, the call has media keys if
/// the room is encrypted and everything else is as usual.
pub async fn join(room: &Room, slot: Slot, config: Option<Config>) -> Result<Call, Error> {
    let client = room.client();
    let sdk_client = SdkClient::new(client.clone()).ok_or(Error::NotLoggedIn)?;
    let config = match config {
        Some(config) => config,
        None => Config {
            keys: (room.latest_encryption_state().await?.is_encrypted()).then(Default::default),
            ..Config::default()
        },
    };
    let owned_state_keys = room
        .version()
        .is_some_and(|version| room_state::has_owned_state_keys(version.as_str()));
    let (handle, events, call) = call::start(
        sdk_client,
        SdkRuntime,
        room.room_id().to_string(),
        slot,
        owned_state_keys,
        config,
    );

    // The membership events of the room by state key, kept up by sync.
    let members: HashMap<_, _> = member_state(room).await?.into_iter().collect();
    handle.room_state(members.values().cloned().collect());
    let members = Arc::new(Mutex::new(members));
    let member_handler = client.add_room_event_handler(room.room_id(), {
        let handle = handle.clone();
        move |event: SyncMemberEvent| {
            let (state_key, event) = event.into_parts();
            let mut members = members.lock().expect("no panic while this is held");
            members.insert(state_key, event);
            handle.room_state(members.values().cloned().collect());
            async {}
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

    Ok(Call {
        handle,
        events,
        task: spawn(call),
        _handlers: [
            client.event_handler_drop_guard(member_handler),
            client.event_handler_drop_guard(key_handler),
        ],
    })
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
