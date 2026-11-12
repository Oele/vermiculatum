//! Lets [`vermiculatum`] signal calls through matrix-rust-sdk.
//!
//! [`SdkClient`] wraps a logged-in [`matrix_sdk::Client`] into the
//! [`MatrixClient`] the core asks for. On top of that there is what the core
//! leaves to its user because it takes knowledge of a room:
//! [`SdkClient::room_call`] and [`member_events`].

use matrix_sdk::deserialized_responses::RawAnySyncOrStrippedState;
use matrix_sdk::reqwest::{self, StatusCode};
use matrix_sdk::ruma::events::StateEventType;
use matrix_sdk::ruma::{IdParseError, RoomId};
use matrix_sdk::{Client, Room};
use serde::Deserialize;
use serde_json::Value;
use vermiculatum::room_state::{self, MemberEvent};
use vermiculatum::{MatrixClient, RoomCall, Slot, Transport};

/// Why a request of the bridge failed.
#[derive(Debug, thiserror::Error)]
pub enum Error {
    /// matrix-rust-sdk could not do it.
    #[error(transparent)]
    Sdk(#[from] matrix_sdk::Error),
    /// A request to the homeserver failed.
    #[error(transparent)]
    Http(#[from] matrix_sdk::HttpError),
    /// A request the bridge makes by itself failed.
    #[error(transparent)]
    Request(#[from] reqwest::Error),
    /// The homeserver refused a request the bridge makes by itself.
    #[error("the homeserver answered {0}")]
    Status(StatusCode),
    /// The homeserver answered with something else than expected.
    #[error(transparent)]
    Json(#[from] serde_json::Error),
    /// A room ID is not one.
    #[error(transparent)]
    Id(#[from] IdParseError),
    /// The client does not know the room.
    #[error("room {0} is not known to the client")]
    UnknownRoom(String),
}

/// A logged-in matrix-rust-sdk client, as vermiculatum's Matrix client.
#[derive(Clone, Debug)]
pub struct SdkClient {
    client: Client,
    user_id: String,
    device_id: String,
}

impl SdkClient {
    /// `None` if the client is not logged in.
    pub fn new(client: Client) -> Option<Self> {
        let user_id = client.user_id()?.to_string();
        let device_id = client.device_id()?.to_string();
        Some(Self {
            client,
            user_id,
            device_id,
        })
    }

    /// Our membership of a slot in a room.
    pub fn room_call(&self, room: &Room, slot: Slot) -> RoomCall<Self> {
        let owned_state_keys = room
            .version()
            .is_some_and(|version| room_state::has_owned_state_keys(version.as_str()));
        RoomCall::new(
            self.clone(),
            room.room_id().as_str(),
            slot,
            owned_state_keys,
        )
    }

    /// Asks the homeserver for its transports at one of the paths the
    /// endpoint has had. `None` if the homeserver does not know the path.
    ///
    /// This does not go through matrix-rust-sdk's typed request: that one
    /// keeps only the properties of a transport it knows of, and loses the
    /// `url` of a LiveKit transport.
    async fn transports_at(&self, path: &str) -> Result<Option<Vec<Transport>>, Error> {
        #[derive(Deserialize)]
        struct Response {
            transports: Option<Vec<Transport>>,
            /// The name the property had before, which some homeservers
            /// send instead or as well.
            rtc_transports: Option<Vec<Transport>>,
        }

        let mut url = self.client.homeserver();
        url.set_path(path);
        let mut request = self.client.http_client().get(url);
        if let Some(token) = self.client.access_token() {
            request = request.bearer_auth(token);
        }
        let response = request.send().await?;
        match response.status() {
            StatusCode::OK => {
                let response: Response = serde_json::from_slice(&response.bytes().await?)?;
                let transports = response.transports.or(response.rtc_transports);
                Ok(Some(transports.unwrap_or_default()))
            }
            // What a homeserver without the endpoint answers, now and in the past.
            StatusCode::NOT_FOUND | StatusCode::BAD_REQUEST | StatusCode::METHOD_NOT_ALLOWED => {
                Ok(None)
            }
            status => Err(Error::Status(status)),
        }
    }
}

impl MatrixClient for SdkClient {
    type Error = Error;

    fn user_id(&self) -> &str {
        &self.user_id
    }

    fn device_id(&self) -> &str {
        &self.device_id
    }

    async fn send_state_event(
        &self,
        room_id: &str,
        event_type: &str,
        state_key: &str,
        content: Value,
    ) -> Result<String, Error> {
        let room = self
            .client
            .get_room(<&RoomId>::try_from(room_id)?)
            .ok_or_else(|| Error::UnknownRoom(room_id.to_owned()))?;
        let response = room
            .send_state_event_raw(event_type, state_key, content)
            .await?;
        Ok(response.event_id.to_string())
    }

    async fn rtc_transports(&self) -> Result<Vec<Transport>, Error> {
        for path in [
            "/_matrix/client/v1/rtc/transports",
            "/_matrix/client/unstable/org.matrix.msc4143/rtc/transports",
        ] {
            if let Some(transports) = self.transports_at(path).await? {
                return Ok(transports);
            }
        }
        // Homeservers from before the endpoint list them in their well-known.
        let advertised = self.client.well_known_rtc_transports().await?;
        Ok(advertised
            .iter()
            .map(|transport| Transport {
                kind: transport.transport_type().to_owned(),
                properties: transport.data().into_owned(),
            })
            .collect())
    }
}

/// The call membership events in the state of a room, as the client has them
/// from sync.
pub async fn member_events(room: &Room) -> Result<Vec<MemberEvent>, Error> {
    #[derive(Deserialize)]
    struct Wire {
        event_id: String,
        sender: String,
        origin_server_ts: u64,
        content: Value,
    }

    let events = room
        .get_state_events(StateEventType::from(room_state::EVENT_TYPE))
        .await?;
    Ok(events
        .iter()
        .filter_map(|event| match event {
            RawAnySyncOrStrippedState::Sync(raw) => raw.deserialize_as_unchecked::<Wire>().ok(),
            // The state shown to an invited user has no IDs or timestamps.
            RawAnySyncOrStrippedState::Stripped(_) => None,
        })
        .map(|event| MemberEvent {
            event_id: event.event_id,
            sender: event.sender,
            origin_server_ts: event.origin_server_ts,
            content: event.content,
        })
        .collect())
}
