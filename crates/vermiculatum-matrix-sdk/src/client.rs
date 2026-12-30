use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use futures_util::StreamExt;
use matrix_sdk::config::RequestConfig;
use matrix_sdk::reqwest::{self, Method, StatusCode};
use matrix_sdk::ruma::api::client::state::send_state_event;
use matrix_sdk::ruma::api::error::{ErrorKind as RumaErrorKind, RetryAfter};
use matrix_sdk::ruma::events::StateEventType;
use matrix_sdk::ruma::serde::Raw;
use matrix_sdk::ruma::{DeviceId, IdParseError, OwnedEventId, RoomId, TransactionId, UserId};
use matrix_sdk::{Client, HttpError};
use matrix_sdk::{EncryptionState, Room, RoomState};
use matrix_sdk_base::crypto::CollectStrategy;
use serde::Deserialize;
use serde_json::{Value, json};
use tracing::debug;
use vermiculatum::livekit::{self, TokenRequest};
use vermiculatum::{ClientError, DelayedEventAction, Device, ErrorKind, MatrixClient, Transport};

/// Why a request of the bridge failed.
#[derive(Debug, thiserror::Error)]
pub enum Error {
    /// matrix-rust-sdk could not do it.
    #[error(transparent)]
    Sdk(#[from] matrix_sdk::Error),
    /// A request to the homeserver failed.
    #[error(transparent)]
    Http(#[from] HttpError),
    /// A request the bridge makes by itself did not get an answer.
    #[error(transparent)]
    Request(#[from] reqwest::Error),
    /// The homeserver refused a request the bridge makes by itself.
    #[error("the homeserver answered {status}: {errcode} {message}")]
    Refused {
        /// The HTTP status of the answer.
        status: StatusCode,
        /// The Matrix error code, or empty if the answer had none.
        errcode: String,
        /// What the homeserver has to say about it.
        message: String,
        /// How long the homeserver wants us to wait before trying again.
        retry_after_ms: Option<u64>,
    },
    /// The homeserver answered with something else than expected.
    #[error(transparent)]
    Json(#[from] serde_json::Error),
    /// A Matrix ID is not one.
    #[error(transparent)]
    Id(#[from] IdParseError),
    /// The store of the client's encryption failed.
    #[error(transparent)]
    CryptoStore(#[from] matrix_sdk::encryption::CryptoStoreError),
    /// The client does not know the room.
    #[error("room {0} is not known to the client")]
    UnknownRoom(String),
    /// The client is not joined to the room it was asked to send to.
    #[error("not joined to room {0}")]
    NotJoined(String),
    /// There is no SFU to publish on that we can get a token for.
    #[error("no SFU to publish on")]
    NoSfu,
    /// The client is not logged in.
    #[error("the client is not logged in")]
    NotLoggedIn,
}

impl ClientError for Error {
    fn kind(&self) -> ErrorKind {
        match self {
            Self::Refused {
                status,
                errcode,
                retry_after_ms,
                ..
            } => refusal_kind(*status, errcode, *retry_after_ms),
            Self::Request(_) => ErrorKind::Transient,
            Self::Sdk(error) => match error.as_client_api_error() {
                Some(api_error) => api_error_kind(api_error),
                None if matches!(error, matrix_sdk::Error::Http(_)) => ErrorKind::Transient,
                None => ErrorKind::Permanent,
            },
            Self::Http(error) => match error.as_client_api_error() {
                Some(api_error) => api_error_kind(api_error),
                None => ErrorKind::Transient,
            },
            _ => ErrorKind::Permanent,
        }
    }
}

fn api_error_kind(error: &matrix_sdk::ruma::api::error::Error) -> ErrorKind {
    let retry_after_ms = match error.error_kind() {
        Some(RumaErrorKind::LimitExceeded(limit)) => match limit.retry_after {
            Some(RetryAfter::Delay(delay)) => u64::try_from(delay.as_millis()).ok(),
            _ => None,
        },
        _ => None,
    };
    let errcode = error.error_kind().map(|kind| kind.errcode().to_string());
    refusal_kind(
        error.status_code,
        errcode.as_deref().unwrap_or_default(),
        retry_after_ms,
    )
}

fn refusal_kind(status: StatusCode, errcode: &str, retry_after_ms: Option<u64>) -> ErrorKind {
    match (status.as_u16(), errcode) {
        (429, _) | (_, "M_LIMIT_EXCEEDED") => ErrorKind::RateLimited { retry_after_ms },
        (
            _,
            "M_DELAY_TOO_LARGE" | "ORG.MATRIX.MSC4140_DELAY_TOO_LARGE" | "M_MAX_DELAY_EXCEEDED",
        ) => ErrorKind::DelayTooLarge,
        (_, "M_UNRECOGNIZED") => ErrorKind::Unsupported,
        (404, "M_NOT_FOUND") | (409, _) => ErrorKind::Gone,
        (404 | 405, _) => ErrorKind::Unsupported,
        // An access token that ran out is refreshed by the client's other
        // requests, sync before all.
        (401 | 500..=599, _) => ErrorKind::Transient,
        _ => ErrorKind::Permanent,
    }
}

/// Where the endpoints of delayed events have been over time, newest first.
/// The last is not a path of its own but a way of using the old ones.
const DELAYED_EVENT_PREFIXES: [Option<&str>; 3] = [
    Some("/_matrix/client/v3"),
    Some("/_matrix/client/unstable/org.matrix.msc4140"),
    None,
];
const DELAYED_EVENT_UPDATE_PREFIXES: [Option<&str>; 3] = [
    Some("/_matrix/client/v1"),
    Some("/_matrix/client/unstable/org.matrix.msc4140"),
    None,
];

const STABLE_STICKY_PARAMETER: &str = "sticky_duration_ms";
const MSC4354_STICKY_PARAMETER: &str = "org.matrix.msc4354.sticky_duration_ms";

/// The parameter that makes an event sticky on a homeserver that answers
/// `/versions` with this, or `None` when it does not have sticky events.
///
/// MSC4354's own unstable flag counts first: it is what homeservers have
/// shipped longest, and one that lists it takes the prefixed parameter.
///
/// Sticky events are in the specification since Matrix 1.20, so a homeserver
/// that lists v1.20 or later takes the stable parameter, whatever its
/// unstable flags say: `org.matrix.msc4354` being `false` then only says
/// that the prefixed form is off.
///
/// Before that, `org.matrix.msc4354.stable` is what a server would advertise
/// for the stable names by the convention other MSCs follow.
/// `org.matrix.msc4143.stable` is about the identifiers of MatrixRTC, such
/// as `m.rtc.member` and its transports endpoint. Stable memberships are
/// sticky events, and some homeservers advertise only that flag and take the
/// stable parameter. But Synapse advertises it also with MSC4354 turned off,
/// and then takes an event sent with a sticky duration as an ordinary one,
/// which no client counts as a membership. Synapse then lists
/// `org.matrix.msc4354` as `false`, so that answer wins.
fn sticky_parameter_of(versions: &Value) -> Option<&'static str> {
    let features = &versions["unstable_features"];
    let msc4354 = &features["org.matrix.msc4354"];
    let stable = has_version(versions, STICKY_EVENTS_VERSION)
        || features["org.matrix.msc4354.stable"] == true
        || (features["org.matrix.msc4143.stable"] == true && *msc4354 != false);
    if *msc4354 == true {
        Some(MSC4354_STICKY_PARAMETER)
    } else if stable {
        Some(STABLE_STICKY_PARAMETER)
    } else {
        None
    }
}

/// The first version of the specification with sticky events, MatrixRTC and
/// delayed events.
const STICKY_EVENTS_VERSION: (u32, u32) = (1, 20);

/// Whether a `/versions` answer lists `v{major}.{minor}` or a later 1.x or
/// higher version of the specification.
fn has_version(versions: &Value, (major, minor): (u32, u32)) -> bool {
    let Some(listed) = versions["versions"].as_array() else {
        return false;
    };
    listed.iter().filter_map(Value::as_str).any(|version| {
        let Some((listed_major, listed_minor)) = version
            .strip_prefix('v')
            .and_then(|version| version.split_once('.'))
        else {
            return false;
        };
        match (listed_major.parse::<u32>(), listed_minor.parse::<u32>()) {
            (Ok(listed_major), Ok(listed_minor)) => (listed_major, listed_minor) >= (major, minor),
            _ => false,
        }
    })
}

/// The events in the sticky sections of a room in a sync response, each once.
///
/// Homeservers that have both names of the section, such as Asaroton since
/// Matrix 1.20, give the same events under each.
fn sticky_section_events(room: &Value) -> Vec<Value> {
    let mut seen = std::collections::HashSet::new();
    [&room["sticky"], &room["msc4354_sticky"]]
        .into_iter()
        .filter_map(|section| section["events"].as_array())
        .flatten()
        .filter(|event| match event["event_id"].as_str() {
            Some(event_id) => seen.insert(event_id.to_owned()),
            None => true,
        })
        .cloned()
        .collect()
}

/// A logged-in matrix-rust-sdk client, as Vermiculatum's Matrix client.
#[derive(Clone, Debug)]
pub struct SdkClient {
    client: Client,
    user_id: String,
    device_id: String,
    share_strategy: CollectStrategy,
    /// Which generation of the delayed event endpoints the homeserver has,
    /// as far as we have found out.
    delayed_events_generation: Arc<AtomicUsize>,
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
            share_strategy: CollectStrategy::default(),
            delayed_events_generation: Arc::default(),
        })
    }

    fn room(&self, room_id: &str) -> Result<Room, Error> {
        self.client
            .get_room(<&RoomId>::try_from(room_id)?)
            .ok_or_else(|| Error::UnknownRoom(room_id.to_owned()))
    }

    /// Sets which devices of the other members get our media keys. By
    /// default all of them do.
    #[must_use]
    pub fn with_share_strategy(mut self, share_strategy: CollectStrategy) -> Self {
        self.share_strategy = share_strategy;
        self
    }

    /// Makes a request that matrix-rust-sdk has no way of making, or not in
    /// the way that is needed.
    async fn request(
        &self,
        method: Method,
        path: &str,
        query: &[(&str, String)],
        body: Option<&Value>,
    ) -> Result<Value, Error> {
        let mut url = self.client.homeserver();
        // The homeserver may live under a path of its own.
        let base = url.path().trim_end_matches('/').to_owned();
        url.set_path(&format!("{base}{path}"));
        if !query.is_empty() {
            url.query_pairs_mut().extend_pairs(query);
        }
        let mut request = self.client.http_client().raw().request(method, url);
        if let Some(token) = self.client.access_token() {
            request = request.bearer_auth(token);
        }
        if let Some(body) = body {
            request = request
                .header("content-type", "application/json")
                .body(serde_json::to_vec(body)?);
        }
        answer(request.send().await?).await
    }

    /// Tries a delayed event request in each of the ways homeservers have
    /// had for it, starting with the one that worked before.
    async fn delayed_event_request<'a, F>(&self, attempt: F) -> Result<Value, Error>
    where
        F: Fn(usize) -> (Method, String, Vec<(&'a str, String)>, Value),
    {
        let known = self.delayed_events_generation.load(Ordering::Relaxed);
        let mut generation = known;
        loop {
            let (method, path, query, body) = attempt(generation);
            let outcome = self.request(method, &path, &query, Some(&body)).await;
            let unsupported = matches!(&outcome, Err(e) if e.kind() == ErrorKind::Unsupported);
            if !unsupported {
                // Only an answer that is about the request itself says the
                // homeserver has this generation.
                if generation != known {
                    debug!(generation, "using older delayed event endpoints");
                    self.delayed_events_generation
                        .store(generation, Ordering::Relaxed);
                }
                return outcome;
            }
            if generation + 1 == DELAYED_EVENT_PREFIXES.len() {
                return outcome;
            }
            generation += 1;
            // The oldest way is only safe with a homeserver that knows it:
            // any other would take the request for an ordinary one and send
            // the event at once.
            if DELAYED_EVENT_PREFIXES[generation].is_none()
                && !self.has_early_delayed_events().await
            {
                return outcome;
            }
        }
    }

    /// The `/.well-known/matrix/client` of a homeserver, by its server name.
    pub(crate) async fn well_known_of(&self, server: &str) -> Result<Value, Error> {
        let url = format!("https://{server}/.well-known/matrix/client");
        let request = self.client.http_client().raw().get(url);
        answer_of_stranger(request.send().await?).await
    }

    /// Gets into an SFU through the standalone token service of a
    /// transport: see [`livekit::legacy_token_request`]. Returns the URL of
    /// the SFU and the token.
    pub(crate) async fn legacy_livekit_token(
        &self,
        service_url: &str,
        room_id: &str,
    ) -> Result<(String, String), Error> {
        let path = format!(
            "/_matrix/client/v3/user/{}/openid/request_token",
            encode(&self.user_id)
        );
        let openid_token = self
            .request(
                Method::POST,
                &path,
                &[],
                Some(&livekit::openid_token_request(service_url)),
            )
            .await?;
        let body = livekit::legacy_token_request(room_id, &self.device_id, &openid_token);
        let url = format!("{}/sfu/get", service_url.trim_end_matches('/'));
        let request = self
            .client
            .http_client()
            .raw()
            .post(url)
            .header("content-type", "application/json")
            .body(serde_json::to_vec(&body)?);
        let answer = answer_of_stranger(request.send().await?).await?;
        match (answer["url"].as_str(), answer["jwt"].as_str()) {
            (Some(url), Some(jwt)) => Ok((url.to_owned(), jwt.to_owned())),
            _ => Err(Error::Refused {
                status: StatusCode::OK,
                errcode: String::new(),
                message: "the token service gave no URL and token".to_owned(),
                retry_after_ms: None,
            }),
        }
    }

    /// The name the homeserver has for the parameter that makes an event
    /// sticky, or that it has no sticky events.
    async fn sticky_parameter(&self) -> Result<&'static str, Error> {
        let versions = self
            .request(Method::GET, "/_matrix/client/versions", &[], None)
            .await?;
        sticky_parameter_of(&versions).ok_or_else(|| Error::Refused {
            status: StatusCode::NOT_FOUND,
            errcode: "M_UNRECOGNIZED".to_owned(),
            message: "the homeserver has no sticky events".to_owned(),
            retry_after_ms: None,
        })
    }

    /// The sticky membership events the homeserver has for a room right
    /// now, as it gives them to a client that starts syncing: those from
    /// before what the client's own sync shows of the room.
    ///
    /// This asks for a sync of that one room by itself, since
    /// matrix-rust-sdk does not pass on the sticky events of its own.
    pub(crate) async fn sticky_events(&self, room_id: &str) -> Result<Vec<Value>, Error> {
        let filter = json!({
            "room": {
                "rooms": [room_id],
                "timeline": { "limit": 0 },
                "state": { "types": [] },
                "ephemeral": { "types": [] },
                "account_data": { "types": [] },
            },
            "presence": { "types": [] },
            "account_data": { "types": [] },
        });
        let query = [
            ("filter", filter.to_string()),
            ("timeout", "0".to_owned()),
            ("set_presence", "offline".to_owned()),
        ];
        let sync = self
            .request(Method::GET, "/_matrix/client/v3/sync", &query, None)
            .await?;
        Ok(sticky_section_events(&sync["rooms"]["join"][room_id]))
    }

    /// Whether the homeserver says it has delayed events as they were
    /// before they got endpoints of their own.
    async fn has_early_delayed_events(&self) -> bool {
        let versions = self
            .request(Method::GET, "/_matrix/client/versions", &[], None)
            .await;
        versions.is_ok_and(|versions| versions["unstable_features"]["org.matrix.msc4140"] == true)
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

        match self.request(Method::GET, path, &[], None).await {
            Ok(response) => {
                let response: Response = serde_json::from_value(response)?;
                let transports = response.transports.or(response.rtc_transports);
                Ok(Some(transports.unwrap_or_default()))
            }
            // Also what homeservers from before M_UNRECOGNIZED answer.
            Err(Error::Refused { status, .. }) if status == StatusCode::BAD_REQUEST => Ok(None),
            // A GET of a list has nothing that could be gone, so any 404 is
            // a path the homeserver does not have, whatever its errcode:
            // some answer M_NOT_FOUND for that.
            Err(Error::Refused { status, .. }) if status == StatusCode::NOT_FOUND => Ok(None),
            Err(error) if error.kind() == ErrorKind::Unsupported => Ok(None),
            Err(error) => Err(error),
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
        let room_id = <&RoomId>::try_from(room_id)?;
        if self.client.get_room(room_id).is_none() {
            return Err(Error::UnknownRoom(room_id.to_string()));
        }
        let request = send_state_event::v3::Request::new_raw(
            room_id.to_owned(),
            StateEventType::from(event_type),
            state_key.to_owned(),
            Raw::new(&content)?.cast_unchecked(),
        );
        // When to try again is for the caller to decide: the client's own
        // patience would keep it from everything else it has to do.
        let response = self
            .client
            .send(request)
            .with_request_config(RequestConfig::new().disable_retry())
            .await?;
        Ok(response.event_id.to_string())
    }

    async fn send_room_event(
        &self,
        room_id: &str,
        event_type: &str,
        content: Value,
        transaction_id: &str,
    ) -> Result<String, Error> {
        // As with state events, when to try again is for the caller.
        let response = self
            .room(room_id)?
            .send_raw(event_type, content)
            .with_transaction_id(transaction_id.into())
            .with_request_config(RequestConfig::new().disable_retry())
            .await?;
        Ok(response.response.event_id.to_string())
    }

    // matrix-rust-sdk encrypts a sticky event in an encrypted room, as the
    // reference client does.
    async fn send_sticky_event(
        &self,
        room_id: &str,
        event_type: &str,
        sticky_duration_ms: u64,
        content: Value,
    ) -> Result<String, Error> {
        #[derive(Deserialize)]
        struct Sent {
            event_id: OwnedEventId,
        }

        // Asked first because the SDK would send the event without its
        // stickiness to a homeserver that has no sticky events.
        let parameter = self.sticky_parameter().await?;
        let room = self.room(room_id)?;
        let duration = sticky_duration_ms.min(vermiculatum::sticky::MAX_STICKY_MS);
        if parameter == STABLE_STICKY_PARAMETER {
            if room.state() != RoomState::Joined {
                return Err(Error::NotJoined(room_id.to_owned()));
            }
            let encryption = room.latest_encryption_state().await?;
            if encryption.is_unknown() {
                return Err(matrix_sdk::Error::InsufficientData.into());
            }
            if matches!(encryption, EncryptionState::NotEncrypted) {
                // SDK 0.20 always serializes the MSC-prefixed query parameter.
                let path = format!(
                    "/_matrix/client/v3/rooms/{}/send/{}/{}",
                    encode(room_id),
                    encode(event_type),
                    TransactionId::new(),
                );
                let response = self
                    .request(
                        Method::PUT,
                        &path,
                        &[(parameter, duration.to_string())],
                        Some(&content),
                    )
                    .await?;
                return Ok(serde_json::from_value::<Sent>(response)?
                    .event_id
                    .to_string());
            }
        }
        let response = room
            .send_raw(event_type, content)
            .with_sticky_duration(Duration::from_millis(sticky_duration_ms))
            .with_request_config(RequestConfig::new().disable_retry())
            .await?;
        let event_id = response.response.event_id;
        if parameter == STABLE_STICKY_PARAMETER {
            // Only the SDK can prepare the encrypted event. A successful send
            // alone does not tell us whether this server honored its prefixed parameter.
            let path = format!(
                "/_matrix/client/v3/rooms/{}/event/{}",
                encode(room_id),
                encode(event_id.as_str())
            );
            let event = self.request(Method::GET, &path, &[], None).await?;
            let sticky = ["sticky", "msc4354_sticky"]
                .into_iter()
                .any(|key| event[key]["duration_ms"].as_u64() == Some(duration) && duration > 0);
            if event["type"] != "m.room.encrypted" || !sticky {
                return Err(Error::Refused {
                    status: StatusCode::NOT_FOUND,
                    errcode: "M_UNRECOGNIZED".to_owned(),
                    message: "the homeserver did not confirm an encrypted sticky event".to_owned(),
                    retry_after_ms: None,
                });
            }
        }
        Ok(event_id.to_string())
    }

    fn encrypts_sticky_events(&self, room_id: &str) -> bool {
        self.room(room_id)
            .is_ok_and(|room| room.encryption_state().is_encrypted())
    }

    // The delayed leave goes out in the clear, also to an encrypted room.
    // Encrypted, it could be read only by the devices that were in the room
    // when it was scheduled, not by those that joined since, and they would
    // go on seeing us in the call for up to an hour after we vanished. It
    // says no more than the id of our membership and that it ended.
    async fn schedule_delayed_sticky_event(
        &self,
        room_id: &str,
        event_type: &str,
        sticky_duration_ms: u64,
        delay_ms: u64,
        content: Value,
        transaction_id: &str,
    ) -> Result<String, Error> {
        let parameter = self.sticky_parameter().await?;
        let room = encode(room_id);
        let event_type = encode(event_type);
        let transaction = encode(transaction_id);
        let response = self
            .delayed_event_request(|generation| match DELAYED_EVENT_PREFIXES[generation] {
                Some(prefix) => (
                    Method::PUT,
                    format!("{prefix}/rooms/{room}/delayed_event/{event_type}/{transaction}"),
                    Vec::new(),
                    json!({
                        "delay_ms": delay_ms,
                        "content": content,
                        parameter: sticky_duration_ms,
                    }),
                ),
                // Before it had an endpoint of its own, the delay was a
                // parameter to sending the event.
                None => (
                    Method::PUT,
                    format!("/_matrix/client/v3/rooms/{room}/send/{event_type}/{transaction}"),
                    vec![
                        ("org.matrix.msc4140.delay", delay_ms.to_string()),
                        (parameter, sticky_duration_ms.to_string()),
                    ],
                    content.clone(),
                ),
            })
            .await?;
        delay_id(&response)
    }

    async fn rtc_transports(&self) -> Result<Vec<Transport>, Error> {
        let mut listed = None;
        for path in [
            "/_matrix/client/v1/rtc/transports",
            "/_matrix/client/unstable/org.matrix.msc4143/rtc/transports",
        ] {
            listed = self.transports_at(path).await?;
            if listed.is_some() {
                break;
            }
        }
        if let Some(transports) = listed.filter(|transports| !transports.is_empty()) {
            return Ok(transports);
        }
        // Homeservers from before the endpoint list them in their well-known,
        // and so do some that have it: Synapse lists there only what its own
        // configuration names, which is nothing unless it was told.
        let advertised = self.client.well_known_rtc_transports().await?;
        Ok(advertised
            .iter()
            .map(|transport| Transport {
                kind: transport.transport_type().to_owned(),
                properties: transport.data().into_owned(),
            })
            .collect())
    }

    async fn livekit_token(&self, request: &TokenRequest) -> Result<String, Error> {
        let body = serde_json::to_value(request)?;
        let mut outcome = Err(Error::NotLoggedIn);
        for prefix in [
            "/_matrix/client/v1",
            "/_matrix/client/unstable/io.element.msc4195",
        ] {
            let path = format!("{prefix}/rtc/livekit/get_token");
            outcome = self.request(Method::POST, &path, &[], Some(&body)).await;
            let unsupported = matches!(&outcome, Err(e) if e.kind() == ErrorKind::Unsupported);
            if !unsupported {
                break;
            }
        }
        match outcome?["jwt"].as_str() {
            Some(jwt) => Ok(jwt.to_owned()),
            None => Err(Error::Refused {
                status: StatusCode::OK,
                errcode: String::new(),
                message: "the homeserver gave no token".to_owned(),
                retry_after_ms: None,
            }),
        }
    }

    async fn schedule_delayed_state_event(
        &self,
        room_id: &str,
        event_type: &str,
        state_key: &str,
        delay_ms: u64,
        content: Value,
        transaction_id: &str,
    ) -> Result<String, Error> {
        let room = encode(room_id);
        let event_type = encode(event_type);
        let transaction = encode(transaction_id);
        let response = self
            .delayed_event_request(|generation| match DELAYED_EVENT_PREFIXES[generation] {
                Some(prefix) => (
                    Method::PUT,
                    format!("{prefix}/rooms/{room}/delayed_event/{event_type}/{transaction}"),
                    Vec::new(),
                    json!({ "delay_ms": delay_ms, "state_key": state_key, "content": content }),
                ),
                // Before it had an endpoint of its own, the delay was a
                // parameter to sending the event.
                None => (
                    Method::PUT,
                    format!(
                        "/_matrix/client/v3/rooms/{room}/state/{event_type}/{}",
                        encode(state_key)
                    ),
                    vec![("org.matrix.msc4140.delay", delay_ms.to_string())],
                    content.clone(),
                ),
            })
            .await?;
        delay_id(&response)
    }

    async fn update_delayed_event(
        &self,
        delay_id: &str,
        action: DelayedEventAction,
    ) -> Result<(), Error> {
        let delay_id = encode(delay_id);
        let action = match action {
            DelayedEventAction::Send => "send",
            DelayedEventAction::Restart => "restart",
            DelayedEventAction::Cancel => "cancel",
        };
        self.delayed_event_request(|generation| {
            match DELAYED_EVENT_UPDATE_PREFIXES[generation] {
                Some(prefix) => (
                    Method::POST,
                    format!("{prefix}/delayed_events/{delay_id}/{action}"),
                    Vec::new(),
                    json!({}),
                ),
                // The action used to go in the body.
                None => (
                    Method::POST,
                    format!(
                        "/_matrix/client/unstable/org.matrix.msc4140/delayed_events/{delay_id}"
                    ),
                    Vec::new(),
                    json!({ "action": action }),
                ),
            }
        })
        .await
        .map(drop)
    }

    async fn send_encrypted_to_device(
        &self,
        event_type: &str,
        recipients: &[Device],
        content: Value,
    ) -> Result<Vec<Device>, Error> {
        let encryption = self.client.encryption();
        let mut devices = Vec::new();
        let mut undelivered = Vec::new();
        for recipient in recipients {
            let user_id = <&UserId>::try_from(recipient.user_id.as_str())?;
            let device_id = <&DeviceId>::from(recipient.device_id.as_str());
            let mut device = encryption.get_device(user_id, device_id).await?;
            if device.is_none() {
                // Maybe we have just not heard of it yet.
                if let Err(error) = encryption.request_user_identity(user_id).await {
                    debug!(%error, ?user_id, "could not ask for the devices of a member");
                }
                device = encryption.get_device(user_id, device_id).await?;
            }
            match device {
                Some(device) => devices.push(device),
                None => undelivered.push(recipient.clone()),
            }
        }
        if devices.is_empty() {
            return Ok(undelivered);
        }
        let content = Raw::new(&content)?.cast_unchecked();
        let failures = encryption
            .encrypt_and_send_raw_to_device(
                devices.iter().collect(),
                event_type,
                content,
                self.share_strategy.clone(),
            )
            .await?;
        undelivered.extend(failures.into_iter().map(|(user_id, device_id)| Device {
            user_id: user_id.to_string(),
            device_id: device_id.to_string(),
        }));
        Ok(undelivered)
    }
}

/// The delay ID in the answer to scheduling a delayed event.
fn delay_id(response: &Value) -> Result<String, Error> {
    match response["delay_id"].as_str() {
        Some(delay_id) => Ok(delay_id.to_owned()),
        // A homeserver that does not know the parameter has just sent the
        // event, which for a leave does no harm.
        None => Err(Error::Refused {
            status: StatusCode::NOT_FOUND,
            errcode: "M_UNRECOGNIZED".to_owned(),
            message: "the homeserver gave no delay ID".to_owned(),
            retry_after_ms: None,
        }),
    }
}

/// Reads the answer of our own homeserver to a request: its JSON, or how it
/// was refused.
async fn answer(response: reqwest::Response) -> Result<Value, Error> {
    read_answer(response, usize::MAX).await
}

/// The most that a server which is not our own homeserver may answer: far
/// more than a well-known or a token takes.
const MAX_ANSWER_OF_STRANGER: usize = 256 * 1024;

/// The longest that such a server can have us wait before it is asked
/// again. An application may have one timer for all members, or one that
/// does not take any number.
const MAX_WAIT_FOR_STRANGER_MS: u64 = 5 * 60 * 1000;

/// The same for a server that a member of the call picked, which may be out
/// to fill our memory. What counts is the size unpacked.
async fn answer_of_stranger(response: reqwest::Response) -> Result<Value, Error> {
    let mut answer = read_answer(response, MAX_ANSWER_OF_STRANGER).await;
    if let Err(Error::Refused {
        retry_after_ms: Some(wait_ms),
        ..
    }) = &mut answer
    {
        *wait_ms = (*wait_ms).min(MAX_WAIT_FOR_STRANGER_MS);
    }
    answer
}

async fn read_answer(response: reqwest::Response, limit: usize) -> Result<Value, Error> {
    let status = response.status();
    let retry_after_s = response
        .headers()
        .get("retry-after")
        .and_then(|value| value.to_str().ok()?.parse::<u64>().ok());
    let mut body = Vec::new();
    let mut chunks = std::pin::pin!(response.bytes_stream());
    while let Some(chunk) = chunks.next().await {
        let chunk = chunk?;
        if chunk.len() > limit - body.len() {
            return Err(Error::Refused {
                status,
                errcode: String::new(),
                message: format!("the answer is longer than {limit} bytes"),
                retry_after_ms: None,
            });
        }
        body.extend_from_slice(&chunk);
    }
    if status.is_success() {
        return Ok(serde_json::from_slice(&body)?);
    }
    let body: Value = serde_json::from_slice(&body).unwrap_or_default();
    Err(Error::Refused {
        status,
        errcode: in_one_line(&body["errcode"]),
        message: in_one_line(&body["error"]),
        retry_after_ms: retry_after_s
            .map(|seconds| seconds.saturating_mul(1000))
            .or_else(|| body["retry_after_ms"].as_u64()),
    })
}

/// The most that is kept of what a server says about a refusal.
const MAX_WORDS_OF_SERVER: usize = 300;

/// Whether a character neither ends a line nor turns the direction of
/// reading around.
fn stays_in_line(c: char) -> bool {
    let line_or_paragraph_end = matches!(c, '\u{2028}' | '\u{2029}');
    let turns_reading = matches!(
        c,
        '\u{61c}' | '\u{200e}' | '\u{200f}' | '\u{202a}'..='\u{202e}' | '\u{2066}'..='\u{2069}'
    );
    !(c.is_control() || line_or_paragraph_end || turns_reading)
}

/// What a server says about a refusal, short and in one line, the way an
/// application can show or log it.
fn in_one_line(words: &Value) -> String {
    let words = words.as_str().unwrap_or_default();
    let mut line: String = words
        .chars()
        .take(MAX_WORDS_OF_SERVER)
        .map(|c| if stays_in_line(c) { c } else { ' ' })
        .collect();
    if words.chars().nth(MAX_WORDS_OF_SERVER).is_some() {
        line.push('…');
    }
    line
}

/// Percent-encodes a path segment.
fn encode(segment: &str) -> String {
    const HEX: &[u8; 16] = b"0123456789ABCDEF";
    let mut encoded = String::with_capacity(segment.len());
    for byte in segment.bytes() {
        if byte.is_ascii_alphanumeric() || b"-._~".contains(&byte) {
            encoded.push(char::from(byte));
        } else {
            encoded.push('%');
            encoded.push(char::from(HEX[usize::from(byte >> 4)]));
            encoded.push(char::from(HEX[usize::from(byte & 15)]));
        }
    }
    encoded
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::common;

    #[test]
    fn only_sticky_event_flags_make_memberships_sticky() {
        let of = |features: Value| {
            sticky_parameter_of(&json!({ "versions": ["v1.11"], "unstable_features": features }))
        };
        assert_eq!(
            of(json!({ "org.matrix.msc4354": true })),
            Some(MSC4354_STICKY_PARAMETER)
        );
        assert_eq!(
            of(json!({ "org.matrix.msc4354.stable": true })),
            Some(STABLE_STICKY_PARAMETER)
        );
        assert_eq!(
            of(json!({ "org.matrix.msc4354": true, "org.matrix.msc4354.stable": true })),
            Some(MSC4354_STICKY_PARAMETER)
        );
        // A homeserver with stable MatrixRTC that does not mention MSC4354.
        assert_eq!(
            of(json!({
                "org.matrix.msc4140": true,
                "org.matrix.msc4143.stable": true,
                "org.matrix.msc4195.stable": true,
            })),
            Some(STABLE_STICKY_PARAMETER)
        );
        // Synapse 1.166 with MSC4143 on and MSC4354 off.
        assert_eq!(
            of(json!({
                "org.matrix.msc4143": true,
                "org.matrix.msc4143.stable": true,
                "org.matrix.msc4195.stable": true,
                "org.matrix.msc4354": false,
            })),
            None
        );
        assert_eq!(of(json!({})), None);
        assert_eq!(of(Value::Null), None);
        assert_eq!(sticky_parameter_of(&Value::Null), None);
    }

    #[test]
    fn sticky_events_under_both_names_count_once() {
        let event = |id: &str| json!({ "event_id": id, "type": "m.rtc.member" });
        let room = json!({
            "sticky": { "events": [event("$a"), event("$b")] },
            "msc4354_sticky": { "events": [event("$b"), event("$a"), event("$c")] },
        });
        let ids: Vec<Value> = sticky_section_events(&room)
            .into_iter()
            .map(|event| event["event_id"].clone())
            .collect();
        assert_eq!(ids, [json!("$a"), json!("$b"), json!("$c")]);
        let only_prefixed = json!({ "msc4354_sticky": { "events": [event("$d")] } });
        assert_eq!(sticky_section_events(&only_prefixed).len(), 1);
        assert_eq!(sticky_section_events(&Value::Null), Vec::<Value>::new());
    }

    #[test]
    fn matrix_1_20_has_sticky_events_with_their_stable_names() {
        let of = |versions: Value, features: Value| {
            sticky_parameter_of(&json!({ "versions": versions, "unstable_features": features }))
        };
        // A homeserver that has dropped the flags of the MSCs it now has
        // under their specified names.
        assert_eq!(
            of(json!(["v1.19", "v1.20"]), json!({})),
            Some(STABLE_STICKY_PARAMETER)
        );
        assert_eq!(
            of(json!(["v1.21"]), json!({ "org.matrix.msc4354": false })),
            Some(STABLE_STICKY_PARAMETER)
        );
        assert_eq!(
            of(json!(["v2.0"]), json!({})),
            Some(STABLE_STICKY_PARAMETER)
        );
        // The prefixed form still goes first where it is on.
        assert_eq!(
            of(json!(["v1.20"]), json!({ "org.matrix.msc4354": true })),
            Some(MSC4354_STICKY_PARAMETER)
        );
        for older in [
            json!(["r0.6.1", "v1.19"]),
            json!(["v1.2"]),
            json!(["v1.x"]),
            json!([]),
        ] {
            assert_eq!(of(older, json!({ "org.matrix.msc4354": false })), None);
        }
    }

    #[test]
    fn tells_the_refusals_apart() {
        let kind = |status: u16, errcode| {
            refusal_kind(StatusCode::from_u16(status).unwrap(), errcode, Some(7))
        };
        assert_eq!(kind(404, "M_NOT_FOUND"), ErrorKind::Gone);
        assert_eq!(kind(409, "M_UNKNOWN"), ErrorKind::Gone);
        assert_eq!(kind(404, "M_UNRECOGNIZED"), ErrorKind::Unsupported);
        assert_eq!(kind(405, ""), ErrorKind::Unsupported);
        assert_eq!(kind(400, "M_DELAY_TOO_LARGE"), ErrorKind::DelayTooLarge);
        assert_eq!(
            kind(429, "M_LIMIT_EXCEEDED"),
            ErrorKind::RateLimited {
                retry_after_ms: Some(7)
            }
        );
        assert_eq!(kind(502, ""), ErrorKind::Transient);
        assert_eq!(kind(403, "M_FORBIDDEN"), ErrorKind::Permanent);
    }

    /// This answer, as it comes in from a server.
    async fn received(response: wiremock::ResponseTemplate) -> reqwest::Response {
        let server = wiremock::MockServer::start().await;
        wiremock::Mock::given(wiremock::matchers::any())
            .respond_with(response)
            .mount(&server)
            .await;
        let client = Client::new(server.uri().parse().unwrap()).await.unwrap();
        let request = client.http_client().raw().get(server.uri());
        request.send().await.unwrap()
    }

    /// What we make of this answer from a server that is not our homeserver.
    async fn read_of_stranger(response: wiremock::ResponseTemplate) -> Result<Value, Error> {
        answer_of_stranger(received(response).await).await
    }

    #[tokio::test]
    async fn an_answer_of_a_stranger_is_read_up_to_a_size() {
        let of_size = |size: usize| {
            let body = format!("\"{}\"", "a".repeat(size - 2));
            wiremock::ResponseTemplate::new(200).set_body_string(body)
        };
        let fits = read_of_stranger(of_size(MAX_ANSWER_OF_STRANGER)).await;
        assert!(fits.unwrap().is_string());
        let error = read_of_stranger(of_size(MAX_ANSWER_OF_STRANGER + 1)).await;
        assert_eq!(error.unwrap_err().kind(), ErrorKind::Permanent);
    }

    #[tokio::test]
    async fn a_refusal_is_told_in_one_short_line() {
        let refused = |errcode: &str, error: &str| {
            wiremock::ResponseTemplate::new(403)
                .set_body_json(json!({ "errcode": errcode, "error": error }))
        };
        for (errcode, error, told) in [
            (
                "M_FORBIDDEN",
                "Not for you: één",
                "M_FORBIDDEN Not for you: één",
            ),
            (
                "M_X\nand",
                "no\r\nmore\u{2028}of\u{1b}this",
                "M_X and no  more of this",
            ),
            (
                "",
                "a\u{61c}b\u{200e}c\u{202e}d\u{2066}e\u{2069}f \u{645}\u{6cc}\u{200c}\u{62e}",
                " a b c d e f \u{645}\u{6cc}\u{200c}\u{62e}",
            ),
            (
                "",
                &"é".repeat(MAX_WORDS_OF_SERVER),
                &format!(" {}", "é".repeat(MAX_WORDS_OF_SERVER)),
            ),
            (
                "",
                &"é".repeat(MAX_WORDS_OF_SERVER + 1),
                &format!(" {}…", "é".repeat(MAX_WORDS_OF_SERVER)),
            ),
        ] {
            let read = read_of_stranger(refused(errcode, error)).await;
            assert_eq!(
                read.unwrap_err().to_string(),
                format!("the homeserver answered 403 Forbidden: {told}")
            );
        }
    }

    #[tokio::test]
    async fn a_wait_beyond_all_time_is_read_as_one() {
        let response = wiremock::ResponseTemplate::new(429)
            .insert_header("retry-after", u64::MAX.to_string())
            .set_body_json(json!({}));
        let read = answer(received(response).await).await;
        assert_eq!(
            read.unwrap_err().kind(),
            ErrorKind::RateLimited {
                retry_after_ms: Some(u64::MAX)
            }
        );
    }

    #[tokio::test]
    async fn a_stranger_has_us_wait_for_some_minutes_at_most() {
        let refused = || wiremock::ResponseTemplate::new(429).set_body_json(json!({}));
        let in_body = |wait_ms: u64| {
            wiremock::ResponseTemplate::new(429).set_body_json(json!({ "retry_after_ms": wait_ms }))
        };
        for (response, retry_after_ms) in [
            (refused(), None),
            (refused().insert_header("retry-after", "20"), Some(20_000)),
            (
                refused().insert_header("retry-after", "86400"),
                Some(MAX_WAIT_FOR_STRANGER_MS),
            ),
            (in_body(7), Some(7)),
            (in_body(u64::MAX), Some(MAX_WAIT_FOR_STRANGER_MS)),
        ] {
            assert_eq!(
                read_of_stranger(response).await.unwrap_err().kind(),
                ErrorKind::RateLimited { retry_after_ms }
            );
        }
    }

    #[tokio::test]
    async fn an_openid_token_is_asked_for_by_the_service_it_is_for() {
        let server = wiremock::MockServer::start().await;
        let client = SdkClient::new(common::client(&server, Arc::default()).await).unwrap();
        let service = format!("{}/tokens", server.uri());
        let token = json!({ "access_token": "for-the-service" });
        let access = json!({ "url": "wss://sfu.example.org", "jwt": "room-token" });
        for (path, body, answer) in [
            (
                r"/openid/request_token$",
                json!({ "net.oele.openid_audience": service }),
                &token,
            ),
            (
                r"^/tokens/sfu/get$",
                json!({ "room": "!r", "device_id": "DEVICE", "openid_token": token }),
                &access,
            ),
        ] {
            wiremock::Mock::given(wiremock::matchers::method("POST"))
                .and(wiremock::matchers::path_regex(path))
                .and(wiremock::matchers::body_json(body))
                .respond_with(wiremock::ResponseTemplate::new(200).set_body_json(answer))
                .expect(1)
                .mount(&server)
                .await;
        }
        let service = service + "/";
        assert_eq!(
            client.legacy_livekit_token(&service, "!r").await.unwrap(),
            ("wss://sfu.example.org".to_owned(), "room-token".to_owned())
        );
    }

    #[test]
    fn encodes_path_segments() {
        assert_eq!(encode("!room:example.com"), "%21room%3Aexample.com");
        assert_eq!(encode("_@a:b_D_m.call"), "_%40a%3Ab_D_m.call");
        assert_eq!(encode("a/b c"), "a%2Fb%20c");
    }
}
