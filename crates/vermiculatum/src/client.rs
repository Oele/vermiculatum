use std::future::Future;

use serde_json::Value;

use crate::Transport;
use crate::livekit::TokenRequest;

/// What this crate needs from a Matrix client, for one logged-in device.
///
/// Identifiers are passed as plain strings so that the crate does not tie its
/// users to a version of any Matrix library.
pub trait MatrixClient {
    /// The error of a failed request.
    type Error: ClientError;

    /// The Matrix ID of the logged-in user.
    fn user_id(&self) -> &str;

    /// The ID of the logged-in device.
    fn device_id(&self) -> &str;

    /// Sends a state event to a room and returns its event ID.
    fn send_state_event(
        &self,
        room_id: &str,
        event_type: &str,
        state_key: &str,
        content: Value,
    ) -> impl Future<Output = Result<String, Self::Error>>;

    /// Sends an ordinary event to a room, encrypted if the room is, and
    /// returns its event ID. A request made again under the same transaction
    /// ID must not send a second event.
    fn send_room_event(
        &self,
        room_id: &str,
        event_type: &str,
        content: Value,
        transaction_id: &str,
    ) -> impl Future<Output = Result<String, Self::Error>>;

    /// Sends an ordinary event to a room that stays sticky for
    /// `sticky_duration_ms` (MSC4354), and returns its event ID. It may be
    /// encrypted if the room is, as it is by the reference client; what goes
    /// out this way is a call membership, which is in the clear in room
    /// state. On a homeserver without sticky events this must fail as
    /// [`ErrorKind::Unsupported`] rather than send an event that is not
    /// sticky.
    fn send_sticky_event(
        &self,
        room_id: &str,
        event_type: &str,
        sticky_duration_ms: u64,
        content: Value,
    ) -> impl Future<Output = Result<String, Self::Error>>;

    /// Whether [`Self::send_sticky_event`] encrypts what it sends to the
    /// room. A call there sends its sticky membership again when someone
    /// joins it, since only the devices that were in the room when it went
    /// out have the key to read it. A client that sends them in the clear
    /// keeps the default.
    fn encrypts_sticky_events(&self, room_id: &str) -> bool {
        let _ = room_id;
        false
    }

    /// The transports the user's homeserver offers, in its order of
    /// preference. Empty if it offers none.
    fn rtc_transports(&self) -> impl Future<Output = Result<Vec<Transport>, Self::Error>>;

    /// Asks the homeserver for a token that gets us into the LiveKit room
    /// of a call on an SFU (MSC4195).
    fn livekit_token(
        &self,
        request: &TokenRequest,
    ) -> impl Future<Output = Result<String, Self::Error>>;

    /// Has the homeserver send a state event `delay_ms` from now unless told
    /// otherwise in the meantime (MSC4140), and returns the delay ID by which
    /// to tell it. A request made again under the same transaction ID must
    /// not schedule a second event.
    fn schedule_delayed_state_event(
        &self,
        room_id: &str,
        event_type: &str,
        state_key: &str,
        delay_ms: u64,
        content: Value,
        transaction_id: &str,
    ) -> impl Future<Output = Result<String, Self::Error>>;

    /// The same for an ordinary event that is to be sticky for
    /// `sticky_duration_ms` once it is sent (MSC4354).
    fn schedule_delayed_sticky_event(
        &self,
        room_id: &str,
        event_type: &str,
        sticky_duration_ms: u64,
        delay_ms: u64,
        content: Value,
        transaction_id: &str,
    ) -> impl Future<Output = Result<String, Self::Error>>;

    /// Acts on a delayed event that was scheduled before.
    fn update_delayed_event(
        &self,
        delay_id: &str,
        action: DelayedEventAction,
    ) -> impl Future<Output = Result<(), Self::Error>>;

    /// Sends a to-device message to the given devices, encrypted for each of
    /// them with Olm. Returns the devices it could not be sent to, for want
    /// of knowing them or of a way to encrypt for them; an error is for when
    /// nothing could be sent at all.
    fn send_encrypted_to_device(
        &self,
        event_type: &str,
        recipients: &[Device],
        content: Value,
    ) -> impl Future<Output = Result<Vec<Device>, Self::Error>>;
}

/// What to do with a delayed event.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum DelayedEventAction {
    /// Send it now.
    Send,
    /// Start its delay over.
    Restart,
    /// Never send it.
    Cancel,
}

/// A device of a user.
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub struct Device {
    /// The Matrix ID of the user.
    pub user_id: String,
    /// The ID of the device.
    pub device_id: String,
}

/// An error of a Matrix client, which says enough about itself for this
/// crate to decide what to do next.
pub trait ClientError: std::error::Error + 'static {
    /// What kind of failure this is.
    fn kind(&self) -> ErrorKind;
}

impl ClientError for std::convert::Infallible {
    fn kind(&self) -> ErrorKind {
        match *self {}
    }
}

/// The kinds of failure this crate tells apart.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ErrorKind {
    /// The homeserver does not have what the request is about: HTTP 404 with
    /// `M_NOT_FOUND`, or 409 for a delayed event that was already sent or
    /// cancelled.
    Gone,
    /// The homeserver does not have the endpoint, or has the feature turned
    /// off.
    Unsupported,
    /// The homeserver does not allow a delay this long (`M_DELAY_TOO_LARGE`).
    DelayTooLarge,
    /// The homeserver wants us to slow down, and may say for how long.
    RateLimited {
        /// The time to wait before trying again.
        retry_after_ms: Option<u64>,
    },
    /// The request did not get an answer, or one that says the homeserver is
    /// in trouble. Worth trying again.
    Transient,
    /// Anything else. Trying again will not help.
    Permanent,
}
