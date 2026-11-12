use std::future::Future;

use serde_json::Value;

use crate::Transport;

/// What this crate needs from a Matrix client, for one logged-in device.
///
/// Identifiers are passed as plain strings so that the crate does not tie its
/// users to a version of any Matrix library.
pub trait MatrixClient {
    /// The error of a failed request.
    type Error: std::error::Error + 'static;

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

    /// The transports the user's homeserver offers, in its order of
    /// preference. Empty if it offers none.
    fn rtc_transports(&self) -> impl Future<Output = Result<Vec<Transport>, Self::Error>>;
}
