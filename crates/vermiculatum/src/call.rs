use serde_json::Value;

use crate::room_state::{self, MemberContent};
use crate::{MatrixClient, Slot, Transport, livekit};

/// Why joining or leaving a call failed.
#[derive(Debug, thiserror::Error)]
pub enum Error<E: std::error::Error + 'static> {
    /// The Matrix client could not do what was asked of it.
    #[error(transparent)]
    Client(E),
    /// There is no LiveKit transport to publish on: none was given and the
    /// homeserver offers none.
    #[error("no LiveKit transport to publish on")]
    NoTransport,
}

/// How to join a call.
#[derive(Clone, Debug)]
pub struct JoinOptions {
    /// The transports to publish on. When empty, the ones the homeserver
    /// offers are used.
    pub transports: Vec<Transport>,
    /// How long the membership stays valid without being renewed.
    pub expires_ms: u64,
    /// What kind of call this is meant to be: `audio` or `video`.
    pub intent: Option<String>,
}

impl Default for JoinOptions {
    fn default() -> Self {
        Self {
            transports: Vec::new(),
            expires_ms: room_state::DEFAULT_EXPIRES_MS,
            intent: None,
        }
    }
}

/// The membership of our device in one slot of one room, in the room-state
/// format.
#[derive(Clone, Debug)]
pub struct RoomCall<C> {
    client: C,
    room_id: String,
    slot: Slot,
    state_key: String,
}

impl<C: MatrixClient> RoomCall<C> {
    /// `owned_state_keys` is a property of the room's version: see
    /// [`room_state::has_owned_state_keys`].
    pub fn new(client: C, room_id: impl Into<String>, slot: Slot, owned_state_keys: bool) -> Self {
        let state_key = room_state::state_key(
            client.user_id(),
            client.device_id(),
            &slot,
            owned_state_keys,
        );
        Self {
            client,
            room_id: room_id.into(),
            slot,
            state_key,
        }
    }

    /// The state key of our membership event.
    pub fn state_key(&self) -> &str {
        &self.state_key
    }

    /// Joins the call and returns the membership that was sent.
    ///
    /// The membership is not kept alive: it lapses after
    /// [`JoinOptions::expires_ms`] unless [`leave`](Self::leave) ends it
    /// earlier.
    pub async fn join(&self, options: JoinOptions) -> Result<MemberContent, Error<C::Error>> {
        let transports = if options.transports.is_empty() {
            self.client.rtc_transports().await.map_err(Error::Client)?
        } else {
            options.transports
        };
        if livekit::select(&transports).is_none() {
            return Err(Error::NoTransport);
        }
        let mut content = MemberContent::new(
            self.client.user_id(),
            self.client.device_id(),
            &self.slot,
            &transports,
            options.expires_ms,
            None,
        );
        content.intent = options.intent;
        let value = serde_json::to_value(&content).expect("a membership is plain JSON");
        self.send(value).await?;
        Ok(content)
    }

    /// Leaves the call. Harmless when not joined.
    pub async fn leave(&self) -> Result<(), Error<C::Error>> {
        self.send(Value::Object(serde_json::Map::new())).await
    }

    async fn send(&self, content: Value) -> Result<(), Error<C::Error>> {
        self.client
            .send_state_event(
                &self.room_id,
                room_state::EVENT_TYPE,
                &self.state_key,
                content,
            )
            .await
            .map(drop)
            .map_err(Error::Client)
    }
}

#[cfg(test)]
mod tests {
    use std::cell::RefCell;
    use std::convert::Infallible;
    use std::future::{Future, ready};
    use std::pin::pin;
    use std::task::{Context, Poll, Waker};

    use serde_json::json;

    use super::*;

    #[derive(Default)]
    struct FakeClient {
        offered: Vec<Transport>,
        sent: RefCell<Vec<(String, String, String, Value)>>,
    }

    impl MatrixClient for &FakeClient {
        type Error = Infallible;

        fn user_id(&self) -> &'static str {
            "@alice:example.com"
        }

        fn device_id(&self) -> &'static str {
            "DEVICE"
        }

        fn send_state_event(
            &self,
            room_id: &str,
            event_type: &str,
            state_key: &str,
            content: Value,
        ) -> impl Future<Output = Result<String, Infallible>> {
            self.sent.borrow_mut().push((
                room_id.to_owned(),
                event_type.to_owned(),
                state_key.to_owned(),
                content,
            ));
            ready(Ok("$event".to_owned()))
        }

        fn rtc_transports(&self) -> impl Future<Output = Result<Vec<Transport>, Infallible>> {
            ready(Ok(self.offered.clone()))
        }
    }

    /// Runs a future that never has to wait for anything.
    fn now<T>(future: impl Future<Output = T>) -> T {
        match pin!(future).poll(&mut Context::from_waker(Waker::noop())) {
            Poll::Ready(output) => output,
            Poll::Pending => panic!("the future had to wait"),
        }
    }

    #[test]
    fn joins_on_the_homeservers_transport_and_leaves() {
        let client = FakeClient {
            offered: vec![
                serde_json::from_value(json!({ "type": "livekit", "url": "wss://sfu" })).unwrap(),
            ],
            ..FakeClient::default()
        };
        let call = RoomCall::new(&client, "!room:example.com", Slot::room_call(), false);

        let options = JoinOptions {
            intent: Some("video".to_owned()),
            ..JoinOptions::default()
        };
        now(call.join(options)).unwrap();
        now(call.leave()).unwrap();

        let sent = client.sent.borrow();
        assert_eq!(sent.len(), 2);
        for (room_id, event_type, state_key, _) in sent.iter() {
            assert_eq!(room_id, "!room:example.com");
            assert_eq!(event_type, "org.matrix.msc3401.call.member");
            assert_eq!(state_key, "_@alice:example.com_DEVICE_m.call");
        }
        assert_eq!(sent[0].3["foci_preferred"][0]["url"], "wss://sfu");
        assert_eq!(sent[0].3["m.call.intent"], "video");
        assert_eq!(sent[1].3, json!({}));
    }

    #[test]
    fn does_not_join_without_a_transport() {
        let client = FakeClient::default();
        let call = RoomCall::new(&client, "!room:example.com", Slot::room_call(), false);

        let result = now(call.join(JoinOptions::default()));

        assert!(matches!(result, Err(Error::NoTransport)));
        assert!(client.sent.borrow().is_empty());
    }
}
