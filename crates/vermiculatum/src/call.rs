//! Being in a call: the state machines of this crate, run against a Matrix
//! client.
//!
//! [`start`] gives a future that joins a call and stays in it until told to
//! leave. Run it on whatever executor the application has. While it runs,
//! feed it through its [`Handle`] with what the Matrix client learns of the
//! room, and take from its [`Events`] what the application and its media
//! layer need to know.

use std::future::{Future, pending};
use std::pin::pin;

use futures_channel::mpsc::{UnboundedReceiver, UnboundedSender, unbounded};
use futures_util::future::{Either, Fuse, FutureExt, select};
use futures_util::{StreamExt, select_biased};
use serde_json::Value;
use tracing::{debug, warn};

use crate::client::{ClientError, Device, ErrorKind, MatrixClient};
use crate::keys::{self, KeyManager, MediaKey};
use crate::notification::{self, Notification};
use crate::room_state::{self, MemberEvent, Membership};
use crate::upkeep::{self, Request, Response, Status, Upkeep};
use crate::{Slot, Transport, livekit};

/// A clock and a timer, which this crate does not have of its own so that it
/// runs anywhere.
pub trait Runtime {
    /// The time in milliseconds since the Unix epoch.
    fn now_ms(&self) -> u64;

    /// Completes after the given number of milliseconds.
    fn sleep(&self, duration_ms: u64) -> impl Future<Output = ()>;
}

/// How to be in a call.
#[derive(Clone, Debug, Default)]
pub struct Config {
    /// The transports to publish on. When empty, the ones the homeserver
    /// offers are used.
    pub transports: Vec<Transport>,
    /// How to keep our membership.
    pub upkeep: upkeep::Config,
    /// Whether to tell the room when we are the one to start the call, and
    /// how insistently. Nobody is told when the call was already going.
    pub notify: Option<notification::Kind>,
    /// How to hand out media keys, or `None` for a call without media
    /// encryption, which is what a call in an unencrypted room is.
    pub keys: Option<keys::Config>,
}

/// Something the application may want to know about the call.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Event {
    /// Our membership stands differently.
    Status(Status),
    /// The devices in the call are now these, longest in the call first. Our
    /// own is among them once others can see it.
    Members(Vec<Membership>),
    /// A key for the media layer.
    Key(MediaKey),
}

/// The events of a call, until it ends.
pub type Events = UnboundedReceiver<Event>;

/// Why a call ended other than by leaving it.
#[derive(Debug, thiserror::Error)]
pub enum Error<E: ClientError> {
    /// The homeserver could not be asked for its transports.
    #[error("could not ask the homeserver for its transports")]
    Transports(#[source] E),
    /// There is no LiveKit transport to publish on: none was given and the
    /// homeserver offers none.
    #[error("no LiveKit transport to publish on")]
    NoTransport,
    /// The task that ran the call was cut short, by a panic or by its
    /// executor shutting down. Never the outcome of the call's own future.
    #[error("the call was cut short")]
    Aborted,
    /// The membership could not be put in place, kept or ended.
    #[error("the membership failed: {0:?}")]
    Membership(ErrorKind),
}

enum Input {
    RoomState(Vec<MemberEvent>),
    KeyMessage {
        sender: String,
        sender_device: Option<String>,
        content: Value,
    },
    Leave,
}

/// The way to tell a running call things. The call is left when the last
/// handle to it is dropped.
#[derive(Clone, Debug)]
pub struct Handle {
    inputs: UnboundedSender<Input>,
}

impl Handle {
    /// Tells the call what membership events ([`room_state::EVENT_TYPE`])
    /// are in the state of the room. Call this at the start and whenever one
    /// of them changes, with all of them.
    pub fn room_state(&self, events: Vec<MemberEvent>) {
        self.send(Input::RoomState(events));
    }

    /// Hands the call the content of a to-device message of type
    /// [`keys::EVENT_TYPE`].
    ///
    /// Only pass messages that arrived encrypted with Olm. `sender` is the
    /// user it came from, and `sender_device` the device if the client knows
    /// which one it was encrypted by.
    pub fn key_message(&self, sender: &str, sender_device: Option<&str>, content: Value) {
        self.send(Input::KeyMessage {
            sender: sender.to_owned(),
            sender_device: sender_device.map(ToOwned::to_owned),
            content,
        });
    }

    /// Leaves the call. Its future completes once that is done.
    pub fn leave(&self) {
        self.send(Input::Leave);
    }

    fn send(&self, input: Input) {
        // Nobody is listening once the call has ended, which is fine.
        let _ = self.inputs.unbounded_send(input);
    }
}

/// Prepares being in the call of a slot in a room.
///
/// Nothing happens until the returned future is run; it completes when the
/// call has been left or has failed. `owned_state_keys` is a property of the
/// room's version: see [`room_state::has_owned_state_keys`].
pub fn start<C: MatrixClient, R: Runtime>(
    client: C,
    runtime: R,
    room_id: String,
    slot: Slot,
    owned_state_keys: bool,
    config: Config,
) -> (
    Handle,
    Events,
    impl Future<Output = Result<(), Error<C::Error>>>,
) {
    let (inputs, input_receiver) = unbounded();
    let (event_sender, events) = unbounded();
    let call = Call {
        state_key: room_state::state_key(
            client.user_id(),
            client.device_id(),
            &slot,
            owned_state_keys,
        ),
        client,
        runtime,
        room_id,
        slot,
        events: event_sender,
        request_timeout_ms: config.upkeep.request_timeout_ms,
    };
    (Handle { inputs }, events, call.run(config, input_receiver))
}

struct Call<C, R> {
    client: C,
    runtime: R,
    room_id: String,
    slot: Slot,
    state_key: String,
    events: UnboundedSender<Event>,
    request_timeout_ms: u64,
}

impl<C: MatrixClient, R: Runtime> Call<C, R> {
    async fn run(
        self,
        config: Config,
        inputs: UnboundedReceiver<Input>,
    ) -> Result<(), Error<C::Error>> {
        let transports = if config.transports.is_empty() {
            let offered = self.client.rtc_transports().await;
            offered.map_err(Error::Transports)?
        } else {
            config.transports
        };
        if livekit::select(&transports).is_none() {
            return Err(Error::NoTransport);
        }
        let own = Device {
            user_id: self.client.user_id().to_owned(),
            device_id: self.client.device_id().to_owned(),
        };
        let member_id = livekit::legacy_participant_identity(&own.user_id, &own.device_id);
        let identities = livekit::identities(&transports, &own.user_id, &own.device_id, &member_id);
        let keys = config
            .keys
            .map(|config| KeyManager::new(config, self.room_id.clone(), own.clone(), identities));
        let announcement = config
            .notify
            .map(|kind| (kind, config.upkeep.intent.clone()));
        let upkeep = Upkeep::new(
            config.upkeep,
            own.user_id.clone(),
            own.device_id.clone(),
            self.slot.clone(),
            transports,
        );
        self.drive(upkeep, keys, announcement, &own, inputs).await
    }

    async fn drive(
        &self,
        mut upkeep: Upkeep,
        mut keys: Option<KeyManager>,
        mut announcement: Option<(notification::Kind, Option<String>)>,
        own: &Device,
        mut inputs: UnboundedReceiver<Input>,
    ) -> Result<(), Error<C::Error>> {
        let mut room_state = Vec::new();
        let mut members = Vec::new();
        let mut status = None;
        let mut upkeep_request = pin!(Fuse::terminated());
        let mut key_request = pin!(Fuse::terminated());
        let mut notification_request = pin!(Fuse::terminated());
        loop {
            let now_ms = self.runtime.now_ms();

            // Memberships lapse by themselves, so look at them every time.
            let current = room_state::memberships(&room_state, &self.slot, now_ms);
            if current != members {
                members = current;
                if let Some(keys) = &mut keys {
                    keys.set_memberships(&members);
                }
                self.emit(Event::Members(members.clone()));
            }
            let ours = members
                .iter()
                .find(|m| m.user_id == own.user_id && m.device_id() == own.device_id);
            match ours {
                Some(ours) => upkeep.own_membership_seen(&ours.event_id, ours.created_ts),
                None => upkeep.own_membership_missing(),
            }
            // Telling the room is for whoever is first in the call, once
            // the room has the membership we sent, and nobody's job when
            // there are others.
            if announcement.is_some() {
                let ours = ours.filter(|ours| upkeep.own_event_id() == Some(&ours.event_id));
                if members.len() > usize::from(ours.is_some()) {
                    announcement = None;
                } else if let (Some(ours), true) = (ours, upkeep.is_joined())
                    && let Some((kind, intent)) = announcement.take()
                {
                    let content =
                        Notification::new(&self.slot, kind, intent, &ours.event_id, now_ms);
                    notification_request.set(self.notify(content).fuse());
                }
            }
            let mut wake_at = members.iter().map(Membership::expires_ts).min();
            let mut wake_by = |at: Option<u64>| wake_at = wake_at.min(at).or(wake_at).or(at);

            match upkeep.poll(now_ms) {
                upkeep::Poll::Request(request) => {
                    debug!(?request, "membership request");
                    upkeep_request.set(self.perform(request).fuse());
                }
                upkeep::Poll::Wait(until) => wake_by(until),
                upkeep::Poll::Finished => {}
            }
            if status != Some(upkeep.status()) {
                status = Some(upkeep.status());
                self.emit(Event::Status(upkeep.status()));
            }
            match upkeep.status() {
                Status::Left => return Ok(()),
                Status::Failed(kind) => return Err(Error::Membership(kind)),
                _ => {}
            }

            if let Some(keys) = &mut keys {
                keys.set_joined(upkeep.is_joined());
                loop {
                    match keys.poll(now_ms) {
                        keys::Poll::Key(key) => self.emit(Event::Key(key)),
                        keys::Poll::Send(send) => {
                            debug!(recipients = ?send.recipients, "sending our media key");
                            key_request.set(self.send_key(send).fuse());
                        }
                        keys::Poll::Wait(until) => {
                            wake_by(until);
                            break;
                        }
                    }
                }
            }

            let sleep = async {
                match wake_at {
                    Some(at) => self.runtime.sleep(at.saturating_sub(now_ms)).await,
                    None => pending().await,
                }
            };
            select_biased! {
                outcome = upkeep_request => upkeep.handle(self.runtime.now_ms(), outcome),
                undelivered = key_request => {
                    if let Some(keys) = &mut keys {
                        keys.sent(self.runtime.now_ms(), undelivered.as_deref());
                    }
                }
                () = notification_request => {}
                input = inputs.next() => match input {
                    Some(Input::RoomState(events)) => room_state = events,
                    Some(Input::KeyMessage { sender, sender_device, content }) => {
                        if let Some(keys) = &mut keys {
                            keys.receive(&sender, sender_device.as_deref(), &content);
                        }
                    }
                    Some(Input::Leave) | None => upkeep.leave(),
                },
                () = sleep.fuse() => {}
            }
        }
    }

    fn emit(&self, event: Event) {
        // The application is free not to listen.
        let _ = self.events.unbounded_send(event);
    }

    async fn notify(&self, notification: Notification) {
        let content = serde_json::to_value(notification).expect("a notification is plain JSON");
        let sent = self
            .client
            .send_room_event(&self.room_id, notification::EVENT_TYPE, content)
            .await;
        if let Err(error) = sent {
            warn!(%error, "could not tell the room about the call");
        }
    }

    async fn perform(&self, request: Request) -> Result<Response, ErrorKind> {
        let timeout_ms = match &request {
            Request::UpdateDelayedLeave {
                timeout_ms: Some(timeout_ms),
                ..
            } => *timeout_ms,
            _ => self.request_timeout_ms,
        };
        let answer = pin!(self.request(request));
        let timeout = pin!(self.runtime.sleep(timeout_ms));
        let outcome = match select(answer, timeout).await {
            Either::Left((outcome, _)) => outcome,
            Either::Right(((), _)) => {
                debug!("no answer in time to a membership request");
                return Err(ErrorKind::Transient);
            }
        };
        outcome.map_err(|error| {
            let kind = error.kind();
            debug!(%error, ?kind, "membership request failed");
            kind
        })
    }

    async fn request(&self, request: Request) -> Result<Response, C::Error> {
        match request {
            Request::ScheduleDelayedLeave {
                delay_ms,
                transaction_id,
            } => self
                .client
                .schedule_delayed_state_event(
                    &self.room_id,
                    room_state::EVENT_TYPE,
                    &self.state_key,
                    delay_ms,
                    Value::Object(serde_json::Map::new()),
                    &transaction_id,
                )
                .await
                .map(|delay_id| Response::Scheduled { delay_id }),
            Request::UpdateDelayedLeave {
                delay_id, action, ..
            } => self
                .client
                .update_delayed_event(&delay_id, action)
                .await
                .map(|()| Response::Done),
            Request::SendMembership { content } => self
                .client
                .send_state_event(
                    &self.room_id,
                    room_state::EVENT_TYPE,
                    &self.state_key,
                    content,
                )
                .await
                .map(|event_id| Response::Sent { event_id }),
        }
    }

    /// Sends a key message. Returns the devices it did not reach, or `None`
    /// if it reached nobody because the sending itself failed.
    async fn send_key(&self, message: keys::SendKey) -> Option<Vec<Device>> {
        let outcome = self
            .client
            .send_encrypted_to_device(keys::EVENT_TYPE, &message.recipients, message.content)
            .await;
        match outcome {
            Ok(undelivered) => {
                if !undelivered.is_empty() {
                    warn!(?undelivered, "our media key did not reach every device");
                }
                Some(undelivered)
            }
            Err(error) => {
                warn!(%error, "could not send our media key");
                None
            }
        }
    }
}
