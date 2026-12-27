//! Being in a call: the state machines of this crate, run against a Matrix
//! client.
//!
//! [`start`] gives a future that joins a call and stays in it until told to
//! leave. Run it on whatever executor the application has. While it runs,
//! feed it through its [`Handle`] with what the Matrix client learns of the
//! room, and take from its [`Events`] what the application and its media
//! layer need to know.

use std::collections::BTreeSet;
use std::fmt;
use std::future::{Future, pending};
use std::pin::pin;
use std::sync::Arc;

use futures_channel::mpsc::{UnboundedReceiver, UnboundedSender, unbounded};
use futures_util::future::{Either, Fuse, FutureExt, select};
use futures_util::{StreamExt, select_biased};
use serde_json::Value;
use tracing::{debug, warn};

use crate::client::{ClientError, Device, ErrorKind, MatrixClient};
use crate::keys::{self, KeyManager, MediaKey};
use crate::notification::{self, Notification};
use crate::room_state::{self, MemberEvent};
use crate::sticky::{self, Roster, StickyEvent, Unreadable};
use crate::upkeep::{self, Request, Response, Status, Upkeep};
use crate::{Format, Member, Slot, SlotState, Transport, livekit};

/// A clock and a timer, which this crate does not have of its own so that it
/// runs anywhere.
pub trait Runtime {
    /// The time in milliseconds since the Unix epoch.
    fn now_ms(&self) -> u64;

    /// Completes after the given number of milliseconds.
    fn sleep(&self, duration_ms: u64) -> impl Future<Output = ()>;
}

/// How far the homeserver's clock is ahead of the device's, for a device whose
/// own is wrong.
///
/// When someone joined, and until when that holds, is told by the clock of
/// the homeserver. On a device whose clock is hours ahead everybody in the
/// call would seem gone, and on one whose clock is hours behind our own
/// membership would be renewed too late. Without this the two clocks are
/// taken to agree.
#[derive(Clone, Default)]
pub struct HomeserverClock(Option<Arc<dyn Fn() -> i64 + Send + Sync>>);

impl HomeserverClock {
    /// `ahead_ms` tells by how many milliseconds the homeserver's clock is
    /// ahead of [`Runtime::now_ms`], less than zero where it is behind. It is
    /// asked time and again, so it may learn better during the call, or say
    /// something else once the device's clock was set.
    pub fn ahead_by(ahead_ms: impl Fn() -> i64 + Send + Sync + 'static) -> Self {
        Self(Some(Arc::new(ahead_ms)))
    }

    fn ahead_ms(&self) -> i64 {
        self.0.as_ref().map_or(0, |ahead_ms| ahead_ms())
    }
}

impl fmt::Debug for HomeserverClock {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let ahead_ms = self.0.as_ref().map(|ahead_ms| ahead_ms());
        f.debug_tuple("HomeserverClock").field(&ahead_ms).finish()
    }
}

/// What time it is, by the device's clock and by the homeserver's.
#[derive(Clone, Copy)]
struct Now {
    /// By the device's, which our own timers go by.
    here: u64,
    ahead_ms: i64,
}

impl Now {
    /// By the homeserver's, which membership events are dated by.
    fn there(self) -> u64 {
        self.theirs(self.here)
    }

    /// A moment of the device's clock, by the homeserver's.
    fn theirs(self, here: u64) -> u64 {
        here.saturating_add_signed(self.ahead_ms)
    }

    /// A moment of the homeserver's clock, by the device's.
    fn ours(self, there: u64) -> u64 {
        there.saturating_add_signed(self.ahead_ms.saturating_neg())
    }
}

/// How to be in a call.
#[derive(Clone, Debug, Default)]
pub struct Config {
    /// The transports to publish on. When empty, the ones the homeserver
    /// offers are used. To keep out some of what it offers, such as an SFU
    /// without TLS, filter that offer yourself and do not join when nothing
    /// is left: an empty list here gets the whole offer back.
    pub transports: Vec<Transport>,
    /// The format to send our membership in. Those of the others are read
    /// in both, whichever this is.
    pub membership: Format,
    /// Event type for outgoing [`Format::Sticky`] joins, renewals and leaves,
    /// including the leave scheduled on the homeserver.
    pub sticky_event_type: sticky::EventType,
    /// How to keep our membership.
    pub upkeep: upkeep::Config,
    /// Whether to tell the room when we are the one to start the call, and
    /// how insistently. Nobody is told when the call was already going.
    /// Leave it out when answering a ring: the membership of whoever rang
    /// may not have reached us yet, and then we would ring them in turn,
    /// which they may take as a call once they hang up.
    pub notify: Option<notification::Kind>,
    /// How to hand out media keys, or `None` for a call without media
    /// encryption, which is what a call in an unencrypted room is.
    pub keys: Option<keys::Config>,
    /// How far the homeserver's clock is ahead of the device's, for an
    /// application that knows.
    pub homeserver_clock: HomeserverClock,
}

impl Config {
    /// The spelling of a slot to use in outgoing sticky memberships, call
    /// notifications, slot state keys and RTC token requests. This is the
    /// slot itself, so the room call goes out as `m.call#ROOM` under both
    /// event types. MSC4196 spells it `m.call#room`, which is read too, but
    /// matrix-js-sdk (through 45.4, in Element Web 1.12.38 and Element Call
    /// 0.30) sends `m.call#ROOM` and ignores a member of any other slot ID.
    /// Keep passing the original logical slot to [`start`], since classic
    /// membership and key exchanges identify that call with an empty ID.
    pub fn wire_slot(&self, slot: &Slot) -> Slot {
        slot.clone()
    }
}

/// How long a call that would be the first to tell the room waits while
/// there are sticky events that it cannot read, any of which may be a
/// member it does not see yet. The key to one that was late, or a member
/// sending its membership again for us, comes well within this.
pub const UNREADABLE_WAIT_MS: u64 = 10_000;

/// The longest a call sleeps before it looks again. How long a membership
/// lasts is for its sender to say, and the timer of a browser goes off at
/// once when it is set to more than 24 days.
const MAX_SLEEP_MS: u64 = 24 * 60 * 60 * 1000;

/// Something the application may want to know about the call.
#[derive(Clone, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub enum Event {
    /// Our membership stands differently.
    Status(Status),
    /// The devices in the call are now these, longest in the call first. Our
    /// own is among them once others can see it.
    Members(Vec<Member>),
    /// The slot was closed while our membership was in sticky events,
    /// which only count in an open slot: the call is being left.
    SlotClosed,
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
    Sticky(Vec<StickyEvent>),
    Unreadable(Vec<Unreadable>),
    NotInRoom(BTreeSet<String>),
    Redacted(String),
    Slot(Option<Value>),
    KeyMessage {
        /// Whether it is of type [`keys::STABLE_EVENT_TYPE`] rather than
        /// [`keys::EVENT_TYPE`].
        stable: bool,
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
    member_id: String,
}

impl Handle {
    /// The id our own membership goes by, which is what to ask a token for
    /// an SFU with: see [`livekit::TokenRequest`].
    pub fn member_id(&self) -> &str {
        &self.member_id
    }

    /// Tells the call what membership events ([`room_state::EVENT_TYPE`])
    /// are in the state of the room. Call this at the start and whenever one
    /// of them changes, with all of them. Those of users who are not in the
    /// room do not count: see [`Self::not_in_room`].
    pub fn room_state(&self, events: Vec<MemberEvent>) {
        self.send(Input::RoomState(events));
    }

    /// Hands the call sticky membership events ([`sticky::EVENT_TYPE`] or
    /// [`sticky::STABLE_EVENT_TYPE`]) of the room as they come in, from the
    /// timeline or from the sticky section of a sync, decrypted if they
    /// were encrypted. Once is enough for each, more does no harm, and the
    /// order does not matter. Those of users who are not in the room do not
    /// count: see [`Self::not_in_room`].
    pub fn sticky_events(&self, events: Vec<StickyEvent>) {
        self.send(Input::Sticky(events));
    }

    /// Tells the call which sticky events of the room it cannot read (yet),
    /// all of them each time: those that came encrypted with a key that the
    /// device does not have. Call this whenever that changes, and hand an
    /// event to [`Self::sticky_events`] once it can be read. Those of users
    /// who are not in the room do not count: see [`Self::not_in_room`].
    ///
    /// Before telling the room that it started the call, a call waits a
    /// while ([`UNREADABLE_WAIT_MS`]) for these to be read, since any of
    /// them may be someone already in it.
    pub fn unreadable_sticky_events(&self, events: Vec<Unreadable>) {
        self.send(Input::Unreadable(events));
    }

    /// Tells the call which of the users it gets events of are not in the
    /// room, all of them each time. Nothing of theirs counts for as long as
    /// they are not: they are not in the call, and get no key of ours.
    ///
    /// A membership of the call outlives that of the room: someone who is
    /// kicked, is banned or leaves does not take it along. So call this
    /// whenever someone's membership of the room changes, and before handing
    /// over the first event of a user who is not in it. A user who may have
    /// gone without the client having heard is best counted as gone where
    /// media keys are handed out.
    pub fn not_in_room(&self, users: impl IntoIterator<Item = String>) {
        self.send(Input::NotInRoom(users.into_iter().collect()));
    }

    /// Tells the call the content of the slot event of its slot: the state
    /// event of type [`crate::SLOT_EVENT_TYPE`] with the slot ID for its
    /// state key, or `None` if the room has none. Call this at the start
    /// and whenever it changes.
    ///
    /// While the slot is closed, memberships in sticky events do not count,
    /// and a call that sends its own that way leaves.
    pub fn slot_event(&self, content: Option<Value>) {
        self.send(Input::Slot(content));
    }

    /// Tells the call that an event of the room was redacted, which ends a
    /// sticky membership it carried. Events of other kinds are ignored.
    ///
    /// Go by the field that the version of the room has for it, as that is
    /// the one that the homeserver checked.
    pub fn redacted(&self, event_id: &str) {
        self.send(Input::Redacted(event_id.to_owned()));
    }

    /// Hands the call the content of a to-device message of type
    /// [`keys::EVENT_TYPE`].
    ///
    /// Only pass messages that arrived encrypted with Olm. `sender` is the
    /// user it came from, and `sender_device` the device if the client knows
    /// which one it was encrypted by.
    pub fn key_message(&self, sender: &str, sender_device: Option<&str>, content: Value) {
        self.send(Input::KeyMessage {
            stable: false,
            sender: sender.to_owned(),
            sender_device: sender_device.map(ToOwned::to_owned),
            content,
        });
    }

    /// Hands the call the content of a to-device message of type
    /// [`keys::STABLE_EVENT_TYPE`], as [`key_message`](Self::key_message)
    /// does for the older type. Pass `sender_device` whenever the client
    /// knows it: by MSC4143 the message does not say.
    pub fn stable_key_message(&self, sender: &str, sender_device: Option<&str>, content: Value) {
        self.send(Input::KeyMessage {
            stable: true,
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
    let member_id = match config.membership {
        Format::RoomState => {
            livekit::legacy_participant_identity(client.user_id(), client.device_id())
        }
        Format::Sticky => sticky::new_member_id(),
    };
    let handle = Handle {
        inputs,
        member_id: member_id.clone(),
    };
    let call = Call {
        member_id,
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
        sticky_event_type: config.sticky_event_type,
        homeserver_clock: config.homeserver_clock.clone(),
    };
    (handle, events, call.run(config, input_receiver))
}

/// The answer to a membership request, and the ID and content of the
/// sticky event it sent if it sent one.
type Performed = (Response, Option<(String, Value)>);

/// What the application has told the call of its room.
#[derive(Default)]
struct Seen {
    roster: Roster,
    slot_state: SlotState,
    room_state: Vec<MemberEvent>,
    unreadable: Vec<Unreadable>,
    /// The users who are not in the room.
    absent: BTreeSet<String>,
}

impl Seen {
    /// Whether some sticky event that cannot be read may be a member: one
    /// that is sticky still, that no later event of its sender took the
    /// place of, and whose sender is in the room.
    fn has_unreadable(&self, now_ms: u64) -> bool {
        self.unreadable.iter().any(|event| {
            event.sticky_until > now_ms
                && !self.absent.contains(&event.sender)
                && !self.roster.overtakes(event, now_ms)
        })
    }

    /// Whether a later event of the sender of some sticky event that cannot
    /// be read was sent at `since_ms` or after, by the device's clock, such
    /// as their leave when they hang up: then they were there as we came
    /// into the call. The later event counts whether we can read it or not.
    fn unreadable_overtaken_since(&self, since_ms: u64, now: Now) -> bool {
        self.unreadable.iter().any(|event| {
            event.sticky_until > since_ms
                && self
                    .last_after(event, now.here)
                    .is_some_and(|at| at >= now.theirs(since_ms))
        })
    }

    /// When the latest of the later sticky events of the sender of `event`
    /// was sent, those we can read and those we cannot.
    fn last_after(&self, event: &Unreadable, now_ms: u64) -> Option<u64> {
        let unreadable = self
            .unreadable
            .iter()
            .filter(|later| {
                later.sender == event.sender && later.origin_server_ts > event.origin_server_ts
            })
            .map(|later| later.origin_server_ts);
        self.roster
            .overtaken_at(event, now_ms)
            .into_iter()
            .chain(unreadable)
            .max()
    }

    /// When the membership event of `other` stopped counting: when the
    /// event that took its place was sent, such as their leave. `None` if
    /// nothing we know of did.
    fn replaced_at(&self, other: &Other) -> Option<u64> {
        match other.format {
            Format::Sticky => {
                let sticky_key = other.sticky_key.as_deref()?;
                self.roster
                    .replaced_at(&other.user_id, sticky_key, &other.event_id)
            }
            // The state key is not at hand, so go by the latest leave of
            // the same user.
            Format::RoomState => self
                .room_state
                .iter()
                .filter(|event| event.sender == other.user_id && event.event_id != other.event_id)
                .filter(|event| matches!(room_state::Membership::from_event(event), Ok(None)))
                .map(|event| event.origin_server_ts)
                .max(),
        }
    }
}

/// Telling the room that we started the call, while it is still to be
/// done.
struct Announcement {
    kind: notification::Kind,
    intent: Option<String>,
    /// Until when to wait for what cannot be read yet, once we got to that.
    hold_until: Option<u64>,
    /// When the call started, by the device's clock.
    since_ms: u64,
    /// Those we saw in the call besides us while waiting to tell the room.
    others: Vec<Other>,
    /// The same for each attempt, so that one whose answer got lost does
    /// not have the room told twice.
    transaction_id: String,
    /// When the first attempt was made.
    first_tried_ms: Option<u64>,
    /// Whether an attempt is being made now.
    sending: bool,
    /// When to make the next attempt, after one that failed.
    retry_at: Option<u64>,
    /// How long to wait after a failed attempt, unless the homeserver says.
    retry_ms: u64,
}

impl Announcement {
    /// `now_ms` is by the device's clock, as are the other times here.
    fn new(kind: notification::Kind, upkeep: &upkeep::Config, now_ms: u64) -> Self {
        Self {
            kind,
            intent: upkeep.intent.clone(),
            hold_until: None,
            since_ms: now_ms,
            others: Vec::new(),
            transaction_id: sticky::new_member_id(),
            first_tried_ms: None,
            sending: false,
            retry_at: None,
            retry_ms: upkeep.retry_ms,
        }
    }

    /// When to look at it again, if that is a matter of time.
    fn wake_at(&self, now_ms: u64) -> Option<u64> {
        [self.hold_until, self.retry_at]
            .into_iter()
            .flatten()
            .filter(|&at| at > now_ms)
            .min()
    }

    /// Takes in that an attempt failed. Returns whether to make another.
    fn failed(&mut self, now_ms: u64, kind: ErrorKind) -> bool {
        let wait_ms = match kind {
            ErrorKind::RateLimited { retry_after_ms } => retry_after_ms.unwrap_or(self.retry_ms),
            ErrorKind::Transient => self.retry_ms,
            _ => return false,
        };
        self.sending = false;
        self.retry_at = Some(now_ms.saturating_add(wait_ms));
        true
    }

    /// Takes in who else is in the call now. Returns whether any of them
    /// turned out to be in it with us: one who is gone and whose
    /// membership ended at the start of ours or after, or whose end we do
    /// not know. One whose membership ended before ours started is what is
    /// left of an earlier call, which the client may have learnt of only
    /// after its join.
    fn others_were_there(&mut self, others: &[&Member], seen: &Seen, now: Now) -> bool {
        for member in others {
            if !self.others.iter().any(|o| o.event_id == member.event_id) {
                self.others.push(Other::new(member, seen));
            }
        }
        let since_ms = now.theirs(self.since_ms);
        let mut were_there = false;
        self.others.retain(|other| {
            if others
                .iter()
                .any(|member| member.event_id == other.event_id)
            {
                return true;
            }
            if seen.replaced_at(other).is_none_or(|at| at >= since_ms) {
                were_there = true;
            }
            false
        });
        were_there
    }
}

/// Someone besides us in the call, as an [`Announcement`] keeps them.
struct Other {
    /// Their membership event.
    event_id: String,
    user_id: String,
    format: Format,
    /// The sticky key of their membership, in that format.
    sticky_key: Option<String>,
}

impl Other {
    fn new(member: &Member, seen: &Seen) -> Self {
        let sticky_key = match member.format {
            Format::Sticky => seen.roster.sticky_key_of(&member.event_id),
            Format::RoomState => None,
        };
        Self {
            event_id: member.event_id.clone(),
            user_id: member.user_id.clone(),
            format: member.format,
            sticky_key: sticky_key.map(ToOwned::to_owned),
        }
    }
}

/// Our own device in the call.
struct Own {
    device: Device,
    member_id: String,
    sticky_event_type: sticky::EventType,
}

impl Own {
    /// The sticky event we just sent, as far as we know it. It counts at
    /// once: the homeserver may hand it back late, or only to others.
    fn sent(&self, (event_id, content): (String, Value), now: Now) -> StickyEvent {
        StickyEvent {
            event_id,
            event_type: self.sticky_event_type,
            sender: self.device.user_id.clone(),
            origin_server_ts: now.there(),
            sticky_duration_ms: sticky::MAX_STICKY_MS,
            sticky_until: now.here + sticky::MAX_STICKY_MS,
            content,
        }
    }

    /// Whether a member is our own membership in the format we send.
    fn is(&self, member: &Member, format: Format) -> bool {
        member.format == format
            && member.user_id == self.device.user_id
            && member.device_id == self.device.device_id
            && (format == Format::RoomState || member.member_id == self.member_id)
    }
}

struct Call<C, R> {
    client: C,
    runtime: R,
    room_id: String,
    slot: Slot,
    state_key: String,
    member_id: String,
    events: UnboundedSender<Event>,
    request_timeout_ms: u64,
    sticky_event_type: sticky::EventType,
    homeserver_clock: HomeserverClock,
}

impl<C: MatrixClient, R: Runtime> Call<C, R> {
    async fn run(
        self,
        config: Config,
        inputs: UnboundedReceiver<Input>,
    ) -> Result<(), Error<C::Error>> {
        let wire_slot = config.wire_slot(&self.slot);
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
        let member_id = self.member_id.clone();
        let identities = livekit::identities(&transports, &own.user_id, &own.device_id, &member_id);
        let keys = config.keys.map(|config| {
            let room_id = self.room_id.clone();
            KeyManager::new(
                config,
                room_id,
                self.slot.clone(),
                own.clone(),
                member_id.clone(),
                identities,
            )
        });
        let now_ms = self.runtime.now_ms();
        let announcement = config
            .notify
            .map(|kind| Announcement::new(kind, &config.upkeep, now_ms));
        let (user_id, device_id) = (own.user_id.clone(), own.device_id.clone());
        let upkeep = match config.membership {
            Format::RoomState => {
                Upkeep::new(config.upkeep, user_id, device_id, wire_slot, transports)
            }
            Format::Sticky => {
                let config = config.upkeep;
                Upkeep::sticky(
                    config,
                    user_id,
                    device_id,
                    &*member_id,
                    wire_slot,
                    transports,
                )
            }
        };
        let own = Own {
            device: own,
            member_id,
            sticky_event_type: self.sticky_event_type,
        };
        self.drive(upkeep, keys, announcement, &own, inputs).await
    }

    async fn drive(
        &self,
        mut upkeep: Upkeep,
        mut keys: Option<KeyManager>,
        mut announcement: Option<Announcement>,
        own: &Own,
        mut inputs: UnboundedReceiver<Input>,
    ) -> Result<(), Error<C::Error>> {
        let format = upkeep.format();
        let mut seen = Seen::default();
        let mut members = Vec::new();
        let mut status = None;
        let mut upkeep_request = pin!(Fuse::terminated());
        let mut key_request = pin!(Fuse::terminated());
        let mut notification_request = pin!(Fuse::terminated());
        loop {
            let now = self.now();
            let now_ms = now.here;
            upkeep.homeserver_is_ahead_by(now.ahead_ms);

            // Memberships lapse by themselves, so look at them every time.
            let current = self.members(&mut seen, now);
            if current != members {
                if upkeep.is_joined() && self.someone_joined(&members, &current, own, format) {
                    debug!("someone joined: sending our membership again");
                    upkeep.renew_early();
                }
                members = current;
                if let Some(keys) = &mut keys {
                    keys.set_memberships(&members);
                }
                self.emit(Event::Members(members.clone()));
            }
            let ours = members.iter().find(|m| own.is(m, format));
            match ours {
                Some(ours) => upkeep.own_membership_seen(&ours.event_id, ours.created_ts),
                // In a closed slot nobody is seen, which says nothing of
                // whether our event is still there.
                None if seen.slot_state == SlotState::Closed => {}
                None => upkeep.own_membership_missing(),
            }
            let ours = ours.filter(|ours| upkeep.own_event_id() == Some(&ours.event_id));
            let content = self.announcement(&mut announcement, &members, ours, &upkeep, &seen, now);
            if let Some((content, transaction_id)) = content {
                notification_request.set(self.notify(content, transaction_id).fuse());
            }
            let held = announcement.as_ref().and_then(|a| a.wake_at(now_ms));
            let lapses_at = |member: &Member| match member.format {
                Format::RoomState => now.ours(member.expires_ts),
                Format::Sticky => member.expires_ts,
            };
            let mut wake_at = members.iter().map(lapses_at).min();
            let mut wake_by = |at: Option<u64>| wake_at = wake_at.min(at).or(wake_at).or(at);
            wake_by(held);

            match upkeep.poll(now_ms) {
                upkeep::Poll::Request(request) => {
                    debug!(?request, "membership request");
                    upkeep_request.set(self.perform(request, format).fuse());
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
                let send = self.poll_keys(keys, now_ms, &mut wake_by);
                if let Some(send) = send {
                    debug!(recipients = ?send.recipients(), "sending our media key");
                    key_request.set(self.send_key(send).fuse());
                }
            }

            let sleep = self.sleep(now_ms, wake_at);
            select_biased! {
                outcome = upkeep_request => {
                    let now = self.now();
                    let outcome = outcome.map(|(response, sent)| {
                        seen.roster.extend(sent.map(|sent| own.sent(sent, now)));
                        response
                    });
                    upkeep.handle(now.here, outcome);
                }
                undelivered = key_request => {
                    if let Some(keys) = &mut keys {
                        keys.sent(self.runtime.now_ms(), undelivered.as_deref());
                    }
                }
                outcome = notification_request => {
                    let now_ms = self.runtime.now_ms();
                    let again = match (outcome, &mut announcement) {
                        (Err(kind), Some(waiting)) => waiting.failed(now_ms, kind),
                        _ => false,
                    };
                    if !again {
                        announcement = None;
                    }
                }
                input = inputs.next() => {
                    self.input(input, &mut seen, &mut upkeep, keys.as_mut());
                }
                () = sleep.fuse() => {}
            }
        }
    }

    fn now(&self) -> Now {
        Now {
            here: self.runtime.now_ms(),
            ahead_ms: self.homeserver_clock.ahead_ms(),
        }
    }

    /// Sleeps until the given time, or less long when that is far away.
    async fn sleep(&self, now_ms: u64, wake_at: Option<u64>) {
        match wake_at {
            Some(at) => {
                let wait_ms = at.saturating_sub(now_ms).min(MAX_SLEEP_MS);
                self.runtime.sleep(wait_ms).await;
            }
            None => pending().await,
        }
    }

    /// Whether someone joined who may not have the key to our encrypted
    /// sticky membership, which then goes out again for them. A renewal of
    /// theirs is not someone joining, so two of us do not keep answering
    /// each other.
    fn someone_joined(&self, before: &[Member], now: &[Member], own: &Own, format: Format) -> bool {
        let joined = |member: &Member| {
            !own.is(member, format)
                && !before.iter().any(|known| {
                    known.user_id == member.user_id && known.member_id == member.member_id
                })
        };
        format == Format::Sticky
            && now.iter().any(joined)
            && self.client.encrypts_sticky_events(&self.room_id)
    }

    /// Takes in what the application tells the call.
    fn input(
        &self,
        input: Option<Input>,
        seen: &mut Seen,
        upkeep: &mut Upkeep,
        keys: Option<&mut KeyManager>,
    ) {
        match input {
            Some(Input::RoomState(events)) => seen.room_state = events,
            Some(Input::Sticky(events)) => seen.roster.extend(events),
            Some(Input::Unreadable(events)) => seen.unreadable = events,
            Some(Input::NotInRoom(users)) => seen.absent = users,
            Some(Input::Redacted(event_id)) => seen.roster.redact(&event_id),
            Some(Input::Slot(content)) => {
                let slot_state = self.slot.state(content.as_ref());
                // Sync may bring the same event more than once.
                if slot_state == seen.slot_state {
                    return;
                }
                seen.slot_state = slot_state;
                debug!(?slot_state, "the slot");
                // Nobody counts us in a closed slot, so say so properly
                // instead of joining over and over.
                if seen.slot_state == SlotState::Closed && upkeep.format() == Format::Sticky {
                    self.emit(Event::SlotClosed);
                    upkeep.leave();
                }
            }
            Some(Input::KeyMessage {
                stable,
                sender,
                sender_device,
                content,
            }) => match keys {
                Some(keys) if stable => {
                    keys.receive_stable(&sender, sender_device.as_deref(), &content);
                }
                Some(keys) => keys.receive(&sender, sender_device.as_deref(), &content),
                None => {}
            },
            Some(Input::Leave) | None => upkeep.leave(),
        }
    }

    /// The devices in the call now, longest in the call first. A device with
    /// a membership in both formats counts by its sticky one.
    fn members(&self, seen: &mut Seen, now: Now) -> Vec<Member> {
        let Seen {
            roster,
            slot_state,
            room_state,
            absent,
            ..
        } = seen;
        let mut members = roster.members(&self.slot, now.here);
        if *slot_state == SlotState::Closed {
            members.clear();
        }
        let in_state = room_state::memberships(&*room_state, &self.slot, now.there());
        let sticky = members.len();
        for member in in_state.into_iter().map(Member::from) {
            let same = |m: &Member| m.user_id == member.user_id && m.device_id == member.device_id;
            if !members[..sticky].iter().any(same) {
                members.push(member);
            }
        }
        members.retain(|member| !absent.contains(&member.user_id));
        members.sort_by(|a, b| (a.created_ts, &a.event_id).cmp(&(b.created_ts, &b.event_id)));
        members
    }

    /// The notification to send now, if any. Telling the room is for
    /// whoever is first in the call, once we are joined and the room has
    /// the membership we sent (`ours`), and nobody's job when there are
    /// others: it waits while there are, and once one of them turns out to
    /// have been in the call with us, it is not done at all. One who left
    /// before we started was in an earlier call, which the client may learn
    /// of in pieces; and an older membership of our own device is no one
    /// else either. While there are sticky events that we cannot read,
    /// which may be others, it waits for them a while; and once their
    /// sender sends another event after we started, such as a leave, they
    /// were others.
    ///
    /// An attempt that fails for the moment is made again on the same terms,
    /// for as long as the notification would have been good had the first
    /// one got through, and it is good for no longer than that. With the
    /// notification comes the transaction ID to send it under.
    fn announcement(
        &self,
        announcement: &mut Option<Announcement>,
        members: &[Member],
        ours: Option<&Member>,
        upkeep: &Upkeep,
        seen: &Seen,
        now: Now,
    ) -> Option<(Notification, String)> {
        let now_ms = now.here;
        let waiting = announcement.as_mut()?;
        let since_ms = waiting.since_ms;
        let (user_id, device_id) = (self.client.user_id(), self.client.device_id());
        let others: Vec<&Member> = members
            .iter()
            .filter(|member| member.user_id != user_id || member.device_id != device_id)
            .collect();
        let started_at = now.theirs(since_ms);
        if waiting.others_were_there(&others, seen, now)
            || seen.unreadable_overtaken_since(since_ms, now)
            || seen
                .roster
                .left_since(&self.slot, &self.member_id, started_at, now_ms)
        {
            debug!("not telling the room: others were in the call with us");
            *announcement = None;
            return None;
        }
        if waiting.sending || !waiting.others.is_empty() {
            return None;
        }
        let ours = ours.filter(|_| upkeep.is_joined())?;
        if seen.has_unreadable(now_ms) {
            let until = *waiting.hold_until.get_or_insert_with(|| {
                debug!("waiting with telling the room for sticky events we cannot read yet");
                now_ms + UNREADABLE_WAIT_MS
            });
            if now_ms < until {
                return None;
            }
        }
        if waiting.retry_at.is_some_and(|at| now_ms < at) {
            return None;
        }
        let first_tried_ms = *waiting.first_tried_ms.get_or_insert(now_ms);
        let lifetime =
            notification::DEFAULT_LIFETIME_MS.saturating_sub(now_ms.saturating_sub(first_tried_ms));
        if lifetime == 0 {
            warn!("could not tell the room about the call in time");
            *announcement = None;
            return None;
        }
        waiting.sending = true;
        // The time is that of this attempt and the lifetime what is left:
        // a receiver may not go by a time that is well before the
        // homeserver's.
        let notification = Notification {
            lifetime,
            ..Notification::new(
                upkeep.wire_slot(),
                waiting.kind,
                waiting.intent.clone(),
                &ours.event_id,
                now.there(),
            )
        };
        Some((notification, waiting.transaction_id.clone()))
    }

    /// Hands the application the keys that are ready. Returns the key
    /// message to send, if there is one, and says through `wake_by` when to
    /// look again.
    fn poll_keys(
        &self,
        keys: &mut KeyManager,
        now_ms: u64,
        mut wake_by: impl FnMut(Option<u64>),
    ) -> Option<keys::SendKey> {
        let mut to_send = None;
        loop {
            match keys.poll(now_ms) {
                keys::Poll::Key(key) => self.emit(Event::Key(key)),
                keys::Poll::Send(send) => to_send = Some(send),
                keys::Poll::Wait(until) => {
                    wake_by(until);
                    return to_send;
                }
            }
        }
    }

    fn emit(&self, event: Event) {
        // The application is free not to listen.
        let _ = self.events.unbounded_send(event);
    }

    /// Tells the room about the call. No answer in time counts as a failure
    /// worth trying again.
    async fn notify(
        &self,
        notification: Notification,
        transaction_id: String,
    ) -> Result<(), ErrorKind> {
        let content = serde_json::to_value(notification).expect("a notification is plain JSON");
        let event_type = notification::EVENT_TYPE;
        let answer =
            pin!(
                self.client
                    .send_room_event(&self.room_id, event_type, content, &transaction_id)
            );
        let timeout = pin!(self.runtime.sleep(self.request_timeout_ms));
        match select(answer, timeout).await {
            Either::Left((Ok(_), _)) => Ok(()),
            Either::Left((Err(error), _)) => {
                let kind = error.kind();
                warn!(%error, ?kind, "could not tell the room about the call");
                Err(kind)
            }
            Either::Right(((), _)) => {
                warn!("no answer in time to telling the room about the call");
                Err(ErrorKind::Transient)
            }
        }
    }

    /// Carries out a membership request. With the answer comes the sticky
    /// event that it put in the room, if it did.
    async fn perform(&self, request: Request, format: Format) -> Result<Performed, ErrorKind> {
        let sent = match (&request, format) {
            (Request::SendMembership { content }, Format::Sticky) => Some(content.clone()),
            _ => None,
        };
        let timeout_ms = match &request {
            Request::UpdateDelayedLeave {
                timeout_ms: Some(timeout_ms),
                ..
            } => *timeout_ms,
            _ => self.request_timeout_ms,
        };
        let answer = pin!(self.request(request, format));
        let timeout = pin!(self.runtime.sleep(timeout_ms));
        let outcome = match select(answer, timeout).await {
            Either::Left((outcome, _)) => outcome,
            Either::Right(((), _)) => {
                debug!("no answer in time to a membership request");
                return Err(ErrorKind::Transient);
            }
        };
        match outcome {
            Ok(response) => {
                let sent = match (&response, sent) {
                    (Response::Sent { event_id }, Some(content)) => {
                        Some((event_id.clone(), content))
                    }
                    _ => None,
                };
                Ok((response, sent))
            }
            Err(error) => {
                let kind = error.kind();
                debug!(%error, ?kind, "membership request failed");
                Err(kind)
            }
        }
    }

    async fn request(&self, request: Request, format: Format) -> Result<Response, C::Error> {
        let room_id = &self.room_id;
        match request {
            Request::ScheduleDelayedLeave {
                content,
                delay_ms,
                transaction_id,
            } => match format {
                Format::RoomState => {
                    self.client
                        .schedule_delayed_state_event(
                            room_id,
                            room_state::EVENT_TYPE,
                            &self.state_key,
                            delay_ms,
                            content,
                            &transaction_id,
                        )
                        .await
                }
                Format::Sticky => {
                    self.client
                        .schedule_delayed_sticky_event(
                            room_id,
                            self.sticky_event_type.as_str(),
                            sticky::MAX_STICKY_MS,
                            delay_ms,
                            content,
                            &transaction_id,
                        )
                        .await
                }
            }
            .map(|delay_id| Response::Scheduled { delay_id }),
            Request::UpdateDelayedLeave {
                delay_id, action, ..
            } => self
                .client
                .update_delayed_event(&delay_id, action)
                .await
                .map(|()| Response::Done),
            Request::SendMembership { content } => match format {
                Format::RoomState => {
                    self.client
                        .send_state_event(room_id, room_state::EVENT_TYPE, &self.state_key, content)
                        .await
                }
                Format::Sticky => {
                    self.client
                        .send_sticky_event(
                            room_id,
                            self.sticky_event_type.as_str(),
                            sticky::MAX_STICKY_MS,
                            content,
                        )
                        .await
                }
            }
            .map(|event_id| Response::Sent { event_id }),
        }
    }

    /// Sends our key. Returns the devices it did not reach, or `None` if it
    /// reached nobody because the sending itself failed. A device that one
    /// of its messages did not reach counts as not reached, since that may
    /// be the one it reads.
    async fn send_key(&self, send: keys::SendKey) -> Option<Vec<Device>> {
        let mut undelivered: Vec<Device> = Vec::new();
        let mut any_sent = false;
        for message in send.messages {
            let outcome = self
                .client
                .send_encrypted_to_device(message.event_type, &message.recipients, message.content)
                .await;
            let missed = match outcome {
                Ok(missed) => {
                    any_sent = true;
                    missed
                }
                Err(error) => {
                    let event_type = message.event_type;
                    warn!(%error, event_type, "could not send our media key");
                    message.recipients
                }
            };
            for device in missed {
                if !undelivered.contains(&device) {
                    undelivered.push(device);
                }
            }
        }
        if any_sent && !undelivered.is_empty() {
            warn!(?undelivered, "our media key did not reach every device");
        }
        any_sent.then_some(undelivered)
    }
}
