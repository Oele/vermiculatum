//! A call run against a homeserver that exists only in this file, on a
//! clock that only moves when the test says so.

use std::cell::{Cell, RefCell};
use std::future::{Future, ready};
use std::pin::{Pin, pin};
use std::task::{Context, Poll, Waker};

use futures_util::{FutureExt, StreamExt};
use serde_json::{Value, json};
use vermiculatum::call::{self, Config, Event, Events, Handle, HomeserverClock, Runtime};
use vermiculatum::keys::{self, MediaKey};
use vermiculatum::room_state::MemberEvent;
use vermiculatum::sticky::{self, Roster, StickyEvent, Unreadable};
use vermiculatum::upkeep::Status;
use vermiculatum::{
    ClientError, DelayedEventAction, Device, ErrorKind, Format, MatrixClient, Member, Slot,
    Transport,
};

const ROOM: &str = "!room:example.com";
const ME: &str = "@me:example.com";
const STATE_KEY: &str = "_@me:example.com_MYDEVICE_m.call";

#[derive(Debug)]
struct Refused(ErrorKind);

impl std::fmt::Display for Refused {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "refused: {:?}", self.0)
    }
}

impl std::error::Error for Refused {}

impl ClientError for Refused {
    fn kind(&self) -> ErrorKind {
        self.0
    }
}

struct DelayedLeave {
    delay_id: String,
    delay_ms: u64,
    fires_at: u64,
    /// The content it is sent with as a sticky event, if it is one.
    sticky: Option<Value>,
}

/// What becomes of a request to send an ordinary event.
#[derive(Clone, Copy)]
enum Answer {
    /// The event is sent.
    Sent,
    /// It is refused.
    Refused(ErrorKind),
    /// The event is sent, but the answer never comes.
    Lost,
}

/// The clock, and the homeserver as far as it concerns our device.
struct World {
    /// What time it is, which the homeserver knows.
    now: Cell<u64>,
    /// How far the clock of our device is ahead of that, in milliseconds.
    device_ahead_ms: Cell<i64>,
    /// When the sleepers that are waiting want to be woken.
    alarms: RefCell<Vec<u64>>,
    reachable: Cell<bool>,
    delayed_events: Cell<bool>,
    /// Whether requests to schedule our leave get no answer at all.
    silent: Cell<bool>,
    /// The content of our membership event and when it was sent.
    membership: RefCell<Option<(u64, Value)>>,
    delayed_leave: RefCell<Option<DelayedLeave>>,
    scheduled: Cell<u32>,
    key_messages: RefCell<Vec<(Vec<Device>, Value)>>,
    /// The key messages under the name MSC4143 gives them.
    stable_key_messages: RefCell<Vec<(Vec<Device>, Value)>>,
    room_events: RefCell<Vec<(String, Value)>>,
    /// How ordinary events are answered while the rest works.
    room_event_answer: Cell<Answer>,
    /// When each request to send an ordinary event came, and its
    /// transaction ID.
    room_event_requests: RefCell<Vec<(u64, String)>>,
    /// The transaction IDs of the ordinary events that were sent.
    transactions: RefCell<Vec<String>>,
    /// Whether the homeserver has sticky events.
    sticky_events: Cell<bool>,
    /// The type our sticky membership events must have, and that everyone's
    /// are given here.
    expected_sticky_type: &'static str,
    /// The sticky membership events of the room, as they were sent.
    sticky: RefCell<Vec<StickyEvent>>,
}

impl World {
    fn new() -> Self {
        Self {
            now: Cell::new(1_000_000),
            device_ahead_ms: Cell::new(0),
            alarms: RefCell::default(),
            reachable: Cell::new(true),
            delayed_events: Cell::new(true),
            silent: Cell::new(false),
            membership: RefCell::default(),
            delayed_leave: RefCell::default(),
            scheduled: Cell::new(0),
            key_messages: RefCell::default(),
            stable_key_messages: RefCell::default(),
            room_events: RefCell::default(),
            room_event_answer: Cell::new(Answer::Sent),
            room_event_requests: RefCell::default(),
            transactions: RefCell::default(),
            sticky_events: Cell::new(true),
            // What a call sends by default.
            expected_sticky_type: "m.rtc.member",
            sticky: RefCell::default(),
        }
    }

    /// Lets the homeserver do what has become due.
    fn tick(&self) {
        let mut delayed_leave = self.delayed_leave.borrow_mut();
        if let Some(due) = delayed_leave.take_if(|d| d.fires_at <= self.now.get()) {
            self.send_delayed(due.fires_at, due);
        }
    }

    fn send_delayed(&self, at: u64, delayed: DelayedLeave) {
        match delayed.sticky {
            Some(content) => drop(self.stick(ME, at, content)),
            None => *self.membership.borrow_mut() = Some((at, json!({}))),
        }
    }

    /// Puts a sticky membership event in the room and returns its ID.
    fn stick(&self, sender: &str, at: u64, content: Value) -> String {
        let mut sticky = self.sticky.borrow_mut();
        let event_id = format!("$sticky{}", sticky.len());
        sticky.push(StickyEvent {
            event_id: event_id.clone(),
            // Everyone goes by the names we are expected to.
            event_type: sticky::EventType::of(self.expected_sticky_type).unwrap(),
            sender: sender.to_owned(),
            origin_server_ts: at,
            sticky_duration_ms: sticky::MAX_STICKY_MS,
            sticky_until: at + sticky::MAX_STICKY_MS,
            content,
        });
        event_id
    }

    /// Who is in the call going by the sticky events, as someone sees it
    /// who has been given all of them.
    fn sticky_members(&self) -> Vec<Member> {
        self.tick();
        let mut roster = Roster::default();
        for event in self.sticky.borrow().iter() {
            roster.insert(event.clone());
        }
        roster.members(&Slot::room_call(), self.now.get())
    }

    fn request(&self) -> Result<(), Refused> {
        self.tick();
        if self.reachable.get() {
            Ok(())
        } else {
            Err(Refused(ErrorKind::Transient))
        }
    }

    fn joined(&self) -> bool {
        self.tick();
        let membership = self.membership.borrow();
        membership
            .as_ref()
            .is_some_and(|(_, content)| content != &json!({}))
    }

    /// The membership events in the room: ours if there is one, and those
    /// of the given others.
    fn room_state(&self, others: &[MemberEvent]) -> Vec<MemberEvent> {
        self.tick();
        let ours = self
            .membership
            .borrow()
            .clone()
            .map(|(ts, content)| MemberEvent {
                event_id: format!("$mine{ts}"),
                sender: ME.to_owned(),
                origin_server_ts: ts,
                content,
            });
        ours.into_iter().chain(others.iter().cloned()).collect()
    }
}

impl MatrixClient for &World {
    type Error = Refused;

    fn user_id(&self) -> &'static str {
        ME
    }

    fn device_id(&self) -> &'static str {
        "MYDEVICE"
    }

    fn send_state_event(
        &self,
        room_id: &str,
        event_type: &str,
        state_key: &str,
        content: Value,
    ) -> impl Future<Output = Result<String, Refused>> {
        assert_eq!(
            (room_id, event_type, state_key),
            (ROOM, "org.matrix.msc3401.call.member", STATE_KEY)
        );
        ready(self.request().map(|()| {
            *self.membership.borrow_mut() = Some((self.now.get(), content));
            format!("$mine{}", self.now.get())
        }))
    }

    fn send_sticky_event(
        &self,
        room_id: &str,
        event_type: &str,
        sticky_duration_ms: u64,
        content: Value,
    ) -> impl Future<Output = Result<String, Refused>> {
        assert_eq!(
            (room_id, event_type, sticky_duration_ms),
            (ROOM, self.expected_sticky_type, 3_600_000)
        );
        let sent = self.request().and_then(|()| {
            if !self.sticky_events.get() {
                return Err(Refused(ErrorKind::Unsupported));
            }
            Ok(self.stick(ME, self.now.get(), content))
        });
        ready(sent)
    }

    fn schedule_delayed_sticky_event(
        &self,
        room_id: &str,
        event_type: &str,
        sticky_duration_ms: u64,
        delay_ms: u64,
        content: Value,
        transaction_id: &str,
    ) -> impl Future<Output = Result<String, Refused>> {
        assert_ne!(transaction_id, "");
        assert_eq!(
            (room_id, event_type, sticky_duration_ms),
            (ROOM, self.expected_sticky_type, 3_600_000)
        );
        assert_eq!(content["member"]["membership"], "leave");
        let scheduled = self.request().and_then(|()| {
            if !self.sticky_events.get() || !self.delayed_events.get() {
                return Err(Refused(ErrorKind::Unsupported));
            }
            self.scheduled.set(self.scheduled.get() + 1);
            let delay_id = format!("delay{}", self.scheduled.get());
            *self.delayed_leave.borrow_mut() = Some(DelayedLeave {
                delay_id: delay_id.clone(),
                delay_ms,
                fires_at: self.now.get() + delay_ms,
                sticky: Some(content),
            });
            Ok(delay_id)
        });
        ready(scheduled)
    }

    fn rtc_transports(&self) -> impl Future<Output = Result<Vec<Transport>, Refused>> {
        let transport = json!({ "type": "livekit", "livekit_service_url": "https://jwt" });
        ready(Ok(vec![serde_json::from_value(transport).unwrap()]))
    }

    fn send_room_event(
        &self,
        room_id: &str,
        event_type: &str,
        content: Value,
        transaction_id: &str,
    ) -> impl Future<Output = Result<String, Refused>> {
        assert_eq!(room_id, ROOM);
        let mut requests = self.room_event_requests.borrow_mut();
        // The homeserver sends one event for a transaction ID, but only
        // knows those of requests that it carried out.
        let answer = self.room_event_answer.get();
        let sent = self.request().and_then(|()| match answer {
            Answer::Refused(kind) => Err(Refused(kind)),
            Answer::Sent | Answer::Lost => {
                let mut transactions = self.transactions.borrow_mut();
                if !transactions.iter().any(|known| known == transaction_id) {
                    transactions.push(transaction_id.to_owned());
                    let mut room_events = self.room_events.borrow_mut();
                    room_events.push((event_type.to_owned(), content));
                }
                Ok("$sent".to_owned())
            }
        });
        requests.push((self.now.get(), transaction_id.to_owned()));
        async move {
            if matches!(answer, Answer::Lost) {
                std::future::pending::<()>().await;
            }
            sent
        }
    }

    fn livekit_token(
        &self,
        _: &vermiculatum::livekit::TokenRequest,
    ) -> impl Future<Output = Result<String, Refused>> {
        ready(Err(Refused(ErrorKind::Unsupported)))
    }

    fn schedule_delayed_state_event(
        &self,
        room_id: &str,
        event_type: &str,
        state_key: &str,
        delay_ms: u64,
        content: Value,
        transaction_id: &str,
    ) -> impl Future<Output = Result<String, Refused>> {
        assert_ne!(transaction_id, "");
        assert_eq!(
            (room_id, event_type, state_key),
            (ROOM, "org.matrix.msc3401.call.member", STATE_KEY)
        );
        assert_eq!(content, json!({}));
        let scheduled = self.request().and_then(|()| {
            if !self.delayed_events.get() {
                return Err(Refused(ErrorKind::Unsupported));
            }
            self.scheduled.set(self.scheduled.get() + 1);
            let delay_id = format!("delay{}", self.scheduled.get());
            *self.delayed_leave.borrow_mut() = Some(DelayedLeave {
                delay_id: delay_id.clone(),
                delay_ms,
                fires_at: self.now.get() + delay_ms,
                sticky: None,
            });
            Ok(delay_id)
        });
        let silent = self.silent.get();
        async move {
            if silent {
                std::future::pending::<()>().await;
            }
            scheduled
        }
    }

    fn update_delayed_event(
        &self,
        delay_id: &str,
        action: DelayedEventAction,
    ) -> impl Future<Output = Result<(), Refused>> {
        let updated = self.request().and_then(|()| {
            let mut delayed_leave = self.delayed_leave.borrow_mut();
            let Some(found) = delayed_leave.as_mut().filter(|d| d.delay_id == delay_id) else {
                return Err(Refused(ErrorKind::Gone));
            };
            match action {
                DelayedEventAction::Restart => found.fires_at = self.now.get() + found.delay_ms,
                DelayedEventAction::Cancel => *delayed_leave = None,
                DelayedEventAction::Send => {
                    let due = delayed_leave.take().expect("it was found");
                    self.send_delayed(self.now.get(), due);
                }
            }
            Ok(())
        });
        ready(updated)
    }

    fn send_encrypted_to_device(
        &self,
        event_type: &str,
        recipients: &[Device],
        content: Value,
    ) -> impl Future<Output = Result<Vec<Device>, Refused>> {
        let key_messages = match event_type {
            "io.element.call.encryption_keys" => &self.key_messages,
            "m.rtc.encryption_key" => &self.stable_key_messages,
            other => panic!("unexpected to-device message of type {other}"),
        };
        ready(self.request().map(|()| {
            key_messages
                .borrow_mut()
                .push((recipients.to_vec(), content));
            Vec::new()
        }))
    }
}

struct Sleep<'a> {
    world: &'a World,
    until: u64,
}

impl Future for Sleep<'_> {
    type Output = ();

    fn poll(self: Pin<&mut Self>, _: &mut Context<'_>) -> Poll<()> {
        if self.world.now.get() >= self.until {
            return Poll::Ready(());
        }
        self.world.alarms.borrow_mut().push(self.until);
        Poll::Pending
    }
}

impl Runtime for &World {
    fn now_ms(&self) -> u64 {
        let now = self.now.get();
        now.saturating_add_signed(self.device_ahead_ms.get())
    }

    fn sleep(&self, duration_ms: u64) -> impl Future<Output = ()> {
        // What the timer of a browser can count.
        assert!(i32::try_from(duration_ms).is_ok(), "asleep {duration_ms}");
        Sleep {
            world: self,
            until: self.now.get() + duration_ms,
        }
    }
}

/// Lets `duration_ms` pass for a call, waking it whenever it asked to be.
/// Returns how the call ended, if it did.
fn pass<T>(
    world: &World,
    call: &mut Pin<&mut impl Future<Output = T>>,
    duration_ms: u64,
) -> Option<T> {
    let until = world.now.get() + duration_ms;
    loop {
        world.alarms.borrow_mut().clear();
        if let Poll::Ready(end) = call.as_mut().poll(&mut Context::from_waker(Waker::noop())) {
            return Some(end);
        }
        let next = world.alarms.borrow().iter().copied().min();
        match next.filter(|at| *at <= until) {
            Some(at) => world.now.set(at),
            None if world.now.get() < until => world.now.set(until),
            None => return None,
        }
    }
}

fn drain(events: &mut Events) -> Vec<Event> {
    let mut drained = Vec::new();
    while let Some(Some(event)) = events.next().now_or_never() {
        drained.push(event);
    }
    drained
}

fn statuses(events: &[Event]) -> Vec<Status> {
    let status = |event: &Event| match event {
        Event::Status(status) => Some(*status),
        _ => None,
    };
    events.iter().filter_map(status).collect()
}

fn media_keys(events: &[Event]) -> Vec<&MediaKey> {
    let mut keys = Vec::new();
    for event in events {
        if let Event::Key(key) = event {
            keys.push(key);
        }
    }
    keys
}

fn start(
    world: &World,
    keys: Option<keys::Config>,
) -> (
    Handle,
    Events,
    impl Future<Output = Result<(), call::Error<Refused>>>,
) {
    let config = Config {
        keys,
        ..Config::default()
    };
    call::start(
        world,
        world,
        ROOM.to_owned(),
        Slot::room_call(),
        false,
        config,
    )
}

fn other(user: &str, device: &str, ts: u64) -> MemberEvent {
    MemberEvent {
        event_id: format!("${user}{ts}"),
        sender: user.to_owned(),
        origin_server_ts: ts,
        content: json!({
            "application": "m.call",
            "call_id": "",
            "device_id": device,
            "focus_active": { "type": "livekit", "focus_selection": "multi_sfu" },
            "foci_preferred": [{ "type": "livekit", "livekit_service_url": "https://jwt" }],
        }),
    }
}

#[test]
fn stays_in_the_call_until_told_to_leave() {
    let world = World::new();
    let (handle, mut events, call) = start(&world, None);
    let mut call = pin!(call);

    assert!(pass(&world, &mut call, 60_000).is_none());
    assert!(world.joined());
    assert_eq!(world.scheduled.get(), 1);
    assert_eq!(
        statuses(&drain(&mut events)),
        [Status::Joining, Status::Joined]
    );

    handle.leave();
    assert!(matches!(pass(&world, &mut call, 1_000), Some(Ok(()))));
    assert!(!world.joined());
    assert!(world.delayed_leave.borrow().is_none());
    assert_eq!(
        statuses(&drain(&mut events)),
        [Status::Leaving, Status::Left]
    );
}

#[test]
fn leaves_when_the_handle_is_dropped() {
    let world = World::new();
    let (handle, _events, call) = start(&world, None);
    let mut call = pin!(call);
    assert!(pass(&world, &mut call, 1_000).is_none());
    assert!(world.joined());

    drop(handle);
    assert!(matches!(pass(&world, &mut call, 1_000), Some(Ok(()))));
    assert!(!world.joined());
}

#[test]
fn works_without_delayed_events() {
    let world = World::new();
    world.delayed_events.set(false);
    let (handle, _events, call) = start(&world, None);
    let mut call = pin!(call);
    assert!(pass(&world, &mut call, 60_000).is_none());
    assert!(world.joined());

    handle.leave();
    assert!(matches!(pass(&world, &mut call, 1_000), Some(Ok(()))));
    assert!(!world.joined());
}

#[test]
fn the_homeserver_ends_the_membership_of_a_device_that_vanished() {
    let world = World::new();
    let (_handle, _events, call) = start(&world, None);
    {
        let mut call = pin!(call);
        assert!(pass(&world, &mut call, 20_000).is_none());
        assert!(world.joined());
        // The device is gone from one moment to the next.
    }
    world.now.set(world.now.get() + 8_000);
    assert!(!world.joined());
}

#[test]
fn comes_back_after_being_out_of_reach() {
    let world = World::new();
    let (_handle, mut events, call) = start(&world, None);
    let mut call = pin!(call);
    assert!(pass(&world, &mut call, 20_000).is_none());
    drain(&mut events);

    world.reachable.set(false);
    assert!(pass(&world, &mut call, 30_000).is_none());
    assert!(!world.joined());
    assert_eq!(statuses(&drain(&mut events)), [Status::Disconnected]);

    world.reachable.set(true);
    assert!(pass(&world, &mut call, 5_000).is_none());
    assert!(world.joined());
    assert_eq!(
        statuses(&drain(&mut events)),
        [Status::Joining, Status::Joined]
    );
    assert_eq!(world.scheduled.get(), 2);
}

#[test]
fn renews_the_membership_before_it_lapses() {
    let world = World::new();
    let (handle, mut events, call) = start(&world, None);
    let mut call = pin!(call);
    assert!(pass(&world, &mut call, 1_000).is_none());
    let joined_at = world.membership.borrow().as_ref().unwrap().0;
    handle.room_state(world.room_state(&[]));

    let four_hours = 4 * 60 * 60 * 1000;
    assert!(pass(&world, &mut call, four_hours - 4_000).is_none());
    let (_, content) = world.membership.borrow().clone().unwrap();
    assert_eq!(content["created_ts"], joined_at);
    assert_eq!(content["expires"], 2 * four_hours);

    // To everyone it has been one membership all along.
    handle.room_state(world.room_state(&[]));
    assert!(pass(&world, &mut call, 60_000).is_none());
    let events = drain(&mut events);
    let member_lists: Vec<_> = events
        .iter()
        .filter_map(|event| match event {
            Event::Members(members) => Some(members),
            _ => None,
        })
        .collect();
    assert_eq!(member_lists.len(), 2);
    assert!(member_lists.iter().all(|members| members.len() == 1));
    assert!(
        member_lists
            .iter()
            .all(|members| members[0].created_ts == joined_at)
    );
}

#[test]
fn exchanges_media_keys_with_the_other_members() {
    let world = World::new();
    let (handle, mut events, call) = start(&world, Some(keys::Config::default()));
    let mut call = pin!(call);
    assert!(pass(&world, &mut call, 1_000).is_none());

    // We encrypt from the start, with a key nobody else has yet.
    let first = drain(&mut events);
    let [own] = media_keys(&first)[..] else {
        panic!("expected one key, got {first:?}");
    };
    assert!(own.own);
    assert_eq!(
        (own.index, own.livekit_identities.as_slice()),
        (0, &["@me:example.com:MYDEVICE".to_owned()][..])
    );
    assert!(world.key_messages.borrow().is_empty());
    let own_key = own.key.clone();

    // Someone joins a minute later, and gets a new key from us.
    assert!(pass(&world, &mut call, 60_000).is_none());
    let them = other("@them:example.com", "THEIRS", world.now.get());
    handle.room_state(world.room_state(std::slice::from_ref(&them)));
    assert!(pass(&world, &mut call, 100).is_none());
    {
        let key_messages = world.key_messages.borrow();
        let [(recipients, content)] = &key_messages[..] else {
            panic!("expected one key message, got {key_messages:?}");
        };
        assert_eq!(recipients.len(), 1);
        assert_eq!(
            (
                recipients[0].user_id.as_str(),
                recipients[0].device_id.as_str()
            ),
            ("@them:example.com", "THEIRS")
        );
        assert_eq!(content["room_id"], ROOM);
        assert_eq!(content["media_key"]["index"], 1);
        // A member in the room state reads only the older kind.
        assert!(world.stable_key_messages.borrow().is_empty());
    }
    assert_eq!(
        media_keys(&drain(&mut events)),
        [] as [&vermiculatum::keys::MediaKey; 0]
    );
    assert!(pass(&world, &mut call, 1_000).is_none());
    let second = drain(&mut events);
    let [own] = media_keys(&second)[..] else {
        panic!("expected one key, got {second:?}");
    };
    assert!(own.own && own.index == 1 && own.key != own_key);

    // Their key comes in.
    let content = json!({
        "room_id": ROOM,
        "member_id": "@them:example.com:THEIRS",
        "media_key": { "index": 0, "key": "c2VjcmV0" },
        "member": { "claimed_device_id": "THEIRS" },
    });
    handle.key_message("@them:example.com", Some("THEIRS"), content);
    assert!(pass(&world, &mut call, 100).is_none());
    let third = drain(&mut events);
    let [theirs] = media_keys(&third)[..] else {
        panic!("expected one key, got {third:?}");
    };
    assert!(!theirs.own);
    assert_eq!(theirs.key, b"secret");
    assert_eq!(theirs.livekit_identities, ["@them:example.com:THEIRS"]);

    // They leave, so we move to a key they do not have.
    handle.room_state(world.room_state(&[]));
    assert!(pass(&world, &mut call, 100).is_none());
    let fourth = drain(&mut events);
    let [own] = media_keys(&fourth)[..] else {
        panic!("expected one key, got {fourth:?}");
    };
    assert!(own.own && own.index == 2);
    assert_eq!(world.key_messages.borrow().len(), 1);
}

#[test]
fn a_member_is_gone_once_its_membership_has_lapsed() {
    let world = World::new();
    let (handle, mut events, call) = start(&world, None);
    let mut call = pin!(call);
    let mut them = other("@them:example.com", "THEIRS", world.now.get());
    them.content["expires"] = json!(10_000);
    handle.room_state(vec![them]);
    assert!(pass(&world, &mut call, 9_000).is_none());
    assert!(
        drain(&mut events)
            .iter()
            .any(|e| matches!(e, Event::Members(m) if m.len() == 1))
    );

    assert!(pass(&world, &mut call, 1_000).is_none());
    assert!(drain(&mut events).contains(&Event::Members(Vec::new())));
}

#[test]
fn sleeps_no_longer_than_a_timer_can_count() {
    let world = World::new();
    world.silent.set(true);
    let (handle, mut events, call) = start(&world, None);
    let mut call = pin!(call);
    // How long a membership lasts is for its sender to say.
    let mut them = other("@them:example.com", "THEIRS", world.now.get());
    them.content["expires"] = json!(u64::MAX);
    handle.room_state(vec![them]);

    assert!(pass(&world, &mut call, 1_000).is_none());
    assert!(
        drain(&mut events)
            .iter()
            .any(|e| matches!(e, Event::Members(m) if m.len() == 1))
    );
}

#[test]
fn does_not_start_without_a_transport() {
    let world = World::new();
    let transport = json!({ "type": "other" });
    let config = Config {
        transports: vec![serde_json::from_value(transport).unwrap()],
        ..Config::default()
    };
    let (_handle, _events, call) = call::start(
        &world,
        &world,
        ROOM.to_owned(),
        Slot::room_call(),
        false,
        config,
    );
    let mut call = pin!(call);
    let end = pass(&world, &mut call, 1_000);
    assert!(matches!(end, Some(Err(call::Error::NoTransport))));
    assert!(world.membership.borrow().is_none());
}

#[test]
fn rings_the_room_when_it_starts_the_call() {
    let world = World::new();
    let config = Config {
        notify: Some(vermiculatum::notification::Kind::Ring),
        ..Config::default()
    };
    let (handle, _events, call) = call::start(
        &world,
        &world,
        ROOM.to_owned(),
        Slot::room_call(),
        false,
        config,
    );
    let mut call = pin!(call);
    assert!(pass(&world, &mut call, 1_000).is_none());
    assert!(world.room_events.borrow().is_empty());

    // Once our membership is seen in the room, with nobody else there.
    handle.room_state(world.room_state(&[]));
    assert!(pass(&world, &mut call, 1_000).is_none());
    let room_events = world.room_events.borrow();
    let [(event_type, content)] = &room_events[..] else {
        panic!("expected one event, got {room_events:?}");
    };
    assert_eq!(event_type, "org.matrix.msc4075.rtc.notification");
    assert_eq!(content["notification_type"], "ring");
    assert_eq!(content["m.call.intent"], "video");
    assert_eq!(content["slot_id"], "m.call#ROOM");
    assert!(
        content["m.relates_to"]["event_id"]
            .as_str()
            .unwrap()
            .starts_with("$mine")
    );
}

#[test]
fn does_not_ring_for_a_call_that_was_already_going() {
    let world = World::new();
    let config = Config {
        notify: Some(vermiculatum::notification::Kind::Ring),
        ..Config::default()
    };
    let (handle, _events, call) = call::start(
        &world,
        &world,
        ROOM.to_owned(),
        Slot::room_call(),
        false,
        config,
    );
    let mut call = pin!(call);
    handle.room_state(vec![other("@them:example.com", "THEIRS", world.now.get())]);
    assert!(pass(&world, &mut call, 1_000).is_none());
    let them = other("@them:example.com", "THEIRS", world.now.get());
    handle.room_state(world.room_state(std::slice::from_ref(&them)));
    assert!(pass(&world, &mut call, 1_000).is_none());
    // Not even when they leave us alone in it.
    handle.room_state(world.room_state(&[]));
    assert!(pass(&world, &mut call, 1_000).is_none());
    assert!(world.room_events.borrow().is_empty());
}

/// Starts a call that rings the room if it is the first, with a sticky
/// event of someone else in the room that it cannot read.
fn start_ringing_beside_unreadable(
    world: &World,
) -> (
    Handle,
    impl Future<Output = Result<(), call::Error<Refused>>>,
) {
    let config = Config {
        notify: Some(vermiculatum::notification::Kind::Ring),
        ..Config::default()
    };
    let slot = Slot::room_call();
    let (handle, _events, call) = call::start(world, world, ROOM.to_owned(), slot, false, config);
    handle.unreadable_sticky_events(vec![Unreadable {
        event_id: "$encrypted".to_owned(),
        sender: "@them:example.com".to_owned(),
        origin_server_ts: world.now.get() - 60_000,
        sticky_until: world.now.get() + 30 * 60 * 1000,
    }]);
    (handle, call)
}

#[test]
fn does_not_wait_for_what_a_later_event_of_its_sender_took_the_place_of() {
    let world = World::new();
    let (handle, call) = start_ringing_beside_unreadable(&world);
    let mut call = pin!(call);
    // They left the call they were in, in the clear.
    let left = world.stick(
        "@them:example.com",
        world.now.get() - 30_000,
        sticky::leave_content(&Slot::room_call(), "theirs"),
    );
    handle.sticky_events(world.sticky.borrow().clone());
    assert!(pass(&world, &mut call, 1_000).is_none());
    handle.room_state(world.room_state(&[]));
    assert!(pass(&world, &mut call, 1).is_none());
    assert_eq!(world.room_events.borrow().len(), 1, "{left} took its place");
}

#[test]
fn does_not_ring_when_the_one_it_could_not_read_leaves_the_call_we_joined() {
    let world = World::new();
    let (handle, call) = start_ringing_beside_unreadable(&world);
    let mut call = pin!(call);
    assert!(pass(&world, &mut call, 1_000).is_none());
    handle.room_state(world.room_state(&[]));
    assert!(pass(&world, &mut call, 2_000).is_none());
    // They hang up while we are in their call, and their leave can be read:
    // it takes the place of their membership, but they were there, so the
    // call was not ours to announce.
    world.stick(
        "@them:example.com",
        world.now.get(),
        sticky::leave_content(&Slot::room_call(), "theirs"),
    );
    handle.sticky_events(world.sticky.borrow().clone());
    assert!(pass(&world, &mut call, 1).is_none());
    assert!(pass(&world, &mut call, 60_000).is_none());
    assert!(world.room_events.borrow().is_empty());
}

#[test]
fn does_not_ring_when_the_one_it_could_not_read_leaves_unreadably_too() {
    let world = World::new();
    let (handle, call) = start_ringing_beside_unreadable(&world);
    let mut call = pin!(call);
    assert!(pass(&world, &mut call, 1_000).is_none());
    handle.room_state(world.room_state(&[]));
    assert!(pass(&world, &mut call, 2_000).is_none());
    // They hang up, and we cannot read their leave either: that they sent
    // something after we came in still says they were there.
    handle.unreadable_sticky_events(vec![
        Unreadable {
            event_id: "$encrypted".to_owned(),
            sender: "@them:example.com".to_owned(),
            origin_server_ts: world.now.get() - 63_000,
            sticky_until: world.now.get() + 30 * 60 * 1000,
        },
        Unreadable {
            event_id: "$encrypted-leave".to_owned(),
            sender: "@them:example.com".to_owned(),
            origin_server_ts: world.now.get(),
            sticky_until: world.now.get() + 60 * 60 * 1000,
        },
    ]);
    assert!(pass(&world, &mut call, 1).is_none());
    assert!(pass(&world, &mut call, 60_000).is_none());
    assert!(world.room_events.borrow().is_empty());
}

#[test]
fn does_not_ring_for_a_member_it_could_read_only_later() {
    let world = World::new();
    let (handle, call) = start_ringing_beside_unreadable(&world);
    let mut call = pin!(call);
    assert!(pass(&world, &mut call, 1_000).is_none());
    handle.room_state(world.room_state(&[]));
    assert!(pass(&world, &mut call, 2_000).is_none());
    assert!(world.room_events.borrow().is_empty());

    // Its key came, or they sent their membership again for us.
    let them = other("@them:example.com", "THEIRS", world.now.get());
    handle.room_state(world.room_state(std::slice::from_ref(&them)));
    handle.unreadable_sticky_events(Vec::new());
    assert!(pass(&world, &mut call, 60_000).is_none());
    assert!(world.room_events.borrow().is_empty());
}

#[test]
fn rings_once_what_it_could_not_read_turns_out_to_be_no_member() {
    let world = World::new();
    let (handle, call) = start_ringing_beside_unreadable(&world);
    let mut call = pin!(call);
    assert!(pass(&world, &mut call, 1_000).is_none());
    handle.room_state(world.room_state(&[]));
    assert!(pass(&world, &mut call, 2_000).is_none());
    assert!(world.room_events.borrow().is_empty());

    handle.unreadable_sticky_events(Vec::new());
    assert!(pass(&world, &mut call, 1).is_none());
    assert_eq!(world.room_events.borrow().len(), 1);
}

#[test]
fn rings_after_a_while_when_what_it_cannot_read_stays_so() {
    let world = World::new();
    let (handle, call) = start_ringing_beside_unreadable(&world);
    let mut call = pin!(call);
    assert!(pass(&world, &mut call, 1_000).is_none());
    handle.room_state(world.room_state(&[]));
    assert!(pass(&world, &mut call, call::UNREADABLE_WAIT_MS - 1).is_none());
    assert!(world.room_events.borrow().is_empty());
    assert!(pass(&world, &mut call, 1).is_none());
    assert_eq!(world.room_events.borrow().len(), 1);
    assert!(pass(&world, &mut call, 60_000).is_none());
    assert_eq!(world.room_events.borrow().len(), 1);
}

/// Starts a call that rings the room, and lets it get as far as telling the
/// room, which the homeserver answers with `answer`.
fn start_ringing_into(
    world: &World,
    answer: Answer,
) -> (
    Handle,
    impl Future<Output = Result<(), call::Error<Refused>>>,
) {
    world.room_event_answer.set(answer);
    let config = Config {
        notify: Some(vermiculatum::notification::Kind::Ring),
        ..Config::default()
    };
    let slot = Slot::room_call();
    let (handle, _events, call) = call::start(world, world, ROOM.to_owned(), slot, false, config);
    (handle, call)
}

/// Lets the call join and see itself in the room, so that it rings.
/// Returns when it first tried to.
fn until_it_rings(
    world: &World,
    handle: &Handle,
    call: &mut Pin<&mut impl Future<Output = Result<(), call::Error<Refused>>>>,
) -> u64 {
    assert!(pass(world, call, 1_000).is_none());
    handle.room_state(world.room_state(&[]));
    assert!(pass(world, call, 0).is_none());
    let requests = world.room_event_requests.borrow();
    let [(at, _)] = &requests[..] else {
        panic!("expected one request, got {requests:?}");
    };
    *at
}

#[test]
fn rings_after_all_when_the_homeserver_was_away_for_a_moment() {
    let world = World::new();
    let (handle, call) = start_ringing_into(&world, Answer::Refused(ErrorKind::Transient));
    let mut call = pin!(call);
    let first = until_it_rings(&world, &handle, &mut call);
    assert!(pass(&world, &mut call, 4_000).is_none());
    assert!(world.room_events.borrow().is_empty());

    world.room_event_answer.set(Answer::Sent);
    assert!(pass(&world, &mut call, 60_000).is_none());
    let requests = world.room_event_requests.borrow();
    let at: Vec<u64> = requests.iter().map(|(at, _)| at - first).collect();
    assert_eq!(at, [0, 3_000, 6_000]);
    let room_events = world.room_events.borrow();
    let [(_, content)] = &room_events[..] else {
        panic!("expected one event, got {room_events:?}");
    };
    // It rings no longer than it would have, whichever clock the receiving
    // client goes by.
    assert_eq!(content["sender_ts"], first + 6_000);
    assert_eq!(content["lifetime"], 90_000 - 6_000);
}

#[test]
fn rings_once_when_the_answer_is_lost() {
    let world = World::new();
    let (handle, call) = start_ringing_into(&world, Answer::Lost);
    let mut call = pin!(call);
    let first = until_it_rings(&world, &handle, &mut call);
    assert!(pass(&world, &mut call, 20_000).is_none());
    world.room_event_answer.set(Answer::Sent);
    assert!(pass(&world, &mut call, 90_000).is_none());

    let requests = world.room_event_requests.borrow();
    let [(_, one), (again_at, again)] = &requests[..] else {
        panic!("expected two requests, got {requests:?}");
    };
    assert_eq!(one, again);
    assert_eq!(*again_at, first + 23_000);
    assert_eq!(world.room_events.borrow().len(), 1);
}

#[test]
fn waits_with_ringing_again_as_long_as_the_homeserver_asks() {
    let world = World::new();
    let limited = ErrorKind::RateLimited {
        retry_after_ms: Some(10_000),
    };
    let (handle, call) = start_ringing_into(&world, Answer::Refused(limited));
    let mut call = pin!(call);
    until_it_rings(&world, &handle, &mut call);
    world.room_event_answer.set(Answer::Sent);
    assert!(pass(&world, &mut call, 9_999).is_none());
    assert!(world.room_events.borrow().is_empty());
    assert!(pass(&world, &mut call, 1).is_none());
    assert_eq!(world.room_events.borrow().len(), 1);
}

#[test]
fn does_not_ring_again_after_a_refusal_that_will_stand() {
    let world = World::new();
    let (handle, call) = start_ringing_into(&world, Answer::Refused(ErrorKind::Permanent));
    let mut call = pin!(call);
    until_it_rings(&world, &handle, &mut call);
    world.room_event_answer.set(Answer::Sent);
    assert!(pass(&world, &mut call, 60_000).is_none());
    assert_eq!(world.room_event_requests.borrow().len(), 1);
    assert!(world.room_events.borrow().is_empty());
}

#[test]
fn stops_ringing_again_once_the_ring_would_be_over() {
    let world = World::new();
    let (handle, call) = start_ringing_into(&world, Answer::Refused(ErrorKind::Transient));
    let mut call = pin!(call);
    let first = until_it_rings(&world, &handle, &mut call);
    assert!(pass(&world, &mut call, 89_999).is_none());
    world.room_event_answer.set(Answer::Sent);
    assert!(pass(&world, &mut call, 60_000).is_none());
    let last = world.room_event_requests.borrow().last().unwrap().0;
    assert_eq!(last, first + 87_000);
    assert!(world.room_events.borrow().is_empty());
}

#[test]
fn does_not_ring_again_when_someone_joined_meanwhile() {
    let world = World::new();
    let (handle, call) = start_ringing_into(&world, Answer::Refused(ErrorKind::Transient));
    let mut call = pin!(call);
    until_it_rings(&world, &handle, &mut call);
    let them = other("@them:example.com", "THEIRS", world.now.get());
    handle.room_state(world.room_state(std::slice::from_ref(&them)));
    world.room_event_answer.set(Answer::Sent);
    assert!(pass(&world, &mut call, 10_000).is_none());
    // Not even when they leave us alone in it.
    handle.room_state(world.room_state(&[]));
    assert!(pass(&world, &mut call, 60_000).is_none());
    assert_eq!(world.room_event_requests.borrow().len(), 1);
}

#[test]
fn does_not_ring_again_after_leaving() {
    let world = World::new();
    let (handle, call) = start_ringing_into(&world, Answer::Refused(ErrorKind::Transient));
    let mut call = pin!(call);
    until_it_rings(&world, &handle, &mut call);
    // The leave does not get through at first either.
    world.reachable.set(false);
    handle.leave();
    assert!(pass(&world, &mut call, 4_000).is_none());
    world.room_event_answer.set(Answer::Sent);
    world.reachable.set(true);
    assert!(matches!(pass(&world, &mut call, 60_000), Some(Ok(()))));
    assert_eq!(world.room_event_requests.borrow().len(), 1);
}

/// Starts a call in sticky events that rings the room if it is the first.
fn start_sticky_ringing(
    world: &World,
) -> (
    Handle,
    impl Future<Output = Result<(), call::Error<Refused>>>,
) {
    let config = Config {
        membership: Format::Sticky,
        notify: Some(vermiculatum::notification::Kind::Ring),
        ..Config::default()
    };
    let slot = Slot::room_call();
    let (handle, _events, call) = call::start(world, world, ROOM.to_owned(), slot, false, config);
    (handle, call)
}

/// A sticky membership event that someone sent at `at`.
fn sticky_event(event_id: &str, sender: &str, at: u64, content: Value) -> StickyEvent {
    StickyEvent {
        event_id: event_id.to_owned(),
        event_type: sticky::EventType::Msc4143,
        sender: sender.to_owned(),
        origin_server_ts: at,
        sticky_duration_ms: sticky::MAX_STICKY_MS,
        sticky_until: at + sticky::MAX_STICKY_MS,
        content,
    }
}

/// The join and the leave of a device in a call of the room that was over
/// by `before`: it joined seven minutes earlier and left a minute later.
fn earlier_call(user: &str, device: &str, before: u64) -> (StickyEvent, StickyEvent) {
    let slot = Slot::room_call();
    let joined_at = before - 7 * 60 * 1000;
    let join = sticky::join_content(user, device, "earlier", &slot, &[], None);
    let leave = sticky::leave_content(&slot, "earlier");
    (
        sticky_event("$earlier-join", user, joined_at, join),
        sticky_event("$earlier-leave", user, joined_at + 60_000, leave),
    )
}

/// The notifications the call sent, and the ID of our sticky membership
/// event.
fn sticky_notifications(world: &World, handle: &Handle) -> (Vec<Value>, String) {
    let notifications = world
        .room_events
        .borrow()
        .iter()
        .map(|(_, c)| c.clone())
        .collect();
    let ours = world.sticky.borrow().iter().find_map(|event| {
        (event.content["sticky_key"] == handle.member_id()).then(|| event.event_id.clone())
    });
    (notifications, ours.expect("our membership was sent"))
}

/// Hands a call sticky events before its own membership goes out, as the
/// bridge hands it what matrix-rust-sdk kept of the room while the
/// homeserver is still to answer, and then lets the membership go out.
fn before_joining(
    world: &World,
    handle: &Handle,
    call: &mut Pin<&mut impl Future<Output = Result<(), call::Error<Refused>>>>,
    events: Vec<StickyEvent>,
) {
    world.reachable.set(false);
    handle.sticky_events(events);
    assert!(pass(world, call, 1_000).is_none());
    world.reachable.set(true);
    assert!(pass(world, call, 5_000).is_none());
    let sticky = world.sticky.borrow();
    assert!(
        sticky
            .iter()
            .any(|e| e.content["sticky_key"] == handle.member_id())
    );
}

#[test]
fn rings_beside_a_call_in_the_room_that_was_over_before_it_started() {
    let world = World::new();
    let (handle, call) = start_sticky_ringing(&world);
    let mut call = pin!(call);
    let (join, leave) = earlier_call(ME, "OLDDEVICE", world.now.get());
    handle.sticky_events(vec![join, leave]);
    assert!(pass(&world, &mut call, 60_000).is_none());
    let (notifications, ours) = sticky_notifications(&world, &handle);
    let [notification] = &notifications[..] else {
        panic!("expected one notification, got {notifications:?}");
    };
    assert_eq!(notification["m.relates_to"]["event_id"], ours);
}

#[test]
fn rings_when_the_leave_of_an_earlier_call_comes_after_its_join() {
    // As when matrix-rust-sdk keeps the join of a device of ours from an
    // earlier call, and sync brings its leave only after we started.
    let world = World::new();
    let (handle, call) = start_sticky_ringing(&world);
    let mut call = pin!(call);
    let (join, leave) = earlier_call(ME, "OLDDEVICE", world.now.get());
    before_joining(&world, &handle, &mut call, vec![join]);
    assert!(world.room_events.borrow().is_empty());
    handle.sticky_events(vec![leave]);
    assert!(pass(&world, &mut call, 60_000).is_none());
    let (notifications, ours) = sticky_notifications(&world, &handle);
    let [notification] = &notifications[..] else {
        panic!("expected one notification, got {notifications:?}");
    };
    assert_eq!(notification["notification_type"], "ring");
    assert_eq!(notification["m.relates_to"]["event_id"], ours);
}

#[test]
fn rings_when_someone_elses_leave_of_an_earlier_call_comes_late() {
    let world = World::new();
    let (handle, call) = start_sticky_ringing(&world);
    let mut call = pin!(call);
    let (join, leave) = earlier_call("@them:example.com", "THEIRS", world.now.get());
    before_joining(&world, &handle, &mut call, vec![join]);
    assert!(world.room_events.borrow().is_empty());
    handle.sticky_events(vec![leave]);
    assert!(pass(&world, &mut call, 60_000).is_none());
    assert_eq!(world.room_events.borrow().len(), 1);
}

#[test]
fn does_not_ring_when_someone_who_was_there_as_it_started_leaves() {
    let world = World::new();
    let started = world.now.get();
    let (handle, call) = start_sticky_ringing(&world);
    let mut call = pin!(call);
    let (join, _) = earlier_call("@them:example.com", "THEIRS", started);
    before_joining(&world, &handle, &mut call, vec![join]);
    // They hang up after we came in: they were in the call with us.
    let leave = sticky::leave_content(&Slot::room_call(), "earlier");
    let leave = sticky_event("$late-leave", "@them:example.com", started + 5_000, leave);
    handle.sticky_events(vec![leave]);
    assert!(pass(&world, &mut call, 60_000).is_none());
    assert!(world.room_events.borrow().is_empty());
}

#[test]
fn does_not_ring_when_someone_joins_and_leaves_before_it_could() {
    let world = World::new();
    let started = world.now.get();
    let (handle, call) = start_sticky_ringing(&world);
    let mut call = pin!(call);
    let slot = Slot::room_call();
    let join = sticky::join_content("@them:example.com", "THEIRS", "theirs", &slot, &[], None);
    let join = sticky_event("$their-join", "@them:example.com", started, join);
    let leave = sticky::leave_content(&slot, "theirs");
    let leave = sticky_event("$their-leave", "@them:example.com", started + 500, leave);
    // Both at once, the way a sync that was slow to come may bring them.
    before_joining(&world, &handle, &mut call, vec![join, leave]);
    assert!(pass(&world, &mut call, 60_000).is_none());
    assert!(world.room_events.borrow().is_empty());
}

#[test]
fn rings_beside_a_membership_of_its_own_device_that_did_not_end() {
    // The leave of an earlier call of this very device got lost: that
    // membership is no one else in the call.
    let world = World::new();
    let (handle, call) = start_sticky_ringing(&world);
    let mut call = pin!(call);
    let (join, _) = earlier_call(ME, "MYDEVICE", world.now.get());
    before_joining(&world, &handle, &mut call, vec![join]);
    assert!(pass(&world, &mut call, 60_000).is_none());
    assert_eq!(world.room_events.borrow().len(), 1);
}

#[test]
fn rings_when_the_room_state_leave_of_an_earlier_call_comes_late() {
    let world = World::new();
    let config = Config {
        notify: Some(vermiculatum::notification::Kind::Ring),
        ..Config::default()
    };
    let (handle, _events, call) = call::start(
        &world,
        &world,
        ROOM.to_owned(),
        Slot::room_call(),
        false,
        config,
    );
    let mut call = pin!(call);
    let started = world.now.get();
    let them = other("@them:example.com", "THEIRS", started - 7 * 60 * 1000);
    handle.room_state(world.room_state(std::slice::from_ref(&them)));
    assert!(pass(&world, &mut call, 1_000).is_none());
    handle.room_state(world.room_state(std::slice::from_ref(&them)));
    assert!(pass(&world, &mut call, 1_000).is_none());
    assert!(world.room_events.borrow().is_empty());

    let left = MemberEvent {
        event_id: "$them-left".to_owned(),
        sender: "@them:example.com".to_owned(),
        origin_server_ts: started - 6 * 60 * 1000,
        content: json!({}),
    };
    handle.room_state(world.room_state(&[left]));
    assert!(pass(&world, &mut call, 60_000).is_none());
    assert_eq!(world.room_events.borrow().len(), 1);
}

/// Starts a call on a device whose clock is that much ahead, in an application
/// that knows.
fn start_with_a_wrong_clock(
    world: &World,
    device_ahead_ms: i64,
    config: Config,
) -> (
    Handle,
    Events,
    impl Future<Output = Result<(), call::Error<Refused>>>,
) {
    // Late enough for a device whose clock is hours behind.
    world.now.set(1_000_000_000);
    world.device_ahead_ms.set(device_ahead_ms);
    let config = Config {
        homeserver_clock: HomeserverClock::ahead_by(move || -device_ahead_ms),
        ..config
    };
    let slot = Slot::room_call();
    call::start(world, world, ROOM.to_owned(), slot, false, config)
}

const HOUR_MS: i64 = 60 * 60 * 1000;

#[test]
fn sees_the_others_on_a_device_whose_clock_is_hours_ahead() {
    let world = World::new();
    let config = Config {
        keys: Some(keys::Config::default()),
        ..Config::default()
    };
    let (handle, mut events, call) = start_with_a_wrong_clock(&world, 5 * HOUR_MS, config);
    let mut call = pin!(call);
    assert!(pass(&world, &mut call, 1_000).is_none());
    let mut them = other("@them:example.com", "THEIRS", world.now.get());
    them.content["expires"] = json!(600_000);
    handle.room_state(world.room_state(&[them]));
    assert!(pass(&world, &mut call, 599_000).is_none());
    let seen = drain(&mut events);
    let users = |members: &Vec<Member>| -> Vec<String> {
        members.iter().map(|m| m.user_id.clone()).collect()
    };
    let last = member_lists(&seen).last().map(|members| users(members));
    assert_eq!(last.unwrap(), [ME, "@them:example.com"]);
    assert_eq!(world.key_messages.borrow().len(), 1);

    // They are gone when their membership lapses, not hours after.
    assert!(pass(&world, &mut call, 2_000).is_none());
    let seen = drain(&mut events);
    let last = member_lists(&seen).last().map(|members| users(members));
    assert_eq!(last.unwrap(), [ME]);
}

#[test]
fn renews_the_membership_in_time_on_a_device_whose_clock_is_wrong() {
    for device_ahead_ms in [-2 * HOUR_MS, 0, 2 * HOUR_MS] {
        let world = World::new();
        let config = Config::default();
        let (handle, mut events, call) = start_with_a_wrong_clock(&world, device_ahead_ms, config);
        let mut call = pin!(call);
        assert!(pass(&world, &mut call, 1_000).is_none());
        let joined_at = world.membership.borrow().as_ref().unwrap().0;
        for _ in 0..9 * 60 * 20 {
            handle.room_state(world.room_state(&[]));
            assert!(pass(&world, &mut call, 3_000).is_none());
            // To everyone it has been one membership all along.
            let (_, content) = world.membership.borrow().clone().unwrap();
            let started = content["created_ts"].as_u64().unwrap_or(joined_at);
            let lapses_at = started + content["expires"].as_u64().unwrap();
            assert_eq!(started, joined_at, "{device_ahead_ms}");
            assert!(lapses_at > world.now.get(), "{device_ahead_ms}");
        }
        let (_, content) = world.membership.borrow().clone().unwrap();
        assert_eq!(content["expires"], 3 * 4 * HOUR_MS);
        assert!(
            member_lists(&drain(&mut events))
                .iter()
                .all(|members| members.len() == 1)
        );
    }
}

/// How often the room is told of a call on a device whose clock is that much
/// ahead, when someone hung up so long after it started, or before.
fn rings_beside_a_leave(device_ahead_ms: i64, format: Format, left_after_ms: i64) -> usize {
    let world = World::new();
    let config = Config {
        membership: format,
        notify: Some(vermiculatum::notification::Kind::Ring),
        ..Config::default()
    };
    let (handle, _events, call) = start_with_a_wrong_clock(&world, device_ahead_ms, config);
    let mut call = pin!(call);
    let started = world.now.get();
    let left_at = started.saturating_add_signed(left_after_ms);
    let user = "@them:example.com";
    match format {
        Format::Sticky => {
            let (mut join, mut leave) = earlier_call(user, "THEIRS", started);
            leave.origin_server_ts = left_at;
            for event in [&mut join, &mut leave] {
                let until = event.origin_server_ts + sticky::MAX_STICKY_MS;
                event.sticky_until = until.saturating_add_signed(device_ahead_ms);
            }
            before_joining(&world, &handle, &mut call, vec![join]);
            handle.sticky_events(vec![leave]);
        }
        Format::RoomState => {
            let them = other(user, "THEIRS", started - 60_000);
            for _ in 0..2 {
                handle.room_state(world.room_state(std::slice::from_ref(&them)));
                assert!(pass(&world, &mut call, 1_000).is_none());
            }
            let left = MemberEvent {
                event_id: "$them-left".to_owned(),
                origin_server_ts: left_at,
                content: json!({}),
                ..them
            };
            handle.room_state(world.room_state(&[left]));
        }
    }
    assert!(pass(&world, &mut call, 60_000).is_none());
    let room_events = world.room_events.borrow();
    for (_, notification) in room_events.iter() {
        // What it says of when it was sent is right to whoever gets it.
        let sent = notification["sender_ts"].as_u64().unwrap();
        assert!((started..started + 60_000).contains(&sent), "{sent}");
    }
    room_events.len()
}

#[test]
fn rings_when_calling_back_at_once_on_a_device_whose_clock_is_wrong() {
    for format in [Format::Sticky, Format::RoomState] {
        for device_ahead_ms in [-13_000, 0, 13_000, 5 * HOUR_MS] {
            // Someone hung up five seconds before we called: an earlier call.
            assert_eq!(
                rings_beside_a_leave(device_ahead_ms, format, -5_000),
                1,
                "{format:?} {device_ahead_ms}"
            );
            // Someone hung up after we came in: they were in the call with us.
            assert_eq!(
                rings_beside_a_leave(device_ahead_ms, format, 1_500),
                0,
                "{format:?} {device_ahead_ms}"
            );
        }
    }
}

fn start_sticky(
    world: &World,
    keys: Option<keys::Config>,
) -> (
    Handle,
    Events,
    impl Future<Output = Result<(), call::Error<Refused>>>,
) {
    let config = Config {
        keys,
        membership: Format::Sticky,
        ..Config::default()
    };
    let slot = Slot::room_call();
    call::start(world, world, ROOM.to_owned(), slot, false, config)
}

fn member_lists(events: &[Event]) -> Vec<&Vec<Member>> {
    let mut lists = Vec::new();
    for event in events {
        if let Event::Members(members) = event {
            lists.push(members);
        }
    }
    lists
}

#[test]
fn joins_and_leaves_with_sticky_events() {
    let world = World::new();
    let (handle, mut events, call) = start_sticky(&world, None);
    let mut call = pin!(call);

    assert!(pass(&world, &mut call, 60_000).is_none());
    // Nothing went into the state of the room.
    assert!(world.membership.borrow().is_none());
    let members = world.sticky_members();
    assert_eq!(members.len(), 1);
    assert_eq!(members[0].member_id, handle.member_id());
    assert_eq!(
        (&*members[0].user_id, &*members[0].device_id),
        (ME, "MYDEVICE")
    );
    assert_eq!(world.scheduled.get(), 1);
    // We count ourselves in without waiting to be handed our own event.
    let events_so_far = drain(&mut events);
    assert_eq!(statuses(&events_so_far), [Status::Joining, Status::Joined]);
    let lists = member_lists(&events_so_far);
    assert_eq!(lists.last().unwrap().len(), 1);
    assert_eq!(lists.last().unwrap()[0].format, Format::Sticky);

    // Being handed it after all changes nothing.
    handle.sticky_events(world.sticky.borrow().clone());
    assert!(pass(&world, &mut call, 60_000).is_none());
    assert_eq!(member_lists(&drain(&mut events)).len(), 0);

    handle.leave();
    assert!(matches!(pass(&world, &mut call, 1_000), Some(Ok(()))));
    assert_eq!(world.sticky_members(), []);
    assert!(world.delayed_leave.borrow().is_none());
    let last = world.sticky.borrow().last().cloned().unwrap();
    assert_eq!(last.content["member"]["membership"], "leave");
    assert_eq!(last.content["sticky_key"], handle.member_id());
    // By default under the stable name, which World checks, and with the
    // room call spelled as matrix-js-sdk spells it.
    assert_eq!(last.content["slot_id"], "m.call#ROOM");
}

#[test]
fn sticky_membership_keeps_its_event_type_through_renewal_and_leave() {
    let names = [
        (sticky::EventType::Stable, "m.rtc.member", "m.call#ROOM"),
        (
            sticky::EventType::Msc4143,
            "org.matrix.msc4143.rtc.member",
            "m.call#ROOM",
        ),
    ];
    for (event_type, expected_sticky_type, slot_id) in names {
        for delayed in [false, true] {
            sends_one_event_type(event_type, expected_sticky_type, slot_id, delayed);
        }
    }
}

/// Joins, renews and leaves in sticky events of `event_type`, by the leave
/// the homeserver was given if `delayed`, and checks the names on the wire.
fn sends_one_event_type(
    event_type: sticky::EventType,
    expected_sticky_type: &'static str,
    slot_id: &str,
    delayed: bool,
) {
    let world = World {
        expected_sticky_type,
        ..World::new()
    };
    world.delayed_events.set(delayed);
    let config = Config {
        membership: Format::Sticky,
        sticky_event_type: event_type,
        notify: Some(vermiculatum::notification::Kind::Ring),
        ..Config::default()
    };
    let (handle, _events, call) = call::start(
        &world,
        &world,
        ROOM.to_owned(),
        Slot::room_call(),
        false,
        config,
    );
    let mut call = pin!(call);
    assert!(pass(&world, &mut call, sticky::MAX_STICKY_MS).is_none());
    assert_eq!(world.sticky_members().len(), 1);
    assert_eq!(world.delayed_leave.borrow().is_some(), delayed);

    if delayed {
        // Stop polling the client and let the scheduled leave fire.
        let fires_at = world.delayed_leave.borrow().as_ref().unwrap().fires_at;
        world.now.set(fires_at);
        world.tick();
    } else {
        handle.leave();
        assert!(matches!(pass(&world, &mut call, 1_000), Some(Ok(()))));
    }
    assert_eq!(world.sticky_members(), []);
    let events = world.sticky.borrow();
    let [join, renew, leave] = &events[..] else {
        panic!("expected a join, a renewal, and a leave");
    };
    assert_eq!(join.content["member"]["membership"], "join");
    assert_eq!(join.content["slot_id"], slot_id);
    assert_eq!(join.content, renew.content);
    assert_eq!(leave.content["member"]["membership"], "leave");
    assert_eq!(leave.content["slot_id"], slot_id);
    assert_eq!(leave.content["sticky_key"], handle.member_id());
    let notices = world.room_events.borrow();
    assert_eq!(notices.len(), 1);
    assert_eq!(notices[0].1["slot_id"], slot_id);
}

#[test]
fn every_sticky_join_has_a_member_id_of_its_own() {
    let world = World::new();
    let (first, ..) = start_sticky(&world, None);
    let (second, ..) = start_sticky(&world, None);
    assert_ne!(first.member_id(), second.member_id());
    // In room state the id is the device, as deployed clients expect.
    let (in_state, ..) = start(&world, None);
    assert_eq!(in_state.member_id(), "@me:example.com:MYDEVICE");
}

#[test]
fn renews_a_sticky_membership_before_it_stops_being_sticky() {
    let world = World::new();
    let (handle, mut events, call) = start_sticky(&world, None);
    let mut call = pin!(call);
    assert!(pass(&world, &mut call, 1_000).is_none());
    let joined_at = world.sticky.borrow()[0].origin_server_ts;
    handle.sticky_events(world.sticky.borrow().clone());

    let hour = sticky::MAX_STICKY_MS;
    assert!(pass(&world, &mut call, hour - 7_000).is_none());
    assert_eq!(world.sticky.borrow().len(), 1);
    assert!(pass(&world, &mut call, 2_000).is_none());
    assert_eq!(world.sticky.borrow().len(), 2);
    // The same membership, sent again.
    let sent = world.sticky.borrow().clone();
    assert_eq!(sent[0].content, sent[1].content);

    // It never lapsed, and to everyone it has been one membership.
    handle.sticky_events(sent);
    assert!(pass(&world, &mut call, 2 * hour).is_none());
    assert_eq!(world.sticky.borrow().len(), 4);
    let events = drain(&mut events);
    let lists = member_lists(&events);
    assert!(lists.len() > 1);
    assert!(lists.iter().all(|members| members.len() == 1));
    assert!(
        lists
            .iter()
            .all(|members| members[0].created_ts == joined_at)
    );
}

#[test]
fn the_homeserver_ends_the_sticky_membership_of_a_device_that_vanished() {
    let world = World::new();
    let (_handle, _events, call) = start_sticky(&world, None);
    {
        let mut call = pin!(call);
        assert!(pass(&world, &mut call, 20_000).is_none());
        assert_eq!(world.sticky_members().len(), 1);
    }
    world.now.set(world.now.get() + 8_000);
    assert_eq!(world.sticky_members(), []);
}

#[test]
fn comes_back_with_sticky_events_after_being_out_of_reach() {
    let world = World::new();
    let (handle, mut events, call) = start_sticky(&world, None);
    let mut call = pin!(call);
    assert!(pass(&world, &mut call, 20_000).is_none());
    handle.sticky_events(world.sticky.borrow().clone());
    assert!(pass(&world, &mut call, 1_000).is_none());
    drain(&mut events);

    world.reachable.set(false);
    assert!(pass(&world, &mut call, 30_000).is_none());
    assert_eq!(world.sticky_members(), []);
    assert_eq!(statuses(&drain(&mut events)), [Status::Disconnected]);

    world.reachable.set(true);
    assert!(pass(&world, &mut call, 5_000).is_none());
    // Back under the id it had, so that its keys still fit.
    let members = world.sticky_members();
    assert_eq!(members.len(), 1);
    assert_eq!(members[0].member_id, handle.member_id());
    assert_eq!(
        statuses(&drain(&mut events)),
        [Status::Joining, Status::Joined]
    );
    assert_eq!(world.scheduled.get(), 2);
}

#[test]
fn rejoins_when_the_homeserver_ended_the_sticky_membership_behind_our_back() {
    let world = World::new();
    let (handle, _events, call) = start_sticky(&world, None);
    let mut call = pin!(call);
    assert!(pass(&world, &mut call, 20_000).is_none());
    handle.sticky_events(world.sticky.borrow().clone());
    assert!(pass(&world, &mut call, 100).is_none());

    // A leave of ours that we never sent.
    let leave = sticky::leave_content(&Slot::room_call(), handle.member_id());
    world.stick(ME, world.now.get(), leave);
    assert_eq!(world.sticky_members(), []);
    handle.sticky_events(world.sticky.borrow().clone());
    assert!(pass(&world, &mut call, 1_000).is_none());
    assert_eq!(world.sticky_members().len(), 1);
}

#[test]
fn fails_on_a_homeserver_without_sticky_events() {
    let world = World::new();
    world.sticky_events.set(false);
    let (_handle, _events, call) = start_sticky(&world, None);
    let mut call = pin!(call);
    let end = pass(&world, &mut call, 60_000);
    assert!(matches!(
        end,
        Some(Err(call::Error::Membership(ErrorKind::Unsupported)))
    ));
    assert_eq!(world.sticky.borrow().len(), 0);
    assert!(world.delayed_leave.borrow().is_none());
}

#[test]
fn sees_members_in_both_formats_and_exchanges_keys_with_them() {
    let world = World {
        expected_sticky_type: "m.rtc.member",
        ..World::new()
    };
    let config = Config {
        keys: Some(keys::Config::default()),
        membership: Format::Sticky,
        sticky_event_type: sticky::EventType::Stable,
        ..Config::default()
    };
    let (handle, mut events, call) = call::start(
        &world,
        &world,
        ROOM.to_owned(),
        Slot::room_call(),
        false,
        config,
    );
    let mut call = pin!(call);
    assert!(pass(&world, &mut call, 1_000).is_none());

    // One in sticky events, one in room state, and one in both.
    let transport: Transport =
        serde_json::from_value(json!({ "type": "livekit", "url": "wss://sfu" })).unwrap();
    let slot = Slot::room_call();
    let join = |user, device, id| {
        sticky::join_content(
            user,
            device,
            id,
            &slot,
            std::slice::from_ref(&transport),
            None,
        )
    };
    let now = world.now.get();
    world.stick("@a:example.com", now, join("@a:example.com", "A", "ida"));
    world.stick("@c:example.com", now, join("@c:example.com", "C", "idc"));
    handle.sticky_events(world.sticky.borrow().clone());
    handle.room_state(vec![
        other("@b:example.com", "B", now),
        other("@c:example.com", "C", now),
    ]);
    assert!(pass(&world, &mut call, 5_000).is_none());

    let events_so_far = drain(&mut events);
    let members = member_lists(&events_so_far).last().copied().unwrap();
    let mut seen: Vec<_> = members
        .iter()
        .map(|m| (m.device_id.as_str(), m.format, m.member_id.as_str()))
        .collect();
    seen.sort_unstable_by_key(|member| member.0);
    assert_eq!(
        seen,
        [
            ("A", Format::Sticky, "ida"),
            ("B", Format::RoomState, "@b:example.com:B"),
            ("C", Format::Sticky, "idc"),
            ("MYDEVICE", Format::Sticky, handle.member_id()),
        ]
    );
    // Our key went to all three, under the id of our membership: under the
    // older name to the one in room state, and under the stable name to
    // the two whose membership is an m.rtc.member event.
    let key_messages = world.key_messages.borrow();
    let [(recipients, _)] = &key_messages[..] else {
        panic!("expected one key message, got {key_messages:?}");
    };
    assert_eq!(
        recipients
            .iter()
            .map(|d| (d.user_id.as_str(), d.device_id.as_str()))
            .collect::<Vec<_>>(),
        [("@b:example.com", "B")]
    );
    assert_eq!(key_messages[0].1["member"]["id"], handle.member_id());
    assert_eq!(key_messages[0].1["session"]["call_id"], "");
    let (recipients, stable) = the_stable_key_message(&world);
    assert_eq!(recipients, ["A", "C"]);
    assert_eq!(stable["member_id"], handle.member_id());
    assert_eq!(
        stable["media_key"]["index"],
        key_messages[0].1["media_key"]["index"]
    );

    // A key of the sticky member is matched to it by its member id.
    let own_key = &key_messages[0].1;
    let mut theirs = own_key.clone();
    theirs["member_id"] = "ida".into();
    theirs["member"] = json!({ "id": "ida", "claimed_device_id": "A" });
    theirs["device_id"] = "A".into();
    drop(key_messages);
    handle.key_message("@a:example.com", Some("A"), theirs);
    assert!(pass(&world, &mut call, 100).is_none());
    let drained = drain(&mut events);
    let received: Vec<_> = media_keys(&drained)
        .into_iter()
        .filter(|k| !k.own)
        .collect();
    assert_eq!(received.len(), 1);
    assert_eq!(
        received[0].livekit_identities,
        [vermiculatum::livekit::participant_identity(
            "@a:example.com",
            "ida"
        )]
    );

    // So is one under the stable name.
    takes_a_stable_key_of_c(&world, &handle, &mut call, &mut events);
}

/// The one key message under the name MSC4143 gives it: the devices it went
/// to, sorted, and its content.
fn the_stable_key_message(world: &World) -> (Vec<String>, Value) {
    let stable = world.stable_key_messages.borrow();
    let [(recipients, content)] = &stable[..] else {
        panic!("expected one stable key message, got {stable:?}");
    };
    let mut devices: Vec<_> = recipients.iter().map(|d| d.device_id.clone()).collect();
    devices.sort_unstable();
    (devices, content.clone())
}

/// Hands the call a key of @c:example.com, member `idc`, under the stable
/// name, which says no device: the one it was encrypted by counts.
fn takes_a_stable_key_of_c<T>(
    world: &World,
    handle: &Handle,
    call: &mut Pin<&mut impl Future<Output = T>>,
    events: &mut Events,
) {
    let stable = json!({
        "room_id": ROOM,
        "member_id": "idc",
        "media_key": { "index": 4, "key": "c2VjcmV0" },
    });
    handle.stable_key_message("@c:example.com", Some("C"), stable);
    assert!(pass(world, call, 100).is_none());
    let drained = drain(events);
    let received: Vec<_> = media_keys(&drained)
        .into_iter()
        .filter(|k| !k.own)
        .collect();
    let [theirs] = received[..] else {
        panic!("expected one key, got {received:?}");
    };
    assert_eq!(
        (
            theirs.device_id.as_str(),
            theirs.index,
            theirs.key.as_slice()
        ),
        ("C", 4, &b"secret"[..])
    );
    assert_eq!(
        theirs.livekit_identities,
        [vermiculatum::livekit::participant_identity(
            "@c:example.com",
            "idc"
        )]
    );
}

#[test]
fn sticky_members_do_not_count_in_a_closed_slot() {
    let world = World::new();
    // In room state ourselves, so that the slot does not concern us.
    let (handle, mut events, call) = start(&world, None);
    let mut call = pin!(call);
    let slot = Slot::room_call();
    let join = sticky::join_content("@a:example.com", "A", "ida", &slot, &[], None);
    world.stick("@a:example.com", world.now.get(), join);
    handle.sticky_events(world.sticky.borrow().clone());
    handle.room_state(vec![other("@b:example.com", "B", world.now.get())]);
    assert!(pass(&world, &mut call, 1_000).is_none());
    let count = |events: &mut Events| member_lists(&drain(events)).last().map(|m| m.len());
    assert_eq!(count(&mut events), Some(2));

    handle.slot_event(Some(slot.closed_content()));
    assert!(pass(&world, &mut call, 1_000).is_none());
    assert_eq!(count(&mut events), Some(1));
    // We stay: memberships in room state are not the slot's business.
    assert!(world.joined());

    handle.slot_event(Some(slot.open_content(true)));
    assert!(pass(&world, &mut call, 1_000).is_none());
    assert_eq!(count(&mut events), Some(2));
    handle.slot_event(None);
    assert!(pass(&world, &mut call, 1_000).is_none());
    assert_eq!(count(&mut events), None);
}

#[test]
fn leaves_a_slot_that_is_closed_when_its_membership_is_sticky() {
    let world = World::new();
    let (handle, mut events, call) = start_sticky(&world, None);
    let mut call = pin!(call);
    handle.slot_event(Some(Slot::room_call().open_content(false)));
    assert!(pass(&world, &mut call, 20_000).is_none());
    assert_eq!(world.sticky_members().len(), 1);
    drain(&mut events);

    handle.slot_event(Some(Slot::room_call().closed_content()));
    assert!(matches!(pass(&world, &mut call, 1_000), Some(Ok(()))));
    assert_eq!(world.sticky_members(), []);
    let events = drain(&mut events);
    assert!(events.contains(&Event::SlotClosed));
    assert_eq!(statuses(&events), [Status::Leaving, Status::Left]);
}

/// Runs a call with media keys and two others in it, one per format, of
/// whom `gone` turns out not to be in the room. Returns the devices in the
/// call before that and after, those that got the key we use after, and the
/// devices in the call once they are back in the room.
fn with_someone_not_in_the_room(gone: &str) -> [Vec<String>; 4] {
    let world = World::new();
    let (handle, mut events, call) = start_sticky(&world, Some(keys::Config::default()));
    let mut call = pin!(call);
    let now = world.now.get();
    let slot = Slot::room_call();
    let join = sticky::join_content("@a:example.com", "A", "ida", &slot, &[], None);
    handle.sticky_events(vec![sticky_event("$a", "@a:example.com", now, join)]);
    handle.room_state(vec![other("@b:example.com", "B", now)]);
    let members = |events: &mut Events| -> Vec<String> {
        let drained = drain(events);
        let last = member_lists(&drained).last().copied().unwrap();
        let mut devices: Vec<_> = last.iter().map(|m| m.device_id.clone()).collect();
        devices.sort();
        devices
    };
    // Well past the time in which a new key is not replaced.
    assert!(pass(&world, &mut call, 30_000).is_none());
    let before = members(&mut events);

    world.key_messages.borrow_mut().clear();
    handle.not_in_room([gone.to_owned()]);
    assert!(pass(&world, &mut call, 5_000).is_none());
    let after = members(&mut events);
    let sent = world.key_messages.borrow();
    let recipients = sent.iter().flat_map(|(recipients, _)| recipients);
    let got_key = recipients.map(|d| d.device_id.clone()).collect();
    drop(sent);

    handle.not_in_room([]);
    assert!(pass(&world, &mut call, 5_000).is_none());
    [before, after, got_key, members(&mut events)]
}

#[test]
fn someone_who_is_not_in_the_room_is_not_in_the_call_and_gets_no_key() {
    let devices = |of: &[&str]| of.iter().map(ToString::to_string).collect::<Vec<_>>();
    let all = devices(&["A", "B", "MYDEVICE"]);
    assert_eq!(
        with_someone_not_in_the_room("@a:example.com"),
        [
            all.clone(),
            devices(&["B", "MYDEVICE"]),
            devices(&["B"]),
            all.clone()
        ]
    );
    assert_eq!(
        with_someone_not_in_the_room("@b:example.com"),
        [
            all.clone(),
            devices(&["A", "MYDEVICE"]),
            devices(&["A"]),
            all
        ]
    );
}

#[test]
fn does_not_wait_with_ringing_for_someone_who_is_not_in_the_room() {
    let world = World::new();
    let (handle, call) = start_ringing_beside_unreadable(&world);
    let mut call = pin!(call);
    handle.not_in_room(["@them:example.com".to_owned()]);
    assert!(pass(&world, &mut call, 1_000).is_none());
    handle.room_state(world.room_state(&[]));
    assert!(pass(&world, &mut call, 1).is_none());
    assert_eq!(world.room_events.borrow().len(), 1);
}
