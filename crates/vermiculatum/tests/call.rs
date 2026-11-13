//! A call run against a homeserver that exists only in this file, on a
//! clock that only moves when the test says so.

use std::cell::{Cell, RefCell};
use std::future::{Future, ready};
use std::pin::{Pin, pin};
use std::task::{Context, Poll, Waker};

use futures_util::{FutureExt, StreamExt};
use serde_json::{Value, json};
use vermiculatum::call::{self, Config, Event, Events, Handle, Runtime};
use vermiculatum::keys::{self, MediaKey};
use vermiculatum::room_state::MemberEvent;
use vermiculatum::upkeep::Status;
use vermiculatum::{
    ClientError, DelayedEventAction, Device, ErrorKind, MatrixClient, Slot, Transport,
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
}

/// The clock, and the homeserver as far as it concerns our device.
struct World {
    now: Cell<u64>,
    /// When the sleepers that are waiting want to be woken.
    alarms: RefCell<Vec<u64>>,
    reachable: Cell<bool>,
    delayed_events: Cell<bool>,
    /// The content of our membership event and when it was sent.
    membership: RefCell<Option<(u64, Value)>>,
    delayed_leave: RefCell<Option<DelayedLeave>>,
    scheduled: Cell<u32>,
    key_messages: RefCell<Vec<(Vec<Device>, Value)>>,
    room_events: RefCell<Vec<(String, Value)>>,
}

impl World {
    fn new() -> Self {
        Self {
            now: Cell::new(1_000_000),
            alarms: RefCell::default(),
            reachable: Cell::new(true),
            delayed_events: Cell::new(true),
            membership: RefCell::default(),
            delayed_leave: RefCell::default(),
            scheduled: Cell::new(0),
            key_messages: RefCell::default(),
            room_events: RefCell::default(),
        }
    }

    /// Lets the homeserver do what has become due.
    fn tick(&self) {
        let mut delayed_leave = self.delayed_leave.borrow_mut();
        if let Some(due) = delayed_leave.take_if(|d| d.fires_at <= self.now.get()) {
            *self.membership.borrow_mut() = Some((due.fires_at, json!({})));
        }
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

    fn rtc_transports(&self) -> impl Future<Output = Result<Vec<Transport>, Refused>> {
        let transport = json!({ "type": "livekit", "livekit_service_url": "https://jwt" });
        ready(Ok(vec![serde_json::from_value(transport).unwrap()]))
    }

    fn send_room_event(
        &self,
        room_id: &str,
        event_type: &str,
        content: Value,
    ) -> impl Future<Output = Result<String, Refused>> {
        assert_eq!(room_id, ROOM);
        ready(self.request().map(|()| {
            let mut room_events = self.room_events.borrow_mut();
            room_events.push((event_type.to_owned(), content));
            "$sent".to_owned()
        }))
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
            });
            Ok(delay_id)
        });
        ready(scheduled)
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
                    *delayed_leave = None;
                    *self.membership.borrow_mut() = Some((self.now.get(), json!({})));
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
        assert_eq!(event_type, "io.element.call.encryption_keys");
        ready(self.request().map(|()| {
            let mut key_messages = self.key_messages.borrow_mut();
            key_messages.push((recipients.to_vec(), content));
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
        self.now.get()
    }

    fn sleep(&self, duration_ms: u64) -> impl Future<Output = ()> {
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
