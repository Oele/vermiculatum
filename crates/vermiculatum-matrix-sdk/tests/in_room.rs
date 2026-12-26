//! Whose membership of the call counts, by who is in the room, against a
//! homeserver that exists only in this file.

mod common;

use std::path::Path;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use futures_util::StreamExt;
use matrix_sdk::config::SyncSettings;
use matrix_sdk::ruma::{MilliSecondsSinceUnixEpoch, room_id};
use matrix_sdk::{Client, Room};
use matrix_sdk_base::crypto::encrypt_room_key_export;
use matrix_sdk_base::crypto::olm::ExportedRoomKey;
use matrix_sdk_base::crypto::store::MemoryStore;
use matrix_sdk_base::crypto::vodozemac::megolm::{
    GroupSession, InboundGroupSession, SessionConfig,
};
use matrix_sdk_base::crypto::vodozemac::{
    Curve25519PublicKey, Curve25519SecretKey, Ed25519SecretKey,
};
use serde_json::{Value, json};
use vermiculatum::call::{Config, Event};
use vermiculatum::{Slot, keys, room_state};
use vermiculatum_matrix_sdk::{Call, join};
use wiremock::matchers::{method, path, path_regex};
use wiremock::{Mock, MockServer, ResponseTemplate};

const ROOM: &str = "!room:example.org";
const BOB: &str = "@bob:example.org";
const CAROL: &str = "@carol:example.org";

fn event(id: &str, kind: &str, sender: &str, content: &Value) -> Value {
    json!({
        "event_id": id, "type": kind, "sender": sender, "content": content,
        "origin_server_ts": MilliSecondsSinceUnixEpoch::now(),
    })
}

fn state_event(id: &str, kind: &str, key: &str, sender: &str, content: &Value) -> Value {
    let mut event = event(id, kind, sender, content);
    event["state_key"] = key.into();
    event
}

fn room_member(user: &str, membership: &str) -> Value {
    let id = format!("${membership}{user}");
    let content = json!({ "membership": membership });
    state_event(&id, "m.room.member", user, user, &content)
}

/// A membership of the call in the state of the room.
fn in_state(user: &str) -> Value {
    let content = json!({
        "application": "m.call", "call_id": "", "device_id": "PHONE", "foci_preferred": [],
        "focus_active": { "type": "livekit", "focus_selection": "multi_sfu" },
    });
    let key = format!("_{user}_PHONE_m.call");
    state_event(
        &format!("$state{user}"),
        room_state::EVENT_TYPE,
        &key,
        user,
        &content,
    )
}

/// A membership of the call in a sticky event.
fn sticky(user: &str) -> Value {
    let content = json!({
        "slot_id": "m.call#ROOM", "sticky_key": "id",
        "member": { "id": "id", "membership": "join", "device_id": "PHONE" },
        "application": { "type": "m.call" },
        "transports": { "published": [], "can_subscribe": [] },
    });
    let mut event = event(&format!("$sticky{user}"), "m.rtc.member", user, &content);
    event["sticky"] = json!({ "duration_ms": 3_600_000 });
    event
}

/// A homeserver with one room of ours, and our client.
struct World {
    server: MockServer,
    client: Client,
    /// Where the client has its keys.
    crypto_store: Arc<MemoryStore>,
    syncs: AtomicUsize,
}

impl World {
    /// `state` is what the client is told of the room besides that it is in
    /// it itself.
    async fn new(room_version: &str, state: Vec<Value>) -> Self {
        let server = MockServer::start().await;
        Mock::given(method("GET"))
            .and(path("/_matrix/client/versions"))
            .respond_with(ResponseTemplate::new(200).set_body_json(json!({
                "versions": ["v1.11"], "unstable_features": {},
            })))
            .mount(&server)
            .await;
        Mock::given(method("GET"))
            .and(path_regex(r"/state/m\.room\.encryption/?$"))
            .respond_with(ResponseTemplate::new(404).set_body_json(json!({
                "errcode": "M_NOT_FOUND", "error": "No room encryption",
            })))
            .mount(&server)
            .await;
        Mock::given(method("PUT"))
            .and(path_regex(r"/state/org\.matrix\.msc3401\.call\.member/"))
            .respond_with(ResponseTemplate::new(200).set_body_json(json!({ "event_id": "$ours" })))
            .mount(&server)
            .await;
        let crypto_store = Arc::new(MemoryStore::new());
        let client = common::client(&server, crypto_store.clone()).await;
        let us = client.user_id().unwrap().to_string();
        let create = json!({ "creator": BOB, "room_version": room_version });
        let mut all = vec![
            state_event("$create", "m.room.create", "", BOB, &create),
            room_member(&us, "join"),
        ];
        all.extend(state);
        let world = Self {
            server,
            client,
            crypto_store,
            syncs: AtomicUsize::new(0),
        };
        world.sync(all, vec![], false).await;
        world
    }

    async fn sync(&self, state: Vec<Value>, timeline: Vec<Value>, limited: bool) {
        let response = json!({
            // The SDK skips a batch that it had already.
            "next_batch": format!("batch-{}", self.syncs.fetch_add(1, Ordering::Relaxed)),
            "rooms": { "join": { (ROOM): {
                "state": { "events": state },
                "timeline": { "events": timeline, "limited": limited, "prev_batch": "prev" }
            } } }
        });
        let _mock = Mock::given(method("GET"))
            .and(path_regex(r"/sync$"))
            .respond_with(ResponseTemplate::new(200).set_body_json(response))
            .mount_as_scoped(&self.server)
            .await;
        self.client
            .sync_once(SyncSettings::default())
            .await
            .unwrap();
    }

    /// What the homeserver answers next when asked for the member list, as
    /// often as `times`.
    async fn member_list(&self, response: ResponseTemplate, times: u64) {
        Mock::given(method("GET"))
            .and(path_regex(r"/rooms/[^/]+/members$"))
            .respond_with(response)
            .up_to_n_times(times)
            .expect(times)
            .mount(&self.server)
            .await;
    }

    fn room(&self) -> Room {
        self.client.get_room(room_id!("!room:example.org")).unwrap()
    }

    async fn join(&self, media_keys: bool) -> Call {
        let transport =
            serde_json::from_value(json!({ "type": "livekit", "url": "wss://sfu.example.org" }))
                .unwrap();
        let config = Config {
            transports: vec![transport],
            keys: media_keys.then(keys::Config::default),
            ..Config::default()
        };
        join(&self.room(), Slot::room_call(), Some(config))
            .await
            .unwrap()
    }
}

fn members<const N: usize>(mut list: [Value; N]) -> ResponseTemplate {
    for member in &mut list {
        member["room_id"] = ROOM.into();
    }
    ResponseTemplate::new(200).set_body_json(json!({ "chunk": list.as_slice() }))
}

/// Follows the call until those in it are `users`, and then for a moment to
/// see that it stays so.
async fn settles_on(call: &mut Call, users: &[&str]) {
    let mut now: Vec<String> = Vec::new();
    let mut wait = Duration::from_secs(20);
    loop {
        match tokio::time::timeout(wait, call.events().next()).await {
            Ok(Some(Event::Members(members))) => {
                now = members.into_iter().map(|member| member.user_id).collect();
                now.sort();
                let there = now == users;
                wait = Duration::from_millis(if there { 300 } else { 20_000 });
            }
            Ok(Some(_)) => {}
            Ok(None) => panic!("the call ended"),
            Err(_) => return assert_eq!(now, users),
        }
    }
}

#[tokio::test]
async fn someone_who_is_banned_is_out_of_the_call_in_either_format() {
    let world = World::new(
        "11",
        vec![room_member(BOB, "join"), room_member(CAROL, "join")],
    )
    .await;
    let mut call = world.join(false).await;
    world
        .sync(vec![], vec![sticky(BOB), in_state(CAROL)], false)
        .await;
    settles_on(&mut call, &[BOB, CAROL]).await;
    world
        .sync(vec![], vec![room_member(BOB, "ban")], false)
        .await;
    settles_on(&mut call, &[CAROL]).await;
    world
        .sync(vec![], vec![room_member(CAROL, "leave")], false)
        .await;
    settles_on(&mut call, &[]).await;
}

// The homeserver need not tell a client that loads members lazily of those
// who left.
#[tokio::test]
async fn with_media_keys_only_those_in_the_room_count() {
    let world = World::new("11", vec![in_state(BOB), in_state(CAROL)]).await;
    let list = members([room_member(BOB, "leave"), room_member(CAROL, "join")]);
    world.member_list(list, 1).await;
    let mut call = world.join(true).await;
    settles_on(&mut call, &[CAROL]).await;
}

#[tokio::test]
async fn without_media_keys_the_member_list_is_not_needed() {
    let world = World::new("11", vec![in_state(BOB), in_state(CAROL)]).await;
    Mock::given(method("GET"))
        .and(path_regex(r"/members$"))
        .respond_with(members([]))
        .expect(0)
        .mount(&world.server)
        .await;
    let mut call = world.join(false).await;
    settles_on(&mut call, &[BOB, CAROL]).await;
}

#[tokio::test]
async fn those_the_client_does_not_know_follow_once_the_member_list_is_there() {
    let world = World::new("11", vec![in_state(BOB), in_state(CAROL)]).await;
    let refusal = json!({ "errcode": "M_FORBIDDEN", "error": "Not now" });
    let refused = ResponseTemplate::new(403).set_body_json(refusal);
    world.member_list(refused, 1).await;
    // Refused, the call does not wait for it.
    let started = std::time::Instant::now();
    let mut call = world.join(true).await;
    assert!(started.elapsed() < Duration::from_secs(2));
    let list = members([room_member(BOB, "ban"), room_member(CAROL, "join")]);
    world.member_list(list, 1).await;
    settles_on(&mut call, &[CAROL]).await;
}

#[tokio::test]
async fn someone_who_left_while_sync_skipped_something_is_out_of_the_call() {
    let world = World::new("11", vec![in_state(BOB), in_state(CAROL)]).await;
    let list = members([room_member(BOB, "join"), room_member(CAROL, "join")]);
    world.member_list(list, 1).await;
    let mut call = world.join(true).await;
    settles_on(&mut call, &[BOB, CAROL]).await;
    let list = members([room_member(BOB, "leave"), room_member(CAROL, "join")]);
    world.member_list(list, 1).await;
    world.sync(vec![], vec![], true).await;
    settles_on(&mut call, &[CAROL]).await;
}

/// Whether Bob stays in the call when Carol sends this redaction in a room
/// of this version.
async fn bob_stays(room_version: &str, at_the_top: Option<&str>, in_content: Option<&str>) -> bool {
    let there = vec![room_member(BOB, "join"), room_member(CAROL, "join")];
    let world = World::new(room_version, there).await;
    let mut call = world.join(false).await;
    world
        .sync(vec![], vec![sticky(BOB), in_state(CAROL)], false)
        .await;
    settles_on(&mut call, &[BOB, CAROL]).await;
    let mut redaction = event("$redaction", "m.room.redaction", CAROL, &json!({}));
    if let Some(redacts) = at_the_top {
        redaction["redacts"] = redacts.into();
    }
    if let Some(redacts) = in_content {
        redaction["content"]["redacts"] = redacts.into();
    }
    world.sync(vec![], vec![redaction], false).await;
    let next = tokio::time::timeout(Duration::from_millis(500), async {
        while let Some(event) = call.events().next().await {
            if let Event::Members(members) = event {
                return members;
            }
        }
        panic!("the call ended");
    });
    match next.await {
        Ok(members) => members.iter().any(|member| member.user_id == BOB),
        Err(_) => true,
    }
}

#[tokio::test]
async fn a_redaction_counts_only_where_the_room_version_has_it() {
    let bob = Some("$sticky@bob:example.org");
    assert!(!bob_stays("10", bob, None).await);
    assert!(bob_stays("10", None, bob).await);
    assert!(bob_stays("10", Some("$other"), bob).await);
    assert!(!bob_stays("11", None, bob).await);
    assert!(bob_stays("11", bob, Some("$other")).await);
}

/// Encrypts events as a member of the room does, for our client to decrypt.
struct Sender {
    session: GroupSession,
    identity_key: String,
    /// What decrypts all that this encrypts.
    room_key: ExportedRoomKey,
}

impl Sender {
    fn new() -> Self {
        let session = GroupSession::new(SessionConfig::version_1());
        let inbound = InboundGroupSession::new(&session.session_key(), SessionConfig::version_1());
        let identity = Curve25519SecretKey::new();
        let identity_key = Curve25519PublicKey::from(&identity).to_base64();
        let ed25519 = Ed25519SecretKey::new().public_key().to_base64();
        let room_key = serde_json::from_value(json!({
            "algorithm": "m.megolm.v1.aes-sha2", "room_id": ROOM,
            "sender_key": identity_key, "session_id": session.session_id(),
            "session_key": inbound.export_at_first_known_index().to_base64(),
            "sender_claimed_keys": { "ed25519": ed25519 },
            "forwarding_curve25519_key_chain": [],
        }));
        Self {
            session,
            identity_key,
            room_key: room_key.unwrap(),
        }
    }

    async fn give_key_to(&self, client: &Client) {
        let export =
            encrypt_room_key_export(std::slice::from_ref(&self.room_key), "passphrase", 1).unwrap();
        let name = client.user_id().unwrap().as_str().replace(':', "-");
        let path = Path::new(env!("CARGO_TARGET_TMPDIR")).join(name);
        std::fs::write(&path, export).unwrap();
        let encryption = client.encryption();
        let import = encryption.import_room_keys(path.clone(), "passphrase");
        assert_eq!(import.await.unwrap().imported_count, 1);
        std::fs::remove_file(path).unwrap();
    }

    /// The event that `payload` is in, from Carol.
    fn encrypt(&mut self, id: &str, mut payload: Value) -> Value {
        payload["room_id"] = ROOM.into();
        let ciphertext = self.session.encrypt(payload.to_string()).to_base64();
        let content = json!({
            "algorithm": "m.megolm.v1.aes-sha2", "ciphertext": ciphertext,
            "sender_key": self.identity_key, "device_id": "PHONE",
            "session_id": self.session.session_id(),
        });
        event(id, "m.room.encrypted", CAROL, &content)
    }
}

/// Whether a key is found that comes after another process has used the keys
/// of the client, as the one that shows notifications on iOS does. The
/// client starts over with them then. With `held` something in the app
/// still has what it had before.
async fn finds_a_late_key(held: bool) {
    let there = [BOB, CAROL].map(|user| room_member(user, "join"));
    let world = World::new("11", there.to_vec()).await;
    let app = world.client.encryption();
    app.enable_cross_process_store_lock("app".to_owned())
        .await
        .unwrap();
    let mut call = world.join(false).await;

    let mut sender = Sender::new();
    let mut membership = sticky(CAROL);
    let sticky_part = membership["sticky"].take();
    let mut carol = sender.encrypt("$carol", membership);
    carol["sticky"] = sticky_part;
    world.sync(vec![], vec![sticky(BOB), carol], false).await;
    settles_on(&mut call, &[BOB]).await;

    let mut before = std::pin::pin!(app.room_keys_received_stream().await.unwrap());
    let device = app.get_own_device().await.unwrap().unwrap();
    let device = held.then_some(device);
    let notifications = common::client(&world.server, world.crypto_store.clone()).await;
    let theirs = notifications.encryption();
    theirs
        .enable_cross_process_store_lock("notifications".to_owned())
        .await
        .unwrap();
    drop(theirs.spin_lock_store(None).await.unwrap());
    drop(app.spin_lock_store(None).await.unwrap());

    sender.give_key_to(&world.client).await;
    settles_on(&mut call, &[BOB, CAROL]).await;
    // What listened before was not told of the key.
    let told = tokio::time::timeout(Duration::from_millis(100), before.next()).await;
    assert_eq!(told.is_err(), held);
    assert!(told.ok().flatten().is_none());
    drop(device);
}

#[tokio::test]
async fn a_late_key_is_found_after_the_client_started_over() {
    finds_a_late_key(false).await;
}

#[tokio::test]
async fn a_late_key_is_found_when_something_holds_on_to_what_was_before() {
    finds_a_late_key(true).await;
}

#[tokio::test]
async fn nobody_can_fill_the_call() {
    let there = [BOB, CAROL].map(|user| room_member(user, "join"));
    let world = World::new("11", there.to_vec()).await;
    let mut call = world.join(false).await;
    let many = |user: &str, n: u64| {
        let mut state = in_state(user);
        state["event_id"] = format!("$state{n}{user}").into();
        state["state_key"] = format!("_{user}_PHONE{n}_m.call").into();
        state["content"]["device_id"] = format!("PHONE{n}").into();
        let mut sticky = sticky(user);
        sticky["event_id"] = format!("$sticky{n}{user}").into();
        sticky["content"]["sticky_key"] = format!("id{n}").into();
        sticky["content"]["member"]["id"] = format!("id{n}").into();
        sticky["content"]["member"]["device_id"] = format!("TABLET{n}").into();
        [state, sticky]
    };
    let mut events = many(BOB, 0).to_vec();
    events.extend((0..200).flat_map(|n| many(CAROL, n)));
    world.sync(vec![], events, false).await;

    // As many of Carol as a user can have in each format.
    let there = [vec![BOB; 2], vec![CAROL; 2 * 64]].concat();
    settles_on(&mut call, &there).await;
}
