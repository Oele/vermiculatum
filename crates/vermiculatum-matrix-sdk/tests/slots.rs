//! A stable room call as its slot state changes in sync.

mod common;

use std::sync::Arc;
use std::time::Duration;

use futures_util::StreamExt;
use matrix_sdk::Client;
use matrix_sdk::config::SyncSettings;
use matrix_sdk::ruma::{MilliSecondsSinceUnixEpoch, room_id};
use serde_json::{Value, json};
use vermiculatum::call::{Config, Event};
use vermiculatum::upkeep::Status;
use vermiculatum::{Slot, room_state};
use vermiculatum_matrix_sdk::{Call, Format, StickyEventType, join};
use wiremock::matchers::{body_partial_json, method, path, path_regex};
use wiremock::{Mock, MockServer, ResponseTemplate};

const ROOM: &str = "!room:example.org";
const BOB: &str = "@bob:example.org";

fn state_event(id: &str, ty: &str, key: &str, content: &Value) -> Value {
    json!({
        "event_id": id, "type": ty, "state_key": key, "sender": BOB,
        "origin_server_ts": MilliSecondsSinceUnixEpoch::now(), "content": content,
    })
}

fn slot_event(id: &str, key: &str, status: &str) -> Value {
    state_event(
        id,
        "m.rtc.slot",
        key,
        &json!({
            "status": status, "application": {"type": "m.call"}
        }),
    )
}

async fn sync_room(
    server: &MockServer,
    client: &Client,
    batch: &str,
    state: Vec<Value>,
    timeline: Vec<Value>,
) {
    let response = json!({
        "next_batch": batch,
        "rooms": { "join": { (ROOM): {
            "state": { "events": state },
            "timeline": { "events": timeline, "limited": false, "prev_batch": "prev" }
        } } }
    });
    let _mock = Mock::given(method("GET"))
        .and(path_regex(r"/sync$"))
        .respond_with(ResponseTemplate::new(200).set_body_json(response))
        .mount_as_scoped(server)
        .await;
    client.sync_once(SyncSettings::default()).await.unwrap();
}

async fn next_event(call: &mut Call) -> Event {
    tokio::time::timeout(Duration::from_secs(5), call.events().next())
        .await
        .expect("call should report the update")
        .expect("call still running")
}

#[tokio::test]
async fn stable_call_uses_open_uppercase_slot_for_sync_and_its_sfu_token() {
    let server = MockServer::start().await;
    Mock::given(method("GET"))
        .and(path("/_matrix/client/versions"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({
            "versions": ["v1.11"], "unstable_features": {
                "org.matrix.msc4143.stable": true, "org.matrix.msc4354.stable": true,
            }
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
        .and(path_regex(r"/send/m\.rtc\.member/[^/]+$"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({"event_id": "$membership"})))
        .mount(&server)
        .await;
    Mock::given(method("POST"))
        .and(path("/_matrix/client/v1/rtc/livekit/get_token"))
        .and(body_partial_json(
            json!({"room_id": ROOM, "slot_id": "m.call#ROOM"}),
        ))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({"jwt": "room-token"})))
        .expect(1)
        .mount(&server)
        .await;

    let client = common::client(&server, Arc::default()).await;
    let user = client.user_id().unwrap().as_str();
    let initial = vec![
        state_event(
            "$create",
            "m.room.create",
            "",
            &json!({"creator": BOB, "room_version": "10"}),
        ),
        state_event("$me", "m.room.member", user, &json!({"membership": "join"})),
        state_event("$bob", "m.room.member", BOB, &json!({"membership": "join"})),
        slot_event("$open", "m.call#ROOM", "open"),
        slot_event("$stale", "m.call#room", "closed"),
    ];
    sync_room(&server, &client, "one", initial, vec![]).await;
    let room = client.get_room(room_id!("!room:example.org")).unwrap();
    let transport =
        serde_json::from_value(json!({"type": "m.livekit", "url": "wss://sfu.example.org"}))
            .unwrap();
    let config = Config {
        membership: Format::Sticky,
        sticky_event_type: StickyEventType::Stable,
        transports: vec![transport],
        ..Config::default()
    };
    let mut call = join(&room, Slot::room_call(), Some(config)).await.unwrap();
    loop {
        match next_event(&mut call).await {
            Event::Status(Status::Joined) => break,
            Event::SlotClosed => panic!("the stale lowercase state closed the call at join"),
            _ => {}
        }
    }
    assert_eq!(call.own_sfu().await.unwrap().jwt, "room-token");

    sync_room(
        &server,
        &client,
        "two",
        vec![],
        vec![slot_event("$stale2", "m.call#room", "closed")],
    )
    .await;
    // A membership arriving after the alias update is still delivered to this call.
    let member = state_event(
        "$bob-call",
        room_state::EVENT_TYPE,
        "_@bob:example.org_PHONE_m.call",
        &json!({
            "application": "m.call", "call_id": "", "device_id": "PHONE", "foci_preferred": [],
            "focus_active": {"type": "livekit", "focus_selection": "multi_sfu"},
        }),
    );
    sync_room(&server, &client, "three", vec![], vec![member]).await;
    loop {
        match next_event(&mut call).await {
            Event::Members(members) if members.iter().any(|member| member.user_id == BOB) => break,
            Event::SlotClosed => panic!("the updated lowercase state closed the call"),
            _ => {}
        }
    }

    sync_room(
        &server,
        &client,
        "four",
        vec![],
        vec![slot_event("$closed", "m.call#ROOM", "closed")],
    )
    .await;
    while !matches!(next_event(&mut call).await, Event::SlotClosed) {}
    call.ended().await.unwrap();
}
