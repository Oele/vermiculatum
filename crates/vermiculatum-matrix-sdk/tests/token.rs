//! How a call gets the token for its own SFU from a homeserver that cannot
//! always give one.

mod common;

use std::sync::Arc;
use std::time::{Duration, Instant};

use futures_util::StreamExt;
use matrix_sdk::config::SyncSettings;
use matrix_sdk::ruma::room_id;
use serde_json::json;
use vermiculatum::call::{Config, Event};
use vermiculatum::upkeep::Status;
use vermiculatum::{ClientError, ErrorKind, Member, Slot, room_state};
use vermiculatum_matrix_sdk::{Call, Error, Format, join};
use wiremock::matchers::{method, path, path_regex};
use wiremock::{Mock, MockServer, ResponseTemplate};

const ROOM: &str = "!room:example.org";
const TOKEN: &str = "/_matrix/client/v1/rtc/livekit/get_token";

/// A call in the room of a homeserver that has no answer for a token yet.
async fn call(server: &MockServer) -> Call {
    let ok = |body| ResponseTemplate::new(200).set_body_json(body);
    Mock::given(method("GET"))
        .and(path("/_matrix/client/versions"))
        .respond_with(ok(json!({
            "versions": ["v1.11"], "unstable_features": { "org.matrix.msc4354": true }
        })))
        .mount(server)
        .await;
    Mock::given(method("GET"))
        .and(path_regex(r"/state/m\.room\.encryption/?$"))
        .respond_with(ResponseTemplate::new(404).set_body_json(json!({
            "errcode": "M_NOT_FOUND", "error": "No room encryption",
        })))
        .mount(server)
        .await;
    Mock::given(method("PUT"))
        .respond_with(ok(json!({ "event_id": "$membership" })))
        .mount(server)
        .await;
    let client = common::client(server, Arc::default()).await;
    let me = client.user_id().unwrap().to_string();
    Mock::given(method("GET"))
        .and(path_regex(r"/sync$"))
        .respond_with(ok(json!({
            "next_batch": "one",
            "rooms": { "join": { (ROOM): { "state": { "events": [
                {
                    "event_id": "$create", "type": "m.room.create", "state_key": "",
                    "sender": me, "origin_server_ts": 1,
                    "content": { "creator": me, "room_version": "10" },
                },
                {
                    "event_id": "$me", "type": "m.room.member", "state_key": me,
                    "sender": me, "origin_server_ts": 1,
                    "content": { "membership": "join" },
                },
            ] } } } },
        })))
        .mount(server)
        .await;
    client.sync_once(SyncSettings::default()).await.unwrap();
    let room = client.get_room(room_id!("!room:example.org")).unwrap();
    let transport = json!({ "type": "m.livekit", "url": "wss://sfu.example.org" });
    let config = Config {
        membership: Format::Sticky,
        transports: vec![serde_json::from_value(transport).unwrap()],
        ..Config::default()
    };
    join(&room, Slot::room_call(), Some(config)).await.unwrap()
}

/// Has the homeserver refuse a token `times` times.
async fn refuse(server: &MockServer, times: u64, refusal: ResponseTemplate) {
    Mock::given(method("POST"))
        .and(path(TOKEN))
        .respond_with(refusal)
        .up_to_n_times(times)
        .expect(times)
        .mount(server)
        .await;
}

async fn grant(server: &MockServer) {
    Mock::given(method("POST"))
        .and(path(TOKEN))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({ "jwt": "at-last" })))
        .mount(server)
        .await;
}

fn unreachable() -> ResponseTemplate {
    ResponseTemplate::new(502).set_body_json(json!({
        "errcode": "M_UNKNOWN", "error": "The SFU could not be reached.",
    }))
}

#[tokio::test]
async fn a_homeserver_that_cannot_give_a_token_just_then_is_asked_again() {
    let server = MockServer::start().await;
    let call = call(&server).await;
    refuse(&server, 2, unreachable()).await;
    grant(&server).await;
    assert_eq!(call.own_sfu().await.unwrap().jwt, "at-last");
}

#[tokio::test]
async fn the_wait_a_homeserver_asks_for_is_kept_to() {
    let server = MockServer::start().await;
    let call = call(&server).await;
    let limit = json!({ "errcode": "M_LIMIT_EXCEEDED", "error": "", "retry_after_ms": 1_500 });
    refuse(&server, 1, ResponseTemplate::new(429).set_body_json(limit)).await;
    grant(&server).await;
    let asked = Instant::now();
    assert_eq!(call.own_sfu().await.unwrap().jwt, "at-last");
    assert!(asked.elapsed().as_millis() >= 1_500);
}

/// The application learns soon what is wrong where asking again is of no use,
/// or not within the time that it can be kept waiting.
#[tokio::test]
async fn a_refusal_that_will_not_pass_is_told_at_once() {
    let server = MockServer::start().await;
    let call = call(&server).await;
    let limit = json!({ "errcode": "M_LIMIT_EXCEEDED", "error": "", "retry_after_ms": 60_000 });
    let forbidden = json!({ "errcode": "M_FORBIDDEN", "error": "Not in the room" });
    for (status, body, kind) in [
        (403, forbidden, ErrorKind::Permanent),
        (
            429,
            limit,
            ErrorKind::RateLimited {
                retry_after_ms: Some(60_000),
            },
        ),
    ] {
        refuse(
            &server,
            1,
            ResponseTemplate::new(status).set_body_json(body),
        )
        .await;
        let asked = Instant::now();
        let error: Error = call.own_sfu().await.unwrap_err();
        assert_eq!(error.kind(), kind);
        assert!(asked.elapsed().as_millis() < 400);
    }
}

#[tokio::test]
async fn a_homeserver_that_stays_unable_is_given_up_on() {
    let server = MockServer::start().await;
    let call = call(&server).await;
    Mock::given(method("POST"))
        .and(path(TOKEN))
        .respond_with(unreachable())
        .mount(&server)
        .await;
    let asked = Instant::now();
    let error = call.own_sfu().await.unwrap_err();
    assert_eq!(error.kind(), ErrorKind::Transient);
    assert!(asked.elapsed().as_secs() < 10);
}

/// An application is not held up while it asks: what happens in the call
/// goes on coming in, and the user can leave.
#[tokio::test]
async fn a_call_goes_on_and_can_be_left_while_its_sfu_is_asked_for() {
    let server = MockServer::start().await;
    let mut call = call(&server).await;
    Mock::given(method("POST"))
        .and(path(TOKEN))
        .respond_with(unreachable())
        .mount(&server)
        .await;
    let sfus = call.sfus();
    let asking = tokio::spawn(async move { sfus.own_sfu().await });
    let soon = Duration::from_secs(5);
    tokio::time::timeout(soon, async {
        while !matches!(
            call.events().next().await.expect("the call is still on"),
            Event::Status(Status::Joined)
        ) {}
        call.leave().await.unwrap();
    })
    .await
    .expect("nothing waits for the token");
    assert!(!asking.is_finished());
    asking.abort();
}

/// A member whose SFU only their own homeserver can vouch for, which is out
/// of reach, may be heard later: that is not to be told as a member without
/// an SFU.
#[tokio::test]
async fn a_member_whose_homeserver_is_out_of_reach_may_have_an_sfu_later() {
    let server = MockServer::start().await;
    let call = call(&server).await;
    // The homeserver has no tokens for SFUs, so the token service of the
    // member it is.
    Mock::given(method("POST"))
        .respond_with(ResponseTemplate::new(404).set_body_json(json!({
            "errcode": "M_UNRECOGNIZED", "error": "Unrecognized request",
        })))
        .mount(&server)
        .await;
    let member = |service_url: &str| Member {
        event_id: "$bob".to_owned(),
        // Nothing listens there.
        user_id: "@bob:127.0.0.1:1".to_owned(),
        device_id: "PHONE".to_owned(),
        member_id: "PHONE".to_owned(),
        created_ts: 0,
        expires_ts: u64::MAX,
        transports: vec![
            serde_json::from_value(json!({
                "type": "livekit", "livekit_service_url": service_url,
            }))
            .unwrap(),
        ],
        format: Format::RoomState,
        event_type: room_state::EVENT_TYPE,
    };
    let error = call
        .sfu_of(&member("https://jwt.example.org"))
        .await
        .unwrap_err();
    assert_eq!(error.kind(), ErrorKind::Transient);
    // Nobody can vouch for this one, so there is nothing to wait for.
    let none = call.sfu_of(&member("http://jwt.example.org")).await;
    assert!(none.unwrap().is_none());
}

/// Only the call itself keeps us in it.
#[tokio::test]
async fn a_call_that_is_dropped_is_left_though_its_sfus_are_kept() {
    let server = MockServer::start().await;
    let mut call = call(&server).await;
    while !matches!(
        call.events().next().await.expect("the call is still on"),
        Event::Status(Status::Joined)
    ) {}
    let sfus = call.sfus();
    let before = memberships(&server).await;
    drop(call);
    let left = async {
        while memberships(&server).await == before {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    };
    tokio::time::timeout(Duration::from_secs(5), left)
        .await
        .expect("the call is left");
    drop(sfus);
}

/// How many times the homeserver was sent a membership of the call.
async fn memberships(server: &MockServer) -> usize {
    let requests = server.received_requests().await.unwrap();
    let sent = requests
        .iter()
        .filter(|request| request.method == "PUT" && request.url.path().contains("rtc.member"));
    sent.count()
}
