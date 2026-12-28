//! How a call gets the token for its own SFU from a homeserver that cannot
//! always give one.

mod common;

use std::sync::Arc;
use std::time::Instant;

use matrix_sdk::config::SyncSettings;
use matrix_sdk::ruma::room_id;
use serde_json::json;
use vermiculatum::call::Config;
use vermiculatum::{ClientError, ErrorKind, Slot};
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
