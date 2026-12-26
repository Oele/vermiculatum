//! Membership requests made by the SDK adapter against a mock homeserver.

mod common;

use std::sync::Arc;

use matrix_sdk::ruma::room_id;
use serde_json::{Value, json};
use vermiculatum::{ClientError, ErrorKind, MatrixClient};
use vermiculatum_matrix_sdk::SdkClient;
use wiremock::matchers::{body_json, method, path, path_regex, query_param};
use wiremock::{Mock, MockServer, ResponseTemplate};

const ROOM: &str = "!room:example.org";
const EVENT_TYPE: &str = "m.rtc.member";
const DURATION: u64 = 3_600_000;

async fn joined_client(server: &MockServer, features: Value) -> SdkClient {
    joined_client_of(server, json!(["v1.11"]), features).await
}

async fn joined_client_of(server: &MockServer, versions: Value, features: Value) -> SdkClient {
    Mock::given(method("GET"))
        .and(path("/_matrix/client/versions"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({
            "versions": versions, "unstable_features": features,
        })))
        .mount(server)
        .await;
    Mock::given(method("POST"))
        .and(path_regex(r"/rooms/[^/]+/join$"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({ "room_id": ROOM })))
        .mount(server)
        .await;
    Mock::given(method("GET"))
        .and(path_regex(r"/state/m\.room\.encryption/?$"))
        .respond_with(ResponseTemplate::new(404).set_body_json(json!({
            "errcode": "M_NOT_FOUND", "error": "No room encryption",
        })))
        .with_priority(10)
        .mount(server)
        .await;
    let client = common::client(server, Arc::default()).await;
    client
        .join_room_by_id(room_id!("!room:example.org"))
        .await
        .unwrap();
    SdkClient::new(client).unwrap()
}

#[tokio::test]
async fn encrypted_join_requires_the_server_to_confirm_the_ciphertext_is_sticky() {
    let server = MockServer::start().await;
    let client = joined_client(&server, json!({ "org.matrix.msc4354.stable": true })).await;
    Mock::given(method("GET"))
        .and(path_regex(r"/state/m\.room\.encryption/?$"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({
            "algorithm": "m.megolm.v1.aes-sha2"
        })))
        .mount(&server)
        .await;
    Mock::given(method("GET"))
        .and(path_regex(r"/rooms/[^/]+/members$"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({"chunk": []})))
        .mount(&server)
        .await;
    Mock::given(method("POST"))
        .and(path_regex(r"/keys/query$"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({"device_keys": {}})))
        .mount(&server)
        .await;
    Mock::given(method("PUT"))
        .and(path_regex(r"/send/m\.room\.encrypted/[^/]+$"))
        .and(query_param(
            "org.matrix.msc4354.sticky_duration_ms",
            DURATION.to_string(),
        ))
        .and(|request: &wiremock::Request| {
            request.body_json::<Value>().is_ok_and(|content| {
                content["algorithm"] == "m.megolm.v1.aes-sha2"
                    && content["ciphertext"]
                        .as_str()
                        .is_some_and(|s| !s.is_empty())
                    && content.get("sticky_key").is_none()
            })
        })
        .respond_with(
            ResponseTemplate::new(200).set_body_json(json!({ "event_id": "$ciphertext" })),
        )
        .expect(2)
        .mount(&server)
        .await;
    Mock::given(method("GET"))
        .and(path_regex(r"/rooms/[^/]+/event/[^/]+$"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({
            "type": "m.room.encrypted", "sticky": { "duration_ms": DURATION },
        })))
        .up_to_n_times(1)
        .expect(1)
        .mount(&server)
        .await;
    // Both sends return 200. Only the first event was actually made sticky.
    Mock::given(method("GET"))
        .and(path_regex(r"/rooms/[^/]+/event/[^/]+$"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({
            "type": "m.room.encrypted",
        })))
        .with_priority(10)
        .expect(1)
        .mount(&server)
        .await;
    let send = || {
        client.send_sticky_event(
            ROOM,
            EVENT_TYPE,
            DURATION,
            json!({ "sticky_key": "member" }),
        )
    };
    assert_eq!(send().await.unwrap(), "$ciphertext");
    assert_eq!(send().await.unwrap_err().kind(), ErrorKind::Unsupported);
    let requests = server.received_requests().await.unwrap();
    assert!(
        requests
            .iter()
            .all(|request| !request.url.path().contains("/send/m.rtc.member/"))
    );
}

async fn check_sticky_duration(features: Value, parameter: &str) {
    check_sticky_duration_of(json!(["v1.11"]), features, parameter).await;
}

async fn check_sticky_duration_of(versions: Value, features: Value, parameter: &str) {
    let server = MockServer::start().await;
    let client = joined_client_of(&server, versions, features).await;
    let join =
        json!({ "member": { "membership": "join", "id": "member" }, "sticky_key": "member" });
    let leave =
        json!({ "member": { "membership": "leave", "id": "member" }, "sticky_key": "member" });
    Mock::given(method("PUT"))
        .and(path_regex(r"/rooms/[^/]+/send/m\.rtc\.member/[^/]+$"))
        .and(query_param(parameter, DURATION.to_string()))
        .and(body_json(&join))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({ "event_id": "$joined" })))
        .expect(1)
        .mount(&server)
        .await;
    Mock::given(method("PUT"))
        .and(path_regex(
            r"/v3/rooms/[^/]+/delayed_event/m\.rtc\.member/txn$",
        ))
        .and(body_json(
            json!({ "delay_ms": 8_000, "content": leave, parameter: DURATION }),
        ))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({ "delay_id": "delay" })))
        .expect(1)
        .mount(&server)
        .await;
    assert_eq!(
        client
            .send_sticky_event(ROOM, EVENT_TYPE, DURATION, join)
            .await
            .unwrap(),
        "$joined",
    );
    assert_eq!(
        client
            .schedule_delayed_sticky_event(ROOM, EVENT_TYPE, DURATION, 8_000, leave, "txn")
            .await
            .unwrap(),
        "delay",
    );
}

#[tokio::test]
async fn stable_sticky_server_gets_sticky_duration_on_join_and_delayed_leave() {
    check_sticky_duration(
        json!({ "org.matrix.msc4354.stable": true, "org.matrix.msc4143.stable": true }),
        "sticky_duration_ms",
    )
    .await;
}

// A homeserver with stable MatrixRTC that does not mention MSC4354 at all.
#[tokio::test]
async fn stable_rtc_server_gets_sticky_duration_on_join_and_delayed_leave() {
    check_sticky_duration(
        json!({ "org.matrix.msc4143.stable": true, "org.matrix.msc4195.stable": true }),
        "sticky_duration_ms",
    )
    .await;
}

// A homeserver with Matrix 1.20 that no longer lists the flags of the MSCs
// it now has under their specified names, and says the prefixed form is off.
#[tokio::test]
async fn matrix_1_20_server_gets_sticky_duration_on_join_and_delayed_leave() {
    check_sticky_duration_of(
        json!(["v1.19", "v1.20"]),
        json!({ "org.matrix.msc4354": false }),
        "sticky_duration_ms",
    )
    .await;
}

#[tokio::test]
async fn msc4354_server_gets_prefixed_sticky_duration_on_join_and_delayed_leave() {
    check_sticky_duration(
        json!({ "org.matrix.msc4354": true }),
        "org.matrix.msc4354.sticky_duration_ms",
    )
    .await;
}

async fn check_no_sticky_events(features: Value) {
    let server = MockServer::start().await;
    let client = joined_client(&server, features).await;
    let error = client
        .send_sticky_event(ROOM, EVENT_TYPE, DURATION, json!({}))
        .await
        .unwrap_err();
    assert_eq!(error.kind(), ErrorKind::Unsupported);
    let error = client
        .schedule_delayed_sticky_event(ROOM, EVENT_TYPE, DURATION, 8_000, json!({}), "txn")
        .await
        .unwrap_err();
    assert_eq!(error.kind(), ErrorKind::Unsupported);
    let requests = server.received_requests().await.unwrap();
    assert!(requests.iter().all(|request| request.method != "PUT"));
}

#[tokio::test]
async fn rtc_transports_alone_do_not_advertise_sticky_memberships() {
    check_no_sticky_events(json!({ "org.matrix.msc4195.stable": true })).await;
}

// What Synapse 1.166 says with MSC4143 on and MSC4354 off. It would take a
// membership sent with a sticky duration as an ordinary event.
#[tokio::test]
async fn stable_rtc_without_sticky_events_does_not_advertise_sticky_memberships() {
    check_no_sticky_events(json!({
        "org.matrix.msc4143": true,
        "org.matrix.msc4143.stable": true,
        "org.matrix.msc4195.stable": true,
        "org.matrix.msc4354": false,
    }))
    .await;
}

#[tokio::test]
async fn an_ordinary_event_that_failed_can_go_out_again_as_the_same_transaction() {
    let server = MockServer::start().await;
    let client = joined_client(&server, json!({})).await;
    let sent_to = || path_regex(r"/rooms/[^/]+/send/org\.example\.event/transaction$");
    // What a proxy says while the homeserver behind it restarts.
    Mock::given(method("PUT"))
        .and(sent_to())
        .respond_with(ResponseTemplate::new(502).set_body_string("Bad Gateway"))
        .up_to_n_times(1)
        .expect(1)
        .mount(&server)
        .await;
    Mock::given(method("PUT"))
        .and(sent_to())
        .and(body_json(json!({ "a": 1 })))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({ "event_id": "$sent" })))
        .with_priority(10)
        .expect(1)
        .mount(&server)
        .await;
    let send =
        || client.send_room_event(ROOM, "org.example.event", json!({ "a": 1 }), "transaction");
    assert_eq!(send().await.unwrap_err().kind(), ErrorKind::Transient);
    assert_eq!(send().await.unwrap(), "$sent");
}
