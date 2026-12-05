//! Membership requests made by the SDK adapter against a mock homeserver.

mod common;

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
    Mock::given(method("GET"))
        .and(path("/_matrix/client/versions"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({
            "versions": ["v1.11"], "unstable_features": features,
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
    let client = common::client(server).await;
    client
        .join_room_by_id(room_id!("!room:example.org"))
        .await
        .unwrap();
    SdkClient::new(client).unwrap()
}

#[tokio::test]
async fn encrypted_join_requires_the_server_to_confirm_the_ciphertext_is_sticky() {
    let server = MockServer::start().await;
    let client = joined_client(&server, json!({ "org.matrix.msc4143.stable": true })).await;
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
    let server = MockServer::start().await;
    let client = joined_client(&server, features).await;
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
async fn stable_rtc_server_gets_sticky_duration_on_join_and_delayed_leave() {
    check_sticky_duration(
        json!({ "org.matrix.msc4143.stable": true, "org.matrix.msc4195.stable": true }),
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

#[tokio::test]
async fn rtc_transports_alone_do_not_advertise_sticky_memberships() {
    let server = MockServer::start().await;
    let client = joined_client(&server, json!({ "org.matrix.msc4195.stable": true })).await;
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
