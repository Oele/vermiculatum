//! Where the bridge finds the transports of a homeserver, against a homeserver
//! that exists only in this file.

mod common;

use std::sync::Arc;

use serde_json::{Value, json};
use vermiculatum::MatrixClient;
use vermiculatum_matrix_sdk::SdkClient;
use wiremock::matchers::{method, path};
use wiremock::{Mock, MockServer, ResponseTemplate};

const STABLE: &str = "/_matrix/client/v1/rtc/transports";
const UNSTABLE: &str = "/_matrix/client/unstable/org.matrix.msc4143/rtc/transports";
const WELL_KNOWN: &str = "/.well-known/matrix/client";

fn unrecognized() -> ResponseTemplate {
    ResponseTemplate::new(404)
        .set_body_json(json!({ "errcode": "M_UNRECOGNIZED", "error": "Unrecognized request" }))
}

fn empty() -> ResponseTemplate {
    ResponseTemplate::new(200).set_body_json(json!({ "transports": [] }))
}

async fn serve(server: &MockServer, at: &str, response: ResponseTemplate) {
    Mock::given(method("GET"))
        .and(path(at))
        .respond_with(response)
        .mount(server)
        .await;
}

/// A well-known that names a LiveKit service, as homeservers did before the
/// endpoint.
async fn well_known(server: &MockServer) {
    let body = json!({
        "m.homeserver": { "base_url": server.uri() },
        "org.matrix.msc4143.rtc_foci": [
            { "type": "livekit", "livekit_service_url": "https://jwt.example.org" },
        ],
    });
    serve(
        server,
        WELL_KNOWN,
        ResponseTemplate::new(200).set_body_json(body),
    )
    .await;
}

async fn transports(server: &MockServer) -> Vec<Value> {
    let client = SdkClient::new(common::client(server, Arc::default()).await).unwrap();
    let found = client.rtc_transports().await.unwrap();
    found
        .iter()
        .map(|transport| serde_json::to_value(transport).unwrap())
        .collect()
}

#[tokio::test]
async fn an_empty_list_from_the_endpoint_falls_back_to_the_well_known() {
    // Synapse with the stable endpoint and nothing in `matrix_rtc.transports`.
    let server = MockServer::start().await;
    serve(&server, STABLE, empty()).await;
    well_known(&server).await;
    assert_eq!(
        transports(&server).await,
        [json!({ "type": "livekit", "livekit_service_url": "https://jwt.example.org" })]
    );
}

#[tokio::test]
async fn what_the_endpoint_lists_comes_first() {
    let server = MockServer::start().await;
    let listed = json!({ "type": "livekit", "livekit_service_url": "https://other.example.org" });
    let body = json!({ "rtc_transports": [listed.clone()] });
    serve(&server, STABLE, unrecognized()).await;
    serve(
        &server,
        UNSTABLE,
        ResponseTemplate::new(200).set_body_json(body),
    )
    .await;
    well_known(&server).await;
    assert_eq!(transports(&server).await, [listed]);
}

#[tokio::test]
async fn without_the_endpoint_the_well_known_counts() {
    let server = MockServer::start().await;
    serve(&server, STABLE, unrecognized()).await;
    serve(&server, UNSTABLE, unrecognized()).await;
    well_known(&server).await;
    assert_eq!(transports(&server).await.len(), 1);
}

fn not_found() -> ResponseTemplate {
    ResponseTemplate::new(404)
        .set_body_json(json!({ "errcode": "M_NOT_FOUND", "error": "Not found" }))
}

// Some homeservers answer M_NOT_FOUND for a path they do not have.
#[tokio::test]
async fn not_found_at_a_path_tries_the_next() {
    let server = MockServer::start().await;
    let listed = json!({ "type": "livekit", "livekit_service_url": "https://other.example.org" });
    serve(&server, STABLE, not_found()).await;
    serve(
        &server,
        UNSTABLE,
        ResponseTemplate::new(200).set_body_json(json!({ "transports": [listed.clone()] })),
    )
    .await;
    assert_eq!(transports(&server).await, [listed]);
}

#[tokio::test]
async fn not_found_at_both_paths_falls_back_to_the_well_known() {
    let server = MockServer::start().await;
    serve(&server, STABLE, not_found()).await;
    serve(&server, UNSTABLE, ResponseTemplate::new(404)).await;
    well_known(&server).await;
    assert_eq!(
        transports(&server).await,
        [json!({ "type": "livekit", "livekit_service_url": "https://jwt.example.org" })]
    );
}

#[tokio::test]
async fn nothing_anywhere_is_nothing() {
    let server = MockServer::start().await;
    serve(&server, STABLE, empty()).await;
    serve(&server, WELL_KNOWN, ResponseTemplate::new(404)).await;
    assert_eq!(transports(&server).await, Vec::<Value>::new());
}
