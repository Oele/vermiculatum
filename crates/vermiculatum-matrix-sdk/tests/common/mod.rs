use matrix_sdk::authentication::matrix::MatrixSession;
use matrix_sdk::store::RoomLoadSettings;
use matrix_sdk::{Client, SessionMeta, SessionTokens};
use wiremock::MockServer;

/// A client logged in as a local user of the mock homeserver.
pub async fn client(server: &MockServer) -> Client {
    let client = Client::builder()
        .homeserver_url(server.uri())
        .build()
        .await
        .unwrap();
    let host = server.address().to_string();
    let session = MatrixSession {
        meta: SessionMeta {
            user_id: format!("@a:{host}").try_into().unwrap(),
            device_id: "DEVICE".into(),
        },
        tokens: SessionTokens {
            access_token: "token".to_owned(),
            refresh_token: None,
        },
    };
    client
        .matrix_auth()
        .restore_session(session, RoomLoadSettings::default())
        .await
        .unwrap();
    client
}
