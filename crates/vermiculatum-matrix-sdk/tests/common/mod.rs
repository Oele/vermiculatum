use std::sync::Arc;

use matrix_sdk::authentication::matrix::MatrixSession;
use matrix_sdk::config::StoreConfig;
use matrix_sdk::cross_process_lock::CrossProcessLockConfig;
use matrix_sdk::store::RoomLoadSettings;
use matrix_sdk::{Client, SessionMeta, SessionTokens};
use matrix_sdk_base::crypto::store::MemoryStore;
use wiremock::MockServer;

/// A client logged in as a local user of the mock homeserver, that has its
/// keys in `crypto_store`.
pub async fn client(server: &MockServer, crypto_store: Arc<MemoryStore>) -> Client {
    let store = StoreConfig::new(CrossProcessLockConfig::SingleProcess);
    let client = Client::builder()
        .homeserver_url(server.uri())
        .store_config(store.crypto_store(crypto_store))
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
