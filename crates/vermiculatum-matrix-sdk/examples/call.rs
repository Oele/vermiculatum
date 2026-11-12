//! Joins the call of a room, shows who is in it, and leaves again.
//!
//! Takes `HOMESERVER`, `USERNAME`, `PASSWORD` and `ROOM_ID` from the
//! environment, and optionally `SECONDS`, how long to stay in the call.

use std::env;
use std::error::Error;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use matrix_sdk::Client;
use matrix_sdk::config::SyncSettings;
use matrix_sdk::ruma::RoomId;
use vermiculatum::room_state::memberships;
use vermiculatum::{JoinOptions, Slot};
use vermiculatum_matrix_sdk::{SdkClient, member_events};

#[tokio::main]
async fn main() -> Result<(), Box<dyn Error>> {
    let homeserver = env::var("HOMESERVER")?;
    let username = env::var("USERNAME")?;
    let password = env::var("PASSWORD")?;
    let room_id = env::var("ROOM_ID")?;
    let seconds = env::var("SECONDS").map_or(Ok(5), |seconds| seconds.parse())?;

    let client = Client::builder().homeserver_url(homeserver).build().await?;
    client
        .matrix_auth()
        .login_username(&username, &password)
        .initial_device_display_name("vermiculatum example")
        .await?;
    let response = client.sync_once(SyncSettings::default()).await?;
    let room = client
        .get_room(<&RoomId>::try_from(room_id.as_str())?)
        .ok_or("the user is not in that room")?;

    let sdk_client = SdkClient::new(client.clone()).ok_or("not logged in")?;
    let call = sdk_client.room_call(&room, Slot::room_call());
    let sent = call.join(JoinOptions::default()).await?;
    println!(
        "joined as {}: {}",
        call.state_key(),
        serde_json::to_string(&sent)?
    );

    tokio::time::sleep(Duration::from_secs(seconds)).await;
    let settings = SyncSettings::default().token(response.next_batch);
    client.sync_once(settings).await?;
    let now_ms = u64::try_from(SystemTime::now().duration_since(UNIX_EPOCH)?.as_millis())?;
    for member in memberships(&member_events(&room).await?, &Slot::room_call(), now_ms) {
        println!(
            "in the call: {} {} on {:?}, as one of {:?}",
            member.user_id,
            member.device_id(),
            member.transport().map(|transport| &transport.properties),
            member.livekit_identities(),
        );
    }

    call.leave().await?;
    println!("left");
    client.matrix_auth().logout().await?;
    Ok(())
}
