//! Joins the call of a room, reports what happens in it, and leaves again.
//!
//! Takes `HOMESERVER`, `USERNAME`, `PASSWORD` and `ROOM_ID` from the
//! environment, and optionally `SECONDS`, how long to stay in the call. With
//! `RING` set it rings the others if it is the one to start the call. With
//! `ABANDON` set it does not leave but just exits, as a device does whose
//! battery runs out. With `STICKY` set its membership goes out as sticky
//! events instead of room state. `TRUST` set to `cross-signed` or `verified`
//! says whose media keys it takes, and with `CROSS_SIGN` set it signs its
//! own device first. `SLOT` set to `open` or `closed` has it open or close
//! the slot of the call before it joins, which takes the right to. With
//! `JOIN_AFTER` it waits that many seconds in the room before joining.
//! `HOMESERVER_AHEAD` is for a device whose clock is wrong: how many seconds
//! that of the homeserver is ahead of it, less than zero where it is behind.

#![recursion_limit = "256"]

use std::env;
use std::error::Error;
use std::time::Duration;

use futures_util::StreamExt;
use matrix_sdk::Client;
use matrix_sdk::config::SyncSettings;
use matrix_sdk::ruma::RoomId;
use matrix_sdk::ruma::api::client::uiaa;
use vermiculatum::Slot;
use vermiculatum::call::{Event, HomeserverClock};
use vermiculatum::notification::Kind;
use vermiculatum_matrix_sdk::{KeyTrust, Trust};

// One thing after another, each behind a switch of its own.
#[allow(clippy::too_many_lines)]
#[tokio::main]
async fn main() -> Result<(), Box<dyn Error>> {
    tracing_subscriber::fmt()
        .with_env_filter(tracing_subscriber::EnvFilter::from_default_env())
        .init();
    let homeserver = env::var("HOMESERVER")?;
    let username = env::var("USERNAME")?;
    let password = env::var("PASSWORD")?;
    let room_id = env::var("ROOM_ID")?;
    let seconds = env::var("SECONDS").map_or(Ok(10), |seconds| seconds.parse())?;

    let client = Client::builder()
        .homeserver_url(homeserver)
        // So that a homeserver's logs tell it apart from other matrix-rust-sdk apps.
        .user_agent(concat!("vermiculatum-example/", env!("CARGO_PKG_VERSION")))
        .build()
        .await?;
    client
        .matrix_auth()
        .login_username(&username, &password)
        .initial_device_display_name("Vermiculatum example")
        .await?;
    if env::var_os("CROSS_SIGN").is_some() {
        let encryption = client.encryption();
        if let Err(error) = encryption.bootstrap_cross_signing(None).await {
            let response = error
                .as_uiaa_response()
                .ok_or("cannot set up cross-signing")?;
            let user =
                uiaa::UserIdentifier::Matrix(uiaa::MatrixUserIdentifier::new(username.clone()));
            let mut auth = uiaa::Password::new(user, password.clone());
            auth.session.clone_from(&response.session);
            let auth = uiaa::AuthData::Password(auth);
            encryption.bootstrap_cross_signing(Some(auth)).await?;
        }
        println!("our device is signed by its owner");
    }
    let response = client.sync_once(SyncSettings::default()).await?;
    let room = client
        .get_room(<&RoomId>::try_from(room_id.as_str())?)
        .ok_or("the user is not in that room")?;
    let sync = tokio::spawn({
        let client = client.clone();
        let settings = SyncSettings::default().token(response.next_batch);
        async move { client.sync(settings).await }
    });

    // For joining a call that started while we were already in the room.
    if let Ok(wait) = env::var("JOIN_AFTER") {
        tokio::time::sleep(Duration::from_secs(wait.parse()?)).await;
    }
    let mut config = vermiculatum_matrix_sdk::default_config(&room).await?;
    if env::var_os("RING").is_some() {
        config.notify = Some(Kind::Ring);
    }
    if env::var_os("STICKY").is_some() {
        config.membership = vermiculatum::Format::Sticky;
    }
    if let Ok(ahead) = env::var("HOMESERVER_AHEAD") {
        let ahead_ms = ahead.parse::<i64>()?.saturating_mul(1000);
        config.homeserver_clock = HomeserverClock::ahead_by(move || ahead_ms);
    }
    match env::var("SLOT").as_deref() {
        Ok("open") => vermiculatum_matrix_sdk::open_slot(&room, &Slot::room_call(), false).await?,
        Ok("closed") => vermiculatum_matrix_sdk::close_slot(&room, &Slot::room_call()).await?,
        _ => {}
    }
    let accept_from = match env::var("TRUST").as_deref() {
        Ok("cross-signed") => KeyTrust::CrossSigned,
        Ok("verified") => KeyTrust::Verified,
        _ => KeyTrust::Any,
    };
    let trust = Trust {
        accept_from,
        ..Trust::default()
    };
    let join = vermiculatum_matrix_sdk::join_with(&room, Slot::room_call(), Some(config), trust);
    let mut call = Box::pin(join).await?;
    let stay = tokio::time::sleep(Duration::from_secs(seconds));
    tokio::pin!(stay);
    loop {
        let event = tokio::select! {
            event = call.events().next() => event,
            () = &mut stay => break,
        };
        match event {
            Some(Event::Status(status)) => println!("status: {status:?}"),
            Some(Event::Members(members)) => {
                let devices: Vec<_> = members
                    .iter()
                    .map(|m| format!("{} {} {:?}", m.user_id, m.device_id, m.format))
                    .collect();
                println!("in the call: {devices:?}");
            }
            Some(Event::Key(key)) => println!(
                "{} key {} of {} {}, starting with {:02x?}, for {:?}",
                if key.own { "our" } else { "their" },
                key.index,
                key.user_id,
                key.device_id,
                &key.key[..4],
                key.livekit_identities,
            ),
            Some(Event::SlotClosed) => println!("the slot was closed"),
            Some(_) => {}
            None => break,
        }
    }

    if env::var_os("ABANDON").is_some() {
        println!("gone without a word");
        std::process::exit(0);
    }
    let end = call.leave().await;
    println!("left: {end:?}");
    sync.abort();
    client.matrix_auth().logout().await?;
    Ok(())
}
