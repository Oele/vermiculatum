//! vermiculatum in a browser: joins the call of a room from wasm, reports
//! what happens on the console, and leaves again.

#![recursion_limit = "256"]

use std::time::Duration;

use futures_util::future::{Either, select};
use futures_util::{FutureExt, StreamExt};
use gloo_timers::future::sleep;
use matrix_sdk::Client;
use matrix_sdk::config::SyncSettings;
use matrix_sdk::ruma::RoomId;
use vermiculatum::Slot;
use vermiculatum::call::Event;
use wasm_bindgen::prelude::*;

fn say(line: &str) {
    web_sys::console::log_1(&format!("[web-call] {line}").into());
}

/// Joins the call of `room_id`, stays for `seconds`, and leaves.
#[wasm_bindgen]
pub async fn run(
    homeserver: String,
    username: String,
    password: String,
    room_id: String,
    seconds: u32,
) -> Result<(), JsError> {
    let outcome = call(homeserver, username, password, room_id, seconds).await;
    match &outcome {
        Ok(()) => say("done"),
        Err(error) => say(&format!("failed: {error}")),
    }
    outcome.map_err(|error| JsError::new(&error))
}

async fn call(
    homeserver: String,
    username: String,
    password: String,
    room_id: String,
    seconds: u32,
) -> Result<(), String> {
    let text = |error: &dyn std::fmt::Display| error.to_string();
    let client = Client::builder()
        .homeserver_url(homeserver)
        .build()
        .await
        .map_err(|e| text(&e))?;
    client
        .matrix_auth()
        .login_username(&username, &password)
        .initial_device_display_name("vermiculatum in a browser")
        .await
        .map_err(|e| text(&e))?;
    let response = client
        .sync_once(SyncSettings::default())
        .await
        .map_err(|e| text(&e))?;
    let room_id = <&RoomId>::try_from(room_id.as_str()).map_err(|e| text(&e))?;
    let room = client.get_room(room_id).ok_or("not in that room")?;
    wasm_bindgen_futures::spawn_local({
        let client = client.clone();
        let settings = SyncSettings::default().token(response.next_batch);
        async move {
            let _ = client.sync(settings).await;
        }
    });

    let mut call = vermiculatum_matrix_sdk::join(&room, Slot::room_call(), None)
        .await
        .map_err(|e| text(&e))?;
    let sfu = call.own_sfu().await.map_err(|e| text(&e))?;
    say(&format!(
        "a token of {} characters for {}",
        sfu.jwt.len(),
        sfu.url
    ));

    let mut stay = Box::pin(sleep(Duration::from_secs(seconds.into())).fuse());
    loop {
        let event = match select(call.events().next(), &mut stay).await {
            Either::Left((Some(event), _)) => event,
            _ => break,
        };
        match event {
            Event::Status(status) => say(&format!("status: {status:?}")),
            Event::Members(members) => {
                let devices: Vec<_> = members
                    .iter()
                    .map(|member| format!("{} {}", member.user_id, member.device_id()))
                    .collect();
                say(&format!("in the call: {devices:?}"));
            }
            Event::Key(key) => say(&format!(
                "{} key {} of {} {}",
                if key.own { "our" } else { "their" },
                key.index,
                key.user_id,
                key.device_id,
            )),
        }
    }

    let end = call.leave().await;
    say(&format!("left: {end:?}"));
    client.matrix_auth().logout().await.map_err(|e| text(&e))?;
    Ok(())
}
