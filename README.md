# Vermiculatum

MatrixRTC call signalling in Rust, under a permissive licence.

Vermiculatum does the Matrix side of a call: announcing that a device has
joined, keeping that announcement alive, exchanging media keys, and reading
who else is there. It leaves the media itself to the client of the transport,
such as LiveKit's.

- `crates/vermiculatum` is the core. It has no Matrix SDK inside: it talks to
  "a Matrix client" through a small trait, takes its clock from the
  application, and builds natively and for `wasm32-unknown-unknown`.
- `crates/vermiculatum-matrix-sdk` connects the core to matrix-rust-sdk.

It is what [Smaltino](https://smaltino.org/) makes its calls with. The
[calls page](https://smaltino.org/calls/) there says what Vermiculatum was
tested with, and when.

## Status

Early, but it makes real calls. End-to-end encrypted video in both
directions works with Element Call (in Element Web), Element X on Android
and FluffyChat on Android, on homeservers with a LiveKit SFU of their own,
and between members of two federated homeservers that each publish on their
own SFU.

What is there:

- joining and leaving a call, and reading who is in it, in both formats of
  membership: the state event per device that deployed clients send
  (`org.matrix.msc3401.call.member`), and sticky events (MSC4354,
  `org.matrix.msc4143.rtc.member` or `m.rtc.member`). One format is sent,
  both are read;
- keeping the membership alive: renewing it before it lapses, and a delayed
  leave event (MSC4140) by which the homeserver ends the membership of a
  device that vanished;
- per-member media keys, sent to the other members' devices in Olm-encrypted
  to-device messages, and replaced as members come and go. Both names of
  the message are read: `io.element.call.encryption_keys`, which deployed
  clients use, and MSC4143's `m.rtc.encryption_key`. As in matrix-js-sdk
  45.3, a member whose membership is an `m.rtc.member` event gets the
  second, and every other member the first;
- slots (`org.matrix.msc4143.rtc.slot`): sticky memberships do not count
  in a closed slot and a call that sends its own that way leaves it, and a
  slot can be opened and closed. A room without a slot event is treated as
  deployed clients treat it: memberships count;
- replacing a media key that has grown old, an hour by default;
- telling the room that a call has started, so that other clients ring or
  notify (MSC4075). It goes out as `org.matrix.msc4075.rtc.notification`
  with a `notification_type`, which is what Element X rings for. For
  clients that ring themselves, `notification::Received` reads both that
  name and MSC4075's newer `m.rtc.invite`, in either shape, including an
  invite taken back, as well as `m.rtc.notification`, the name ruma sends
  it under. `Invite::slot_allows` says whether the room's slot leaves an
  invite to act on (a room without a slot event stops only an
  `m.rtc.invite`, since Element X rings without one), `Invite::decline`
  makes the sticky decline under the name that goes with the invite, and
  `notification::declined_event_id` reads a decline;
- tokens for the LiveKit SFUs of the members, from the homeserver (MSC4195)
  or from the standalone token service that came before. Such a service
  sees our OpenID token, which proves who we are to whoever holds it, so it
  gets it only when it is one of our own homeserver's, or one the
  homeserver of the member vouches for in its well-known, over HTTPS. That
  keeps out a service that only the member vouches for, but not one of a
  member who runs a homeserver of its own. An application that wants to
  show the token to no server but its own can leave out `Call::sfu_of` for
  members whose homeserver it does not trust, and goes without their media
  where our homeserver has no tokens for their SFU. The token is asked for
  with the service it is for (`net.oele.openid_audience`), so that a
  homeserver and a service that know this field can turn it away elsewhere.

Only memberships of users who are in the room count. With media keys that
takes the member list of the room, which joining a call asks for if the
client does not have it: someone the client does not know to be in the room
is not in the call and gets no key until the list is there.

In an encrypted room a sticky membership is sent encrypted, as the reference
client sends its own (with matrix-rust-sdk 0.20's sticky sending). Only the
devices that are in the room when it goes out get the key to read it, so a
call sends its membership again whenever someone joins it: a device that
logged in since, or a user who joined the room since, sees us that way
rather than at our next renewal, up to an hour later. The delayed leave goes
out in the clear: encrypted at the time it is scheduled, it could not be read
by those who joined after, and they would go on seeing us in the call. It
says no more than the random id of our membership and that it ended.

Sticky memberships that others sent encrypted are read, as far as the device
has the key: one that was not in the room yet when a membership was sent
cannot read it, and sees that member only once it is sent again. A key that
comes later than its event, even a sync later, still opens it: the event
waits for it. With sliding sync, matrix-rust-sdk keeps the sticky events of
a room itself, and those are read too. A call that would be the first to
tell the room waits up to ten seconds while there are sticky events that it
cannot read and that no later event of their sender has replaced, since one
of them may be someone already in the call. If their sender sends another
one after the call started, such as a leave when they hang up, they were in
it, and the call does not ring at all, even when that one cannot be read
either. Someone seen in the call holds the ring back as well, but only stops
it once they turn out to have been there with us: a membership that ended
before the call started is what is left of an earlier call in the room, which
the client may learn of in pieces, such as a join it kept and a leave that
sync brings later. An older membership of our own device never counts.

When telling the room fails for the moment, such as while the homeserver
restarts, it is tried again on the same terms: while we are in the call, with
nobody else there. That goes on for the minute and a half that the first
attempt would have rung, and a later one rings only for what is left of it.

## Use

With matrix-rust-sdk, pass a joined room from a client that is already syncing.
This example follows the devices in a call and reports their number.

```rust
use futures_util::StreamExt;
use matrix_sdk::Room;
use vermiculatum::{call::Event, Slot};
use vermiculatum_matrix_sdk::{join, Error};

pub async fn follow_call(room: &Room) -> Result<(), Error> {
    let mut call = join(room, Slot::room_call(), None).await?;
    while let Some(event) = call.events().next().await {
        match event {
            Event::Status(status) => println!("{status:?}"),
            Event::Members(members) => println!("{} devices in the call", members.len()),
            Event::Key(_key) => { /* Pass the key to your media layer. */ }
            Event::SlotClosed => break,
            _ => {}
        }
    }
    Ok(())
}
```

### Run the signalling example

You need Rust and Cargo, a Matrix homeserver configured for MatrixRTC with a
LiveKit SFU, and a test account that can log in with a password and has
already joined the room. Use the room ID (starting with `!`), which you can
find in the room settings. From the repository root, run these commands in Bash
with your own homeserver, username and room ID.

```bash
export HOMESERVER='https://matrix.example.org'
export USERNAME='test-user'
export ROOM_ID='!your-room-id:example.org'
read -rs -p 'Test account password: ' PASSWORD
printf '\n'
PASSWORD="$PASSWORD" cargo run --locked -p vermiculatum-matrix-sdk --example call
unset PASSWORD
```

The [signalling example](crates/vermiculatum-matrix-sdk/examples/call.rs)
joins the call, prints membership updates, then leaves after ten seconds
and logs out. It can run with just one participant. To try it from a
browser, follow the [WebAssembly example](examples/web-call/README.md).

The separate [LiveKit media example](examples/livekit-call) uses the same
four environment variables. Run `cargo run --locked --manifest-path examples/livekit-call/Cargo.toml`
with those variables set to publish a test picture and count incoming frames.
It can also publish video and audio from a camera and microphone through
`ffmpeg`. Its build includes WebRTC.

### Integrating media

A media layer has two things to mind. A key that is our own (`key.own`) is
the one to encrypt with from then on: LiveKit's SDKs keep sending with the
key index they were at until told otherwise. And every key comes with all
the identities its device may have on an SFU, of which the SFU shows one.

The default membership uses room state. To send sticky events on a homeserver
that supports them, set `config.membership = vermiculatum_matrix_sdk::Format::Sticky`.
This uses `m.rtc.member` by default, the only name that matrix-js-sdk 45.3 and
later (Element Web 1.12.37 and later, Element Call 0.30 and later) reads and
sends. For clients that read only the older `org.matrix.msc4143.rtc.member`,
set `config.sticky_event_type = vermiculatum_matrix_sdk::StickyEventType::Msc4143`.
The call uses that name for joining, renewing and leaving, including the
leave scheduled on the homeserver. Pass `Slot::room_call()` to `join`.
The room call goes out as `m.call#ROOM` under both names, as matrix-js-sdk
sends it and the only spelling it accepts. Participants using MSC4196's
`m.call#room` appear in the same list. Other slot IDs remain
case-sensitive. A sticky membership has a random ID, available through
`call.member_id()`.

The adapter sends sticky memberships to a homeserver whose `/versions`
response lists `org.matrix.msc4354` (with the prefixed duration parameter),
or Matrix v1.20 or later, `org.matrix.msc4354.stable` or
`org.matrix.msc4143.stable` (with the stable `sticky_duration_ms`). Sticky
events are in the specification since v1.20, so that version counts whatever
the unstable flags say. `org.matrix.msc4143.stable` counts only while
the server does not list `org.matrix.msc4354` as `false`. Synapse advertises
stable MatrixRTC also with sticky events turned off, says so with that
`false`, and would store a membership sent with a sticky duration as an
ordinary event that nobody sees as a membership. Without any of these,
joining with `Format::Sticky` returns `Unsupported`. In an encrypted room matrix-rust-sdk 0.21 sends
encrypted membership with the MSC4354 duration parameter. On a server that
takes only the stable parameter, the adapter checks that the server stored
the encrypted event with the requested duration. If the server ignores that
parameter, joining returns `Unsupported`.

By default media keys are taken from any device of a member. `join_with`
takes a `Trust` that narrows that to devices signed by their owner, or to
users whose identity was verified, and that says which devices get ours.

Clients differ in when they encrypt media. Element Call does in encrypted
rooms only, which is what `default_config` goes by. FluffyChat always does,
so its media in an unencrypted room can only be seen with
`config.keys = Some(..)` there too.

The core is in layers, each usable by itself: the event formats
(`room_state`, `livekit`), state machines without I/O that say what to send
when (`upkeep`, `keys`), and a driver that runs those against a Matrix client
(`call`).

## Origin

Vermiculatum is written from the public Matrix spec proposals (MSC3401,
MSC4143, MSC4140, MSC4195, MSC4354) and from the Apache-2.0 matrix-js-sdk. It
is not derived from any AGPL implementation.

## Licence

Licensed under either of the [Apache License, Version 2.0](LICENSE-APACHE) or
the [MIT licence](LICENSE-MIT), at your option.
