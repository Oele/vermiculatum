# vermiculatum

MatrixRTC call signalling in Rust, under a permissive licence.

vermiculatum does the Matrix side of a call: announcing that a device has
joined, keeping that announcement alive, exchanging media keys, and reading
who else is there. It leaves the media itself to the client of the transport,
such as LiveKit's.

- `crates/vermiculatum` is the core. It has no Matrix SDK inside: it talks to
  "a Matrix client" through a small trait, takes its clock from the
  application, and builds natively and for `wasm32-unknown-unknown`.
- `crates/vermiculatum-matrix-sdk` connects the core to matrix-rust-sdk.

## Status

Early. A call with end-to-end encrypted video in both directions works
against Element Call, on a homeserver with its own LiveKit SFU.

What is there, in the room-state format of membership
(`org.matrix.msc3401.call.member`):

- joining and leaving a call, and reading who is in it;
- keeping the membership alive: renewing it before it expires, and a delayed
  leave event (MSC4140) by which the homeserver ends the membership of a
  device that vanished;
- per-member media keys, sent to the other members' devices in Olm-encrypted
  to-device messages, and replaced as members come and go.

- telling the room that a call has started, so that other clients ring or
  notify (MSC4075);
- tokens for the LiveKit SFUs of the members, from the homeserver (MSC4195)
  or from the standalone token service that came before.

What is not: sending membership in the sticky-event format (`m.rtc.member`),
which can only be read so far, and replacing keys on a schedule.

## Use

With matrix-rust-sdk, for a `room` of a client that is syncing:

```rust
let mut call = vermiculatum_matrix_sdk::join(&room, Slot::room_call(), None).await?;
while let Some(event) = call.events().next().await {
    match event {
        Event::Status(status) => { /* joining, joined, disconnected, … */ }
        Event::Members(members) => { /* who is in the call now */ }
        Event::Key(key) => { /* hand it to the media layer */ }
    }
}
```

`crates/vermiculatum-matrix-sdk/examples/call.rs` is a whole program around
this. `examples/livekit-call` adds the media with LiveKit's Rust SDK: it gets
into the SFU with `call.own_sfu()`, feeds the keys to LiveKit's key provider,
publishes a test picture and counts the frames it receives. It is a crate
apart, outside the workspace, because that SDK brings all of WebRTC along.
`examples/web-call` is the Matrix side once more, built for wasm and run in a
browser.

A media layer has two things to mind. A key that is our own (`key.own`) is
the one to encrypt with from then on: LiveKit's SDKs keep sending with the
key index they were at until told otherwise. And every key comes with all
the identities its device may have on an SFU, of which the SFU shows one.

The core is in layers, each usable by itself: the event formats
(`room_state`, `livekit`), state machines without I/O that say what to send
when (`upkeep`, `keys`), and a driver that runs those against a Matrix client
(`call`).

## Origin

vermiculatum is written from the public Matrix spec proposals (MSC3401,
MSC4143, MSC4140, MSC4195, MSC4354) and from the Apache-2.0 matrix-js-sdk. It
is not derived from any AGPL implementation.

## Licence

Licensed under either of the [Apache License, Version 2.0](LICENSE-APACHE) or
the [MIT licence](LICENSE-MIT), at your option.
