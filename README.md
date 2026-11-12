# vermiculatum

MatrixRTC call signalling in Rust, under a permissive licence.

vermiculatum does the Matrix side of a call: announcing that a device has
joined, keeping that announcement alive, exchanging media keys, and reading
who else is there. It leaves the media itself to the client of the transport,
such as LiveKit's.

- `crates/vermiculatum` is the core. It has no Matrix SDK inside: it talks to
  "a Matrix client" through a small trait, and builds natively and for
  `wasm32-unknown-unknown`.
- `crates/vermiculatum-matrix-sdk` connects the core to matrix-rust-sdk. Its
  `call` example joins the call of a room and leaves again.

## Status

Early. The core can join and leave a call in the room-state format
(`org.matrix.msc3401.call.member`) and read the memberships of others. A
membership is not kept alive yet, and there is no key exchange.

## Origin

vermiculatum is written from the public Matrix spec proposals (MSC3401,
MSC4143, MSC4140, MSC4195, MSC4354) and from the Apache-2.0 matrix-js-sdk. It
is not derived from any AGPL implementation.

## Licence

Licensed under either of the [Apache License, Version 2.0](LICENSE-APACHE) or
the [MIT licence](LICENSE-MIT), at your option.
