# Browser call example

Join a Matrix call from WebAssembly, watch membership and media-key events in
the browser console, then leave after the chosen duration. The example uses
Matrix signalling and requests an SFU access token. It sends no audio or video.

Use a test account that can sign in with a password and has already joined the
room. You need the homeserver URL and the room ID (for example,
`!room:example.org`). The homeserver must allow browser requests from the
local page and provide a MatrixRTC LiveKit transport and token service.

## Run locally

From the root of the repository, install the WebAssembly target and the
`wasm-bindgen` CLI version used by this example:

```sh
rustup target add wasm32-unknown-unknown
cargo install --locked wasm-bindgen-cli --version 0.2.130
```

Build the crate, generate its JavaScript bindings and serve the output on
loopback. This step also needs Python 3.

```sh
cd examples/web-call
cargo build --locked --target wasm32-unknown-unknown --target-dir target
wasm-bindgen --target web --out-dir pkg target/wasm32-unknown-unknown/debug/web_call.wasm
cp index.html pkg/
python3 -m http.server 8000 --bind 127.0.0.1 --directory pkg
```

Open [the local example](http://127.0.0.1:8000/). Once the page shows
**Ready**, enter the test account and room details, then choose **Join call**.
The browser console shows events prefixed with `[web-call]`. After the
duration expires, the example leaves the call, logs out and displays
**Call finished**. Stop the local web server with Ctrl+C.
