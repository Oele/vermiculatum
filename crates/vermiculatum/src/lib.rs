//! MatrixRTC call signalling, without a Matrix SDK inside.
//!
//! This crate knows what the events of a call look like and when to send
//! them. It does not know how to talk to a homeserver: that is done through
//! the small [`MatrixClient`] interface, which a bridge crate implements for a
//! real Matrix SDK. Media is out of scope as well; it belongs to the client of
//! the transport, such as LiveKit's.
//!
//! What is here so far is joining and leaving a call in the room-state format
//! ([`room_state`]), which is the one deployed clients understand, and reading
//! who else is in it.

pub mod call;
mod client;
pub mod keys;
pub mod livekit;
pub mod room_state;
mod slot;
mod transport;
pub mod upkeep;

pub use client::{ClientError, DelayedEventAction, Device, ErrorKind, MatrixClient};
pub use slot::Slot;
pub use transport::Transport;
