//! MatrixRTC call signalling, without a Matrix SDK inside.
//!
//! This crate knows what the events of a call look like and when to send
//! them. It does not know how to talk to a homeserver: that is done through
//! the small [`MatrixClient`] interface, which a bridge crate implements for a
//! real Matrix SDK. Media is out of scope as well; it belongs to the client of
//! the transport, such as LiveKit's.
//!
//! The crate is in layers, each usable by itself:
//!
//! - [`room_state`] and [`livekit`] are the formats: what a membership event
//!   looks like and how its transports are read. [`sticky`] is the format
//!   that is to replace the one in room state.
//! - [`notification`] is the event that makes the other clients ring.
//! - [`upkeep`] and [`keys`] are state machines without I/O or a clock. They
//!   say what to send when, to keep our membership alive and to exchange
//!   media keys.
//! - [`call`] runs those against a [`MatrixClient`], and is what an
//!   application normally uses.

pub mod call;
mod client;
pub mod keys;
pub mod livekit;
mod member;
pub mod notification;
pub mod room_state;
mod slot;
pub mod sticky;
#[doc(hidden)] // For the other crates here.
pub mod surplus;
mod transport;
pub mod upkeep;

pub use client::{ClientError, DelayedEventAction, Device, ErrorKind, MatrixClient};
pub use member::{Format, Member};
pub use slot::{PER_MEMBER_ENCRYPTION, SLOT_EVENT_TYPE, STABLE_SLOT_EVENT_TYPE, Slot, SlotState};
pub use transport::Transport;
