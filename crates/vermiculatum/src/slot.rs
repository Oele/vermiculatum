/// The application every Matrix call uses.
pub const CALL_APPLICATION: &str = "m.call";

/// A place in a room where members meet: an application and an id that tells
/// apart several instances of that application in the same room.
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub struct Slot {
    /// The application's identifier, `m.call` for calls.
    pub application: String,
    /// The application's own id of the slot. Empty for the one call that
    /// belongs to the room as a whole.
    pub id: String,
}

impl Slot {
    /// The call of the room itself, the one every client joins by default.
    pub fn room_call() -> Self {
        Self {
            application: CALL_APPLICATION.to_owned(),
            id: String::new(),
        }
    }
}
