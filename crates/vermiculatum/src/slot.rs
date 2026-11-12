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
    /// The slot ID as MSC4143 has it, `{application}#{id}`, which is how a
    /// slot is named outside of room-state memberships. The call of the room
    /// goes by the id `ROOM` there.
    pub fn slot_id(&self) -> String {
        let id = if self.application == CALL_APPLICATION && self.id.is_empty() {
            "ROOM"
        } else {
            &self.id
        };
        format!("{}#{id}", self.application)
    }

    /// The call of the room itself, the one every client joins by default.
    pub fn room_call() -> Self {
        Self {
            application: CALL_APPLICATION.to_owned(),
            id: String::new(),
        }
    }
}
