use serde_json::{Value, json};

/// The type of the state event that opens and closes a slot, as deployed.
/// Its state key is the slot ID.
pub const SLOT_EVENT_TYPE: &str = "org.matrix.msc4143.rtc.slot";

/// The same once MSC4143 is part of the spec.
pub const STABLE_SLOT_EVENT_TYPE: &str = "m.rtc.slot";

/// The way of encrypting media in which every member has a key of its own,
/// as a slot names it.
pub const PER_MEMBER_ENCRYPTION: &str = "org.matrix.msc4143.per_member";

/// What the room says of a slot.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum SlotState {
    /// The room has no event for the slot. Deployed clients go by
    /// memberships alone then, and so do we.
    #[default]
    Missing,
    /// The slot is open for its application.
    Open,
    /// The slot is closed, or its event does not add up to an open one:
    /// memberships in sticky events do not count.
    Closed,
}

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

    /// Reads the content of the slot event of this slot, the one with
    /// [`Slot::slot_id`] for its state key. `None` is for a room without.
    pub fn state(&self, content: Option<&Value>) -> SlotState {
        match content {
            None => SlotState::Missing,
            Some(content)
                if content["status"] == "open"
                    && content["application"]["type"] == self.application.as_str() =>
            {
                SlotState::Open
            }
            Some(_) => SlotState::Closed,
        }
    }

    /// The content of the slot event that opens this slot, with media
    /// encryption by a key per member or without any. Sending it takes the
    /// power level for state events of [`SLOT_EVENT_TYPE`].
    pub fn open_content(&self, encrypted: bool) -> Value {
        let mut content = json!({
            "status": "open",
            "application": { "type": self.application },
        });
        if encrypted {
            content["encryption"] = json!({ "type": PER_MEMBER_ENCRYPTION });
        }
        content
    }

    /// The content of the slot event that closes this slot.
    pub fn closed_content(&self) -> Value {
        json!({ "status": "closed", "application": { "type": self.application } })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn reads_what_the_room_says_of_a_slot() {
        let slot = Slot::room_call();
        assert_eq!(slot.state(None), SlotState::Missing);
        assert_eq!(slot.state(Some(&slot.open_content(true))), SlotState::Open);
        assert_eq!(slot.state(Some(&slot.open_content(false))), SlotState::Open);
        assert_eq!(slot.state(Some(&slot.closed_content())), SlotState::Closed);
        // Open for something else, or nothing that makes sense: closed.
        let other = json!({ "status": "open", "application": { "type": "m.other" } });
        assert_eq!(slot.state(Some(&other)), SlotState::Closed);
        assert_eq!(slot.state(Some(&json!({}))), SlotState::Closed);
        assert_eq!(
            slot.state(Some(&json!({ "status": "open" }))),
            SlotState::Closed
        );
    }
}
