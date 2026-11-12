use serde::{Deserialize, Serialize};
use serde_json::{Map, Value};

/// How a member's media can be reached: a transport type and whatever
/// properties that type defines.
///
/// Homeservers advertise these and members repeat the ones they publish on in
/// their membership. See [`crate::livekit`] for the one type in use.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Transport {
    /// The transport type, such as `livekit`.
    #[serde(rename = "type")]
    pub kind: String,
    /// The properties specific to the type.
    #[serde(flatten)]
    pub properties: Map<String, Value>,
}
