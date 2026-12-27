use crate::room_state::Membership;
use crate::sticky::{MemberContent, StickyEvent};
use crate::{Transport, livekit};

/// The two formats a call membership comes in.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Hash)]
pub enum Format {
    /// A state event per device: [`crate::room_state`]. What deployed
    /// clients send.
    #[default]
    RoomState,
    /// Sticky events (MSC4354): [`crate::sticky`]. What MSC4143 asks for,
    /// and needs a homeserver that has them.
    Sticky,
}

/// A device in a call, whichever format its membership came in.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Member {
    /// The membership event that puts the device in the call now.
    pub event_id: String,
    /// The user in the call.
    pub user_id: String,
    /// The device in the call. Empty when a sticky membership does not say,
    /// in which case media keys cannot be exchanged with it.
    pub device_id: String,
    /// The id the member goes by in key messages and towards the media
    /// backend.
    pub member_id: String,
    /// When the device joined, in milliseconds, by the homeserver's clock.
    pub created_ts: u64,
    /// The moment the membership stops being valid unless it is renewed, in
    /// milliseconds. One in room state goes by the homeserver's clock, a
    /// sticky one by ours.
    pub expires_ts: u64,
    /// The transports the member publishes on.
    pub transports: Vec<Transport>,
    /// The format of the membership event.
    pub format: Format,
    /// The type of the membership event, which tells which names the member
    /// goes by: one with an `m.rtc.member` event reads its media keys as
    /// [`crate::keys::STABLE_EVENT_TYPE`].
    pub event_type: &'static str,
}

impl Member {
    /// The member of a sticky membership event that reads as joined. The
    /// time it joined is not in the event; the caller has to have kept it
    /// from the first event of this membership.
    pub fn from_sticky(event: &StickyEvent, content: &MemberContent, created_ts: u64) -> Self {
        Self {
            event_id: event.event_id.clone(),
            user_id: event.sender.clone(),
            device_id: content.member.device_id.clone().unwrap_or_default(),
            member_id: content.member.id.clone(),
            created_ts,
            expires_ts: event.sticky_until,
            transports: content.transports.published.clone(),
            format: Format::Sticky,
            event_type: event.event_type.as_str(),
        }
    }

    /// The device in the call.
    pub fn device_id(&self) -> &str {
        &self.device_id
    }

    /// The transport to find the member's media on: the LiveKit one if there
    /// is one, otherwise the first.
    pub fn transport(&self) -> Option<&Transport> {
        livekit::select(&self.transports).or_else(|| self.transports.first())
    }

    /// The identities the member may have on the SFUs of its transports.
    /// Which one depends on how the member got its token, so look for any.
    pub fn livekit_identities(&self) -> Vec<String> {
        livekit::identities(
            &self.transports,
            &self.user_id,
            &self.device_id,
            &self.member_id,
        )
    }
}

impl From<Membership> for Member {
    fn from(membership: Membership) -> Self {
        Self {
            member_id: membership.member_id(),
            expires_ts: membership.expires_ts(),
            event_id: membership.event_id,
            user_id: membership.user_id,
            device_id: membership.content.device_id,
            created_ts: membership.created_ts,
            transports: membership.content.foci_preferred,
            format: Format::RoomState,
            event_type: crate::room_state::EVENT_TYPE,
        }
    }
}
