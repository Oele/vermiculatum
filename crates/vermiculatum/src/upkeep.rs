//! Keeping our own membership alive, in either format, and ending it.
//!
//! [`Upkeep`] is a state machine without I/O or a clock of its own. Ask it
//! with [`Upkeep::poll`] what to do at a given time, do the one request it
//! names, and report how that went with [`Upkeep::handle`]. It never has more
//! than one request under way.
//!
//! Two things keep a membership from outliving a device that vanished. One
//! is that it lapses: in room state by its `expires`, as a sticky event by
//! no longer being sticky. It is renewed shortly before. The other, much
//! quicker, is a delayed leave event (MSC4140): the homeserver holds a leave
//! that it sends by itself unless we keep restarting its delay. Homeservers
//! without delayed events only get the first.

use serde_json::{Map, Value};

use crate::client::{DelayedEventAction, ErrorKind};
use crate::room_state::{self, MemberContent};
use crate::{Format, Slot, Transport, sticky};

/// How to keep a membership.
#[derive(Clone, Debug)]
pub struct Config {
    /// How long the membership is valid for each time it is renewed. A
    /// sticky membership is never valid for more than an hour at a time.
    pub expires_ms: u64,
    /// How long before the membership lapses it is renewed.
    pub expiry_headroom_ms: u64,
    /// The delay of the delayed leave event: how long the homeserver waits
    /// after last hearing from us before it ends our membership.
    pub delayed_leave_ms: u64,
    /// How often the delay of the delayed leave event is started over. Has
    /// to be well below `delayed_leave_ms`.
    pub delayed_leave_restart_ms: u64,
    /// How long to wait for the answer to such a restart before trying again.
    pub restart_timeout_ms: u64,
    /// How long to wait after a failed request before trying again.
    pub retry_ms: u64,
    /// How often to try a request again before giving up on it.
    pub max_retries: u32,
    /// How long to wait for the answer to a request. No answer in time
    /// counts as a failure worth trying again.
    pub request_timeout_ms: u64,
    /// What kind of call this is meant to be: `audio` or `video`, the
    /// latter unless said otherwise. Other clients go by this to decide how
    /// to present the call.
    pub intent: Option<String>,
}

impl Default for Config {
    fn default() -> Self {
        Self {
            expires_ms: room_state::DEFAULT_EXPIRES_MS,
            expiry_headroom_ms: 5_000,
            delayed_leave_ms: 8_000,
            delayed_leave_restart_ms: 5_000,
            restart_timeout_ms: 2_000,
            retry_ms: 3_000,
            max_retries: 10,
            request_timeout_ms: 20_000,
            intent: Some("video".to_owned()),
        }
    }
}

/// Delays shorter than this are not worth a delayed leave event.
const MIN_DELAYED_LEAVE_MS: u64 = 1_000;

/// The least time between a renewal and an early one after it: see
/// [`Upkeep::renew_early`]. Others decide how often those are asked for.
const EARLY_RENEWAL_SPACING_MS: u64 = 5_000;

/// A request for the homeserver, about the membership event of our device.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Request {
    /// Schedule a leave as a delayed event: a state event or a sticky one,
    /// like the membership itself.
    ScheduleDelayedLeave {
        /// The content of the leave.
        content: Value,
        /// The delay to schedule it with.
        delay_ms: u64,
        /// The transaction ID to send it under. It stays the same when the
        /// request is made again because its outcome was not known, so that
        /// the homeserver does not end up with two.
        transaction_id: String,
    },
    /// Act on the delayed leave event.
    UpdateDelayedLeave {
        /// The delay ID the homeserver gave when it was scheduled.
        delay_id: String,
        /// What to do with it.
        action: DelayedEventAction,
        /// How long to wait for the answer, when that is shorter than for
        /// other requests. No answer in time is to be reported as
        /// [`ErrorKind::Transient`].
        timeout_ms: Option<u64>,
    },
    /// Send the membership event with this content: as a state event, or
    /// as a sticky event that stays so for [`sticky::MAX_STICKY_MS`].
    SendMembership {
        /// The content: a membership or a leave.
        content: Value,
    },
}

/// The answer to a successful [`Request`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Response {
    /// The delayed leave event was scheduled.
    Scheduled {
        /// The delay ID of the homeserver.
        delay_id: String,
    },
    /// The membership event was sent.
    Sent {
        /// The ID the homeserver gave the event.
        event_id: String,
    },
    /// The request was carried out.
    Done,
}

/// What [`Upkeep::poll`] wants to happen next.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Poll {
    /// Make this request and report its outcome.
    Request(Request),
    /// Nothing to do until this time, or at all until something is reported
    /// when there is no time.
    Wait(Option<u64>),
    /// The membership has ended; see [`Upkeep::status`] for how.
    Finished,
}

/// Where our membership stands.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Status {
    /// The membership is being put in place.
    Joining,
    /// Other clients see us in the call.
    Joined,
    /// We have not reached the homeserver for so long that it has probably
    /// ended our membership. It is restored as soon as we get through.
    Disconnected,
    /// The membership is being ended.
    Leaving,
    /// The membership has ended as asked.
    Left,
    /// The membership could not be put in place or kept, or could not be
    /// ended properly, because of this.
    Failed(ErrorKind),
}

#[derive(Clone, Debug, PartialEq, Eq)]
enum DelayedLeave {
    /// There is none, and one can be scheduled as far as we know.
    Missing,
    /// The homeserver does not do delayed events.
    Unsupported,
    Scheduled {
        delay_id: String,
        /// The earliest the homeserver sends it if it does not hear from
        /// us: counted from when we last asked, not from the answer.
        fires_at: u64,
        /// When to start its delay over.
        restart_at: u64,
        /// Whether the homeserver confirmed it at our last attempt.
        confirmed: bool,
    },
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Sent {
    Schedule,
    Restart,
    SendNow,
    Cancel,
    Join,
    Renew,
    Leave,
}

/// The membership of our device once it has been sent.
#[derive(Clone, Debug)]
struct Held {
    /// When the homeserver answered that it has it, by our clock.
    joined_at: u64,
    /// When we last set out to send it.
    sent_at: u64,
    /// The ID of the event as last sent, if the homeserver said.
    event_id: Option<String>,
    /// When the room says it started, once we have seen that, by the
    /// homeserver's clock.
    created_ts: Option<u64>,
    /// Whether we have seen it in the room.
    seen: bool,
    /// How many times `expires_ms` it is valid for.
    periods: u64,
}

/// The state machine that keeps the membership of our device in one slot.
// Its flags are independent of each other, not states of one thing.
#[allow(clippy::struct_excessive_bools)]
#[derive(Clone, Debug)]
pub struct Upkeep {
    config: Config,
    user_id: String,
    device_id: String,
    slot: Slot,
    transports: Vec<Transport>,
    /// The id of our membership when it goes out as sticky events.
    sticky_member_id: Option<String>,
    delay_ms: u64,
    delayed: DelayedLeave,
    held: Option<Held>,
    /// Whether to send the membership again at the next chance, before it
    /// is due: see [`Self::renew_early`].
    renew_early: bool,
    /// When the next early renewal may go out.
    early_renewal_at: u64,
    /// When to try a renewal again after one that failed. Apart from
    /// [`Self::retry_at`], since the delayed leave event has to be kept from
    /// firing meanwhile.
    renewal_retry_at: u64,
    /// A join was sent whose outcome we never learnt: the membership may
    /// be in the room without us holding it.
    maybe_joined: bool,
    /// What is under way, and since when.
    in_flight: Option<(Sent, u64)>,
    retry_at: u64,
    retries: u32,
    /// Tells our transaction IDs apart from those of other runs.
    transaction_base: String,
    /// How many delayed leave events we have had scheduled.
    schedules: u64,
    disconnected: bool,
    leaving: bool,
    failure: Option<ErrorKind>,
    finished: bool,
    /// How far the homeserver's clock is ahead of ours.
    homeserver_ahead_ms: i64,
}

impl Upkeep {
    /// A membership in room state that is yet to be sent. `transports` are
    /// the ones to publish on.
    pub fn new(
        config: Config,
        user_id: impl Into<String>,
        device_id: impl Into<String>,
        slot: Slot,
        transports: Vec<Transport>,
    ) -> Self {
        let mut random = [0; 8];
        getrandom::getrandom(&mut random).expect("the system has randomness");
        Self {
            delay_ms: config.delayed_leave_ms,
            config,
            user_id: user_id.into(),
            device_id: device_id.into(),
            slot,
            transports,
            sticky_member_id: None,
            delayed: DelayedLeave::Missing,
            held: None,
            renew_early: false,
            early_renewal_at: 0,
            renewal_retry_at: 0,
            maybe_joined: false,
            in_flight: None,
            retry_at: 0,
            retries: 0,
            transaction_base: format!("{:016x}", u64::from_be_bytes(random)),
            schedules: 0,
            disconnected: false,
            leaving: false,
            failure: None,
            finished: false,
            homeserver_ahead_ms: 0,
        }
    }

    /// A membership in sticky events that is yet to be sent, under a member
    /// id made up for it: see [`sticky::new_member_id`].
    pub fn sticky(
        config: Config,
        user_id: impl Into<String>,
        device_id: impl Into<String>,
        member_id: impl Into<String>,
        slot: Slot,
        transports: Vec<Transport>,
    ) -> Self {
        let mut upkeep = Self::new(config, user_id, device_id, slot, transports);
        upkeep.sticky_member_id = Some(member_id.into());
        upkeep
    }

    /// Tells the machine by how many milliseconds the homeserver's clock is
    /// ahead of ours, less than zero where it is behind. A membership in room
    /// state is dated by that clock; all else here goes by ours.
    pub fn homeserver_is_ahead_by(&mut self, ahead_ms: i64) {
        self.homeserver_ahead_ms = ahead_ms;
    }

    /// When the membership started, by the homeserver's clock: what the room
    /// says, or else what it is likely to say.
    fn started_at(&self, held: &Held) -> u64 {
        let joined_at = held.joined_at;
        held.created_ts
            .unwrap_or_else(|| joined_at.saturating_add_signed(self.homeserver_ahead_ms))
    }

    /// The format the membership is sent in, which says how to carry out
    /// the requests.
    pub fn format(&self) -> Format {
        match self.sticky_member_id {
            Some(_) => Format::Sticky,
            None => Format::RoomState,
        }
    }

    /// The slot as it is named in the membership that we publish.
    pub(crate) fn wire_slot(&self) -> &Slot {
        &self.slot
    }

    /// How long the membership is valid each time it is sent.
    fn period_ms(&self) -> u64 {
        match self.sticky_member_id {
            Some(_) => self.config.expires_ms.min(sticky::MAX_STICKY_MS),
            None => self.config.expires_ms,
        }
    }

    /// When the membership stops counting unless it is sent again, by our
    /// clock. In room state that is counted from when it started, as a sticky
    /// event from when it was last sent.
    fn lapses_at(&self, held: &Held) -> u64 {
        if self.sticky_member_id.is_some() {
            held.sent_at + self.period_ms()
        } else {
            let lapses_at = self.started_at(held) + self.period_ms() * held.periods;
            lapses_at.saturating_add_signed(self.homeserver_ahead_ms.saturating_neg())
        }
    }

    /// The content that ends the membership.
    fn leave_content(&self) -> Value {
        match &self.sticky_member_id {
            Some(member_id) => sticky::leave_content(&self.slot, member_id),
            None => Value::Object(Map::new()),
        }
    }

    /// Where the membership stands.
    pub fn status(&self) -> Status {
        match (self.finished, self.failure) {
            (true, Some(kind)) => Status::Failed(kind),
            (true, None) => Status::Left,
            (false, _) if self.leaving => Status::Leaving,
            (false, _) if self.held.is_none() => Status::Joining,
            (false, _) if self.disconnected => Status::Disconnected,
            (false, _) => Status::Joined,
        }
    }

    /// Whether our membership event is in the room, as far as we know.
    pub fn is_joined(&self) -> bool {
        self.held.is_some() && !self.leaving
    }

    /// The ID of our membership event as we last sent it, while we are
    /// joined and the homeserver has said.
    pub fn own_event_id(&self) -> Option<&str> {
        self.held.as_ref()?.event_id.as_deref()
    }

    /// Ends the membership. The machine finishes once that is done.
    pub fn leave(&mut self) {
        if !self.leaving {
            self.leaving = true;
            self.retry_at = 0;
            self.retries = 0;
        }
    }

    /// Tells the machine that the membership event with this ID is in the
    /// room for our device, and when the room says the membership started.
    /// Only the event we sent ourselves counts.
    pub fn own_membership_seen(&mut self, event_id: &str, created_ts: u64) {
        if let Some(held) = &mut self.held
            && held.event_id.as_deref().is_none_or(|ours| ours == event_id)
        {
            held.created_ts.get_or_insert(created_ts);
            held.seen = true;
        }
    }

    /// Tells the machine that the room has no membership for our device.
    /// If it had been seen there before, something ended it behind our
    /// back, and the machine joins again.
    pub fn own_membership_missing(&mut self) {
        if self.held.as_ref().is_some_and(|held| held.seen) {
            self.held = None;
        }
    }

    /// Has the membership sent again at the next chance rather than shortly
    /// before it lapses, for someone who may not be able to read it as it
    /// was last sent: an encrypted membership can be read only by the
    /// devices that were in the room when it went out. Only while it is
    /// held, since a join to come goes out anew anyway. Asked for time and
    /// again, it goes out once in a few seconds.
    pub fn renew_early(&mut self) {
        if self.held.is_some() {
            self.renew_early = true;
        }
    }

    /// What to do at `now_ms`.
    pub fn poll(&mut self, now_ms: u64) -> Poll {
        if self.finished {
            return Poll::Finished;
        }
        if self.in_flight.is_some() {
            return Poll::Wait(None);
        }
        if now_ms < self.retry_at {
            return Poll::Wait(Some(self.retry_at));
        }
        let (sent, request) = if self.leaving {
            let Some(next) = self.next_while_leaving() else {
                self.finished = true;
                return Poll::Finished;
            };
            next
        } else {
            match self.next_while_staying(now_ms) {
                Ok(next) => next,
                Err(wait) => return Poll::Wait(wait),
            }
        };
        self.in_flight = Some((sent, now_ms));
        Poll::Request(request)
    }

    fn next_while_leaving(&self) -> Option<(Sent, Request)> {
        let may_be_in_the_room = self.held.is_some() || self.maybe_joined;
        if let DelayedLeave::Scheduled { delay_id, .. } = &self.delayed {
            // With a membership in the room the delayed leave event is the
            // leave; without one it must not be sent at all.
            let (sent, action) = if may_be_in_the_room {
                (Sent::SendNow, DelayedEventAction::Send)
            } else {
                (Sent::Cancel, DelayedEventAction::Cancel)
            };
            let request = Request::UpdateDelayedLeave {
                delay_id: delay_id.clone(),
                action,
                timeout_ms: None,
            };
            return Some((sent, request));
        }
        may_be_in_the_room.then(|| {
            let content = self.leave_content();
            (Sent::Leave, Request::SendMembership { content })
        })
    }

    fn next_while_staying(&self, now_ms: u64) -> Result<(Sent, Request), Option<u64>> {
        let schedule = || {
            let request = Request::ScheduleDelayedLeave {
                content: self.leave_content(),
                delay_ms: self.delay_ms,
                transaction_id: format!("{}-{}", self.transaction_base, self.schedules),
            };
            (Sent::Schedule, request)
        };
        let restart = |delay_id: &String, fires_at: u64| {
            let until_fired = fires_at.saturating_sub(now_ms);
            let timeout_ms = if until_fired == 0 {
                self.config.restart_timeout_ms
            } else {
                self.config.restart_timeout_ms.min(until_fired)
            };
            let request = Request::UpdateDelayedLeave {
                delay_id: delay_id.clone(),
                action: DelayedEventAction::Restart,
                timeout_ms: Some(timeout_ms),
            };
            (Sent::Restart, request)
        };
        let Some(held) = &self.held else {
            // The delayed leave event goes first, so that there is never a
            // membership without one, and it is kept from firing while the
            // join is still being tried.
            return Ok(match &self.delayed {
                DelayedLeave::Missing => schedule(),
                DelayedLeave::Scheduled {
                    delay_id,
                    fires_at,
                    restart_at,
                    ..
                } if now_ms >= *restart_at => restart(delay_id, *fires_at),
                _ => (Sent::Join, self.membership(None, 1)),
            });
        };
        let started = self.started_at(held);
        let renew_at = self
            .lapses_at(held)
            .saturating_sub(self.config.expiry_headroom_ms);
        let (protected, restart_at) = match &self.delayed {
            DelayedLeave::Missing => return Ok(schedule()),
            DelayedLeave::Unsupported => (true, None),
            DelayedLeave::Scheduled {
                delay_id,
                fires_at,
                restart_at,
                confirmed,
            } => {
                if now_ms >= *restart_at {
                    return Ok(restart(delay_id, *fires_at));
                }
                (*confirmed, Some(*restart_at))
            }
        };
        // Renewing puts the membership back if the homeserver has ended it
        // meanwhile, so only do it while the delayed leave event is known to
        // be pending.
        let due_at = if self.renew_early {
            renew_at.min(self.early_renewal_at)
        } else {
            renew_at
        };
        let due_at = due_at.max(self.renewal_retry_at);
        if now_ms >= due_at && protected {
            return Ok((
                Sent::Renew,
                self.membership(Some(started), held.periods + 1),
            ));
        }
        Err(Some(restart_at.map_or(due_at, |at| at.min(due_at))))
    }

    fn membership(&self, created_ts: Option<u64>, periods: u64) -> Request {
        if let Some(member_id) = &self.sticky_member_id {
            // The same every time: sending it again is what renews it.
            let content = sticky::join_content(
                &self.user_id,
                &self.device_id,
                member_id,
                &self.slot,
                &self.transports,
                self.config.intent.as_deref(),
            );
            return Request::SendMembership { content };
        }
        let mut content = MemberContent::new(
            &self.user_id,
            &self.device_id,
            &self.slot,
            &self.transports,
            self.config.expires_ms * periods,
            created_ts,
        );
        content.intent.clone_from(&self.config.intent);
        let content = serde_json::to_value(content).expect("a membership is plain JSON");
        Request::SendMembership { content }
    }

    /// Reports the outcome of the request [`poll`](Self::poll) asked for.
    pub fn handle(&mut self, now_ms: u64, outcome: Result<Response, ErrorKind>) {
        let Some((sent, sent_at)) = self.in_flight.take() else {
            return;
        };
        let was_leaving = self.leaving;
        match sent {
            Sent::Schedule => self.scheduled(now_ms, sent_at, outcome),
            Sent::Restart => self.restarted(now_ms, sent_at, outcome.map(drop)),
            Sent::SendNow | Sent::Cancel => {
                self.delayed_leave_ended(now_ms, sent, outcome.map(drop));
            }
            Sent::Join => self.join_sent(now_ms, sent_at, outcome),
            Sent::Renew => self.renewal_sent(now_ms, sent_at, outcome),
            Sent::Leave => self.leave_sent(now_ms, outcome.map(drop)),
        }
        // What a request from before the leave wanted to wait for is of no
        // more interest.
        if was_leaving && !matches!(sent, Sent::SendNow | Sent::Cancel | Sent::Leave) {
            self.retry_at = 0;
            self.retries = 0;
        }
    }

    fn scheduled(&mut self, now_ms: u64, sent_at: u64, outcome: Result<Response, ErrorKind>) {
        match outcome {
            Ok(Response::Scheduled { delay_id }) => {
                self.retries = 0;
                self.schedules += 1;
                self.delayed = DelayedLeave::Scheduled {
                    delay_id,
                    fires_at: sent_at + self.delay_ms,
                    restart_at: sent_at + restart_interval(&self.config, self.delay_ms),
                    confirmed: true,
                };
            }
            Err(ErrorKind::DelayTooLarge) if self.delay_ms / 2 >= MIN_DELAYED_LEAVE_MS => {
                self.delay_ms /= 2;
            }
            Err(kind @ (ErrorKind::RateLimited { .. } | ErrorKind::Transient)) => {
                if self.back_off(now_ms, kind) {
                    return;
                }
                if self.held.is_some() {
                    // A membership that is already there keeps waiting for
                    // its protection, however long that takes.
                    self.retry_at = now_ms.saturating_add(self.wait_after(kind));
                } else {
                    // A join goes on without: if the homeserver is out of
                    // reach, the join will find out too.
                    self.retries = 0;
                    self.delayed = DelayedLeave::Unsupported;
                }
            }
            Ok(_) | Err(_) => self.delayed = DelayedLeave::Unsupported,
        }
    }

    fn restarted(&mut self, now_ms: u64, sent_at: u64, outcome: Result<(), ErrorKind>) {
        let DelayedLeave::Scheduled {
            fires_at,
            restart_at,
            confirmed,
            ..
        } = &mut self.delayed
        else {
            return;
        };
        let may_have_fired = now_ms >= *fires_at;
        match outcome {
            Ok(()) => {
                *fires_at = sent_at + self.delay_ms;
                *restart_at = sent_at + restart_interval(&self.config, self.delay_ms);
                *confirmed = true;
                self.retries = 0;
                self.disconnected = false;
            }
            Err(ErrorKind::Gone) => {
                // Too early for the homeserver to have sent it means it was
                // cancelled or lost and only needs replacing. Otherwise it
                // was sent, and took with it the membership we had then: one
                // we sent after it fired is still there.
                if may_have_fired
                    && let Some(held) = &self.held
                    && held.sent_at <= *fires_at
                {
                    self.held = None;
                }
                self.retries = 0;
                self.delayed = DelayedLeave::Missing;
            }
            Err(kind) => {
                *confirmed = false;
                let retryable =
                    matches!(kind, ErrorKind::RateLimited { .. } | ErrorKind::Transient);
                if self.held.is_none() {
                    // Still joining: this counts towards giving up on it.
                    if !(retryable && self.back_off(now_ms, kind)) {
                        self.fail(kind);
                    }
                    return;
                }
                if may_have_fired {
                    self.disconnected = true;
                }
                if may_have_fired && !retryable {
                    // It has had its chance. Whether there can be another
                    // is for scheduling one to find out.
                    self.delayed = DelayedLeave::Missing;
                    return;
                }
                // Keep at it: only an answer tells whether the membership
                // is still there. Quickly while there is something to save,
                // patiently after.
                self.retry_at = now_ms.saturating_add(match kind {
                    ErrorKind::RateLimited {
                        retry_after_ms: Some(ms),
                    } => ms,
                    _ if may_have_fired => self.config.retry_ms,
                    _ => self.config.retry_ms.min(1_000),
                });
            }
        }
    }

    fn delayed_leave_ended(&mut self, now_ms: u64, sent: Sent, outcome: Result<(), ErrorKind>) {
        match outcome {
            Ok(()) => {
                if sent == Sent::SendNow {
                    self.held = None;
                    self.maybe_joined = false;
                }
                self.delayed = DelayedLeave::Missing;
            }
            Err(kind @ (ErrorKind::RateLimited { .. } | ErrorKind::Transient))
                if self.back_off(now_ms, kind) => {}
            // Whatever became of it, it is of no more use. An ordinary leave
            // follows if the membership may still be there.
            Err(_) => {
                self.retries = 0;
                self.retry_at = 0;
                self.delayed = DelayedLeave::Missing;
            }
        }
    }

    fn join_sent(&mut self, now_ms: u64, sent_at: u64, outcome: Result<Response, ErrorKind>) {
        match outcome {
            Ok(response) => {
                self.retries = 0;
                self.disconnected = false;
                self.maybe_joined = false;
                self.renew_early = false;
                self.renewal_retry_at = 0;
                self.held = Some(Held {
                    joined_at: now_ms,
                    sent_at,
                    event_id: sent_event_id(response),
                    created_ts: None,
                    seen: false,
                    periods: 1,
                });
                self.confirm_delayed_leave(now_ms);
            }
            Err(kind) => {
                // Without an answer the event may have gone through.
                self.maybe_joined |= kind == ErrorKind::Transient;
                self.retry_or_fail(now_ms, kind);
            }
        }
    }

    fn renewal_sent(&mut self, now_ms: u64, sent_at: u64, outcome: Result<Response, ErrorKind>) {
        let lapses_at = self.held.as_ref().map(|held| self.lapses_at(held));
        let (Some(held), Some(lapses_at)) = (&mut self.held, lapses_at) else {
            return;
        };
        match outcome {
            Ok(response) => {
                self.retries = 0;
                self.renew_early = false;
                self.early_renewal_at = sent_at.saturating_add(EARLY_RENEWAL_SPACING_MS);
                held.periods += 1;
                held.sent_at = sent_at;
                held.event_id = sent_event_id(response).or(held.event_id.take());
                self.confirm_delayed_leave(now_ms);
            }
            Err(kind @ (ErrorKind::RateLimited { .. } | ErrorKind::Transient)) => {
                // Keep at it until nobody sees the membership anymore, then
                // start afresh.
                self.retries = 0;
                if now_ms >= lapses_at {
                    self.held = None;
                } else {
                    self.renewal_retry_at = now_ms.saturating_add(self.wait_after(kind));
                }
            }
            Err(kind) => self.fail(kind),
        }
    }

    fn leave_sent(&mut self, now_ms: u64, outcome: Result<(), ErrorKind>) {
        match outcome {
            Ok(()) => {
                self.held = None;
                self.maybe_joined = false;
            }
            Err(kind) => {
                let retryable =
                    matches!(kind, ErrorKind::RateLimited { .. } | ErrorKind::Transient);
                if !(retryable && self.back_off(now_ms, kind)) {
                    // There is nothing more to try once this has failed.
                    self.failure.get_or_insert(kind);
                    self.finished = true;
                }
            }
        }
    }

    /// Some homeservers cancel a delayed event when its sender sends another
    /// event with the same state key, so have the next restart find out at
    /// once whether ours is still there.
    fn confirm_delayed_leave(&mut self, now_ms: u64) {
        if let DelayedLeave::Scheduled { restart_at, .. } = &mut self.delayed {
            *restart_at = now_ms;
        }
    }

    fn wait_after(&self, kind: ErrorKind) -> u64 {
        match kind {
            ErrorKind::RateLimited {
                retry_after_ms: Some(ms),
            } => ms,
            _ => self.config.retry_ms,
        }
    }

    /// Schedules another attempt, if there are attempts left.
    fn back_off(&mut self, now_ms: u64, kind: ErrorKind) -> bool {
        if self.retries >= self.config.max_retries {
            return false;
        }
        self.retries += 1;
        self.retry_at = now_ms.saturating_add(self.wait_after(kind));
        true
    }

    fn retry_or_fail(&mut self, now_ms: u64, kind: ErrorKind) {
        let retryable = matches!(kind, ErrorKind::RateLimited { .. } | ErrorKind::Transient);
        if !(retryable && self.back_off(now_ms, kind)) {
            self.fail(kind);
        }
    }

    /// Gives up, after tidying up what can be tidied up.
    fn fail(&mut self, kind: ErrorKind) {
        self.failure.get_or_insert(kind);
        self.leaving = true;
        self.retries = 0;
        self.retry_at = 0;
    }
}

fn sent_event_id(response: Response) -> Option<String> {
    match response {
        Response::Sent { event_id } => Some(event_id),
        _ => None,
    }
}

/// How long after a restart of the delayed leave event the next one is due:
/// what was asked for, but early enough for a second try before it fires.
fn restart_interval(config: &Config, delay_ms: u64) -> u64 {
    config.delayed_leave_restart_ms.min(delay_ms * 5 / 8)
}

#[cfg(test)]
mod tests {
    use super::*;

    const DONE: Result<Response, ErrorKind> = Ok(Response::Done);

    fn upkeep() -> Upkeep {
        let transport = serde_json::from_value(serde_json::json!({
            "type": "livekit",
            "livekit_service_url": "https://jwt.example.com",
        }))
        .unwrap();
        Upkeep::new(
            Config::default(),
            "@alice:example.com",
            "DEVICE",
            Slot::room_call(),
            vec![transport],
        )
    }

    #[allow(clippy::unnecessary_wraps)]
    fn scheduled(delay_id: &str) -> Result<Response, ErrorKind> {
        Ok(Response::Scheduled {
            delay_id: delay_id.to_owned(),
        })
    }

    fn schedules(poll: &Poll, delay: u64) -> bool {
        matches!(poll, Poll::Request(Request::ScheduleDelayedLeave { delay_ms, .. }) if *delay_ms == delay)
    }

    fn update(delay_id: &str, action: DelayedEventAction, timeout_ms: Option<u64>) -> Poll {
        Poll::Request(Request::UpdateDelayedLeave {
            delay_id: delay_id.to_owned(),
            action,
            timeout_ms,
        })
    }

    /// The content of the membership the machine wants to send at `now_ms`.
    fn membership(upkeep: &mut Upkeep, now_ms: u64) -> Value {
        match upkeep.poll(now_ms) {
            Poll::Request(Request::SendMembership { content }) => content,
            other => panic!("expected a membership, got {other:?}"),
        }
    }

    /// Joins at time 0 with a delayed leave event that was confirmed at 20.
    fn joined() -> Upkeep {
        let mut upkeep = upkeep();
        assert!(schedules(&upkeep.poll(0), 8_000));
        assert_eq!(upkeep.poll(0), Poll::Wait(None));
        upkeep.handle(0, scheduled("d1"));
        assert_eq!(upkeep.status(), Status::Joining);
        let content = membership(&mut upkeep, 0);
        assert_eq!(content["expires"], room_state::DEFAULT_EXPIRES_MS);
        assert_eq!(content.get("created_ts"), None);
        upkeep.handle(10, DONE);
        assert_eq!(upkeep.status(), Status::Joined);
        // The join may have cancelled the delayed leave event: check at once.
        let restart = update("d1", DelayedEventAction::Restart, Some(2_000));
        assert_eq!(upkeep.poll(10), restart);
        upkeep.handle(20, DONE);
        assert_eq!(upkeep.poll(20), Poll::Wait(Some(5_010)));
        upkeep
    }

    #[test]
    fn sends_the_membership_again_early_when_asked() {
        let mut upkeep = Upkeep::sticky(
            Config::default(),
            "@alice:example.com",
            "DEVICE",
            "member",
            Slot::room_call(),
            Vec::new(),
        );
        // Not before it is held: the join is still to go out.
        upkeep.renew_early();
        assert!(schedules(&upkeep.poll(0), 8_000));
        upkeep.handle(0, scheduled("d1"));
        let join = membership(&mut upkeep, 0);
        upkeep.handle(10, DONE);
        let restart = update("d1", DelayedEventAction::Restart, Some(2_000));
        assert_eq!(upkeep.poll(10), restart);
        upkeep.handle(20, DONE);
        assert_eq!(upkeep.poll(20), Poll::Wait(Some(5_010)));

        // Due in close to an hour, but sent again now, the same as before.
        upkeep.renew_early();
        assert_eq!(membership(&mut upkeep, 30), join);
        upkeep.handle(40, DONE);
        assert_eq!(upkeep.poll(40), restart);
        upkeep.handle(50, DONE);
        // Once, and the next renewal is counted from it.
        assert_eq!(upkeep.poll(50), Poll::Wait(Some(5_040)));
        let held = upkeep.held.as_ref().unwrap();
        assert_eq!(upkeep.lapses_at(held), 30 + sticky::MAX_STICKY_MS);
    }

    /// Runs a sticky membership for half a minute in which someone new is
    /// in the call every second, with a homeserver that answers renewals
    /// with `renewal`. Returns when renewals went out, and the longest that
    /// the delayed leave event went without being restarted.
    fn with_a_newcomer_each_second(renewal: &Result<Response, ErrorKind>) -> (Vec<u64>, u64) {
        let mut upkeep = Upkeep::sticky(
            Config::default(),
            "@alice:example.com",
            "DEVICE",
            "member",
            Slot::room_call(),
            Vec::new(),
        );
        let (mut renewals, mut restarted_at, mut longest) = (Vec::new(), 0, 0);
        for now_ms in (0..30_000).step_by(100) {
            if now_ms % 1_000 == 500 {
                upkeep.renew_early();
            }
            while let Poll::Request(request) = upkeep.poll(now_ms) {
                let outcome = match request {
                    Request::ScheduleDelayedLeave { .. } => scheduled("d1"),
                    Request::UpdateDelayedLeave { .. } => {
                        longest = longest.max(now_ms - restarted_at);
                        restarted_at = now_ms;
                        DONE
                    }
                    Request::SendMembership { .. } if upkeep.held.is_none() => DONE,
                    Request::SendMembership { .. } => {
                        renewals.push(now_ms);
                        renewal.clone()
                    }
                };
                upkeep.handle(now_ms, outcome);
            }
        }
        (renewals, longest)
    }

    #[test]
    fn early_renewals_go_out_once_in_a_while_however_often_they_are_asked_for() {
        let (renewals, longest) = with_a_newcomer_each_second(&DONE);
        // The first at once.
        assert_eq!(renewals, [500, 5_500, 10_500, 15_500, 20_500, 25_500]);
        assert!(longest < Config::default().delayed_leave_ms);
    }

    #[test]
    fn a_refused_renewal_does_not_keep_the_delayed_leave_from_being_restarted() {
        let refused = Err(ErrorKind::RateLimited {
            retry_after_ms: Some(10_000),
        });
        let (renewals, longest) = with_a_newcomer_each_second(&refused);
        // As patient as the homeserver asks.
        assert_eq!(renewals, [500, 10_500, 20_500]);
        assert!(longest < Config::default().delayed_leave_ms, "{longest}");
    }

    #[test]
    fn a_wait_beyond_all_time_does_no_harm() {
        let refused = || {
            Err(ErrorKind::RateLimited {
                retry_after_ms: Some(u64::MAX),
            })
        };
        let (renewals, longest) = with_a_newcomer_each_second(&refused());
        assert_eq!(renewals, [500]);
        assert!(longest < Config::default().delayed_leave_ms);
        let mut upkeep = joined();
        let restart = update("d1", DelayedEventAction::Restart, Some(2_000));
        assert_eq!(upkeep.poll(5_010), restart);
        upkeep.handle(5_020, refused());
        assert_eq!(upkeep.poll(5_020), Poll::Wait(Some(u64::MAX)));
    }

    #[test]
    fn keeps_restarting_the_delayed_leave() {
        let mut upkeep = joined();
        let restart = update("d1", DelayedEventAction::Restart, Some(2_000));
        assert_eq!(upkeep.poll(5_010), restart);
        upkeep.handle(5_020, DONE);
        // Counted from when we asked, as the homeserver counts no later.
        assert_eq!(upkeep.poll(5_020), Poll::Wait(Some(10_010)));
    }

    #[test]
    fn leaves_by_sending_the_delayed_leave() {
        let mut upkeep = joined();
        upkeep.leave();
        assert_eq!(upkeep.status(), Status::Leaving);
        assert_eq!(
            upkeep.poll(100),
            update("d1", DelayedEventAction::Send, None)
        );
        upkeep.handle(110, DONE);
        assert_eq!(upkeep.poll(110), Poll::Finished);
        assert_eq!(upkeep.status(), Status::Left);
    }

    #[test]
    fn leaves_with_an_empty_membership_when_the_delayed_leave_is_gone() {
        let mut upkeep = joined();
        upkeep.leave();
        assert_eq!(
            upkeep.poll(100),
            update("d1", DelayedEventAction::Send, None)
        );
        upkeep.handle(110, Err(ErrorKind::Gone));
        assert_eq!(membership(&mut upkeep, 110), serde_json::json!({}));
        upkeep.handle(120, DONE);
        assert_eq!(upkeep.poll(120), Poll::Finished);
        assert_eq!(upkeep.status(), Status::Left);
    }

    #[test]
    fn a_leave_during_the_join_cancels_the_delayed_leave() {
        let mut upkeep = upkeep();
        assert!(matches!(upkeep.poll(0), Poll::Request(_)));
        upkeep.leave();
        upkeep.handle(5, scheduled("d1"));
        assert_eq!(
            upkeep.poll(5),
            update("d1", DelayedEventAction::Cancel, None)
        );
        upkeep.handle(9, DONE);
        assert_eq!(upkeep.poll(9), Poll::Finished);
        assert_eq!(upkeep.status(), Status::Left);
    }

    #[test]
    fn joins_without_delayed_events_where_there_are_none() {
        let mut upkeep = upkeep();
        assert!(matches!(upkeep.poll(0), Poll::Request(_)));
        upkeep.handle(0, Err(ErrorKind::Unsupported));
        membership(&mut upkeep, 0);
        upkeep.handle(0, DONE);
        assert_eq!(upkeep.status(), Status::Joined);
        let renew_at = room_state::DEFAULT_EXPIRES_MS - 5_000;
        assert_eq!(upkeep.poll(0), Poll::Wait(Some(renew_at)));

        upkeep.leave();
        assert_eq!(membership(&mut upkeep, 50), serde_json::json!({}));
    }

    #[test]
    fn halves_a_delay_the_homeserver_finds_too_large() {
        let mut upkeep = upkeep();
        assert!(matches!(upkeep.poll(0), Poll::Request(_)));
        upkeep.handle(0, Err(ErrorKind::DelayTooLarge));
        assert!(schedules(&upkeep.poll(0), 4_000));
        upkeep.handle(0, scheduled("d1"));
        membership(&mut upkeep, 0);
        upkeep.handle(0, DONE);
        assert!(matches!(upkeep.poll(0), Poll::Request(_)));
        upkeep.handle(0, DONE);
        // Restarts come sooner as well.
        assert_eq!(upkeep.poll(0), Poll::Wait(Some(2_500)));
    }

    #[test]
    fn replaces_a_delayed_leave_that_was_cancelled() {
        let mut upkeep = joined();
        assert!(matches!(upkeep.poll(5_010), Poll::Request(_)));
        upkeep.handle(5_020, Err(ErrorKind::Gone));
        assert_eq!(upkeep.status(), Status::Joined);
        assert!(schedules(&upkeep.poll(5_020), 8_000));
        upkeep.handle(5_030, scheduled("d2"));
        assert_eq!(upkeep.poll(5_030), Poll::Wait(Some(10_020)));
    }

    #[test]
    fn joins_again_after_the_homeserver_ended_the_membership() {
        let mut upkeep = joined();
        // Asleep until long after the delayed leave event fired.
        assert!(matches!(upkeep.poll(60_000), Poll::Request(_)));
        upkeep.handle(60_010, Err(ErrorKind::Gone));
        assert_eq!(upkeep.status(), Status::Joining);
        assert!(matches!(
            upkeep.poll(60_010),
            Poll::Request(Request::ScheduleDelayedLeave { .. })
        ));
        upkeep.handle(60_020, scheduled("d2"));
        let content = membership(&mut upkeep, 60_020);
        assert_eq!(content.get("created_ts"), None);
    }

    #[test]
    fn is_disconnected_while_restarts_fail_past_the_delay() {
        let mut upkeep = joined();
        assert!(matches!(upkeep.poll(5_010), Poll::Request(_)));
        upkeep.handle(6_010, Err(ErrorKind::Transient));
        assert_eq!(upkeep.status(), Status::Joined);
        assert_eq!(upkeep.poll(6_010), Poll::Wait(Some(7_010)));
        // The timeout shrinks to what is left of the delay.
        let restart = update("d1", DelayedEventAction::Restart, Some(1_000));
        assert_eq!(upkeep.poll(7_010), restart);
        upkeep.handle(8_015, Err(ErrorKind::Transient));
        assert_eq!(upkeep.status(), Status::Disconnected);
        // With nothing left to save there is no hurry anymore.
        assert_eq!(upkeep.poll(8_015), Poll::Wait(Some(11_015)));
        assert!(matches!(upkeep.poll(11_015), Poll::Request(_)));
        upkeep.handle(11_020, DONE);
        assert_eq!(upkeep.status(), Status::Joined);
    }

    #[test]
    fn renews_the_membership_before_it_lapses() {
        let mut upkeep = joined();
        upkeep.own_membership_seen("$any", 7);
        let expires = room_state::DEFAULT_EXPIRES_MS;
        let renew_at = 7 + expires - 5_000;
        // Just restarted, so the delayed leave event is known to be there.
        let mut now = 20;
        while now + 5_000 < renew_at {
            now += 5_000;
            assert!(matches!(upkeep.poll(now), Poll::Request(_)), "at {now}");
            upkeep.handle(now, DONE);
        }
        assert_eq!(upkeep.poll(now), Poll::Wait(Some(renew_at)));
        let content = membership(&mut upkeep, renew_at);
        assert_eq!(content["created_ts"], 7);
        assert_eq!(content["expires"], 2 * expires);
        upkeep.handle(renew_at, DONE);
        // Then checks on the delayed leave event, and waits for the next.
        assert!(matches!(upkeep.poll(renew_at), Poll::Request(_)));
        upkeep.handle(renew_at, DONE);
        assert_eq!(upkeep.poll(renew_at), Poll::Wait(Some(renew_at + 5_000)));
    }

    #[test]
    fn a_join_that_is_refused_fails_and_cancels_the_delayed_leave() {
        let mut upkeep = upkeep();
        assert!(matches!(upkeep.poll(0), Poll::Request(_)));
        upkeep.handle(0, scheduled("d1"));
        membership(&mut upkeep, 0);
        upkeep.handle(5, Err(ErrorKind::Permanent));
        assert_eq!(
            upkeep.poll(5),
            update("d1", DelayedEventAction::Cancel, None)
        );
        upkeep.handle(9, DONE);
        assert_eq!(upkeep.poll(9), Poll::Finished);
        assert_eq!(upkeep.status(), Status::Failed(ErrorKind::Permanent));
    }

    #[test]
    fn a_join_gives_up_after_enough_failed_attempts() {
        let mut upkeep = upkeep();
        assert!(matches!(upkeep.poll(0), Poll::Request(_)));
        upkeep.handle(0, Err(ErrorKind::Unsupported));
        let mut now = 0;
        for _ in 0..10 {
            membership(&mut upkeep, now);
            upkeep.handle(now, Err(ErrorKind::Transient));
            assert_eq!(upkeep.poll(now), Poll::Wait(Some(now + 3_000)));
            now += 3_000;
        }
        membership(&mut upkeep, now);
        upkeep.handle(now, Err(ErrorKind::Transient));
        // One of the joins may have got through without us hearing of it.
        assert_eq!(membership(&mut upkeep, now), serde_json::json!({}));
        upkeep.handle(now, DONE);
        assert_eq!(upkeep.poll(now), Poll::Finished);
        assert_eq!(upkeep.status(), Status::Failed(ErrorKind::Transient));
    }

    #[test]
    fn a_leave_after_a_join_of_unknown_outcome_sends_the_delayed_leave() {
        let mut upkeep = upkeep();
        assert!(matches!(upkeep.poll(0), Poll::Request(_)));
        upkeep.handle(0, scheduled("d1"));
        membership(&mut upkeep, 0);
        upkeep.handle(5, Err(ErrorKind::Transient));
        upkeep.leave();
        assert_eq!(upkeep.poll(5), update("d1", DelayedEventAction::Send, None));
        upkeep.handle(9, DONE);
        assert_eq!(upkeep.poll(9), Poll::Finished);
        assert_eq!(upkeep.status(), Status::Left);
    }

    #[test]
    fn keeps_the_delayed_leave_from_firing_while_the_join_is_retried() {
        let mut upkeep = upkeep();
        assert!(matches!(upkeep.poll(0), Poll::Request(_)));
        upkeep.handle(0, scheduled("d1"));
        membership(&mut upkeep, 0);
        upkeep.handle(4_000, Err(ErrorKind::Transient));
        assert_eq!(upkeep.poll(4_000), Poll::Wait(Some(7_000)));
        let restart = update("d1", DelayedEventAction::Restart, Some(1_000));
        assert_eq!(upkeep.poll(7_000), restart);
        upkeep.handle(7_010, DONE);
        membership(&mut upkeep, 7_010);
    }

    #[test]
    fn a_join_sent_after_the_delayed_leave_fired_is_still_there() {
        let mut upkeep = upkeep();
        assert!(matches!(upkeep.poll(0), Poll::Request(_)));
        upkeep.handle(0, scheduled("d1"));
        // The restart before the join does not get an answer in time, and
        // the join that follows goes out after the leave has fired.
        membership(&mut upkeep, 0);
        upkeep.handle(
            5_500,
            Err(ErrorKind::RateLimited {
                retry_after_ms: Some(3_000),
            }),
        );
        assert!(matches!(
            upkeep.poll(8_500),
            Poll::Request(Request::UpdateDelayedLeave { .. })
        ));
        upkeep.handle(8_600, Err(ErrorKind::Gone));
        assert!(schedules(&upkeep.poll(8_600), 8_000));
        upkeep.handle(8_610, scheduled("d2"));
        membership(&mut upkeep, 8_610);
        upkeep.handle(8_620, DONE);
        assert_eq!(upkeep.status(), Status::Joined);
    }

    #[test]
    fn waits_between_attempts_to_replace_a_delayed_leave_however_many() {
        let mut upkeep = joined();
        assert!(matches!(upkeep.poll(5_010), Poll::Request(_)));
        upkeep.handle(5_020, Err(ErrorKind::Gone));
        let mut now = 5_020;
        for _ in 0..25 {
            assert!(schedules(&upkeep.poll(now), 8_000), "at {now}");
            upkeep.handle(now, Err(ErrorKind::Transient));
            assert_eq!(upkeep.poll(now), Poll::Wait(Some(now + 3_000)));
            now += 3_000;
        }
        assert_eq!(upkeep.status(), Status::Joined);
    }

    #[test]
    fn asks_again_under_the_same_transaction_until_it_knows() {
        let transaction = |poll: Poll| match poll {
            Poll::Request(Request::ScheduleDelayedLeave { transaction_id, .. }) => transaction_id,
            other => panic!("expected a schedule, got {other:?}"),
        };
        let mut upkeep = upkeep();
        let first = transaction(upkeep.poll(0));
        upkeep.handle(0, Err(ErrorKind::Transient));
        assert_eq!(transaction(upkeep.poll(3_000)), first);
        upkeep.handle(3_000, scheduled("d1"));
        membership(&mut upkeep, 3_000);
        upkeep.handle(3_000, DONE);
        assert!(matches!(upkeep.poll(3_000), Poll::Request(_)));
        upkeep.handle(3_000, Err(ErrorKind::Gone));
        assert_ne!(transaction(upkeep.poll(3_000)), first);
    }

    #[test]
    fn joins_again_when_the_membership_vanishes_from_the_room() {
        let mut upkeep = joined();
        // Not ours to miss before we have seen it there.
        upkeep.own_membership_missing();
        assert_eq!(upkeep.status(), Status::Joined);
        upkeep.own_membership_seen("$any", 7);
        upkeep.own_membership_missing();
        assert_eq!(upkeep.status(), Status::Joining);
        let content = membership(&mut upkeep, 100);
        assert_eq!(content.get("created_ts"), None);
    }

    #[test]
    fn a_restart_that_is_refused_for_good_makes_way_for_a_new_delayed_leave() {
        let mut upkeep = joined();
        assert!(matches!(upkeep.poll(5_010), Poll::Request(_)));
        upkeep.handle(5_020, Err(ErrorKind::Unsupported));
        // While it may still be pending it is not given up on.
        assert_eq!(upkeep.poll(5_020), Poll::Wait(Some(6_020)));
        assert!(matches!(upkeep.poll(8_100), Poll::Request(_)));
        upkeep.handle(8_110, Err(ErrorKind::Permanent));
        assert!(schedules(&upkeep.poll(8_110), 8_000));
    }
}
