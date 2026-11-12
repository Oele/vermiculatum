//! Keeping our own membership in the room-state format alive, and ending it.
//!
//! [`Upkeep`] is a state machine without I/O or a clock of its own. Ask it
//! with [`Upkeep::poll`] what to do at a given time, do the one request it
//! names, and report how that went with [`Upkeep::handle`]. It never has more
//! than one request under way.
//!
//! Two things keep a membership from outliving a device that vanished. One
//! is its `expires`, which is renewed shortly before it runs out. The other,
//! much quicker, is a delayed leave event (MSC4140): the homeserver holds an
//! empty membership that it sends by itself unless we keep restarting its
//! delay. Homeservers without delayed events only get the first.

use serde_json::{Map, Value};

use crate::client::{DelayedEventAction, ErrorKind};
use crate::room_state::{self, MemberContent};
use crate::{Slot, Transport};

/// How to keep a membership.
#[derive(Clone, Debug)]
pub struct Config {
    /// How long the membership is valid for each time it is renewed.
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
            intent: Some("video".to_owned()),
        }
    }
}

/// Delays shorter than this are not worth a delayed leave event.
const MIN_DELAYED_LEAVE_MS: u64 = 1_000;

/// A request for the homeserver, about the membership event of our device.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Request {
    /// Schedule an empty membership as a delayed state event.
    ScheduleDelayedLeave {
        /// The delay to schedule it with.
        delay_ms: u64,
    },
    /// Act on the delayed leave event.
    UpdateDelayedLeave {
        /// The delay ID the homeserver gave when it was scheduled.
        delay_id: String,
        /// What to do with it.
        action: DelayedEventAction,
        /// How long to wait for the answer, when it should not be forever.
        /// No answer in time is to be reported as [`ErrorKind::Transient`].
        timeout_ms: Option<u64>,
    },
    /// Send the membership event with this content.
    SendMembership {
        /// The content: a membership, or empty to leave.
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
        /// When the homeserver sends it, if it does not hear from us.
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
    /// When we sent it, by our clock.
    joined_at: u64,
    /// When the room says it started, once we have seen that.
    created_ts: Option<u64>,
    /// How many times `expires_ms` it is valid for.
    periods: u64,
}

/// The state machine that keeps the membership of our device in one slot.
#[derive(Clone, Debug)]
pub struct Upkeep {
    config: Config,
    user_id: String,
    device_id: String,
    slot: Slot,
    transports: Vec<Transport>,
    delay_ms: u64,
    delayed: DelayedLeave,
    held: Option<Held>,
    in_flight: Option<Sent>,
    retry_at: u64,
    retries: u32,
    disconnected: bool,
    leaving: bool,
    failure: Option<ErrorKind>,
    finished: bool,
}

impl Upkeep {
    /// A membership that is yet to be sent. `transports` are the ones to
    /// publish on.
    pub fn new(
        config: Config,
        user_id: impl Into<String>,
        device_id: impl Into<String>,
        slot: Slot,
        transports: Vec<Transport>,
    ) -> Self {
        Self {
            delay_ms: config.delayed_leave_ms,
            config,
            user_id: user_id.into(),
            device_id: device_id.into(),
            slot,
            transports,
            delayed: DelayedLeave::Missing,
            held: None,
            in_flight: None,
            retry_at: 0,
            retries: 0,
            disconnected: false,
            leaving: false,
            failure: None,
            finished: false,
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

    /// Ends the membership. The machine finishes once that is done.
    pub fn leave(&mut self) {
        if !self.leaving {
            self.leaving = true;
            self.retry_at = 0;
            self.retries = 0;
        }
    }

    /// Tells the machine when the room says our membership started, which
    /// goes into the events that renew it.
    pub fn own_membership_seen(&mut self, created_ts: u64) {
        if let Some(held) = &mut self.held {
            held.created_ts.get_or_insert(created_ts);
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
        self.in_flight = Some(sent);
        Poll::Request(request)
    }

    fn next_while_leaving(&self) -> Option<(Sent, Request)> {
        if let DelayedLeave::Scheduled { delay_id, .. } = &self.delayed {
            // With a membership in the room the delayed leave event is the
            // leave; without one it must not be sent at all.
            let (sent, action) = if self.held.is_some() {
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
        self.held.as_ref()?;
        let content = Value::Object(Map::new());
        Some((Sent::Leave, Request::SendMembership { content }))
    }

    fn next_while_staying(&self, now_ms: u64) -> Result<(Sent, Request), Option<u64>> {
        let schedule = || {
            let delay_ms = self.delay_ms;
            (Sent::Schedule, Request::ScheduleDelayedLeave { delay_ms })
        };
        let Some(held) = &self.held else {
            // The delayed leave event goes first, so that there is never a
            // membership without one.
            return Ok(match self.delayed {
                DelayedLeave::Missing => schedule(),
                _ => (Sent::Join, self.membership(None, 1)),
            });
        };
        let renew_at = (held.joined_at + self.config.expires_ms * held.periods)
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
                    return Ok((Sent::Restart, request));
                }
                (*confirmed, Some(*restart_at))
            }
        };
        // Renewing puts the membership back if the homeserver has ended it
        // meanwhile, so only do it while the delayed leave event is known to
        // be pending.
        if now_ms >= renew_at && protected {
            let created_ts = held.created_ts.unwrap_or(held.joined_at);
            return Ok((
                Sent::Renew,
                self.membership(Some(created_ts), held.periods + 1),
            ));
        }
        Err(Some(restart_at.map_or(renew_at, |at| at.min(renew_at))))
    }

    fn membership(&self, created_ts: Option<u64>, periods: u64) -> Request {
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
        let Some(sent) = self.in_flight.take() else {
            return;
        };
        match sent {
            Sent::Schedule => self.scheduled(now_ms, outcome),
            Sent::Restart => self.restarted(now_ms, outcome.map(drop)),
            Sent::SendNow | Sent::Cancel => {
                self.delayed_leave_ended(now_ms, sent, outcome.map(drop));
            }
            Sent::Join => self.join_sent(now_ms, outcome.map(drop)),
            Sent::Renew => self.renewal_sent(now_ms, outcome.map(drop)),
            Sent::Leave => self.leave_sent(now_ms, outcome.map(drop)),
        }
    }

    fn scheduled(&mut self, now_ms: u64, outcome: Result<Response, ErrorKind>) {
        match outcome {
            Ok(Response::Scheduled { delay_id }) => {
                self.retries = 0;
                self.delayed = DelayedLeave::Scheduled {
                    delay_id,
                    fires_at: now_ms + self.delay_ms,
                    restart_at: now_ms + restart_interval(&self.config, self.delay_ms),
                    confirmed: true,
                };
            }
            Err(ErrorKind::DelayTooLarge) if self.delay_ms / 2 >= MIN_DELAYED_LEAVE_MS => {
                self.delay_ms /= 2;
            }
            Err(kind @ (ErrorKind::RateLimited { .. } | ErrorKind::Transient)) => {
                // A membership that is already there keeps waiting for its
                // protection. A join goes on without after a while: if the
                // homeserver is out of reach, the join will find out too.
                if !self.back_off(now_ms, kind) && self.held.is_none() {
                    self.retries = 0;
                    self.delayed = DelayedLeave::Unsupported;
                }
            }
            Ok(Response::Done) | Err(_) => self.delayed = DelayedLeave::Unsupported,
        }
    }

    fn restarted(&mut self, now_ms: u64, outcome: Result<(), ErrorKind>) {
        let DelayedLeave::Scheduled {
            fires_at,
            restart_at,
            confirmed,
            ..
        } = &mut self.delayed
        else {
            return;
        };
        match outcome {
            Ok(()) => {
                *fires_at = now_ms + self.delay_ms;
                *restart_at = now_ms + restart_interval(&self.config, self.delay_ms);
                *confirmed = true;
                self.retries = 0;
                self.disconnected = false;
            }
            Err(ErrorKind::Gone) => {
                // Too early for the homeserver to have sent it means it was
                // cancelled or lost and only needs replacing. Otherwise it
                // was sent, and our membership went with it.
                if now_ms >= *fires_at {
                    self.held = None;
                }
                self.delayed = DelayedLeave::Missing;
            }
            Err(ErrorKind::Unsupported) => self.delayed = DelayedLeave::Unsupported,
            Err(kind) => {
                *confirmed = false;
                if now_ms >= *fires_at {
                    self.disconnected = true;
                }
                // Keep at it for as long as it takes: only an answer tells
                // whether the membership is still there.
                self.retry_at = now_ms
                    + match kind {
                        ErrorKind::RateLimited {
                            retry_after_ms: Some(ms),
                        } => ms,
                        _ => self.config.retry_ms.min(1_000),
                    };
            }
        }
    }

    fn delayed_leave_ended(&mut self, now_ms: u64, sent: Sent, outcome: Result<(), ErrorKind>) {
        match outcome {
            Ok(()) => {
                if sent == Sent::SendNow {
                    self.held = None;
                }
                self.delayed = DelayedLeave::Missing;
            }
            Err(kind @ (ErrorKind::RateLimited { .. } | ErrorKind::Transient))
                if self.back_off(now_ms, kind) => {}
            // Whatever became of it, it is of no more use. An ordinary leave
            // follows if the membership is still there.
            Err(_) => {
                self.retries = 0;
                self.retry_at = 0;
                self.delayed = DelayedLeave::Missing;
            }
        }
    }

    fn join_sent(&mut self, now_ms: u64, outcome: Result<(), ErrorKind>) {
        match outcome {
            Ok(()) => {
                self.retries = 0;
                self.disconnected = false;
                self.held = Some(Held {
                    joined_at: now_ms,
                    created_ts: None,
                    periods: 1,
                });
                self.confirm_delayed_leave(now_ms);
            }
            Err(kind) => self.retry_or_fail(now_ms, kind),
        }
    }

    fn renewal_sent(&mut self, now_ms: u64, outcome: Result<(), ErrorKind>) {
        let Some(held) = &mut self.held else {
            return;
        };
        match outcome {
            Ok(()) => {
                self.retries = 0;
                held.periods += 1;
                self.confirm_delayed_leave(now_ms);
            }
            Err(kind @ (ErrorKind::RateLimited { .. } | ErrorKind::Transient)) => {
                let lapses_at = held.joined_at + self.config.expires_ms * held.periods;
                // Keep at it until nobody sees the membership anymore, then
                // start afresh.
                self.retries = 0;
                if now_ms >= lapses_at {
                    self.held = None;
                } else {
                    self.back_off(now_ms, kind);
                }
            }
            Err(kind) => self.fail(kind),
        }
    }

    fn leave_sent(&mut self, now_ms: u64, outcome: Result<(), ErrorKind>) {
        match outcome {
            Ok(()) => self.held = None,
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

    /// Schedules another attempt, if there are attempts left.
    fn back_off(&mut self, now_ms: u64, kind: ErrorKind) -> bool {
        if self.retries >= self.config.max_retries {
            return false;
        }
        self.retries += 1;
        let wait = match kind {
            ErrorKind::RateLimited {
                retry_after_ms: Some(ms),
            } => ms,
            _ => self.config.retry_ms,
        };
        self.retry_at = now_ms + wait;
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
        let schedule = Poll::Request(Request::ScheduleDelayedLeave { delay_ms: 8_000 });
        assert_eq!(upkeep.poll(0), schedule);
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
        assert_eq!(upkeep.poll(20), Poll::Wait(Some(5_020)));
        upkeep
    }

    #[test]
    fn keeps_restarting_the_delayed_leave() {
        let mut upkeep = joined();
        let restart = update("d1", DelayedEventAction::Restart, Some(2_000));
        assert_eq!(upkeep.poll(5_020), restart);
        upkeep.handle(5_030, DONE);
        assert_eq!(upkeep.poll(5_030), Poll::Wait(Some(10_030)));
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
        let schedule = Poll::Request(Request::ScheduleDelayedLeave { delay_ms: 4_000 });
        assert_eq!(upkeep.poll(0), schedule);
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
        assert!(matches!(upkeep.poll(5_020), Poll::Request(_)));
        upkeep.handle(5_030, Err(ErrorKind::Gone));
        assert_eq!(upkeep.status(), Status::Joined);
        let schedule = Poll::Request(Request::ScheduleDelayedLeave { delay_ms: 8_000 });
        assert_eq!(upkeep.poll(5_030), schedule);
        upkeep.handle(5_040, scheduled("d2"));
        assert_eq!(upkeep.poll(5_040), Poll::Wait(Some(10_040)));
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
        assert!(matches!(upkeep.poll(5_020), Poll::Request(_)));
        upkeep.handle(6_020, Err(ErrorKind::Transient));
        assert_eq!(upkeep.status(), Status::Joined);
        assert_eq!(upkeep.poll(6_020), Poll::Wait(Some(7_020)));
        // The timeout shrinks to what is left of the delay.
        let restart = update("d1", DelayedEventAction::Restart, Some(1_000));
        assert_eq!(upkeep.poll(7_020), restart);
        upkeep.handle(8_025, Err(ErrorKind::Transient));
        assert_eq!(upkeep.status(), Status::Disconnected);
        assert!(matches!(upkeep.poll(9_025), Poll::Request(_)));
        upkeep.handle(9_030, DONE);
        assert_eq!(upkeep.status(), Status::Joined);
    }

    #[test]
    fn renews_the_membership_before_it_lapses() {
        let mut upkeep = joined();
        upkeep.own_membership_seen(7);
        let expires = room_state::DEFAULT_EXPIRES_MS;
        let renew_at = 10 + expires - 5_000;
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
        assert_eq!(upkeep.poll(now), Poll::Finished);
        assert_eq!(upkeep.status(), Status::Failed(ErrorKind::Transient));
    }
}
