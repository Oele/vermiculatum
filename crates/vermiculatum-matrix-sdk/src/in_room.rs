//! Which of the users with a membership of the call are in its room.
//!
//! A membership of the call outlives that of the room, and a client that
//! loads the members of a room lazily is not told of everyone who left.

use std::collections::{BTreeSet, HashMap};
use std::sync::Mutex;
use std::time::Duration;

use matrix_sdk::Room;
use matrix_sdk::ruma::UserId;
use matrix_sdk::ruma::events::room::member::MembershipState;
use matrix_sdk::sleep::sleep;
use matrix_sdk::sync::RoomUpdate;
use matrix_sdk::timeout::timeout;
use tokio::sync::Notify;
use tokio::sync::broadcast::{self, error::RecvError};
use tracing::debug;
use vermiculatum::call::Handle;
use vermiculatum::room_state::MemberEvent;
use vermiculatum::surplus::surplus;

use crate::lock;

/// How long joining a call waits for the member list of the room. Without
/// it the call starts with those the client knows to be in the room, and
/// the others follow once the list is there.
const LIST_WAIT: Duration = Duration::from_secs(10);

/// The least time between two attempts to get the list, and the most.
const LIST_PAUSE: Duration = Duration::from_secs(2);
const MAX_LIST_PAUSE: Duration = Duration::from_secs(60);

/// How many membership events in the state of the room to go by, and how
/// many of those may be of one user. Every device that ever was in a call
/// here may have left one.
const MAX_STATE: usize = 4096;
const MAX_STATE_OF_USER: usize = 64;

/// Makes room after an event of `sender` was added.
fn drop_surplus(state: &mut HashMap<String, MemberEvent>, sender: &str) {
    let events = state.iter();
    let events = events.map(|(key, event)| (key, &*event.sender, event.origin_server_ts));
    if let Some(oldest) = surplus(&events, sender, MAX_STATE_OF_USER, MAX_STATE).cloned() {
        state.remove(&oldest);
    }
}

/// Tells a call the memberships in the state of its room, and which of the
/// users with a membership in either format are not in the room.
pub(crate) struct InRoom {
    room: Room,
    handle: Handle,
    /// Whether only those count who are known to be in the room, which
    /// takes its member list. Otherwise it is those who are not known to
    /// have left.
    strict: bool,
    /// The membership events in the state of the room by state key, kept up
    /// by sync.
    state: Mutex<HashMap<String, MemberEvent>>,
    /// Who sent the sticky events that the call was told of.
    sticky_senders: Mutex<BTreeSet<String>>,
    /// Held while finding out who is in the room and telling the call, so
    /// that what it is told last is what is so now.
    telling: tokio::sync::Mutex<()>,
    list_wanted: Notify,
    /// An attempt to get the list came to an end, well or not.
    list_tried: Notify,
}

impl InRoom {
    /// `strict` is for a call that hands out media keys: someone who left
    /// the room without the client having heard must not get those.
    pub fn new(room: &Room, handle: &Handle, strict: bool) -> Self {
        Self {
            room: room.clone(),
            handle: handle.clone(),
            strict,
            state: Mutex::default(),
            sticky_senders: Mutex::default(),
            telling: tokio::sync::Mutex::default(),
            list_wanted: Notify::new(),
            list_tried: Notify::new(),
        }
    }

    /// Takes in a membership event that sync brought.
    pub async fn state_event(&self, state_key: String, event: MemberEvent) {
        {
            let sender = event.sender.clone();
            let mut state = lock(&self.state);
            state.insert(state_key, event);
            drop_surplus(&mut state, &sender);
        }
        self.tell().await;
    }

    /// Takes in the membership events that the client had already. What
    /// sync brought in the meantime is newer.
    pub fn earlier_state(&self, events: Vec<(String, MemberEvent)>) {
        let mut state = lock(&self.state);
        for (state_key, event) in events {
            let sender = event.sender.clone();
            state.entry(state_key).or_insert(event);
            drop_surplus(&mut state, &sender);
        }
    }

    /// Has the call know whether these users are in the room before it is
    /// told of a sticky event of theirs.
    pub async fn introduce(&self, senders: impl IntoIterator<Item = String>) {
        lock(&self.sticky_senders).extend(senders);
        self.tell().await;
    }

    /// Tells the call who is not in the room, and then the memberships in
    /// the state of the room.
    pub async fn tell(&self) {
        let _telling = self.telling.lock().await;
        if self.lacks_list() {
            self.list_wanted.notify_one();
        }
        let state: Vec<MemberEvent> = lock(&self.state).values().cloned().collect();
        let mut users = lock(&self.sticky_senders).clone();
        users.extend(state.iter().map(|event| event.sender.clone()));
        let mut absent = Vec::new();
        for user in users {
            if !self.counts(&user).await {
                absent.push(user);
            }
        }
        self.handle.not_in_room(absent);
        self.handle.room_state(state);
    }

    async fn counts(&self, user_id: &str) -> bool {
        let Ok(user_id) = <&UserId>::try_from(user_id) else {
            return false;
        };
        match self.room.get_member_no_sync(user_id).await {
            Ok(Some(member)) => *member.membership() == MembershipState::Join,
            // Not knowing a member is a sign of nothing but that the client
            // has not loaded it. We are in the room, or were last we heard.
            Ok(None) | Err(_) => !self.strict || user_id == self.room.own_user_id(),
        }
    }

    fn lacks_list(&self) -> bool {
        self.strict && !self.room.are_members_synced()
    }

    /// Waits for the member list, if it is needed and not there. Takes
    /// [`Self::keep_list`] to be running.
    pub async fn wait_for_list(&self) {
        let mut tried = std::pin::pin!(self.list_tried.notified());
        tried.as_mut().enable();
        if self.lacks_list() {
            self.list_wanted.notify_one();
            if timeout(tried, LIST_WAIT).await.is_err() {
                debug!("joining without the member list of the room");
            }
        }
    }

    /// Gets the member list whenever it turns out to be needed. The client
    /// may have it already, or lose it again: see [`Self::watch_gaps`].
    pub async fn keep_list(&self) {
        loop {
            self.list_wanted.notified().await;
            let mut pause = LIST_PAUSE;
            while let Err(error) = self.room.sync_members().await {
                debug!(%error, "could not get the member list of the room");
                self.list_tried.notify_waiters();
                sleep(pause).await;
                pause = (pause * 2).min(MAX_LIST_PAUSE);
            }
            self.list_tried.notify_waiters();
            self.tell().await;
            sleep(LIST_PAUSE).await;
        }
    }

    /// Looks again at who is in the room when sync skipped some of what
    /// happened in it: someone may have left in between, which with lazy
    /// loading of members the homeserver need not say.
    pub async fn watch_gaps(&self, mut updates: broadcast::Receiver<RoomUpdate>) {
        loop {
            match updates.recv().await {
                Ok(RoomUpdate::Joined { updates, .. }) if updates.timeline.limited => {
                    self.tell().await;
                }
                Ok(_) => {}
                Err(RecvError::Lagged(_)) => self.tell().await,
                Err(RecvError::Closed) => return,
            }
        }
    }
}
