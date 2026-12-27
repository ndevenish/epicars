use std::{
    collections::HashMap,
    sync::{Arc, Mutex},
};

use tokio::sync::{broadcast, watch};

use crate::{
    client::{ConnectionState, ConnectionWatcher},
    dbr::Dbr,
};

/// Holds the channels that pass each PV on to the user.
///
/// These outlive any connection, so that a subscription survives reconnecting.
#[derive(Default)]
pub(crate) struct SubscriptionKeeper {
    subscriptions: HashMap<String, PvSenders>,
}

impl SubscriptionKeeper {
    pub fn new() -> Self {
        SubscriptionKeeper::default()
    }

    pub fn get(&mut self, name: &str) -> &PvSenders {
        self.subscriptions
            .entry(name.to_string())
            .or_insert_with(|| PvSenders::new(32))
    }

    /// The client is closing: nothing is connected, or will be again
    pub fn close(&mut self) {
        for senders in self.subscriptions.values() {
            *senders.closed.lock().unwrap() = true;
            senders.set_state(|_| ConnectionState::Disconnected);
        }
    }
}

/// Everything there is to tell users about a single PV
#[derive(Debug, Clone)]
pub(crate) struct PvSenders {
    /// Has the client closed?
    ///
    /// Also locked whilst publishing and whilst adding receivers, so that anyone joining
    /// gets each value either to start with or as an update: never both, or neither.
    closed: Arc<Mutex<bool>>,
    broadcast: broadcast::Sender<Dbr>,
    latest: watch::Sender<Option<Dbr>>,
    connection: watch::Sender<ConnectionState>,
}

impl PvSenders {
    fn new(capacity: usize) -> Self {
        Self {
            closed: Default::default(),
            broadcast: broadcast::Sender::new(capacity),
            latest: watch::Sender::new(None),
            connection: watch::Sender::new(ConnectionState::Connecting),
        }
    }

    /// Send a new value to everyone listening. Returns `false` if nobody was.
    pub fn publish(&self, value: Dbr) -> bool {
        let closed = self.closed.lock().unwrap();
        if *closed {
            return false;
        }
        // Not `send`, which discards the value if there is nobody watching right now
        self.latest.send_replace(Some(value.clone()));
        let _ = self.broadcast.send(value);
        // Last, so that being connected always means that there is a live value to read
        self.set_state(|_| ConnectionState::Connected);
        self.has_listeners()
    }

    /// Note that updates have stopped. Returns `true` if there had been any.
    pub fn disconnected(&self) -> bool {
        let _lock = self.closed.lock().unwrap();
        self.set_state(|state| match state {
            ConnectionState::Connecting => state,
            _ => ConnectionState::Disconnected,
        })
        .is_live()
    }

    /// Note whether the server is answering us, if there is a subscription for it to affect
    pub fn set_responsive(&self, responsive: bool) {
        let _lock = self.closed.lock().unwrap();
        self.set_state(|state| match (state, responsive) {
            (ConnectionState::Connected, false) => ConnectionState::Unresponsive,
            (ConnectionState::Unresponsive, true) => ConnectionState::Connected,
            _ => state,
        });
    }

    /// If nobody is listening, then forget the current value and return `true`.
    ///
    /// It will not be kept up to date, so must not be given to anyone subscribing later.
    pub fn reset_if_unused(&self) -> bool {
        let _lock = self.closed.lock().unwrap();
        if self.has_listeners() {
            return false;
        }
        self.latest.send_replace(None);
        self.set_state(|_| ConnectionState::Connecting);
        true
    }

    /// Get the current value, if live, and a receiver for everything after it
    pub fn subscribe(&self) -> (Option<Dbr>, broadcast::Receiver<Dbr>, ConnectionWatcher) {
        let _lock = self.closed.lock().unwrap();
        let live = self.connection.borrow().is_live();
        let current = self.latest.borrow().clone().filter(|_| live);
        (current, self.broadcast.subscribe(), self.connection())
    }

    /// Get a receiver for the latest value, marked as changed if there is a live one
    pub fn watch(&self) -> (watch::Receiver<Option<Dbr>>, ConnectionWatcher) {
        let _lock = self.closed.lock().unwrap();
        let mut receiver = self.latest.subscribe();
        if self.connection.borrow().is_live() {
            receiver.mark_changed();
        }
        (receiver, self.connection())
    }

    fn connection(&self) -> ConnectionWatcher {
        ConnectionWatcher::new(self.connection.subscribe())
    }

    fn has_listeners(&self) -> bool {
        self.broadcast.receiver_count() > 0
            || self.latest.receiver_count() > 0
            || self.connection.receiver_count() > 0
    }

    /// Change the state, only notifying if it is different. Returns the previous state.
    fn set_state(
        &self,
        change: impl FnOnce(ConnectionState) -> ConnectionState,
    ) -> ConnectionState {
        let mut previous = ConnectionState::default();
        self.connection.send_if_modified(|state| {
            previous = *state;
            *state = change(previous);
            *state != previous
        });
        previous
    }
}
