use std::marker::PhantomData;

use thiserror::Error;
use tokio::sync::{broadcast, watch};

use crate::{
    client::{ConnectionState, ConnectionWatcher},
    dbr::{Dbr, DbrValue},
    value::{Snapshot, Value},
};

/// Why [`Subscription::recv`] or [`Subscription::blocking_recv`] failed
#[derive(Debug, Error)]
pub enum SubscriberRecvError {
    /// There will not be any more values, because the client has closed
    #[error("Channel closed")]
    Closed,
    /// This many values were lost, because they arrived faster than they were received
    ///
    /// Receiving again continues with the oldest value that is still available.
    #[error("Receiver lagged by {0} messages")]
    Lagged(u64),
    /// The value cannot be converted to the type of the subscription. Contains the value
    #[error("Could not convert Dbr to type")]
    NoConvert(Box<Dbr>),
}

impl From<broadcast::error::RecvError> for SubscriberRecvError {
    fn from(err: broadcast::error::RecvError) -> Self {
        match err {
            broadcast::error::RecvError::Closed => Self::Closed,
            broadcast::error::RecvError::Lagged(n) => Self::Lagged(n),
        }
    }
}

/// Why [`Subscription::try_recv`] failed, or had nothing to return
#[derive(Debug, Error)]
pub enum SubscriberTryRecvError {
    /// Nothing has arrived since the last value
    #[error("No messages outstanding")]
    Empty,
    /// There will not be any more values, because the client has closed
    #[error("Channel closed")]
    Closed,
    /// This many values were lost, because they arrived faster than they were received
    ///
    /// Receiving again continues with the oldest value that is still available.
    #[error("Receiver lagged by {0} messages")]
    Lagged(u64),
    /// The value cannot be converted to the type of the subscription. Contains the value
    #[error("Could not convert Dbr to type")]
    NoConvert(Box<Dbr>),
}

impl From<broadcast::error::TryRecvError> for SubscriberTryRecvError {
    fn from(err: broadcast::error::TryRecvError) -> Self {
        match err {
            broadcast::error::TryRecvError::Empty => Self::Empty,
            broadcast::error::TryRecvError::Closed => Self::Closed,
            broadcast::error::TryRecvError::Lagged(n) => Self::Lagged(n),
        }
    }
}
/// A wrapper around `tokio::sync::broadcast::Receiver` that converts each value.
///
/// If the PV already had a live value when this was created, then that is received first.
pub struct Subscription<T>
where
    T: for<'a> TryFrom<&'a DbrValue>,
{
    /// The value when subscribing, until it has been received
    initial: Option<Dbr>,
    inner: broadcast::Receiver<Dbr>,
    connection: ConnectionWatcher,
    _phantom: PhantomData<T>,
}

impl<T> Subscription<T>
where
    T: for<'a> TryFrom<&'a DbrValue>,
{
    /// Wrap a receiver that did not come from a client, so always counts as connected
    pub fn new(inner: broadcast::Receiver<Dbr>) -> Self {
        Self::with_connection(None, inner, ConnectionWatcher::always_connected())
    }

    pub(crate) fn with_connection(
        initial: Option<Dbr>,
        inner: broadcast::Receiver<Dbr>,
        connection: ConnectionWatcher,
    ) -> Self {
        Self {
            initial,
            inner,
            connection,
            _phantom: PhantomData,
        }
    }

    /// Follow whether the server is still sending us updates
    pub fn connection(&self) -> ConnectionWatcher {
        self.connection.clone()
    }

    /// Is the server sending us updates right now?
    pub fn is_connected(&self) -> bool {
        self.connection.current() == ConnectionState::Connected
    }

    /// Blocking receive for synchronous contexts (maps error).
    pub fn blocking_recv(&mut self) -> Result<T, SubscriberRecvError> {
        let dbr = match self.initial.take() {
            Some(dbr) => dbr,
            None => self.inner.blocking_recv()?,
        };
        match dbr.value().try_into().ok() {
            Some(v) => Ok(v),
            None => Err(SubscriberRecvError::NoConvert(Box::new(dbr))),
        }
    }

    /// Receive the next value from the channel.
    pub async fn recv(&mut self) -> Result<T, SubscriberRecvError> {
        let dbr = match self.initial.take() {
            Some(dbr) => dbr,
            None => self.inner.recv().await?,
        };
        match dbr.value().try_into().ok() {
            Some(v) => Ok(v),
            None => Err(SubscriberRecvError::NoConvert(Box::new(dbr))),
        }
    }

    /// Try to receive a value without waiting.
    pub fn try_recv(&mut self) -> Result<T, SubscriberTryRecvError> {
        let dbr = match self.initial.take() {
            Some(dbr) => dbr,
            None => self.inner.try_recv()?,
        };
        match dbr.value().try_into().ok() {
            Some(v) => Ok(v),
            None => Err(SubscriberTryRecvError::NoConvert(Box::new(dbr))),
        }
    }

    /// True if the channel has been closed (all senders dropped).
    pub fn is_closed(&self) -> bool {
        self.inner.is_closed()
    }

    /// Returns `true` if the channel is empty.
    pub fn is_empty(&self) -> bool {
        self.initial.is_none() && self.inner.is_empty()
    }
    /// Returns the number of messages currently in the channel.
    pub fn len(&self) -> usize {
        self.initial.iter().len() + self.inner.len()
    }

    /// Create another receiver, for values arriving from now on
    pub fn resubscribe(&self) -> Self {
        Self {
            initial: None,
            inner: self.inner.resubscribe(),
            connection: self.connection.clone(),
            _phantom: PhantomData,
        }
    }

    /// Returns true if two receivers belong to the same channel.
    pub fn same_channel(&self, other: &Self) -> bool {
        self.inner.same_channel(&other.inner)
    }

    /// Number of strong sender handles.
    pub fn sender_strong_count(&self) -> usize {
        self.inner.sender_strong_count()
    }

    /// Number of weak sender handles.
    pub fn sender_weak_count(&self) -> usize {
        self.inner.sender_weak_count()
    }
}

/// Holds the latest value of a PV.
///
/// Losing the connection does not count as a change, and the last value can still be read.
/// Use [`Watcher::is_connected`] or [`Watcher::connection`] to find out whether it is live.
///
/// `S` is what the value arrives as. This is a [`Dbr`] from a [`Client`](crate::Client), or a
/// [`Snapshot`] from [`Intercom::watch`](crate::providers::intercom::Intercom::watch).
pub struct Watcher<T, S = Dbr> {
    watcher: watch::Receiver<Option<S>>,
    connection: ConnectionWatcher,
    _phantom: PhantomData<T>,
}

/// Why a [`Watcher`] could not return its value
#[derive(Error, Debug)]
pub enum WatcherError<S = Dbr> {
    /// The value cannot be converted to the type of the watcher. Contains the value
    #[error("Could not convert the value to type")]
    NoConvert(Box<S>),
    /// No value has arrived yet
    #[error("The channel is uninitialised: Has not received it's initial value yet")]
    Uninitialised,
}

/// Something that a [`Watcher`] can get a `T` from
pub trait WatchSource<T>: Clone {
    /// Convert the value, or return `None` if it is not a type that can be
    fn convert(&self) -> Option<T>;
}

impl<T: for<'a> TryFrom<&'a DbrValue>> WatchSource<T> for Dbr {
    fn convert(&self) -> Option<T> {
        self.value().try_into().ok()
    }
}

impl<T: for<'a> TryFrom<&'a Value>> WatchSource<T> for Snapshot {
    fn convert(&self) -> Option<T> {
        (&self.value).try_into().ok()
    }
}

impl<T, S: WatchSource<T>> Watcher<T, S> {
    /// Wrap a receiver that did not come from a client, so always counts as connected
    pub fn new(inner: watch::Receiver<Option<S>>) -> Self {
        Self::with_connection(inner, ConnectionWatcher::always_connected())
    }

    pub(crate) fn with_connection(
        inner: watch::Receiver<Option<S>>,
        connection: ConnectionWatcher,
    ) -> Self {
        Self {
            watcher: inner,
            connection,
            _phantom: PhantomData,
        }
    }

    /// Follow whether the value is live.
    ///
    /// For a watcher that did not come from a [`Client`](crate::Client), it always is.
    pub fn connection(&self) -> ConnectionWatcher {
        self.connection.clone()
    }

    /// Is the value live right now?
    pub fn is_connected(&self) -> bool {
        self.connection.current() == ConnectionState::Connected
    }

    /// Fetch the most recently sent value, without marking it as seen.
    ///
    /// Note: This does not strictly borrow, unlike the [`watch::Receiver`]
    /// that it wraps. The naming is kept in an attempt to reduce API
    /// confusion.
    ///
    /// If the value cannot be converted into the chosen data type, then a
    /// [`WatcherError::NoConvert`] error is returned. If the watcher has not
    /// yet received it's initial value, then [`WatcherError::Uninitialised`]
    /// is returned.
    ///
    /// For details, see [`watch::Receiver::borrow`].
    pub fn borrow(&self) -> Result<T, WatcherError<S>> {
        let value = self.watcher.borrow();
        let value = value.as_ref().ok_or(WatcherError::Uninitialised)?;
        value
            .convert()
            .ok_or_else(|| WatcherError::NoConvert(Box::new(value.clone())))
    }

    /// Fetch the most recently sent value, and mark the value as seen.
    ///
    /// Much like [`Watcher::borrow`], this also does not strictly borrow,
    /// beyond the internal conversion.
    ///
    /// If the value cannot be converted into the chosen data type, then a
    /// [`WatcherError::NoConvert`] error is returned. If the watcher has not
    /// yet received it's initial value, then [`WatcherError::Uninitialised`]
    /// is returned.
    ///
    /// For details, see [`watch::Receiver::borrow_and_update`].
    pub fn borrow_and_update(&mut self) -> Result<T, WatcherError<S>> {
        let value = self.watcher.borrow_and_update();
        let value = value.as_ref().ok_or(WatcherError::Uninitialised)?;
        value
            .convert()
            .ok_or_else(|| WatcherError::NoConvert(Box::new(value.clone())))
    }

    /// Wait for a change notification, then mark the newest value as seen.
    ///
    /// This returns an error if and only if the [`watch::Sender`] is dropped.
    ///
    /// For details, see [`watch::Receiver::changed`].
    ///
    /// ## Cancel Safety
    ///
    /// This method is cancel safe.
    ///
    pub async fn changed(&mut self) -> Result<(), watch::error::RecvError> {
        self.watcher.changed().await
    }

    /// Check if the channel contains an unobserved message.
    ///
    /// Note that this will mark the message as changed, even if it compares
    /// equal.
    ///
    /// An error will be returned if the Sender has been dropped. and thus the
    /// channel is closed.
    ///
    /// For details, see [`watch::Receiver::has_changed`].
    pub fn has_changed(&self) -> Result<bool, watch::error::RecvError> {
        self.watcher.has_changed()
    }

    /// Mark the state has changed.
    ///
    /// This is useful for triggering an initial change notification after subscribing to synchronize new receivers.
    ///
    /// For details, see [`watch::Receiver::mark_changed`].
    pub fn mark_changed(&mut self) {
        self.watcher.mark_changed();
    }

    /// Mark the state as unchanged.
    ///
    /// This is useful if you are not interested in the current value visible in the receiver.
    ///
    /// For details, see [`watch::Receiver::mark_unchanged`].
    pub fn mark_unchanged(&mut self) {
        self.watcher.mark_unchanged();
    }

    /// Returns `true` if both receivers belong to the same channel.
    pub fn same_channel(&self, other: &Self) -> bool {
        self.watcher.same_channel(&other.watcher)
    }

    /// Wait for a value that satisfies the provided condition.
    ///
    /// If the condition is fulfilled already, then this will return
    /// immediately without awaiting. Once the closure returns `true`, the
    /// current value will be immediately returned.
    ///
    /// Inner values that would normally cause a `NoConvert` error because
    /// the type cannot be converted, will not raise an error for this
    /// method. Instead, these conditions will count as "false" for purposes
    /// of matching.
    ///
    /// If the channel is closed, then an error will be returned.
    ///
    /// For details, see [`watch::Receiver::wait_for`].
    ///
    /// ## Cancel safety
    ///
    /// This method is cancel safe.
    ///
    pub async fn wait_for(
        &mut self,
        mut f: impl FnMut(&T) -> bool,
    ) -> Result<T, watch::error::RecvError> {
        self.watcher
            .wait_for(|value| {
                value
                    .as_ref()
                    .and_then(|v| v.convert())
                    .is_some_and(|v| f(&v))
            })
            .await
            .map(|value| {
                value
                    .as_ref()
                    .and_then(|v| v.convert())
                    .expect("Already converted in the predicate")
            })
    }
}

impl<T, S> Clone for Watcher<T, S> {
    fn clone(&self) -> Self {
        Self {
            watcher: self.watcher.clone(),
            connection: self.connection.clone(),
            _phantom: self._phantom,
        }
    }
}
