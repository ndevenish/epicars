use std::marker::PhantomData;

use thiserror::Error;
use tokio::sync::{broadcast, watch};

use crate::{
    client::{ConnectionState, ConnectionWatcher},
    dbr::{Dbr, DbrValue},
    value::{FromSnapshot, Snapshot},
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
/// This is the same type wherever the value comes from: [`Client::watch`](crate::Client::watch), or
/// [`Intercom::watch`](crate::providers::intercom::Intercom::watch) for a PV in this program.
pub struct Watcher<T> {
    source: Source<T>,
    connection: ConnectionWatcher,
}

/// Where a [`Watcher`] gets its values, which depends on what sends them
enum Source<T> {
    Dbr(Converted<Dbr, T>),
    Snapshot(Converted<Snapshot, T>),
}

/// Do the same thing with either [`Source`]
macro_rules! with_source {
    ($source:expr, $converted:ident => $result:expr) => {
        match $source {
            Source::Dbr($converted) => $result,
            Source::Snapshot($converted) => $result,
        }
    };
}

/// A receiver of `S`, and how to get a `T` from it
struct Converted<S, T> {
    receiver: watch::Receiver<Option<S>>,
    /// Returns `None` if the value is not a type that can be converted
    convert: fn(&S) -> Option<T>,
    /// For reporting a value that did not convert
    to_snapshot: fn(&S) -> Snapshot,
}

impl<S, T> Converted<S, T> {
    fn borrow(&self) -> Result<T, WatcherError> {
        let value = self.receiver.borrow();
        let value = value.as_ref().ok_or(WatcherError::Uninitialised)?;
        (self.convert)(value)
            .ok_or_else(|| WatcherError::NoConvert(Box::new((self.to_snapshot)(value))))
    }

    fn borrow_and_update(&mut self) -> Result<T, WatcherError> {
        let value = self.receiver.borrow_and_update();
        let value = value.as_ref().ok_or(WatcherError::Uninitialised)?;
        (self.convert)(value)
            .ok_or_else(|| WatcherError::NoConvert(Box::new((self.to_snapshot)(value))))
    }

    async fn wait_for(
        &mut self,
        mut f: impl FnMut(&T) -> bool,
    ) -> Result<T, watch::error::RecvError> {
        let convert = self.convert;
        let value = self
            .receiver
            .wait_for(|value| value.as_ref().and_then(convert).is_some_and(|v| f(&v)))
            .await?;
        Ok(value
            .as_ref()
            .and_then(convert)
            .expect("Already converted in the predicate"))
    }
}

impl<S, T> Clone for Converted<S, T> {
    fn clone(&self) -> Self {
        Self {
            receiver: self.receiver.clone(),
            convert: self.convert,
            to_snapshot: self.to_snapshot,
        }
    }
}

/// Why a [`Watcher`] could not return its value
#[derive(Error, Debug)]
pub enum WatcherError {
    /// The value cannot be converted to the type of the watcher. Contains the value
    #[error("Could not convert the value to type")]
    NoConvert(Box<Snapshot>),
    /// No value has arrived yet
    #[error("The channel is uninitialised: Has not received it's initial value yet")]
    Uninitialised,
}

impl<T> Watcher<T> {
    /// Watch values from a CA server
    pub(crate) fn from_dbrs(
        receiver: watch::Receiver<Option<Dbr>>,
        connection: ConnectionWatcher,
    ) -> Self
    where
        T: for<'a> TryFrom<&'a DbrValue>,
    {
        Self {
            source: Source::Dbr(Converted {
                receiver,
                convert: |dbr| dbr.value().try_into().ok(),
                to_snapshot: Dbr::to_snapshot,
            }),
            connection,
        }
    }

    /// Watch values from this program, so this always counts as connected
    pub(crate) fn from_snapshots(receiver: watch::Receiver<Option<Snapshot>>) -> Self
    where
        T: FromSnapshot,
    {
        Self {
            source: Source::Snapshot(Converted {
                receiver,
                convert: T::from_snapshot,
                to_snapshot: Snapshot::clone,
            }),
            connection: ConnectionWatcher::always_connected(),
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
    pub fn borrow(&self) -> Result<T, WatcherError> {
        with_source!(&self.source, s => s.borrow())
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
    pub fn borrow_and_update(&mut self) -> Result<T, WatcherError> {
        with_source!(&mut self.source, s => s.borrow_and_update())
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
        with_source!(&mut self.source, s => s.receiver.changed().await)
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
        with_source!(&self.source, s => s.receiver.has_changed())
    }

    /// Mark the state has changed.
    ///
    /// This is useful for triggering an initial change notification after subscribing to synchronize new receivers.
    ///
    /// For details, see [`watch::Receiver::mark_changed`].
    pub fn mark_changed(&mut self) {
        with_source!(&mut self.source, s => s.receiver.mark_changed());
    }

    /// Mark the state as unchanged.
    ///
    /// This is useful if you are not interested in the current value visible in the receiver.
    ///
    /// For details, see [`watch::Receiver::mark_unchanged`].
    pub fn mark_unchanged(&mut self) {
        with_source!(&mut self.source, s => s.receiver.mark_unchanged());
    }

    /// Returns `true` if both receivers belong to the same channel.
    pub fn same_channel(&self, other: &Self) -> bool {
        match (&self.source, &other.source) {
            (Source::Dbr(a), Source::Dbr(b)) => a.receiver.same_channel(&b.receiver),
            (Source::Snapshot(a), Source::Snapshot(b)) => a.receiver.same_channel(&b.receiver),
            _ => false,
        }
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
        f: impl FnMut(&T) -> bool,
    ) -> Result<T, watch::error::RecvError> {
        with_source!(&mut self.source, s => s.wait_for(f).await)
    }
}

impl<T> Clone for Watcher<T> {
    fn clone(&self) -> Self {
        Self {
            source: match &self.source {
                Source::Dbr(s) => Source::Dbr(s.clone()),
                Source::Snapshot(s) => Source::Snapshot(s.clone()),
            },
            connection: self.connection.clone(),
        }
    }
}
