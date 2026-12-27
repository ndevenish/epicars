use std::sync::Arc;

use thiserror::Error;
use tokio::sync::watch;

/// Whether a subscribed value is being kept up to date by its server.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq, Hash)]
#[non_exhaustive]
pub enum ConnectionState {
    /// Still trying to connect: no value has ever arrived
    #[default]
    Connecting,
    /// The latest value is live. This is only set once that value can be read.
    Connected,
    /// The server has stopped answering, but the connection to it is still open
    ///
    /// Either it will recover, or this will become [`ConnectionState::Disconnected`].
    Unresponsive,
    /// The server is no longer sending updates, and we are trying to reconnect
    ///
    /// The last value can still be read, but may be out of date.
    Disconnected,
}

impl ConnectionState {
    /// Has this connection received a value, and not been lost since?
    pub(crate) fn is_live(self) -> bool {
        matches!(
            self,
            ConnectionState::Connected | ConnectionState::Unresponsive
        )
    }
}

/// The client that this connection belonged to no longer exists
#[derive(Debug, Error, Clone, Copy, PartialEq, Eq)]
#[error("The client has closed")]
pub struct ConnectionClosed;

/// Follows the [`ConnectionState`] of a single PV.
///
/// Get one from [`Watcher::connection`] or [`Subscription::connection`]. It is separate from
/// them so that the value and the connection can be waited for at the same time:
///
/// ```no_run
/// # async fn example(client: epicars::Client) {
/// let mut watcher = client.watch::<i32>("SOME_PV");
/// let mut connection = watcher.connection();
/// loop {
///     tokio::select! {
///         Ok(()) = watcher.changed() => println!("Value: {:?}", watcher.borrow_and_update()),
///         Ok(state) = connection.changed() => println!("Now {state:?}"),
///         else => break,
///     }
/// }
/// # }
/// ```
///
/// This only ever holds the latest state, so changes in quick succession can be missed.
///
/// Holding one keeps the subscription open, just as holding the [`Watcher`] does.
///
/// [`Watcher`]: crate::client::Watcher
/// [`Watcher::connection`]: crate::client::Watcher::connection
/// [`Subscription::connection`]: crate::client::Subscription::connection
#[derive(Debug, Clone)]
pub struct ConnectionWatcher {
    receiver: watch::Receiver<ConnectionState>,
    /// Keeps the channel open, if there is no client to do so
    _sender: Option<Arc<watch::Sender<ConnectionState>>>,
}

impl ConnectionWatcher {
    pub(crate) fn new(receiver: watch::Receiver<ConnectionState>) -> Self {
        ConnectionWatcher {
            receiver,
            _sender: None,
        }
    }

    /// For values that do not come over a connection, and so cannot lose it
    pub(crate) fn always_connected() -> Self {
        let (sender, receiver) = watch::channel(ConnectionState::Connected);
        ConnectionWatcher {
            receiver,
            _sender: Some(Arc::new(sender)),
        }
    }

    /// The state right now
    pub fn current(&self) -> ConnectionState {
        *self.receiver.borrow()
    }

    /// Wait for a state that has not been seen yet, and return it.
    ///
    /// The state when this was created counts as seen.
    ///
    /// This method is cancel safe.
    pub async fn changed(&mut self) -> Result<ConnectionState, ConnectionClosed> {
        self.receiver
            .changed()
            .await
            .map_err(|_| ConnectionClosed)?;
        Ok(*self.receiver.borrow_and_update())
    }

    /// Wait until the state meets a condition. Returns immediately if it already does.
    ///
    /// This method is cancel safe.
    pub async fn wait_for(
        &mut self,
        mut condition: impl FnMut(ConnectionState) -> bool,
    ) -> Result<ConnectionState, ConnectionClosed> {
        let state = self.receiver.wait_for(|state| condition(*state)).await;
        state.map(|s| *s).map_err(|_| ConnectionClosed)
    }
}
