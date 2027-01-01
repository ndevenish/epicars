//! Interface between rust code and other CA servers, starting with [`Client`]

mod broadcasts;
#[allow(clippy::module_inception)]
mod client;
mod connection;
mod put;
mod receivers;
mod repeater;
mod searcher;
mod subscription;

#[cfg(test)]
mod connection_tests;
#[cfg(test)]
mod unresponsive_tests;

pub use broadcasts::{BroadcastEvent, BroadcastWatcher, BroadcastWatcherBuilder};
pub use client::{Client, ClientBuilder, GetError, PutError};
pub use connection::{ConnectionClosed, ConnectionState, ConnectionWatcher};
pub use put::PutValue;
pub use receivers::{
    SubscriberRecvError, SubscriberTryRecvError, Subscription, WatchSource, Watcher, WatcherError,
};
pub use repeater::RepeaterMode;
pub use searcher::{CouldNotFindError, Searcher, SearcherBuilder};
