#[allow(clippy::module_inception)]
mod client;
mod connection;
mod receivers;
mod searcher;
mod subscription;

pub use client::{Client, GetError, PutError};
pub use connection::{ConnectionClosed, ConnectionState, ConnectionWatcher};
pub use receivers::{Subscription, Watcher, WatcherError};
pub use searcher::{Searcher, SearcherBuilder};
