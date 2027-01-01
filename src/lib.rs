#![warn(missing_docs)]

//! Rust implementation of EPICS CA protocol and basic variable access layers.
//!
//! This crate is a pure-rust implementation of the [EPICS CA protocol]. It does not
//! depend on the C-based [epics-base] project at all.
//!
//! <div class="warning">This is a very early version of this library. Interfaces or
//! structure may be changed around wildly between versions until a comfortable
//! final design is settled upon.</div>
//!
//! Whereas the full model of IOC and the EPICS database is extremely flexible and
//! expansive, that comes at a complexity and tooling cost that is not necessary for a
//! lot of smaller projects that just want to expose the ability to have a couple of
//! variables exposed via what is likely the designated control layer for the facility.
//!
//! EPICArs approaches the problem by separating:
//!
//! - Mapping and serialization/deserialization of message types, which is internal.
//! - Representing data for transferring back and forth (["DBR" types]) via CA in module
//!   [dbr].
//! - A [Server] that manages connection lifecycles and other connection protocols.
//! - [Provider], a trait that [Server] uses to talk to values in your application.
//! - Example [providers] that provide built-in simple approaches to managing exposed
//!   variables. Included at this time are:
//!   - [`providers::IntercomProvider`]: Provides access objects to access record data
//!     as a natively mapped data type. The access objects can be cloned and passed
//!     across thread boundaries, and retain access to the same data (internally stored
//!     in an `Arc<Mutex<dbr::DbrValue>>`).
//! - A [Client] that finds, reads, writes and subscribes to PVs on other CA servers.
//!
//! Alarms, units, precision and limits cannot be set on a PV yet: every PV reports that it
//! has no alarm, and clients that ask for the others get defaults.
//!
//! ## Example Client
//!
//! Here is an example of reading, writing and subscribing to a single PV via the [Client].
//! You can run this at the same time as the server example below, from anywhere inside the
//! same broadcast network. Note that it writes to the PV:
//!
//! ```no_run
//! use epicars::Client;
//!
//! #[tokio::main]
//! async fn main() {
//!     let client = Client::new().await.unwrap();
//!
//!     // Read and write once
//!     let value: i32 = client.get("NUMERIC_VALUE").await.unwrap();
//!     println!("Value was: {value}");
//!     client.put("NUMERIC_VALUE", 100).await.unwrap();
//!
//!     // Receive the current value, and then every update
//!     let mut updates = client.subscribe::<i32>("NUMERIC_VALUE");
//!     while let Ok(value) = updates.recv().await {
//!         println!("Value is now: {value}");
//!     }
//! }
//! ```
//!
//! Subscriptions reconnect by themselves. See [Client] for how to choose between reading,
//! subscribing and watching, and for what happens when a connection is lost.
//!
//! ## Example Server
//!
//! Here is an example of exposing a basic single [i32] via the
//! [providers::IntercomProvider]. You can run this and then `caget NUMERIC_VALUE` or
//! `caput NUMERIC_VALUE <new_value>` from anywhere inside the same broadcast network:
//!
//! ```no_run
//! use std::time::Duration;
//!
//! use epicars::{ServerBuilder, providers::IntercomProvider};
//!
//! #[tokio::main]
//! async fn main() {
//!     let mut provider = IntercomProvider::new();
//!     let value = provider.add_pv("NUMERIC_VALUE", 42i32).unwrap();
//!     let _server = ServerBuilder::new(provider).start().await.unwrap();
//!     loop {
//!         value.store(value.load() + 1);
//!         println!("Value is now: {}", value.load());
//!         tokio::time::sleep(Duration::from_secs(3)).await;
//!     }
//! }
//! ```
//!
//! [EPICS CA protocol]:
//!     https://docs.epics-controls.org/en/latest/internal/ca_protocol.html
//! [epics-base]: https://github.com/epics-base/epics-base
//! ["DBR" types]:
//!     https://docs.epics-controls.org/en/latest/internal/ca_protocol.html#payload-data-types

// Everything Channel Access is behind the `ca` feature, on by default. `value` and
// `utils` are shared by both protocols and are always present; `value::ca` is itself
// gated, since it is the CA adapter.
#[cfg(feature = "ca")]
pub mod client;
#[cfg(feature = "ca")]
pub use crate::client::{Client, ClientBuilder};

// Still to be documented
#[allow(missing_docs)]
#[cfg(feature = "ca")]
pub mod dbr;

#[cfg(feature = "ca")]
mod messages;
// Still to be documented
#[allow(missing_docs)]
pub mod value;

/// Compiles the examples in the README, as part of `cargo test`
#[cfg(all(doctest, feature = "ca"))]
#[doc = include_str!("../README.md")]
struct ReadmeExamples;

#[cfg(feature = "ca")]
pub use crate::providers::Provider;

#[cfg(feature = "ca")]
mod repeater;
#[cfg(feature = "ca")]
pub use crate::repeater::Repeater;

#[cfg(feature = "ca")]
mod server;
#[cfg(feature = "ca")]
pub use crate::server::Server;
#[cfg(feature = "ca")]
pub use crate::server::ServerBuilder;
#[cfg(feature = "ca")]
pub use crate::server::ServerEvent;
#[cfg(feature = "ca")]
pub use crate::server::ServerHandle;

#[cfg(feature = "ca")]
pub mod providers;

// The raw protocol, like `messages`. Nothing uses it until there is a server
#[cfg(feature = "pva")]
#[allow(dead_code, unused_imports)]
mod pva;

pub mod utils;
