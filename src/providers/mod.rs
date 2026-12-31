//! Interface between the CA Server and rust code

pub mod intercom;
pub use intercom::IntercomProvider;

pub use crate::messages::{Access, ErrorCondition, MonitorMask};

use std::sync::atomic::{AtomicU64, Ordering};

use tokio::sync::{
    broadcast::{self},
    mpsc::{self},
};

use crate::{
    dbr::{Dbr, DbrType},
    value::{Value, meta::Meta},
};

/// An opaque handle to one subscription, allocated by the [`Provider`] that owns it.
///
/// Allocated by the provider rather than derived by the server, because the provider is
/// the only party that can guarantee uniqueness: several servers, circuits and
/// subscriptions can all share the same underlying provider state.
///
/// The value carries no meaning; do not attempt to unpack one.
#[derive(Copy, Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct SubscriberId(u64);

impl SubscriberId {
    /// Allocate an ID that no other `SubscriberId` in this process will equal.
    pub fn new() -> SubscriberId {
        static NEXT: AtomicU64 = AtomicU64::new(0);
        SubscriberId(NEXT.fetch_add(1, Ordering::Relaxed))
    }
}

impl Default for SubscriberId {
    fn default() -> SubscriberId {
        SubscriberId::new()
    }
}

/// Provides PV values for a [`Server`](crate::Server)
///
/// Use the [`IntercomProvider`] unless you need something that it cannot do, such as values
/// that are worked out when they are read.
///
/// The provider is cloned for each client that connects, so clones must share their state.
/// Methods are called from async tasks, so must not block for long.
///
/// ## Example
///
/// Here is an example of a provider with a single PV, that clients can read, write and
/// subscribe to:
///
/// ```
/// use std::{collections::HashMap, sync::{Arc, Mutex}};
///
/// use epicars::{
///     Provider,
///     dbr::{Dbr, DbrBasicType, DbrType, DbrValue},
///     providers::{Access, ErrorCondition, MonitorMask, SubscriberId},
///     value::{Value, meta::{Meta, TimeStamp}},
/// };
/// use tokio::sync::{broadcast, mpsc};
///
/// #[derive(Clone)]
/// struct Setpoint {
///     value: Arc<Mutex<f64>>,
///     updates: broadcast::Sender<(Value, Meta)>,
///     triggers: Arc<Mutex<HashMap<SubscriberId, mpsc::Sender<String>>>>,
/// }
///
/// impl Default for Setpoint {
///     fn default() -> Self {
///         Setpoint {
///             value: Default::default(),
///             updates: broadcast::Sender::new(16),
///             triggers: Default::default(),
///         }
///     }
/// }
///
/// impl Provider for Setpoint {
///     fn provides(&self, pv_name: &str) -> bool {
///         pv_name == "SETPOINT"
///     }
///
///     fn read_value(&self, pv_name: &str, _: Option<DbrType>) -> Result<Dbr, ErrorCondition> {
///         if !self.provides(pv_name) {
///             return Err(ErrorCondition::UnavailInServ);
///         }
///         Ok(Dbr::Basic((*self.value.lock().unwrap()).into()))
///     }
///
///     fn get_access_right(&self, _: &str, _: Option<&str>, _: Option<&str>) -> Access {
///         Access::ReadWrite
///     }
///
///     fn write_value(&mut self, _: &str, value: Dbr) -> Result<(), ErrorCondition> {
///         // Clients can send any type, and caput sends a string
///         let value = match value.take_value() {
///             text @ DbrValue::String(_) => text
///                 .parse_into(DbrBasicType::Double)
///                 .map_err(|_| ErrorCondition::NoConvert)?,
///             number => number,
///         };
///         let value = f64::try_from(&value).map_err(|_| ErrorCondition::NoConvert)?;
///         *self.value.lock().unwrap() = value;
///
///         // Send the update first, and only then wake up the servers to read it
///         let _ = self.updates.send((value.into(), Meta::timestamped(TimeStamp::now())));
///         for trigger in self.triggers.lock().unwrap().values() {
///             // If this is full then the server has yet to wake up, so will see the update
///             let _ = trigger.try_send("SETPOINT".to_string());
///         }
///         Ok(())
///     }
///
///     fn monitor_value(
///         &mut self,
///         _pv_name: &str,
///         _data_type: DbrType,
///         _data_count: usize,
///         _mask: MonitorMask,
///         trigger: mpsc::Sender<String>,
///     ) -> Result<(SubscriberId, broadcast::Receiver<(Value, Meta)>), ErrorCondition> {
///         let subscriber = SubscriberId::new();
///         self.triggers.lock().unwrap().insert(subscriber, trigger);
///         Ok((subscriber, self.updates.subscribe()))
///     }
///
///     fn cancel_monitor_value(
///         &mut self,
///         _pv_name: &str,
///         subscriber: SubscriberId,
///         _data_type: DbrType,
///         _data_count: usize,
///     ) {
///         self.triggers.lock().unwrap().remove(&subscriber);
///     }
/// }
/// # #[tokio::main]
/// # async fn main() {
/// #     // Not `ServerBuilder`, which would use the real ports
/// #     let provider = Setpoint::default();
/// #     let (client, _server) = epicars::utils::connected_client_server(provider).await;
/// #     let test = async {
/// #         let mut updates = client.subscribe::<f64>("SETPOINT");
/// #         assert_eq!(updates.recv().await.unwrap(), 0.0);
/// #         client.put("SETPOINT", 1.5).await.unwrap();
/// #         assert_eq!(updates.recv().await.unwrap(), 1.5);
/// #         client.put("SETPOINT", "2.5").await.unwrap();
/// #         assert_eq!(updates.recv().await.unwrap(), 2.5);
/// #         assert_eq!(client.get::<f64>("SETPOINT").await.unwrap(), 2.5);
/// #     };
/// #     tokio::time::timeout(std::time::Duration::from_secs(10), test).await.unwrap();
/// # }
/// ```
///
/// To serve this, give it to [`ServerBuilder::new`](crate::ServerBuilder::new).
pub trait Provider: Sync + Send + Clone + Default + 'static {
    /// Does this provider control the given PV name?
    fn provides(&self, pv_name: &str) -> bool;

    /// Fetch a single PV value.
    ///
    /// The type requested by the caller is provided, but this is only
    /// a request - you can return any type you wish from this function,
    /// and it will be automatically converted to the target type (if
    /// such a safe conversion exists).
    ///
    /// The record that you return with no requested_type is used for
    /// the native type and data count that is reported to new subscribers.
    ///
    /// Any error is sent to the client. If it was subscribing, then the subscription stays
    /// open, and works again from the next update.
    fn read_value(
        &self,
        pv_name: &str,
        requested_type: Option<DbrType>,
    ) -> Result<Dbr, ErrorCondition>;

    /// What a client is allowed to do with a PV, which is only to read it by default
    ///
    /// The names are what the client says that they are, so do not rely on them for security.
    #[allow(unused_variables)]
    fn get_access_right(
        &self,
        pv_name: &str,
        client_user_name: Option<&str>,
        client_host_name: Option<&str>,
    ) -> Access {
        Access::Read
    }

    /// Write a value sent by a client to a PV
    ///
    /// The value is whatever type the client chose to send, which can be different to the
    /// type of the PV. In particular, `caput` sends a string.
    ///
    /// If this returns an error then the client is only told that the write failed, and not why.
    #[allow(unused_variables)]
    fn write_value(&mut self, pv_name: &str, value: Dbr) -> Result<(), ErrorCondition> {
        Err(ErrorCondition::NoWtAccess)
    }

    /// Request setting up a subscription to a PV
    ///
    /// Updates arrive on the returned channel, but the server only reads it once woken by
    /// something being sent to `trigger`, which must happen after sending the update. The
    /// server then checks every subscription, so it does not matter what the string is.
    /// If `trigger` is full then there is no need to wait or try again, because the server
    /// has yet to wake up.
    ///
    /// The updates do not depend on the protocol. Each server converts them to its own types.
    /// The server decides when to read them, as PVA lets clients control how many they are sent.
    ///
    /// Returns the [`SubscriberId`] the implementation allocated for this subscription;
    /// the caller must hand that back to [`Provider::cancel_monitor_value`].
    #[allow(unused_variables)]
    fn monitor_value(
        &mut self,
        pv_name: &str,
        data_type: DbrType,
        data_count: usize,
        mask: MonitorMask,
        trigger: mpsc::Sender<String>,
    ) -> Result<(SubscriberId, broadcast::Receiver<(Value, Meta)>), ErrorCondition> {
        Err(ErrorCondition::UnavailInServ)
    }

    /// Tear down a subscription previously returned by [`Provider::monitor_value`].
    ///
    /// This is called once for each subscription, whether the client unsubscribed, closed the
    /// channel or disconnected, or the server is stopping. A client that reconnects gets a new
    /// subscription, which can be before the old one is cancelled.
    #[allow(unused_variables)]
    fn cancel_monitor_value(
        &mut self,
        pv_name: &str,
        subscriber: SubscriberId,
        data_type: DbrType,
        data_count: usize,
    ) {
    }
}
