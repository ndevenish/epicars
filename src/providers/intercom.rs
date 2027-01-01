//! Sharing values with the application, using an [`Intercom`] for each PV

use std::{
    collections::HashMap,
    marker::PhantomData,
    sync::{Arc, Mutex},
    time::SystemTime,
};

use tokio::sync::{
    broadcast::{self},
    mpsc::{self, error::TrySendError},
    watch,
};
use tracing::{debug, error};

use crate::{
    Provider,
    client::Watcher,
    dbr::{DBR_CLASS_NAME, Dbr, DbrCategory, DbrType, DbrValue},
    messages::{self, ErrorCondition, MonitorMask},
    providers::SubscriberId,
    value::{
        FromSnapshot, Scalar, Snapshot, Value,
        meta::{Meta, TimeStamp},
    },
};

/// Construct a PV by setting up multiple aspects before adding it
///
/// Get one from [`IntercomProvider::build_pv`].
pub struct PVBuilder<'a, T> {
    name: String,
    value: T,
    read_only: bool,
    class_name: Option<String>,
    automatic_rbv: bool,
    minimum_length: Option<usize>,
    provider: &'a mut IntercomProvider,
}

impl<'a, T> PVBuilder<'a, T>
where
    T: Into<Value> + for<'b> TryFrom<&'b Value> + Clone,
{
    /// Start from the default settings. This is the same as [`IntercomProvider::build_pv`]
    pub fn new(provider: &'a mut IntercomProvider, name: &str, initial_value: T) -> Self {
        PVBuilder::<T> {
            name: name.to_string(),
            value: initial_value,
            read_only: false,
            class_name: None,
            automatic_rbv: false,
            minimum_length: None,
            provider,
        }
    }
    /// Whether to stop clients from writing to this PV. The application always can
    pub fn read_only(mut self, read_only: bool) -> Self {
        self.read_only = read_only;
        self
    }
    /// Set the EPICS class name, which is the type of record that clients are told this is
    ///
    /// The default depends on the type of the value, such as `ao` for an [`f64`].
    pub fn class_name(mut self, name: &str) -> Self {
        self.class_name = Some(name.to_string());
        self
    }
    /// If clients should also be able to read this PV using its name with an `_RBV` suffix.
    ///
    /// This is always the same as the PV, but read only. For a readback that can be
    /// different to what was set, add another PV instead.
    pub fn rbv(mut self, auto_rb: bool) -> Self {
        self.automatic_rbv = auto_rb;
        self
    }
    /// Send at least this many items to clients, by padding shorter values
    ///
    /// Clients can take the length when they connect as the most that there will ever be, so use
    /// this for arrays and strings that can grow. Storing something longer increases it. This does
    /// nothing for a single number.
    pub fn minimum_length(mut self, length: usize) -> Self {
        self.minimum_length = Some(length);
        self
    }
    /// Instantiate the PV, and return an Intercom to talk to it
    pub fn build(self) -> Result<Intercom<T>, PVAlreadyExists> {
        let pv = PV {
            name: self.name,
            value: self.value.into(),
            minimum_length: self.minimum_length,
            can_load: |value| T::try_from(value).is_ok(),
            epics_record_type: self.class_name,
            ..Default::default()
        };
        // Set the initial value on the watcher
        let _ = pv.watcher.send_replace(Some(pv.load_snapshot()));
        self.provider
            .register_pv(Arc::new(Mutex::new(pv)), self.read_only, self.automatic_rbv)
    }
}

#[derive(Clone, Debug)]
struct PV {
    name: String,
    /// The value, which does not depend on the protocol
    value: Value,
    /// Minimum array length. If set, at least this many array items will
    /// be sent to subscribers, and if a longer value is assigned then this
    /// minimum length will be increased. If None, then only the current
    /// array length items will be sent. For text, this is the number of
    /// bytes, and only applies to CA. It does nothing for a single number.
    minimum_length: Option<usize>,
    /// Whether the application could load this value as the type that it chose
    can_load: fn(&Value) -> bool,
    /// The last time this value was written
    timestamp: SystemTime,
    /// Channel to send updates to any interested listeners
    sender: broadcast::Sender<Snapshot>,
    /// Watch channel to send updates to listeners.
    ///
    /// This doesn't need to be Option<Snapshot>, because we will always have
    /// the initial value - but currently this lets us share behaviour with
    /// client::receivers::Watcher; possible rework later.
    watcher: watch::Sender<Option<Snapshot>>,
    /// Trigger channel, to notify the server there is a new broadcast available
    triggers: HashMap<SubscriberId, mpsc::Sender<String>>,
    /// The EPICS record type for CLASS_NAME responses, if not the default for the value
    epics_record_type: Option<String>,
}

/// What clients can reach using a name.
///
/// An automatic `_RBV` has the same PV as the name without it, but is always read only.
#[derive(Clone, Debug)]
struct PVEntry {
    pv: Arc<Mutex<PV>>,
    /// Whether clients are stopped from writing to the PV. The application always can.
    read_only: bool,
}

impl PV {
    /// Load the value and its metadata, to send to subscribers of any protocol
    pub fn load_snapshot(&self) -> Snapshot {
        let mut snapshot = Snapshot::new(
            self.value.clone(),
            Meta::timestamped(TimeStamp::from(self.timestamp)),
        );
        if let Some(length) = self.minimum_length {
            if let Value::ScalarArray(array) = &mut snapshot.value {
                array.pad(length);
            }
            snapshot.ca_text_length = length;
        }
        snapshot
    }

    /// Load the value to a Dbr ready to send to a CA client
    ///
    /// Without a requested type, this is the one that clients are told when they connect.
    pub fn load_for_ca(&self, requested_type: Option<DbrType>) -> Result<Dbr, ErrorCondition> {
        if requested_type == Some(DBR_CLASS_NAME) {
            let record_type = self.epics_record_type.as_deref();
            let record_type = record_type.unwrap_or_else(|| self.value.default_record_type());
            return Ok(Dbr::ClassName(DbrValue::String(vec![
                record_type.to_string(),
            ])));
        }
        let kind = match requested_type {
            Some(kind) => kind,
            None => DbrType {
                basic_type: self
                    .value
                    .ca_basic_type()
                    .map_err(|_| ErrorCondition::NoConvert)?,
                category: DbrCategory::Time,
            },
        };
        Dbr::from_snapshot_as(kind, &self.load_snapshot())
    }

    /// Store a value from the CA protocol to the PV, as the type that the PV already has
    fn store_from_ca(&mut self, value: &DbrValue) -> Result<(), ErrorCondition> {
        let value = self.value.replacement_from_ca(value)?;
        // Loading it later would panic
        if !(self.can_load)(&value) {
            return Err(ErrorCondition::NoConvert);
        }
        self.store(value);
        Ok(())
    }

    pub fn store(&mut self, value: Value) {
        // Update the minimum length, if we are now longer
        if let Some(size) = &mut self.minimum_length {
            let length = match &value {
                Value::Scalar(Scalar::String(text)) => text.len(),
                value => value.len(),
            };
            *size = (*size).max(length);
        }
        self.value = value;
        self.timestamp = SystemTime::now();
        // Now send off the new value to any listeners
        let snapshot = self.load_snapshot();
        let _ = self.sender.send(snapshot.clone());
        self.watcher.send_replace(Some(snapshot));
        // Send the "please look at" triggers, filtering out any that are dead
        self.triggers = self
            .triggers
            .iter() // TODO: Should this be into_iter?
            .filter_map(|(k, t)| match t.try_send(self.name.clone()) {
                Ok(_) => Some((*k, t.clone())),
                Err(TrySendError::Full(_)) => Some((*k, t.clone())),
                Err(TrySendError::Closed(_)) => None,
            })
            .collect();
    }
}

impl Default for PV {
    fn default() -> Self {
        PV {
            name: String::new(),
            value: 0i16.into(),
            minimum_length: None,
            can_load: |_| true,
            timestamp: SystemTime::now(),
            sender: broadcast::Sender::new(256),
            watcher: watch::Sender::new(None),
            triggers: Default::default(),
            epics_record_type: None,
        }
    }
}

/// Typed interface to reading and writing the value of a PV
///
/// Get one from [`IntercomProvider::add_pv`] or [`IntercomProvider::build_pv`]. Clones share
/// the same PV. None of this is async, so it can be used from any thread.
#[derive(Clone, Debug)]
pub struct Intercom<T> {
    pv: Arc<Mutex<PV>>,
    _marker: PhantomData<T>,
}

impl<T> Intercom<T>
where
    T: Into<Value> + for<'a> TryFrom<&'a Value> + Clone,
{
    fn new(pv: Arc<Mutex<PV>>) -> Self {
        if cfg!(debug_assertions) {
            // Ensure that this pv can be converted into our static type..
            // the library user should not be able to do this, so this
            // indicates an error in our logic
            let Ok(_) = T::try_from(&pv.lock().unwrap().value) else {
                panic!("Failed to convert PV to static type");
            };
        }
        Self {
            pv,
            _marker: PhantomData,
        }
    }

    /// Get the current value
    pub fn load(&self) -> T {
        match T::try_from(&self.pv.lock().unwrap().value) {
            Ok(v) => v,
            _ => panic!("Provider logic should ensure this conversion never fails!"),
        }
    }

    /// Set the value, and send it to everything that is subscribed
    pub fn store(&self, value: T) {
        self.pv.lock().unwrap().store(value.into());
    }

    /// Receive every value from now on, whether from a client or the application
    ///
    /// If you fall more than 256 values behind then the oldest are lost.
    pub fn subscribe(&self) -> ConverterReceiver<T> {
        ConverterReceiver {
            receiver: self.pv.lock().unwrap().sender.subscribe(),
            _phantom: PhantomData,
        }
    }
    /// Follow the latest value, whether from a client or the application
    pub fn watch(&self) -> Watcher<T> {
        self.watch_as()
    }
    /// Follow the latest value as another type, such as to get its metadata
    ///
    /// This can be a [`Snapshot`], [`Meta`], [`Value`], or your own type, see [`FromSnapshot`].
    /// Whichever it is, every new value counts as a change.
    ///
    /// ```
    /// use epicars::{providers::IntercomProvider, value::Snapshot};
    ///
    /// let mut provider = IntercomProvider::new();
    /// let temperature = provider.add_pv("TEMPERATURE", 20.5).unwrap();
    /// let watcher = temperature.watch_as::<Snapshot>();
    ///
    /// let latest = watcher.borrow().unwrap();
    /// assert_eq!(latest.value, 20.5.into());
    /// assert!(latest.meta.timestamp.is_some());
    /// ```
    pub fn watch_as<U: FromSnapshot>(&self) -> Watcher<U> {
        Watcher::from_snapshots(self.pv.lock().unwrap().watcher.subscribe())
    }
}

/// Wrap a broadcast receiver of updates into a receiver that converts to a specific type
#[derive(Debug)]
pub struct ConverterReceiver<T> {
    receiver: broadcast::Receiver<Snapshot>,
    _phantom: PhantomData<T>,
}

/// Why [`ConverterReceiver::recv`] failed
pub enum ConverterRecvError {
    /// There are no more active senders implying no further messages will ever
    /// be sent.
    Closed,

    /// The receiver lagged too far behind. Attempting to receive again will
    /// return the oldest message still retained by the channel.
    ///
    /// Includes the number of skipped messages.
    Lagged(u64),
    /// The value cannot be converted to the type of the receiver
    ConversionError,
}
/// Why [`ConverterReceiver::try_recv`] failed, or had nothing to return
pub enum ConverterTryRecvError {
    /// The channel is currently empty. There are still active Sender
    /// handles, so data may yet become available.
    Empty,
    /// There are no more active senders implying no further messages
    /// will ever be sent.
    Closed,

    /// The receiver lagged too far behind. Attempting to receive again
    /// will return the oldest message still retained by the channel.
    ///
    /// Includes the number of skipped messages.
    Lagged(u64),
    /// The value cannot be converted to the type of the receiver
    ConversionError,
}
impl From<broadcast::error::RecvError> for ConverterRecvError {
    fn from(value: broadcast::error::RecvError) -> Self {
        match value {
            broadcast::error::RecvError::Closed => Self::Closed,
            broadcast::error::RecvError::Lagged(n) => Self::Lagged(n),
        }
    }
}
impl From<broadcast::error::TryRecvError> for ConverterTryRecvError {
    fn from(value: broadcast::error::TryRecvError) -> Self {
        match value {
            broadcast::error::TryRecvError::Closed => Self::Closed,
            broadcast::error::TryRecvError::Lagged(n) => Self::Lagged(n),
            broadcast::error::TryRecvError::Empty => Self::Empty,
        }
    }
}
impl<T> ConverterReceiver<T>
where
    T: for<'a> TryFrom<&'a Value>,
{
    /// Wait for the next value
    pub async fn recv(&mut self) -> Result<T, ConverterRecvError> {
        self.receiver
            .recv()
            .await
            .map_err(|e| e.into())
            .and_then(|snapshot| {
                T::try_from(&snapshot.value).map_err(|_| ConverterRecvError::ConversionError)
            })
    }
    /// Get the next value, if there is already one waiting
    pub fn try_recv(&mut self) -> Result<T, ConverterTryRecvError> {
        self.receiver
            .try_recv()
            .map_err(|e| e.into())
            .and_then(|snapshot| {
                T::try_from(&snapshot.value).map_err(|_| ConverterTryRecvError::ConversionError)
            })
    }
    /// Create another receiver, for values arriving from now on
    pub fn resubscribe(&self) -> Self {
        Self {
            receiver: self.receiver.resubscribe(),
            _phantom: PhantomData,
        }
    }
    /// Get how many values are waiting
    pub fn len(&self) -> usize {
        self.receiver.len()
    }
    /// Are there no values waiting?
    pub fn is_empty(&self) -> bool {
        self.receiver.is_empty()
    }
    /// Has the PV gone, so that there will not be any more values?
    pub fn is_closed(&self) -> bool {
        self.receiver.is_closed()
    }
}

/// There is already a PV with this name, or with the name of its `_RBV`
#[derive(Debug)]
pub struct PVAlreadyExists;

/// Serve values that are held in memory, and shared with the application
///
/// Adding a PV returns an [`Intercom`], which reads and writes its value:
///
/// ```
/// use epicars::providers::IntercomProvider;
///
/// let mut provider = IntercomProvider::new();
/// let temperature = provider.add_pv("TEMPERATURE", 20.5).unwrap();
/// let name = provider
///     .build_pv("NAME", "sample 1".to_string())
///     .minimum_length(100)
///     .read_only(true)
///     .build()
///     .unwrap();
///
/// temperature.store(21.0);
/// assert_eq!(temperature.load(), 21.0);
/// name.store("sample 2".to_string());
/// ```
///
/// A [`String`] is sent as a `Char` array, so can be any length, but some clients will show it as
/// numbers unless told otherwise, such as with `caget -S`. Use a `Vec<String>` for CA strings,
/// which are limited to 39 bytes each.
///
/// A PV can have any of the types in [`ScalarType`](crate::value::ScalarType), or an array of them. CA
/// does not have all of these, so clients see [the closest one](crate::value::ca). For your own
/// type, implement `From<YourType> for Value` and `TryFrom<&Value> for YourType`. It must always
/// become the same type of [`Value`]. A write from a client is refused if the second of these fails.
///
/// Clones share the same PVs, and PVs can be added while a server is running.
#[derive(Clone, Default)]
pub struct IntercomProvider {
    pvs: Arc<Mutex<HashMap<String, PVEntry>>>,
    /// A prefix that is inserted in front of any PV name
    ///
    /// Clients use names with this, but [`IntercomProvider::add_pv`] and
    /// [`IntercomProvider::build_pv`] take names without it. Set this before starting the server.
    pub prefix: String,
}

impl IntercomProvider {
    /// Create a provider without any PVs or prefix
    pub fn new() -> IntercomProvider {
        IntercomProvider {
            pvs: Arc::new(Mutex::new(HashMap::new())),
            prefix: String::new(),
        }
    }

    /// Make a PV available to clients, and also as a read only `_RBV` if asked for
    fn register_pv<T>(
        &mut self,
        pv: Arc<Mutex<PV>>,
        read_only: bool,
        automatic_rbv: bool,
    ) -> Result<Intercom<T>, PVAlreadyExists>
    where
        T: Into<Value> + for<'a> TryFrom<&'a Value> + Clone,
    {
        let name = pv.lock().unwrap().name.clone();
        let rbv_name = automatic_rbv.then(|| format!("{name}_RBV"));
        let mut pvmap = self.pvs.lock().unwrap();
        // Check both before adding either
        if pvmap.contains_key(&name) || rbv_name.as_ref().is_some_and(|n| pvmap.contains_key(n)) {
            return Err(PVAlreadyExists);
        }
        if let Some(rbv_name) = rbv_name {
            let entry = PVEntry {
                pv: pv.clone(),
                read_only: true,
            };
            pvmap.insert(rbv_name, entry);
        }
        let entry = PVEntry {
            pv: pv.clone(),
            read_only,
        };
        pvmap.insert(name, entry);
        Ok(Intercom::<T>::new(pv))
    }

    /// Add a PV with default configuration, that clients can both read and write
    ///
    /// The type of the initial value sets the type of the PV.
    pub fn add_pv<T>(
        &mut self,
        name: &str,
        initial_value: T,
    ) -> Result<Intercom<T>, PVAlreadyExists>
    where
        T: Into<Value> + for<'a> TryFrom<&'a Value> + Clone,
    {
        self.build_pv(name, initial_value).build()
    }

    /// Create a [PVBuilder] for customisation
    pub fn build_pv<T>(&mut self, name: &str, initial_value: T) -> PVBuilder<'_, T>
    where
        T: Into<Value> + for<'a> TryFrom<&'a Value> + Clone,
    {
        PVBuilder {
            name: name.to_string(),
            value: initial_value,
            read_only: false,
            class_name: None,
            automatic_rbv: false,
            minimum_length: None,
            provider: self,
        }
    }
    /// Normalize a PV name by stripping prefix/suffix
    fn normalize_pv_name<'a>(&self, pv_name: &'a str) -> &'a str {
        let mut name = pv_name;
        if pv_name.starts_with(&self.prefix) {
            name = &name[self.prefix.len()..];
        }
        name
    }
}

impl Provider for IntercomProvider {
    fn provides(&self, pv_name: &str) -> bool {
        if !pv_name.starts_with(&self.prefix) {
            return false;
        }
        self.pvs
            .lock()
            .unwrap()
            .contains_key(self.normalize_pv_name(pv_name))
    }

    fn read_value(
        &self,
        pv_name: &str,
        requested_type: Option<DbrType>,
    ) -> Result<Dbr, ErrorCondition> {
        let pv = {
            let pvmap = self.pvs.lock().unwrap();
            pvmap
                .get(self.normalize_pv_name(pv_name))
                .ok_or(ErrorCondition::UnavailInServ)?
                .pv
                .clone()
        };
        let pv = pv.lock().unwrap();
        pv.load_for_ca(requested_type)
    }

    fn get_access_right(
        &self,
        pv_name: &str,
        _client_user_name: Option<&str>,
        _client_host_name: Option<&str>,
    ) -> messages::Access {
        let pvs = self.pvs.lock().unwrap();
        let Some(pv) = pvs.get(self.normalize_pv_name(pv_name)) else {
            return messages::Access::None;
        };
        if pv.read_only {
            messages::Access::Read
        } else {
            messages::Access::ReadWrite
        }
    }

    fn write_value(&mut self, pv_name: &str, value: Dbr) -> Result<(), ErrorCondition> {
        let mut pvmap = self.pvs.lock().unwrap();
        let entry = pvmap
            .get_mut(self.normalize_pv_name(pv_name))
            .ok_or(ErrorCondition::UnavailInServ)?;
        if entry.read_only {
            return Err(ErrorCondition::NoWtAccess);
        }
        let mut pv = entry.pv.lock().unwrap();
        debug!("Provider: Processing write: {value:?}");
        if let Err(e) = pv.store_from_ca(value.value()) {
            error!("    Error: {e:?}");
            Err(e)
        } else {
            Ok(())
        }
    }

    fn monitor_value(
        &mut self,
        pv_name: &str,
        _data_type: DbrType,
        _data_count: usize,
        _mask: MonitorMask,
        trigger: mpsc::Sender<String>,
    ) -> Result<(SubscriberId, broadcast::Receiver<Snapshot>), ErrorCondition> {
        let mut pvmap = self.pvs.lock().unwrap();
        let mut pv = pvmap
            .get_mut(self.normalize_pv_name(pv_name))
            .ok_or(ErrorCondition::UnavailInServ)?
            .pv
            .lock()
            .unwrap();
        let subscriber = SubscriberId::new();
        pv.triggers.insert(subscriber, trigger);
        Ok((subscriber, pv.sender.subscribe()))
    }

    fn cancel_monitor_value(
        &mut self,
        pv_name: &str,
        subscriber: SubscriberId,
        _data_type: DbrType,
        _data_count: usize,
    ) {
        let mut pvmap = self.pvs.lock().unwrap();
        let Some(mut pv) = pvmap
            .get_mut(self.normalize_pv_name(pv_name))
            .and_then(|f| f.pv.lock().ok())
        else {
            debug!("Got remove subscription for nonexistent subsription!");
            return;
        };
        pv.triggers.remove(&subscriber);
    }
}

#[cfg(test)]
mod tests {
    use std::sync::{Arc, Mutex};

    use futures::{SinkExt, StreamExt};
    use tokio::sync::mpsc;

    use crate::{
        Provider,
        dbr::{DBR_BASIC_INT, Dbr, DbrBasicType, DbrType, DbrValue},
        messages::{ClientMessage, ErrorCondition, EventAdd, Message, MonitorMask, ReadNotify},
        providers::{
            IntercomProvider, SubscriberId,
            intercom::{Intercom, PV},
        },
        utils::test::{bare_test_client, test_server},
        value::{Snapshot, Value, meta::Alarm},
    };

    #[test]
    fn test_string_intercom() {
        let pv = Arc::new(Mutex::new(PV {
            name: "TEST".to_owned(),
            value: "Test String".into(),
            ..Default::default()
        }));
        let si = Intercom::<String>::new(pv.clone());
        // let si = StringIntercom::new(pv.clone());
        assert_eq!(si.load(), "Test String");
        assert_eq!(
            pv.lock()
                .unwrap()
                .load_for_ca(None)
                .unwrap()
                .data_type()
                .basic_type,
            DbrBasicType::Char
        );
    }

    /// Register a monitor the way the server does, and hand back both ends.
    fn monitor(
        provider: &mut IntercomProvider,
        pv_name: &str,
        trigger_depth: usize,
    ) -> (
        SubscriberId,
        mpsc::Receiver<String>,
        tokio::sync::broadcast::Receiver<Snapshot>,
    ) {
        let (trigger, triggers) = mpsc::channel(trigger_depth);
        let (subscriber, updates) = provider
            .monitor_value(pv_name, DBR_BASIC_INT, 1, MonitorMask::default(), trigger)
            .unwrap();
        (subscriber, triggers, updates)
    }

    /// How many triggers the provider still holds for a PV.
    fn trigger_count(provider: &IntercomProvider, pv_name: &str) -> usize {
        provider.pvs.lock().unwrap()[pv_name]
            .pv
            .lock()
            .unwrap()
            .triggers
            .len()
    }

    /// Load-bearing property 1: `store()` works from ordinary synchronous code, which is
    /// the entire point of `Intercom<T>`, and keeps working while the server runs on
    /// tokio.
    #[test]
    fn store_is_callable_from_non_async_code() {
        let mut provider = IntercomProvider::new();
        let value = provider.add_pv("COUNT", 0i32).unwrap();

        // With no tokio runtime anywhere in sight
        value.store(7);
        assert_eq!(value.load(), 7);

        // ... and with an async subscriber on a runtime this thread never enters
        let runtime = tokio::runtime::Runtime::new().unwrap();
        let mut updates = value.subscribe();
        let received = runtime.spawn(async move { updates.recv().await.ok() });
        value.store(8);
        assert_eq!(runtime.block_on(received).unwrap(), Some(8));

        // ... and from a plain OS thread, which has no runtime context at all
        let elsewhere = value.clone();
        std::thread::spawn(move || elsewhere.store(9))
            .join()
            .unwrap();
        assert_eq!(value.load(), 9);
    }

    /// Load-bearing property 2: a full trigger queue is success, not an error.
    ///
    /// The trigger only says "look at the broadcast channel", so a trigger that could not
    /// be enqueued has lost nothing - the value is still in the broadcast buffer and the
    /// subscriber will pick it up when it drains. `store()` must not become an `await` to
    /// "fix" this, because property 1 forbids it.
    #[test]
    fn store_tolerates_a_full_trigger_queue() {
        let mut provider = IntercomProvider::new();
        let value = provider.add_pv("COUNT", 0i32).unwrap();
        // Depth 1, so only the first of these three stores can enqueue a trigger
        let (_subscriber, mut triggers, mut updates) = monitor(&mut provider, "COUNT", 1);

        value.store(1);
        value.store(2);
        value.store(3);

        assert_eq!(triggers.try_recv().unwrap(), "COUNT");
        assert!(
            triggers.try_recv().is_err(),
            "the queue was full, so no further triggers got in"
        );
        assert_eq!(
            trigger_count(&provider, "COUNT"),
            1,
            "a full queue must not evict the trigger"
        );
        // Nothing was lost: all three values are queued for the subscriber
        assert_eq!(updates.len(), 3);
        for expected in [1i32, 2, 3] {
            let value = updates.try_recv().unwrap().value;
            assert_eq!(value, Value::from(expected));
        }
    }

    /// Subscription IDs come from the provider, so two subscriptions to one PV never
    /// collide - including two servers doing it through their own clone of the provider,
    /// which is what used to break.
    #[test]
    fn subscriber_ids_are_unique_and_cancel_independently() {
        assert_ne!(SubscriberId::new(), SubscriberId::new());

        let mut provider = IntercomProvider::new();
        let value = provider.add_pv("COUNT", 0i32).unwrap();
        // A second handle on the same state, as each server's circuit holds
        let mut shared = provider.clone();

        let (first, mut first_triggers, _first_updates) = monitor(&mut provider, "COUNT", 4);
        let (second, mut second_triggers, _second_updates) = monitor(&mut shared, "COUNT", 4);
        assert_ne!(first, second);
        assert_eq!(trigger_count(&provider, "COUNT"), 2);

        value.store(1);
        assert_eq!(first_triggers.try_recv().unwrap(), "COUNT");
        assert_eq!(second_triggers.try_recv().unwrap(), "COUNT");

        // Cancelling one leaves the other running
        provider.cancel_monitor_value("COUNT", first, DBR_BASIC_INT, 1);
        assert_eq!(trigger_count(&provider, "COUNT"), 1);
        value.store(2);
        assert!(first_triggers.try_recv().is_err());
        assert_eq!(second_triggers.try_recv().unwrap(), "COUNT");

        shared.cancel_monitor_value("COUNT", second, DBR_BASIC_INT, 1);
        assert_eq!(trigger_count(&provider, "COUNT"), 0);
    }

    /// A *closed* trigger, unlike a full one, is dropped - that subscriber is gone.
    #[test]
    fn store_drops_closed_triggers() {
        let mut provider = IntercomProvider::new();
        let value = provider.add_pv("COUNT", 0i32).unwrap();
        let (_subscriber, triggers, _updates) = monitor(&mut provider, "COUNT", 4);
        assert_eq!(trigger_count(&provider, "COUNT"), 1);

        drop(triggers);
        value.store(1);
        assert_eq!(trigger_count(&provider, "COUNT"), 0);
    }

    /// The storage move is meant to be invisible from CA: the same values, types and
    /// padding as before.
    #[test]
    fn neutral_storage_keeps_the_ca_projection() {
        let mut provider = IntercomProvider::new();
        // A lone String is a Char array over CA rather than a DBR_STRING, and storage
        // being neutral must not quietly turn it into a DBR_STRING
        let text = provider
            .build_pv("TEXT", "abc".to_string())
            .minimum_length(8)
            .build()
            .unwrap();
        let dbr = provider.read_value("TEXT", None).unwrap();
        assert_eq!(dbr.data_type().basic_type, DbrBasicType::Char);
        assert_eq!(dbr.value().get_count(), 8, "padded to minimum_length");

        // A longer write ratchets the minimum up
        text.store("a longer string".to_string());
        assert_eq!(
            provider
                .read_value("TEXT", None)
                .unwrap()
                .value()
                .get_count(),
            15
        );

        // An enum-typed value still reads back as DBR_ENUM
        let pv = PV {
            name: "MODE".to_owned(),
            value: DbrValue::Enum(2).into(),
            ..Default::default()
        };
        let dbr = pv.load_for_ca(None).unwrap();
        assert_eq!(dbr.value(), &DbrValue::Enum(2));
    }

    /// What subscribers now receive: a neutral value, already padded, with the metadata
    /// the CA `Time` category used to carry.
    #[test]
    fn subscribers_receive_neutral_padded_values() {
        let mut provider = IntercomProvider::new();
        let array = provider
            .build_pv("ARRAY", vec![1i32, 2])
            .minimum_length(4)
            .build()
            .unwrap();
        let (_subscriber, _triggers, mut updates) = monitor(&mut provider, "ARRAY", 4);

        array.store(vec![7i32, 8]);
        let Snapshot { value, meta, .. } = updates.try_recv().unwrap();
        assert_eq!(
            value,
            Value::from(vec![7i32, 8, 0, 0]),
            "minimum_length is a provider policy, so it applies to the neutral payload"
        );
        assert_eq!(meta.alarm, Some(Alarm::none()));
        assert!(meta.timestamp.is_some());
        assert!(meta.display.is_none() && meta.control.is_none());

        // ... and it agrees with what the CA read path reports
        let dbr = provider.read_value("ARRAY", None).unwrap();
        assert_eq!(Value::from(dbr.value()), value);
    }

    #[test]
    fn test_automatic_rbv() {
        use crate::messages::Access;

        let mut p = IntercomProvider::new();
        p.build_pv("COUNT", 32i8).rbv(true).build().unwrap();
        assert!(p.provides("COUNT_RBV"));
        let access = |name| p.get_access_right(name, None, None);
        assert!(matches!(access("COUNT"), Access::ReadWrite));
        assert!(matches!(access("COUNT_RBV"), Access::Read));
    }

    /// If only one of the names is taken, then neither should be added
    #[test]
    fn automatic_rbv_name_conflicts() {
        for (existing, other) in [("COUNT", "COUNT_RBV"), ("COUNT_RBV", "COUNT")] {
            let mut p = IntercomProvider::new();
            p.add_pv(existing, 1i32).unwrap();
            assert!(p.build_pv("COUNT", 2i32).rbv(true).build().is_err());
            assert!(!p.provides(other), "{other} was added");
        }
    }

    #[test]
    fn test_bool_intercom() {
        let mut p = IntercomProvider::new();
        let ic = p.add_pv("FLAG", false).unwrap();
        ic.store(false);
        assert_eq!(ic.load(), false);
    }

    /// Ask for every type and category from every type of PV, whether or not that makes sense
    #[tokio::test]
    async fn test_every_request_is_answered() {
        let values = [
            DbrValue::String(vec!["one".to_string(), "two".to_string()]),
            DbrValue::Int(vec![1, 2]),
            DbrValue::Float(vec![1.5, 2.5]),
            DbrValue::Enum(1),
            DbrValue::Char(vec![1, 2]),
            DbrValue::Long(vec![1, 2]),
            DbrValue::Double(vec![1.5, 2.5]),
        ];
        let every_type = || (0..35u16).map(|t| DbrType::try_from(t).unwrap());

        for value in values {
            let native_type = value.get_type();
            let mut p = IntercomProvider::new();
            let pv = Arc::new(Mutex::new(PV {
                name: "TEST".to_owned(),
                value: value.clone().into(),
                ..Default::default()
            }));
            p.register_pv::<DbrValue>(pv.clone(), false, false).unwrap();
            let server = test_server(p).await;
            let mut client = bare_test_client(server.connection_port()).await;
            client.do_handshake().await.unwrap();
            let server_id = client.create_channel("TEST", 0).await;

            let mut receive = async |request: Option<Message>| {
                if let Some(request) = request {
                    client.send(request).await.unwrap();
                }
                tokio::time::timeout(std::time::Duration::from_secs(2), client.next())
                    .await
                    .expect("Timed out waiting for the server")
                    .expect("The circuit closed")
                    .unwrap()
            };
            let check = |kind: DbrType, count: u32, data: &[u8]| {
                let dbr = Dbr::from_bytes(kind, count as usize, data).unwrap();
                if kind.basic_type == native_type {
                    assert_eq!(dbr.value(), &value, "{kind:?}");
                }
            };

            for data_type in every_type() {
                let read = ReadNotify {
                    data_type,
                    data_count: 0,
                    server_id,
                    client_ioid: 7,
                };
                match receive(Some(read.into())).await {
                    ClientMessage::ReadNotifyResponse(r) => {
                        assert_eq!(r.data_type, data_type);
                        check(data_type, r.data_count, &r.data);
                    }
                    ClientMessage::ECAError(_) => {
                        assert_ne!(data_type.basic_type, native_type, "{data_type:?}")
                    }
                    m => panic!("Unexpected answer to {data_type:?}: {m:?}"),
                }
            }

            let check_update = |message| {
                let ClientMessage::EventAddResponse(r) = message else {
                    panic!("Expected a subscription update, got: {message:?}");
                };
                // Without any data, this would mean that the subscription has ended
                assert!(!r.data.is_empty());
                if r.status_code == ErrorCondition::Normal {
                    check(r.data_type, r.data_count, &r.data);
                } else {
                    assert_ne!(r.data_type.basic_type, native_type, "{:?}", r.data_type);
                }
                r.subscription_id
            };
            for (id, data_type) in every_type().enumerate() {
                let add = EventAdd {
                    data_type,
                    data_count: 0,
                    server_id,
                    subscription_id: id as u32,
                    mask: MonitorMask::default(),
                };
                assert_eq!(check_update(receive(Some(add.into())).await), id as u32);
            }
            pv.lock().unwrap().store(value.clone().into());
            let mut updated = Vec::new();
            for _ in every_type() {
                updated.push(check_update(receive(None).await));
            }
            updated.sort();
            assert_eq!(updated, (0..35).collect::<Vec<_>>());

            let answer = receive(Some(Message::Echo)).await;
            assert!(matches!(answer, ClientMessage::Echo), "{answer:?}");
        }
    }

    /// However a PV is added, clients are told that it is a type of record that could hold it
    #[test]
    fn record_type_matches_the_value() {
        fn check<T>(value: T, expected: &str)
        where
            T: Into<Value> + for<'a> TryFrom<&'a Value> + Clone,
        {
            let mut provider = IntercomProvider::new();
            let _added = provider.add_pv("ADDED", value.clone()).unwrap();
            let _built = provider.build_pv("BUILT", value).build().unwrap();
            for name in ["ADDED", "BUILT"] {
                let record_type = provider
                    .read_value(name, Some(crate::dbr::DBR_CLASS_NAME))
                    .unwrap()
                    .take_value();
                assert_eq!(
                    record_type,
                    DbrValue::String(vec![expected.to_string()]),
                    "{name} with a {}",
                    std::any::type_name::<T>()
                );
            }
        }
        check(true, "bo");
        check(1i8, "longout");
        check(1i16, "longout");
        check(1i32, "longout");
        check(1f32, "ao");
        check(1f64, "ao");
        check("text".to_string(), "waveform");
        check(vec![1i8], "waveform");
        check(vec![1i16], "waveform");
        check(vec![1i32], "waveform");
        check(vec![1f32], "aao");
        check(vec![1f64], "aao");
        check(vec!["text".to_string()], "waveform");
    }

    /// Read a PV as the server does for a client that asks for this type
    fn read_as(provider: &IntercomProvider, name: &str, kind: &str) -> Result<DbrValue, ()> {
        let kind: DbrType = kind.parse().unwrap();
        let dbr = provider.read_value(name, Some(kind)).map_err(|_| ())?;
        Ok(dbr.convert_to(kind).map_err(|_| ())?.take_value())
    }

    fn strings(items: &[&str]) -> DbrValue {
        DbrValue::String(items.iter().map(|s| s.to_string()).collect())
    }

    /// Only the type of the PV says whether the bytes are numbers or text
    #[test]
    fn bytes_are_numbers_unless_the_pv_is_text() {
        let mut p = IntercomProvider::new();
        p.add_pv("NUMBER", 65i8).unwrap();
        p.add_pv("NUMBERS", vec![65i8, -1]).unwrap();
        p.add_pv("TEXT", "A".to_string()).unwrap();
        assert_eq!(read_as(&p, "NUMBER", "DBR_STRING"), Ok(strings(&["65"])));
        assert_eq!(
            read_as(&p, "NUMBERS", "DBR_STRING"),
            Ok(strings(&["65", "-1"]))
        );
        assert_eq!(read_as(&p, "TEXT", "DBR_STRING"), Ok(strings(&["A"])));
        // The server knows the sign, even though CA's Char does not have one
        assert_eq!(
            read_as(&p, "NUMBERS", "DBR_LONG"),
            Ok(DbrValue::Long(vec![65, -1]))
        );
        assert_eq!(
            read_as(&p, "NUMBERS", "DBR_CHAR"),
            Ok(DbrValue::Char(vec![65, -1]))
        );
    }

    /// The stored value has the type that the application chose, and not what CA sends
    #[test]
    fn stored_values_keep_their_type() {
        fn stored(p: &IntercomProvider, name: &str) -> Value {
            p.pvs.lock().unwrap()[name].pv.lock().unwrap().value.clone()
        }
        let mut p = IntercomProvider::new();
        p.add_pv("NUMBER", 1.5).unwrap();
        p.add_pv("TEXT", "abc".to_string()).unwrap();
        p.add_pv("FLAG", true).unwrap();
        p.add_pv("ONE", vec![7i32]).unwrap();
        p.add_pv("NONE", Vec::<i32>::new()).unwrap();
        assert_eq!(stored(&p, "NUMBER"), Value::from(1.5));
        assert_eq!(stored(&p, "TEXT"), Value::from("abc"));
        assert_eq!(stored(&p, "FLAG"), Value::from(true));
        assert_eq!(stored(&p, "ONE"), Value::from(vec![7i32]));
        assert_eq!(stored(&p, "NONE"), Value::from(Vec::<i32>::new()));

        // Including after clients have written other types to them
        let mut write = |name: &str, value: DbrValue| {
            p.write_value(name, Dbr::Basic(value)).unwrap();
            stored(&p, name)
        };
        assert_eq!(write("NUMBER", 2i32.into()), Value::from(2.0));
        assert_eq!(write("TEXT", "def".into()), Value::from("def"));
        assert_eq!(write("FLAG", 0i32.into()), Value::from(false));
        assert_eq!(write("ONE", 8i16.into()), Value::from(vec![8i32]));
        assert_eq!(write("NONE", 9i16.into()), Value::from(vec![9i32]));
    }
}
