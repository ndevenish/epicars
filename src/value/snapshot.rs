use crate::value::{
    Value,
    meta::{Meta, TimeStamp},
};

/// Everything about a PV at one moment: its value, and the metadata that goes with it
///
/// This is what a [`Provider`](crate::Provider) sends to subscribers. It does not depend on the
/// protocol, so each server takes what its clients asked for.
///
/// ```
/// use epicars::value::{Snapshot, meta::{Display, Meta}};
///
/// // A new value, as of now
/// let snapshot = Snapshot::now(1.5);
/// assert_eq!(snapshot.value, 1.5.into());
/// assert!(snapshot.meta.timestamp.is_some());
///
/// // Or with any other metadata
/// let units = Display { units: "mm".to_string(), ..Default::default() };
/// let snapshot = Snapshot::new(1.5, Meta::new().with_display(units));
/// assert!(snapshot.meta.timestamp.is_none());
/// ```
#[derive(Clone, Debug, PartialEq)]
#[non_exhaustive]
pub struct Snapshot {
    /// The data
    pub value: Value,
    /// The alarm, timestamp, units and limits, as far as they are known
    pub meta: Meta,
    /// Pad text to at least this many bytes when sending it over CA
    ///
    /// CA clients can take the length when they connect as the most that there will ever be, but
    /// text itself has nowhere to put the padding.
    #[cfg(feature = "ca")]
    pub(crate) ca_text_length: usize,
}

impl Snapshot {
    /// Combine a value with its metadata
    pub fn new(value: impl Into<Value>, meta: Meta) -> Snapshot {
        Snapshot {
            value: value.into(),
            meta,
            #[cfg(feature = "ca")]
            ca_text_length: 0,
        }
    }

    /// A value from now, that has no alarm
    pub fn now(value: impl Into<Value>) -> Snapshot {
        Snapshot::new(value, Meta::timestamped(TimeStamp::now()))
    }
}
