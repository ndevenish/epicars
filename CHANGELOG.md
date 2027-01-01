# Changelog

This lists the changes that matter to users of the crate, by version. Until 1.0, any `0.x.0`
version can have breaking changes.

## 0.3.0 (unreleased)

### Breaking changes

- **If you implement `Provider`:** `monitor_value` now returns updates as `Snapshot` instead of `Dbr`,
  so that they do not depend on the protocol. For a number, send `Snapshot::now(number)` instead of
  `Dbr::Basic(number.into())`. If you already have a `Dbr`, then use `dbr.to_snapshot()`. This loses
  alarm and warning limits, and the choices of an enum. More of this trait will change before the release.
- **If you use your own type for a PV:** implement `From<YourType> for Value` and
  `TryFrom<&Value> for YourType`, instead of the same for `DbrValue`. `DefaultEpicsClass` is gone. To
  choose a record type, use `PVBuilder::class_name`.
- `WatcherError::NoConvert` contains a `Snapshot` instead of a `Dbr`, and `Watcher::new` is now private,
  so that a `Watcher` does not depend on the protocol.
- Reading a `Char` PV as a larger type gives 0 to 255, such as with `client.get::<i32>`, because CA's
  `Char` is unsigned. It was -128 to 127. Reading it as `i8` has not changed.
- Writing several numbers to a PV with a single number is now refused. It kept all of them, and the
  application only saw the first.
- `minimum_length` does nothing for a PV with a single number.
- The limits in `DbrGraphics::Char` and `DbrControl::Char` are now `u8`, as they are unsigned in CA.

### Added

- PVs can be `u8`, `u16`, `u32`, `i64` or `u64`, or arrays of these or of `bool`. CA does not have
  these types, so clients see the same as from an IOC: `Char` for `u8`, `Long` for `u16`, and `Double`
  for the rest. Reading a 64-bit number as a string gives all of its digits.
- `Intercom::watch_as`, to follow a PV as a `Snapshot` with its alarm and timestamp, as only the `Meta`
  or `Value`, or as your own type by implementing `FromSnapshot`. Values from a `Client` do not have
  their metadata yet.
- The `value` module, with types that can also represent PVA data.
- The `ca` feature, which is on by default and has everything except `value` and `utils`, and the
  `pva` feature, which does not do anything useful yet.
- Clients can read a number as a string, such as with `caget -d DBR_STRING`, and can write a number to
  a PV of strings. Both were errors. An enum still cannot be read as a string.

### Fixed

- Reading an `i8` PV as a string gave the character with that code, such as `"A"` for 65, and not the
  number. A `String` PV still gives its text.
- Writing a number to a `String` PV stored the character with that code. It now stores the number as
  text.
- The default limits of a `Char` PV were sent as 128 to 127, instead of 0 to 255.

## 0.2.1 (2026-12-31)

### Fixed

- A client could make `Intercom::load` panic, by writing bytes that are not valid UTF-8 to a `String`
  PV, or an empty array to a PV with a single number. These writes are now refused.

## 0.2.0 (2026-12-31)

This adds a client and a CA repeater, and fixes many problems in the server. Most programs that
use 0.1 need some changes, which are described first.

### Breaking changes

- **Keep what `ServerBuilder::start` returns.** It is now a `ServerHandle`, and dropping that stops
  the server. In 0.1 the server carried on. Assign it to a name such as `_server`, but not to `_`,
  which drops it immediately. The error is now `()` instead of an `io::Error`.
- **Every PV now has an `Intercom<T>`.** `VecIntercom`, `StringIntercom`, `add_vec_pv` and
  `add_string_pv` are gone. `Intercom::store` takes the value instead of a reference, and no longer
  needs the `Intercom` to be `mut`:

  | 0.1 | 0.2 |
  |---|---|
  | `value.store(&42)` | `value.store(42)` |
  | `add_vec_pv(name, vec, None)` | `add_pv(name, vec)` |
  | `add_vec_pv(name, vec, Some(10))` | `build_pv(name, vec).minimum_length(10).build()` |
  | `add_string_pv(name, "text", Some(100))` | `build_pv(name, "text".to_string()).minimum_length(100).build()` |
  | `add_pv(name, "text".to_string())` | `add_pv(name, vec!["text".to_string()])` |

- **A `String` PV is now sent as a `Char` array**, as `add_string_pv` did. Use a `Vec<String>` for CA
  strings, as in the last row above.
- **The `messages` module is private.** Import `Access`, `ErrorCondition` and `MonitorMask` from
  `providers` instead. The first two no longer convert from `u32`.
- **If you implement `Provider`:**
  - It now has to implement `Default`.
  - `monitor_value` returns a `SubscriberId` with the receiver. Get one from `SubscriberId::new()`.
  - Implement `cancel_monitor_value` to clean up. It is called once for each subscription, when a
    client unsubscribes, closes the channel or disconnects, or the server stops.
- **In `dbr`:** `Dbr::Graphics` and `Dbr::Control` now have fields, and `Dbr` and `DbrCategory` have a
  new `ClassName` variant. `IntoDbrBasicType` is gone.

### Added

- `Client`, to find, read, write and subscribe to PVs on other CA servers and IOCs.
  - `subscribe` receives every update, and `watch` follows the latest value. Both reconnect by
    themselves, and can tell you whether the value is still being kept up to date.
  - It needs a CA repeater. If there is not one running then it launches `caRepeater` from EPICS
    base, or otherwise does the job itself, using port 5065. `ClientBuilder` can change this.
- `Repeater` and the `epicars-repeater` program, to have a CA repeater without EPICS base.
- `Searcher`, to only find which server has a PV.
- `BroadcastWatcher`, to see the searches and beacons on the network.
- `IntercomProvider::build_pv`, to make a PV read only, add a read only `_RBV` name for it, or set
  its record type or minimum length.
- `IntercomProvider::prefix`, which goes before the name of every PV.
- `Intercom::subscribe` and `Intercom::watch`, to be told when a value changes.
- `bool` PVs.
- `ServerHandle`, to stop a server or wait for it, get its ports, and receive a `ServerEvent` when
  clients connect, read, write and so on.
- `ServerBuilder::beacons` turns beacons off, and `cancellation_token` stops the server from a token.
- The server answers requests for the record type of a PV (`DBR_CLASS_NAME`), and for the `GR` and
  `CTRL` types. There is not yet a way to set alarms, units, precision or limits, so clients get
  defaults for these.
- The server and client use `EPICS_CA_SERVER_PORT` and `EPICS_CA_REPEATER_PORT`. The server also uses
  `EPICS_CA_BEACON_PERIOD`, and the client `EPICS_CA_ADDR_LIST`, `EPICS_CA_AUTO_ADDR_LIST`
  and `EPICS_CA_CONN_TMO`.
- `caget`, `camonitor` and `searcher` examples.

### Fixed

All of these are in the server:

- Subscribing now sends the current value immediately, instead of nothing until it next changed.
- Clients can unsubscribe, and can have several subscriptions to the same PV.
- Clients can write any type that converts to the type of the PV. Anything other than a string used
  to disconnect them.
- Writes that ask for confirmation, such as from `caput -c`, are now answered.
- Many updates in quick succession no longer disconnect clients, or hold up updates to other PVs.
- An update arriving while a message was partly received no longer corrupts the connection.
- Messages over 64 KB now work.
- CA strings can have all 39 characters, instead of 38, and only as many are sent as were asked for.
- A request for a channel that does not exist gets an error, as does any error from
  `Provider::read_value`. Both used to disconnect the client.
- Failing to send a beacon no longer stops all later ones.

## 0.1.2 and earlier

The first versions, from August 2025, with only a server.
