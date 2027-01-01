# Roadmap: connection state, embedded support, pvAccess

**Status:** in progress. Tick items here as they land, in the same commit.

Goals:

1. A `Watcher` user can tell whether the value they hold is live.
2. The crate runs on microcontrollers with Embassy. **The RP2040 (`thumbv6m-none-eabi`)
   must work.** Serving PVs is required; a client is wanted too.
3. pvAccess (PVA) works alongside Channel Access (CA), as a server and as a client.
4. PVs carry alarms, units, precision and limits, which both protocols serve and clients can read.

There is a detailed plan in [pvaccess-implementation-plan.md](pvaccess-implementation-plan.md), called
"the PVA plan" here. It remains the reference for wire formats. **Where the two disagree,
this document wins**; the differences are listed in [Changes to the PVA plan](#changes-to-the-pva-plan).

Line numbers are for `main` at `0a1df1d`, before step 1, so search for the names instead.

## Where things stand

Steps 0, 1, 1A, 1B and 1C are done, and 0.2.0 was released on 2026-12-31. `main` is now 0.3.0, as
step 2 changes the provider interface. `claude_pva` is merged, and PVs store the type that the application
chose. **2.6 is next**, which is small. Then add metadata and alarms over CA in Step 2A, and a derive
macro for whole devices in Step 2B, before extracting the shared core in Step 3.

The review records the original evidence. Track implementation status here and use
the PVA plan for wire details. Its original server-only estimate does not cover this
roadmap. Re-estimate after the provider contract, memory baseline and first live PVA read.

Known gaps in the client:

- If a server never answers a request to open a channel, but is otherwise responding, then a
  subscription to it stays `Connecting`.
- A dropped `Watcher` or `Subscription` for a PV that is never found carries on being searched for.
- Waiting for a write to complete has no time limit. This is deliberate, see 1.12.

Known gaps in metadata, addressed by 1A.5 to 1A.7, 2A, 3.7c and 6.3:

- Every PV reports "no alarm", and an application has no way to set one.
- Units, precision and limits cannot be set, so clients get blanks and the full range of the type.
- From a `Client`, `Watcher` and `Subscription` give only the value, not its alarm or timestamp.
- The server ignores the event mask, so every subscriber gets every update.

## Working rules

- One branch per step, from `main`. One commit per numbered item, with its tests.
- Write the failing test first for every bug.
- Tests bind ephemeral ports and turn beacons off (see `connected_client_server`). Clients in
  tests use `RepeaterMode::RegisterOnly`, or another repeater port, to leave the real one alone.
- An item is done when its "Done when" holds **and** these pass:

```bash
cargo test
cargo fmt --check
cargo clippy -- -D warnings
# From step 2:
cargo test --features pva
cargo clippy --features pva -- -D warnings
# From step 3 (needs `rustup target add` for each target):
cargo check -p epicars-core --target thumbv6m-none-eabi
cargo check -p epicars-core --target thumbv8m.main-none-eabihf
```

## Design decisions

| Decision | Reason |
|---|---|
| Protocol logic goes in a `no_std` + `alloc` core that does no I/O: bytes and the time go in, bytes and events come out. tokio and Embassy are thin drivers over it | One implementation of each protocol, testable without a network. A network abstraction such as `edge-nal` would not remove the tokio channels from `Provider` |
| Three crates in one workspace: `epicars-core`, `epicars` (tokio, today's public API), `epicars-embassy` | Desktop users see no new dependencies or features. `epicars-derive` (2B) is a fourth, as macros need their own crate, but is optional |
| Connection state is a separate handle, not part of the watched value | `Watcher::changed()` keeps its meaning, and both can be awaited in one `select!` |
| Publish the new value first, then `Connected` | `Connected` then always means the value is fresh |
| The core owns subscription lifetimes and bounds queued updates | Replaces two tokio channels, `SubscriberId` and `cancel_monitor_value`, on every platform |
| The core logs through its own macros | `tracing-core` 0.1.37 needs compare-and-swap and `Arc`, which the RP2040 lacks, and has no option to substitute them |
| Atomics and `Arc` come from `portable-atomic` with `critical-section` on microcontrollers | Neither target has `AtomicU64`; `thumbv6m` has no `Arc`. **Never enable its single-core option: the RP2040 has two cores** |
| Alarms and metadata belong to the PV and travel with its value, not in separate PVs | Both protocols work this way, so one model serves both |
| An alarm stays until the application clears it | A routine update must not hide a fault |
| No support for acknowledging alarms | PVA's standard alarm structure has no field for it, and alarm handlers such as the Phoebus alarm server keep their own record. Can be added later for CA if needed |
| The application sets alarms. Deriving them from limits is optional, and comes later | Avoids rebuilding the EPICS record system |
| A `Client` speaks one protocol, chosen when it is built; both kinds return the same `Watcher` | Searching both needs a rule for PVs that answer on both. Left for later |

---

## Steps 0 to 1C: done

These fixed the client and server, and released them as 0.2.0. What changed is in the
[changelog](../CHANGELOG.md), and the full text of each item is in this file at the `0.2.0` tag.
Later steps refer to some of them by number:

| Items | What they did |
|---|---|
| 0.1 | Ignored captures, which contain a username and hostname |
| 1.1 to 1.6, 1.10 | Fixed ways for the client to get stuck, or to receive updates twice |
| 1.7 to 1.9 | Added `ConnectionState`, including `Unresponsive` |
| 1.11 | Search again as soon as a beacon shows that a server has appeared |
| 1.12 | Added time limits for requests |
| 1.13 to 1.16 | Added the CA repeater, and `RepeaterMode` |
| 1A.1 to 1A.4 | Fixed the four failures from the [review](roadmap-review.md) |
| 1A.5 to 1A.7 | Fixed the `GR` and `CTRL` types |
| 1B | Checked the client and repeater against epics-base |
| 1C | Documentation, private `messages` (1C.2), changelog and release |

Still true, and to be kept by later steps:

- **Retries:** failed connections and subscriptions are retried after a delay for each PV, which
  doubles from 1 to 30 seconds. A beacon from a new server ends the delay, at most once a second,
  and slightly spread out between clients.
- **Writes** have no time limit once sent, as they can take minutes, such as to move a motor.
- **Joining a subscription:** later calls for the same PV share it, and start with the current value.
  Receive from the channel before copying the latest value, which can repeat one but not miss one.
- **The repeater must own port 5065.** Sharing it stops other clients from getting beacons (#5).
  `caRepeater` is preferred to our own, because it outlives us, and C clients do not notice when a
  repeater goes away.
- **There is no mode to listen for beacons without forwarding them.** A container with its own
  network does not need it, and one that shares the network of the host must not do it.

Still to do:

- `dbr` is the only module without the `missing_docs` lint, with 83 public items to document. This
  waits for steps 2A and 3, which change it.
- 1B used epics-base R7.0.11 with containers on a private network. It has not been tried over
  physical hardware.

## Step 2: merge the PVA work so far

- [x] **2.1 Integrate** the `claude_pva` branch, keeping the fixes from 1A on top of its storage, and
  connecting `Meta` to the `GR` and `CTRL` types. `Meta` does not have alarm limits, warning limits or
  enum choices yet, so these are lost in converting, until 2A.1.
- [x] **2.2 Reconcile documentation.** The change for external providers is in the changelog. 3.7 will
  change `Provider` again, so avoid releasing 0.3.0 between the two if possible.
- [x] **2.3 Extend CI**, with tests and Clippy for `--features pva`, and
  `cargo check --no-default-features`. PVA still implies CA. Add independent CA and PVA builds when
  3.7 removes that dependency.
- [x] **2.4 Keep `pva` private.** Like `messages` (1C.2) it is the raw protocol, which users should not
  depend on. `value` stays public. Nothing uses the module until step 4, so it allows dead code and
  unused imports until then.
- [x] **2.5 Store the type that the application chose.** A PV keeps its `Value` as it was given, and
  only converts where a CA client reads or writes. The rules are in `value/ca.rs`. Later steps need
  to know that:
  - An application's own type needs `From<T> for Value` and `TryFrom<&Value> for T`, and nothing from
    CA. Keep it that way, for 2A.1's enums and for single structured PVs (see Later).
  - An enum is an `enum_t` structure, as in PVA, so a `u16` is only ever a number. Its choices are
    part of the value, but nothing sets them until 2A.1.
  - Convert to the type that a client asked for directly from the `Value`, as a `Char` could be `i8`,
    `u8` or text.
  - Text has nowhere to put its padding, so `Snapshot` has a private minimum length for CA.
  - `Watcher<T>` is for applications, so does not say which protocol it is from. Privately, it receives
    either a `Dbr` or a `Snapshot`, until 6.3 makes that always a `Snapshot`. `FromSnapshot` is what an
    application can ask for, such as `watch_as::<Meta>()`.
- [ ] **2.6 Arrays of unions, and of variant unions**, which `Value` and `Field` do not have. We refuse
  the type of a PV that has one, but EPICS base allows them. Add these before 0.3.0, as new variants
  would break any `match` on these types.

## Step 2A: metadata and alarms over CA

Working alarms, units and limits do not need the `no_std` core, so add them first. This also tries
out `Meta` from `claude_pva`, which has the alarm, timestamp, display and control parts, before it
moves in 3.4. Only `PVBuilder`, `Intercom` and the CA conversion should need to change. Leave the
`Provider` trait for 3.7, which must keep the methods added here working. The method names are
proposals.

Until 3.7c, every subscriber still gets every update, whatever its event mask.

- [ ] **2A.1 Set metadata when building a PV**: description, units, precision, display limits,
  control limits, alarm and warning limits, and enum choices. Add the alarm limits to `Meta`,
  which does not have them. Decide what clients see for a limit that was not set; it should not
  be the full range of the type. An automatic `_RBV` PV gets the same metadata.
  Fill in CA's `GR` and `CTRL` types from `Meta`, for both reads and monitors. This must include
  requests for a different type of number to the PV, which now lose the units and limits. Reading a
  number as a string should use the precision, once there is a way to tell that it was set.

  Make enums usable, as the choices are of little use without this. `PVBuilder` cannot create an
  enum PV at all yet.
  - Reading one as a string gives the name of the current choice, as an IOC does. Now it is an error.
  - Accept writes of a choice's name, or of its number, either as a number or as text. Refuse
    anything else. Now `convert_to` refuses every number, and `parse_into` reaches a `todo!()`.
  - Both need the choices, which are in the `enum_t` value (2.5) but not in a `DbrValue`, so convert
    in `value/ca.rs`. Send them in CA's `GR` and `CTRL` types.
  - Let an application use its own Rust enum as the type of a PV, with the choices coming from a
    trait that it implements, which 2B.4 can derive.

  Let the application change limits while running, such as `set_alarm_limits(5.0, 90.0)`. This is a
  property change (3.7c), and works out any automatic alarm again (3.7d). Clients cannot change
  metadata themselves. An IOC allows that through a PV for each field, such as `TEMP.HIHI`, which we
  do not provide. An application can connect the method to a writable PV if it wants this.
  *Done when* `libca` reads back everything that CA can carry, for each numeric type and enums, and
  a monitor for a `CTRL` type sees a limit change without the value being written. For an enum, it
  also reads and monitors the name as a string, writes by name and by number, and gets an error for
  a name or number that is not a choice. `Intercom` loads and stores an application's own enum.
- [ ] **2A.2 Let the application set alarms**: `store_with_alarm(value, alarm)` updates both at
  once, and `set_alarm(alarm)` changes only the alarm. An alarm stays until the application changes
  it: a plain `store()`, or a write from a client, keeps it. Document this, as EPICS records differ
  by working out their alarm again each time they process. The numeric `status` means different
  things in CA and PVA. CA has the specific cause, such as `HIHI`, and PVA only where it came from,
  such as a device or a record. So have the application set the CA one, as an enum, and work out the
  other, as that is not possible in reverse. `Alarm::status` is public, so change it before 0.3.0.
  Only PVA can carry the message, where an IOC puts the specific cause. An automatic `_RBV`
  PV has the same alarm.
  *Done when* a CA monitor sees an alarm raised, kept across a plain `store()` and a client's
  write, and cleared, without needing the value to change, and
  `store_with_alarm` never shows the new value with the old alarm.
- [ ] **2A.3 Add several PVs together, or none of them.** Now, if the third of five names is taken,
  the first two stay, and there is no way to remove them. Check every name, including each `_RBV`,
  before adding any, under one lock because clones of a provider share their PVs. Make
  `PVAlreadyExists` say which name was taken, and implement `Error`. 2B needs this, but it is useful
  without it.
  *Done when* a clash on any one of several PVs adds none of them, and the error names it.

## Step 2B: devices from structs

Turn a struct into a set of PVs, one for each field. This waits for 2A because the most useful
options are the ones that it adds, and their names are not settled until then. It does not depend on
step 3.

```rust
#[derive(Device, Default)]
struct Motor {
    #[pv(name = "VAL", rbv)]
    setpoint: f64,
    #[pv(read_only)] // For clients. The application can always store
    moving: bool,
}

// Alongside other PVs, or other devices
let motor = Motor::default().add_to(&mut provider, "BL01:X:")?;
motor.moving.store(true);
let now: Motor = motor.load();

// Or as everything that a server provides
let motor = Motor::default().into_provider("BL01:X:")?;
let server = ServerBuilder::new(motor.clone()).start().await?;
```

A derive cannot change the struct, so it generates another, `MotorPvs`, with an `Intercom` for each
field. The original gives the initial values, and is what `load()` returns. That reads one PV at a
time, so a write can land between two of them. The struct cannot be the provider itself, because the
server clones its provider for each client, and each would then have its own values.

A prototype of `add_to`, with nesting and the options that `PVBuilder` has now, gave the same results
on `main` and `claude_pva` without changes. To stay compatible with later steps:

- The generated code only uses `PVBuilder`, `Intercom`, 2A.3 and the `Device` trait. It never names
  `DbrValue`, `Dbr` or `Provider`, which 3.7 changes. The `Provider` for `into_provider` is an ordinary
  type in `epicars`, so 3.7 only has to update it once.
- The generated code works without `std`, and the path to the crate can be changed, as
  `IntercomProvider` moves to the core and Embassy users will not have `epicars`.
- One struct is many PVs. Serving a struct as a single PVA structure (PVA plan 3.5) is a different
  thing, so needs a derive with another name.

Items:

- [ ] **2B.1 `Device` and `add_to`**, in a new crate, `epicars-derive`, which `epicars` exports behind
  an optional `derive` feature. This creates the workspace that 3.1 adds to. The prefix is given
  when adding, so that one struct can be used for several devices. A field's PV is its name in
  capitals unless `name` says otherwise. Fields can be other devices, with `nested`, and their names
  add to the prefix. Use 2A.3, so that a clash adds nothing, including from nested devices.
  Refuse two fields with the same name when compiling, including each `_RBV`. For a type that cannot
  be a PV, point at the field, and list the types that can. The prototype gave three long errors
  that pointed at the derive.
  *Done when* tests cover each of these, including the compile errors, and clients can read, write
  and monitor the fields of two devices made from the same struct.
- [ ] **2B.2 `into_provider`**, which returns something like `Served<Motor>`: a provider with only this
  device, that also gives access to the fields of `MotorPvs`. Its clones share the same values.
  `Provider` needs `Default` until 3.7, so this has to as well.
  *Done when* two clients of a server see each other's writes and the application's.
- [ ] **2B.3 Options for everything on `PVBuilder`**, including the metadata from 2A.1, with the same
  names as its methods.
  *Done when* each gives the same result as calling the method.
- [ ] **2B.4 Derive the enum trait from 2A.1**, with the choices named after the variants unless told
  otherwise. Refuse more than 16 choices, or a name over 25 bytes, when compiling, as CA cannot send
  them.
  *Done when* a `Device` with such a field passes the enum checks in 2A.1.

Left for later:

- **Acting on writes from clients.** `subscribe()` also reports the application's own stores, and
  nothing can refuse a write, or say later that it has finished. Devices will want both, but this belongs in `Intercom`, so that it also
  works without the macro. Decide it with 3.7, which changes how writes reach a provider.
- **Using the same struct as a client**, to connect to a remote device. This needs step 6.

## Step 3: the `no_std` core

Keep desktop behaviour covered by the existing suite throughout. The contracts below
are requirements. The Rust signatures and appendix prototype are proposals. Refine them
against the tests and memory measurements.

- [ ] **3.1 Add `epicars-core` to the workspace** from 2B.1, with these features: `std`, `ca`,
  `pva`, and `log` / `defmt` / `tracing` for logging. Add the `thumbv6m` and `thumbv8m.main`
  checks to CI in this commit, so nothing after it can regress.
- [ ] **3.2 Platform module.** `Arc`, `Weak`, `AtomicU64` and a `Lock` with a closure-based
  `with()`: `std` types on the desktop, `portable-atomic` and a critical section otherwise.
  Logging macros go here too. Spans stay in the tokio crate.
- [ ] **3.3 Our own timestamp type**, replacing `SystemTime` in `Dbr` and `TimeStamp`, with
  conversions under `std`. It needs an "unset" state for boards with no clock yet. Keep the
  epoch conversions at the wire boundary (PVA plan 0.3).
- [ ] **3.4 Move the value model and PVA codecs.** Already shown to compile for both targets
  after import changes and 3.3. Replace `HashMap` with `BTreeMap`. Enforce a limit in the
  incoming type registry, which today stores whatever a peer sends. Limit total storage,
  entry count and nesting depth, including expanded references. Bound reassembly too.
- [ ] **3.5 Move the CA codecs.** Replace `io::Write` with appending to a `Vec<u8>`, give
  `MessageError` its own I/O-free variants, and leave the async read and write helpers in the
  tokio crate. Check lengths and configurable message limits before allocating.
- [ ] **3.5a Establish an RP2040 memory baseline.** Select a board and network interface.
  Measure flash, stack and peak heap for a small example with scalar PVs, a waveform
  and multiple subscribers. Include network buffers in the budget. Record assumptions
  for any simulated components and repeat with the real driver in 5.5.
- [ ] **3.6 Add `Monitor`** ([appendix](#appendix-the-monitor-prototype)): one bounded queue
  per subscriber, holding `Update`s. Each has an `Arc<Snapshot>`, so that subscribers share one copy,
  and says how many were missed. `send` is synchronous and never waits; when full it
  drops the oldest value and counts it. Dropping the `Monitor` unsubscribes.
  Define how each protocol reports overflow and how zero capacity is handled.
  Order registration and the initial reading atomically with concurrent stores.
  Distinguish latest-value watchers from ordered subscriptions. Keep wakeups and
  expensive drops outside critical sections.
  *Done when* tests cover a store racing registration, slow and fast consumers,
  publisher shutdown waking readers, and repeated subscribe/drop on a quiet PV
  without unbounded retention of weak references.
- [ ] **3.7 Redesign `Provider` around neutral types:**

  ```rust
  pub trait Provider: Clone + Send + Sync + 'static {
      fn provides(&self, name: &str) -> bool;
      fn read(&self, name: &str) -> Result<Snapshot, ProviderError>;  // value + metadata
      fn write(&self, name: &str, value: Value) -> Result<(), ProviderError>;
      fn access(&self, name: &str, client: &ClientIdentity) -> Access;
      fn monitor(&self, name: &str) -> Result<Monitor, ProviderError>;
      fn record_type(&self, name: &str) -> Option<String>;  // was DBR_CLASS_NAME
  }
  ```

  Preserve scalar versus array identity (including lengths zero and one), maximum
  length, enum choices versus numeric unsigned shorts, and metadata across writes.
  Decide how to expose this stable schema, for example `describe() -> PvDescriptor`,
  and how to distinguish alarm, value and property changes for protocol filters.
  Move padding into the neutral layer and measure copies for scalars and waveforms.

  Decide how an application acts on a client's write, both here and in the built-in provider:
  refuse it, tell it apart from the application's own stores, and say later that it has finished,
  such as when a motor stops moving. `write` above returns immediately, so cannot do the last of
  these. CA's `WRITE_NOTIFY` and PVA's put both wait for the answer, and other requests on the same
  circuit must carry on meanwhile. Settle this now, as changing it later breaks every provider.

  Type conversion moves into the CA server. `Default`, `MonitorMask`, `SubscriberId` and the
  trigger channel all go. This breaks existing `Provider` implementations, so note it in the
  release notes with a migration example. Move `IntercomProvider` to the core; `store()` must
  stay callable from code that is not async, and the metadata and alarm methods from 2A must not
  change.
  *Done when* one `store()` reaches monitors from two servers sharing a provider, and
  clearing a channel or losing a client leaves no subscription behind, as now.

Settle 3.7c along with 3.7, as it affects the same interface. (3.7a and 3.7b are now 2A.1 and 2A.2.)

- [ ] **3.7c Say what changed in each update**: any of value, alarm and property (metadata). This
  goes in `Update` and not in `Snapshot`, as it means nothing for a read. CA
  compares this with the subscriber's event mask, and PVA uses it to mark the changed fields
  (PVA plan 2.9 marks all of them). Applications can also ask for it, as a `Watcher<Update>` or a
  `Subscription<Update>`. `FromSnapshot` can get a `from_update` method for this, with a default that
  uses only the snapshot. A watcher skips values, so combine the changes since it last looked.
  An IOC sends the following, which we should match:

  | Change | Subscribers notified |
  |---|---|
  | Value, with the same alarm severity | Value |
  | Value, with a different alarm severity | Value and alarm |
  | Alarm severity only | Alarm |
  | Metadata only | Property |

  If a full queue drops an update (3.6), carry its changes over to the next one, so that none are
  missed.
  *Done when* subscribers for value, alarm and property each get only their own events.
- [ ] **3.7d Optional: alarms from limits.** Set the alarm from the limits in 2A.1, only for PVs
  that ask for it. Needs a severity for each limit, hysteresis, and a rule for combining this with
  an alarm from 2A.2 (normally, the most severe wins). Each `store()` works this alarm out again, so
  it clears itself, but never clears one from 2A.2.

  Add a setting for each PV, `latch_alarm(true)`, off by default, which keeps the worst severity
  since the alarm was last cleared. `clear_alarm()` drops the latched alarm and checks the current
  value again, so the alarm stays if the value is still out of range. It does not affect an alarm
  from 2A.2. Nothing else depends on this item, so it can wait until after step 5.
  *Done when* a value that goes out of range and back clears its alarm without latching, and keeps
  it with latching until `clear_alarm()`. While still out of range, `clear_alarm()` leaves the
  severity that the current value calls for, e.g. a latched major alarm can drop to minor.
- [ ] **3.7e Optional: PVs to reset latched alarms.** Let a client call `clear_alarm()` from 3.7d by
  writing to a PV. It acts like a button: writing 1 clears the alarm, then it returns to 0. Off by
  default, because any client that can write to it can clear the alarm. It only applies to latched
  alarms, as we cannot tell whether a fault reported through 2A.2 has gone.
  Decide when there is a real use for it between one for each PV, such as `alarm_reset(true)`
  creating `TEMP_RESET` in the same way as `rbv(true)`, and one shared by several PVs, such as
  `add_alarm_reset("DEVICE:RESET", ..)`. Sharing one suits operators better and needs fewer PVs.
  *Done when* writing to it over CA clears a latched alarm, and over PVA once 4.5 is done.
- [ ] **3.8 Extract the CA server circuit and search responder:**

  ```rust
  pub trait Circuit {
      fn receive(&mut self, bytes: &[u8], now: Instant, out: &mut Vec<u8>) -> Result<(), Close>;
      fn poll_updates(&mut self, cx: &mut Context<'_>, out: &mut Vec<u8>) -> Poll<()>;
      fn deadline(&self) -> Option<Instant>;
      fn timeout(&mut self, now: Instant, out: &mut Vec<u8>) -> Result<(), Close>;
  }
  ```

  Bound per-circuit input, output, channels and operations. Define how a driver
  resumes when output space returns. Poll monitors fairly alongside reads and
  deadlines. Replace reachable panics with controlled errors.
  *Done when* the desktop suite passes, a socket-free session interleaves monitor
  output with byte-at-a-time headers and payloads, and a slow reader cannot starve
  another client or exceed its budget.

## Step 4: PVA server

Follow PVA plan 1.8 to 2.14. Arrange both toolsets before starting. Bring up a minimal
driver alongside 4.3. Verify connection validation and one read-only NTScalar with both
implementations first, then PUT and MONITOR, then arrays, enums, field selection and
pipeline flow control. Keep only sanitized capture fixtures in Git.

- [ ] **4.1 Messages, framing and values** (1.8, 1.9, 1.11). In the core, encode and
  decode structured values against their fields, including bitsets and partial updates.
- [ ] **4.2 Normative types** (1.10), checked against the captures. Fill in `alarm`, `display`,
  `control` and `valueAlarm` from 2A.1 and 2A.2, and the enum choices in `NTEnum`.
- [ ] **4.3 Server circuit** (2.5 to 2.11), implementing `Circuit` from 3.8.
  A PUT can only write `value`, or `value.index` for an enum. Ignore any other fields sent with it,
  as some clients send back the whole structure. If it does not include `value`, return an error
  and change nothing. Alarms and metadata belong to the application (2A.1, 2A.2). An IOC has the
  same limits, but reports success for a write to a single PV that leaves out `value`.
  *Done when* tests cover a PUT of the value alone, the value with an alarm, an alarm alone, and an
  enum's index and choices, and none of them changes the alarm, metadata or choices.
- [ ] **4.4 tokio driver** (2.1 to 2.4, 2.12), sharing code with the CA one. Show PVA searches and
  beacons in `watch-broadcasts` too (1C.2).
- [ ] **4.5 Interop.** Run `pvget`, `pvput`, `pvmonitor`, `pvinfo` and `pvlist`, and the
  pvxs equivalents, against the example server.
  *Done when* both toolsets pass, one `store()` reaches `camonitor` and `pvmonitor`, and both
  show the same alarm severity, units and limits.

## Step 5: Embassy server

*This reaches the minimum goal for the RP2040: serving PVs.*

- [ ] **5.1 `epicars-embassy` server driver**, with CA and PVA on one network stack. A
  skeleton of this type-checks for both targets. Expose one `async fn` for the user's own task
  to await, because Embassy tasks cannot be generic. `embassy-net` 0.9.1 has no listener
  queue, so allow for a compile-time number of sockets, one per client.
- [ ] **5.2 When every socket is in use, do not answer searches**, so that clients do not
  connect only to be refused.
- [ ] **5.3 Beacons and time**: beacons to the subnet broadcast address, and a way for the
  application to set the clock, for example from SNTP.
- [ ] **5.4 RP2040 example**, outside the default workspace members.
  *Done when*, on a real board, `caget`, `camonitor`, `pvget` and `pvmonitor` work, it
  recovers from losing the network, and an overnight run with a client connecting and
  disconnecting shows no heap growth. **Needs hardware and someone to run it.**
- [ ] **5.5 Measure and reduce memory.** Compare flash, heap and stack use with 3.5a under churn and reconnects. Copying a basic PVA
  scalar takes 15 allocations (756 bytes on a 64-bit machine); start with borrowed names for
  the standard fields.

## Step 6: clients on the core

The CA client moves first, so that the PVA client is written once, in the final shape.

- [ ] **6.1 Extract the CA client circuit.** Its handlers hold tokio reply channels, so return
  events instead (`Reply { id, .. }`, `Update`, `StateChanged`) and let the driver deliver them.
- [ ] **6.2 Extract search and connection management**: search timing, backoff, known servers
  and resubscription, for either protocol. Include recognising from beacons that a server has
  appeared (1.11), but not the repeater, which only makes sense with an operating system.
- [ ] **6.3 Make `Watcher` and `Subscription` protocol-neutral**, holding a neutral value with
  its metadata. Let applications read the alarm, timestamp and metadata, which `Watcher` and
  `Subscription` discard today: `T` can be anything with `FromSnapshot`, as `Intercom::watch_as`
  already allows, so `client.watch::<Snapshot>` and `::<Meta>` work. Subscribe to alarm changes as
  well as values, and fetch the metadata on connecting, as CA value updates do not include it.
  Decide whether one item from CA is a scalar, as `client.watch::<Value>` now gives an array
  of one. Make `put` take a neutral value in place of `PutValue`, including from references (`&i32`, `&Vec<f64>`) as it does now, and
  keep the CA rule that text goes to a `Char` PV as bytes and to anything else as a string.
  *Done when* a watcher sees an alarm change without a new value, the desktop client
  runs on 6.1 to 6.3 and every step 1 test still passes.
- [ ] **6.4 PVA client**: search, connection validation, get, put, monitor and introspection,
  with the same `ConnectionState`.
  *Done when* it works against `softIocPVA`, a pvxs server and our own server, and the step 1
  connection tests pass over PVA.

## Step 7: Embassy client

- [ ] **7.1 Client driver** on 6.1 to 6.4. The loop type-checks for `thumbv6m`. The number of
  servers is fixed at compile time: at 2 KB each way, 8 connections use 32 KB of the RP2040's
  264 KB, before the heap and network stack. Enforce the message size limit from 3.5.
  Get CA beacons by listening on port 5065 directly: there are no other clients to
  share it with, so it does not need a repeater.
- [ ] **7.2 RP2040 example** that watches a PV and shows when it is disconnected.
  *Done when* it works on a real board, including across a server restart.

---

## Later

These are not needed by any step above, but should stay possible.

- **Structs as single structured PVs**, such as an `Intercom<Motor>` that PVA clients see as one PV.
  This is unlike 2B, which makes a PV for each field. It needs the PVA server (step 4), and a derive
  to convert the struct to and from a `Structure`. Decide what CA clients see, which could be nothing,
  or the `value` field if it has one.

## Changes to the PVA plan

| Original PVA plan item | Change | Step |
|---|---|---|
| Phase 3, `Provider` | Done **before** the server, not after | 3.7 |
| 0.3, timestamps | Not stored as `SystemTime` | 3.3 |
| 1.5, type registry | Incoming side gets a limit too | 3.4 |
| 1.9, framing | In the core, not built on `tokio-util` | 4.1 |
| 0.3, 1.10, metadata | Adds `valueAlarm`, and a way for applications to set metadata and alarms. The CA `GR` and `CTRL` fixes come first | 1A.5, 2A.1, 2A.2 |
| 1.10, normative types | Checked against captures; `pvget` needs the server | 4.2 |
| 2.8, PUT | Only writes `value`, and is refused without it | 4.3 |
| 2.9, all fields marked as changed | Only the ones that changed | 3.7c |
| 2.1, 2.6, server | On the core's `Circuit`, not a copy of the tokio loop | 4.3 |
| 2.6, two-channel pull model | Replaced by `Monitor`. The reason for it still holds: the server decides when to read | 3.6 |
| 3.5, richer provider trait | Not needed: `Provider` carries `Value` directly | 3.7 |
| "No new dependencies" | Holds for the desktop only | 3.2 |
| Client out of scope | Now in scope | 6.4 |

## Open questions

- Which RP2040 board and network interface (Wi-Fi or wired)? Needed by 3.5a.
- Where will the EPICS and pvxs tools run for interop tests? Needed before 4.1. For CA, the
  `pyepics` and `epicscorelibs` packages from PyPI provide `libca` and an IOC, and were used to find
  1A.5 to 1A.7. `p4p` should do the same for PVA, but failed to start on a machine without IPv6.

## Appendix: the `Monitor` prototype

Tested on the desktop: 50,000 synchronous sends reached two async readers in order with none
lost, a slow reader kept the newest values, and dropping a reader unsubscribed it. The same
code compiles for `thumbv6m`. `Arc`, `Weak` and `Lock` come from 3.2.

```rust
struct Queue<T> { items: VecDeque<Arc<T>>, cap: usize, missed: u64, closed: bool, waker: Option<Waker> }

pub struct Monitor<T>(Arc<Lock<Queue<T>>>);
pub struct Update<T> { pub value: Arc<T>, pub missed: u64 }

impl<T> Monitor<T> {
    pub fn poll_update(&mut self, cx: &mut Context<'_>) -> Poll<Option<Update<T>>> {
        self.0.with(|q| match q.items.pop_front() {
            Some(value) => Poll::Ready(Some(Update { value, missed: mem::take(&mut q.missed) })),
            None if q.closed => Poll::Ready(None),
            None => { q.waker = Some(cx.waker().clone()); Poll::Pending }
        })
    }
}

/// Held by the PV. Dropping it closes every monitor.
pub struct Publisher<T>(Vec<Weak<Lock<Queue<T>>>>);

impl<T> Publisher<T> {
    pub fn send(&mut self, value: T) {
        let value = Arc::new(value);
        self.0.retain(|weak| {
            let Some(queue) = weak.upgrade() else { return false };
            let (oldest, waker) = queue.with(|q| {
                let oldest = if q.items.len() == q.cap { q.missed += 1; q.items.pop_front() } else { None };
                q.items.push_back(value.clone());
                (oldest, q.waker.take())
            });
            // Outside the lock, which on a microcontroller disables interrupts
            drop(oldest);
            if let Some(waker) = waker { waker.wake() }
            true
        });
    }
}
```
