# Roadmap: connection state, embedded support, pvAccess

**Status:** in progress. Tick items here as they land, in the same commit.

Goals:

1. A `Watcher` user can tell whether the value they hold is live.
2. The crate runs on microcontrollers with Embassy. **The RP2040 (`thumbv6m-none-eabi`)
   must work.** Serving PVs is required; a client is wanted too.
3. pvAccess (PVA) works alongside Channel Access (CA), as a server and as a client.
4. PVs carry alarms, units, precision and limits, which both protocols serve and clients can read.

The `claude_pva` branch has a detailed plan, `docs/pvaccess-implementation-plan.md`, called
"the PVA plan" here. It remains the reference for wire formats. **Where the two disagree,
this document wins**; the differences are listed in [Changes to the PVA plan](#changes-to-the-pva-plan).

Line numbers are for `main` at `0a1df1d`, before step 1, so search for the names instead.

## Where things stand

Steps 0, 1, 1A and 1B are done. The [repository review](roadmap-review.md) reproduced four more CA
failures, and testing with the EPICS client library then found that metadata requests are broken
(1A.5 to 1A.7). **Step 1C is next:** release 0.2.0, before anything is reorganised. Merge
`claude_pva` in Step 2 once the regressions from 1A pass on both main and the proposed
integration. Then add metadata and alarms over CA in Step 2A, and a derive macro for whole devices
in Step 2B, before extracting the shared core in Step 3.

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
- `Watcher` and `Subscription` give only the value, not its alarm or timestamp.
- The server ignores the event mask, so every subscriber gets every update.

For the release notes, as there is no changelog until 1C.3:

- `Client::new()` can take port 5065, or launch `caRepeater`. `ClientBuilder` can prevent this.
- Several `watch` or `subscribe` calls for a PV share one subscription on the server, and later
  ones start with the current value.
- `get` can fail with `GetError::TimedOut`, and `put` with `PutError::TimedOut`. These types are
  now exported, and an exhaustive `match` on them would need the new case.
- The `messages` module is now private. Import `Access`, `ErrorCondition` and `MonitorMask` from
  `providers`. The first two no longer convert from `u32`.
- `BroadcastWatcher` shows the searches and beacons on the network.
- `ClientBuilder::search_port`, and the port given to `Client::new_with`, used to be ignored.
- `Provider::cancel_monitor_value` is now also called when a client closes a channel or disconnects,
  and when the server stops.
- Losing a client at the wrong moment no longer makes `ServerHandle::stop` and `join` panic.
- A request for a channel that does not exist now gets an error, instead of a panic.
- An error from `Provider::read_value` is now sent to the client, instead of disconnecting it.
- Messages over 64 KB now work, in both the client and the server.
- The client can read every `GR` and `CTRL` type, which used to panic. `DbrGraphics::Enum` now has
  the choices.

## Working rules

- One branch per step, from `main`. One commit per numbered item, with its tests.
- Write the failing test first for every bug in step 1.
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

## Step 0: housekeeping

- [x] **0.1 Ignore `tools/captures/` on `main`.** It is only ignored on `claude_pva`, and
  that branch's notes say the captures contain a username and hostname.
  *Done when* `git check-ignore tools/captures` succeeds on `main`.

## Step 1: client fixes and connection state

Branch `connection-state`. The bugs come first because each one makes the state wrong.

- [x] **1.1 Parse command 26 as `CreateChannelFailure`.** `messages.rs:465` and `:641` match
  21, which is `HOST_NAME`; the struct itself already uses 26.
  *Done when* the message round-trips through both parsers.

- [x] **1.2 One bad message must not end the circuit.** The client logs a decode error and
  carries on (`client.rs`, `circuit_lifecycle`), but `FramedRead` ends the stream after any
  error. Have `ClientMessage`'s decoder skip messages it does not know or cannot parse, since
  the framing is still good. Also remove its `.unwrap()` on `RawMessageDecoder`: broken
  framing should close the circuit, not panic.
  *Done when* a circuit still answers reads after receiving an unknown command.
  *Also fixed here:* messages over 64 KB were framed wrongly in both directions. Skipping bad
  messages would have turned that from a reconnect into silence.

- [x] **1.3 Survive a refused channel.** 1.1 exposes two panics:
  - `CreateChannelFailure` (`client.rs:713`) removes the channel but leaves its
    `channel_lookup` entry, so the next request for that PV unwraps `None`.
  - `subscribe_spawn` has an `.expect` for this case (`client.rs:331`).

  A refused `get`/`put` returns an error. A refused subscription goes back to searching,
  using the backoff from 1.4.
  *Done when* a server that refuses one PV and later accepts it: keeps serving other PVs on
  the same circuit throughout, sees no reconnects, and ends up with a working watcher.
  (Before the fix: about 580 connections in 0.5 s.)

- [x] **1.4 Recover from a failed connect, with backoff.** `CircuitOpenFailed`
  (`client.rs:1330`) leaves the `Pending` entry in `circuits` and the address in `known_ioc`,
  and moves subscriptions to `searching_for_pv` without starting a search. Clear both, and
  search again after a per-PV delay that doubles from 1 s to 30 s and resets on success.
  Use the same delay whenever a circuit closes before delivering a value.
  *Done when* a watcher recovers after its first search result pointed at a closed port, and
  a server that always refuses connections sees a bounded number of attempts.

- [x] **1.5 Always report a dead circuit.** `CircuitClosed` is sent at the end of
  `circuit_lifecycle`, so a panic there would leave subscribers `Connected` for ever. Send it
  from a drop guard. Also, a failed write logs "aborting" (`client.rs:477`) but does not
  break the loop; make it do so.
  *Done when* a test that kills the circuit task sees `CircuitClosed`.

- [x] **1.6 One server subscription per PV.** Every `watch`/`subscribe` call sends another
  `EventAdd` into the same shared channel, so two calls deliver each update twice. Send only
  the first. Four things to get right:
  - A late `Subscription` must still get the current value first, as it does now. Subscribe
    to the broadcast, *then* copy the latest value: this can repeat a value but not miss one.
  - A late `Watcher` must see that value as changed: call `mark_changed()`.
  - Only reuse a value while the subscription is live. After every receiver has gone, the
    stored value is stale. `watch::Sender::send` also stores nothing when it has no
    receivers, so use `send_replace`.
  - The circuit drops a subscription with no listeners without telling `ClientInternal`,
    which then resubscribes on every reconnect. Report it, and subscribe again if a new
    receiver appeared meanwhile.

  *Done when* two calls cause one `ServerEvent::Subscribe` and one copy of each update, and
  `test_monitor_drop_reconnect` passes unchanged.

- [x] **1.7 Add `ConnectionState`.**

  ```rust
  #[non_exhaustive]
  pub enum ConnectionState { Connecting, Connected, Unresponsive, Disconnected }

  impl<T> Watcher<T> {
      pub fn connection(&self) -> ConnectionWatcher; // current(), changed(), wait_for()
      pub fn is_connected(&self) -> bool;
  }
  ```

  Offer the same on `Subscription`. Wrap the tokio receiver rather than exposing it, and keep
  CA types out of the signatures, so PVA and Embassy can use the same API.

  | State | Set when |
  |---|---|
  | `Connecting` | No value has ever arrived |
  | `Connected` | An update arrives, after its value is published. Only notify on a real change |
  | `Disconnected` | The circuit closes, or the server ends the subscription (empty `EventAddResponse`, `ServerDisconnect`). `ServerDisconnect` is parsed but unhandled today; it must also trigger a new search |

  A `Watcher` from `Intercom::watch` is always `Connected`. The last value stays readable
  while disconnected. Dropping the `Client` still closes the channel, as now.
  *Done when* a test sees `Connecting`, `Connected`, `Disconnected`, `Connected` across a
  server restart, with the new value readable at the second `Connected`.

- [x] **1.8 Add `Unresponsive`.** A server that vanishes without closing TCP is only noticed
  after `EPICS_CA_CONN_TMO` (30 s). When an echo goes unanswered for 5 s, mark that circuit's
  subscriptions `Unresponsive`; any message returns them to `Connected`. Sending the echo is
  not itself a sign of trouble, as idle circuits do it routinely.
  *Done when* a proxy that stops forwarding produces `Unresponsive` then `Disconnected`, an
  idle healthy circuit produces neither, and a proxy that resumes returns to `Connected`.

- [x] **1.9 Document it.** Show the state in `examples/camonitor.rs`. Correct the
  `Client::subscribe` docs, which promise a `None` message on disconnect that is never sent.
- [x] **1.10 Remove the other ways to get stuck.** Found by checking after the rest was done:
  - Searches were sent as one packet, and failing to send it ended all searching for good.
    Losing a server with a few hundred PVs was enough. Split them up, and survive errors.
  - The addresses to search were only looked up at startup. Refresh them.
  - Text that is not UTF-8, or an array of enums, panicked and closed the circuit every time.
  - `CA_PROTO_ERROR` was ignored, and so were requests on a channel that the server closed.
    Both left the caller waiting.
- [x] **1.11 Reconnect as soon as a server returns.** A beacon from a new server, or with an ID
  out of sequence, repeats all unanswered searches and ends any delay before subscribing again.
  This is at most once a second, and slightly spread out between clients. It needs a CA repeater
  on the same host, see below. Without beacons, it can still take about 16 seconds.
- [x] **1.12 Time limit for requests.** Reads, and opening a channel to write, fail with
  `TimedOut` after the connection timeout. Waiting for a write to complete has no limit, as it can
  legitimately take minutes, e.g. to move a motor.

### CA repeater

Beacons arrive on UDP port 5065, which only one program on a host can own. That is the repeater,
and it passes them on to every client there. Before these, we only registered with one that
already existed, so on a host without epics-base we got no beacons, and 1.11 did nothing.

- [x] **1.13 Write a repeater.** Bind port 5065 exclusively, as sharing it breaks other clients
  (PR #5). Confirm registrations, which must come from this host, and pass on every beacon to
  every registered client. Fill in the server's address if the beacon leaves it out, because
  forwarding hides who sent it. Forget clients that have gone: the usual check is whether their
  port can be bound, which means that they have. (The protocol document has this backwards.)
  Failing to send to one client must not affect the others.
- [x] **1.14 Make sure that there is a repeater.** At startup, and again at each registration, so
  that a repeater which goes away is replaced:
  1. If port 5065 is in use, register with whatever has it. Warn if it never confirms.
  2. Otherwise look for `caRepeater` on the `PATH`, start it detached from us, and register. As
     it outlives us, C clients keep getting beacons after we exit. They are the ones that would
     not notice a repeater going away, and are mostly on hosts that have this installed.
  3. If there is none, or it does not confirm within a few seconds, become the repeater, for as
     long as the client is running. Other epicars clients will take over when it stops.

  If two clients do this at once, whichever fails to bind the port registers with the other.
- [x] **1.15 Let the application choose**, when building the client:
  - *Automatic*, the default: all of 1.14.
  - *No launching*: never start another program, but still become the repeater if needed.
  - *Register only*: what we do now, for where the repeater is managed separately.

  There is no mode for listening without forwarding. A container with its own network does not
  need one, as the client finds the port free and becomes the repeater, and this still works if
  another client starts later. A container that shares the host's network must not do it.
- [x] **1.16 Standalone repeater program**, a thin wrapper around 1.13, for hosts that should
  always have one but do not have epics-base.

*Done when* beacons reach two epicars clients on a host with no `caRepeater`, and still reach the
second after the first one stops; and, with epics-base, `caRepeater` gets started, outlives the
client, and works for both kinds of client. **The second part needs a machine with epics-base**,
and has not been done: `tests/repeater_tests.rs` launches a stand-in for `caRepeater` instead.
Use a different port in tests, so that they do not disturb a real repeater.

## Step 1A: CA correctness

Keep [the four reproductions](roadmap-review.md#appendix-regression-patch) as regression
tests for 1A.1 to 1A.4. Items 1A.5 to 1A.7 were found later, and need failing tests first.
A failing test establishes the bug. Tick each item only after the fix passes.

- [x] **1A.1 Deliver updates across PVs under load.** Keep `store()` synchronous. A full
  circuit queue of notifications for A must still let the server discover pending work for B.
  *Done when* a burst filling the queue for A followed by one store to B delivers B's
  new value without any further stores. Check the direct read and connection state too.
- [x] **1A.2 Deliver prefixed updates.** Do not depend on the name in the notification, as
  the provider's own name has no prefix. *Done when* subscribing to `PRE:A` for a provider exposing
  `A` under `PRE:` returns both the initial value and the next update.
- [x] **1A.3 Keep local watchers current.** Retain the latest store even with no receivers.
  *Done when* a first watcher and one created after all others dropped both agree with
  `load()` immediately and report connected.
- [x] **1A.4 Retain partially read frames.** Keep framing state across monitor wakeups.
  *Done when* an Echo split across a monitor update still gets its reply on that circuit.
  Preserve the existing whole-frame test. Extend coverage to payload splits in 3.8.
- [x] **1A.5 Fix the `GR` and `CTRL` layout for floats and doubles.** Two bytes of padding are
  missing between the precision and the units. `GR_FLOAT` has them before the value instead.
  `libca` reads every limit as `nan`, and a value of 2.5 as 0.0.
  *Done when* tests check the bytes of every numeric `GR` and `CTRL` type against the layouts
  in `db_access.h`, and `libca` reads back the right value and limits.
- [x] **1A.6 Send the upper control limit before the lower.** They are swapped for every type.
  *Done when* the tests for 1A.5 use different upper and lower limits, and pass.
- [x] **1A.7 Do not panic on `GR` and `CTRL` requests for strings and enums.** They reach a
  `todo!()`: requesting `CTRL_STRING` from a string array PV drops that client's connection. For
  strings, both have the same layout as `STS_STRING`. For enums, send the list of choices, which
  is empty until 2A.1. The client has a `todo!()` for parsing every `GR` and `CTRL` type; parse them.
  *Done when* every combination of type and category round-trips through `Dbr`, and the circuit
  still answers after each request.

## Step 1B: external CA verification

These checks need epics-base and a real network. Record tool versions and results before
release. The scripted peers and repeater stand-in remain useful automated tests.

- [x] **1B.1 IOC recovery.** Watch a real IOC, restart it with a different value and
  confirm disconnect, rediscovery and a fresh value at the next `Connected`.
- [x] **1B.2 Repeater lifetime and beacons.** On an isolated host with no repeater,
  run the `camonitor` example with `-v`. Expect `Launched caRepeater` and, on IOC restart,
  `may have just appeared`. Verify beacons reach both Rust and C clients and the external
  repeater keeps working after the launching client exits.

Results, 31 December 2026, at `3c736ef`: epics-base R7.0.11 (`softIoc`, `caRepeater`,
`camonitor`, `casw`), rustc 1.100.1, Ubuntu 24.04 on aarch64. The IOC and the clients were in
separate containers on a private Docker network, so search and beacons crossed a real network
interface, but not physical hardware.

- **1B.1:** the IOC was stopped with `SIGTERM` and `SIGKILL`, down for 60 to 90 seconds, and
  restarted with a different value. An integer PV went to `Disconnected`, and was `Connected`
  about 0.6 seconds after the restart, with the new value readable. After unplugging the IOC
  from the network it went to `Unresponsive`, then `Disconnected` 10 seconds later, and recovered
  in the same way.
- **1B.2:** the first client logged `Launched caRepeater`, and each restart gave
  `may have just appeared`. Beacons reached Rust clients and `casw`. The same `caRepeater`
  carried on after the launching client was stopped with `SIGINT` to its process group.
- **Found, and since fixed:** reading an ordinary string record as `String` failed with
  `NoConvert`, as only `Char` arrays converted to `String` (#24). Writing text to one reported
  success but stored the number of its first byte, as text was always sent as `Char` (#25).

## Step 1C: release 0.2.0

A release of the client and repeater, which are not in 0.1.2, before `claude_pva` changes the
provider interface and step 3 reorganises the crate. `Cargo.toml` already says 0.2.0. Needs 1A and
1B first.

- [ ] **1C.1 Go through the documentation, now that there is a client.** It was mostly written when
  this was only a server. The first part is done: the README and crate examples, `Client`,
  `ClientBuilder`, an example `Provider`, and what each example program is for. The other public
  items and `missing_docs` remain. Before that:
  - The server example in `src/lib.rs` never starts the server, because it lacks an `.await`.
  - The README server example does not compile: `store()` takes a value, not a reference.
  - The README has no client example, and its introduction only describes a server.
  - `Client` itself has no documentation. Explain when to use `get`, `subscribe` or `watch`, how
    reconnecting works, what happens to the last value while disconnected, and the time limits.
  - 389 public items have no documentation, including 33 in `src/client/` and 21 in `intercom.rs`.
    Those come first, with the server. 210 are in `messages`, which 1C.2 makes private.
  - None of the examples that we are keeping (1C.2) say what they are for.
  - There is no example of writing a `Provider`.
  - Some names are out of date, such as the `epics_cars` link for the CI badge.

  Say what does not work yet, including that alarms and metadata cannot be set until 2A.
  *Done when* `cargo test` also compiles the README examples, `cargo doc` has no warnings, and
  every public item in the client, server and providers is documented. Turn on `missing_docs` for
  those modules, so that it stays that way.
- [x] **1C.2 Make `messages` private.** It is the raw CA protocol, which users should not need or
  depend on.
  - Three of its types are needed to write a `Provider`: `Access`, `ErrorCondition` and
    `MonitorMask`. Export them from `providers`, until 3.7 replaces them.
  - Remove the `linear-caget` example, which builds raw messages to do what `caget` does. Examples
    should show the `Client` and server, so that they can work for PVA as well as CA.
  - Keep `watch-broadcasts`, which is useful for finding network problems. It only needs to know who
    searched for which names, and which servers sent beacons. Offer that as a small public type, such
    as `BroadcastWatcher` returning `Search` and `Beacon` events, with nothing specific to CA. PVA has
    the same two, so 4.4 can add them.
    - It must work with a CA repeater. Today it opens port 5065 as shared, so it stops with an error
      if a repeater is running, and otherwise breaks other clients (1.13). Register with the repeater
      for beacons, with the same `RepeaterMode` choices as the `Client`.
    - A repeater only passes on beacons, so searches still need port 5064. Share that with any server
      on the same host, and check that the server still gets every search.
    - Fix the example using a whole CPU core while waiting, and panicking on a bad beacon.
  - Move `connection_tests.rs` and `unresponsive_tests.rs` into `src/`, as they use raw messages to
    imitate servers. `repeater_tests.rs` must stay in `tests/`, as it runs the repeater program, so
    write out the bytes of the few messages that it needs.
  - Export the errors that users can receive but not name: `SubscriberRecvError`,
    `SubscriberTryRecvError` and `CouldNotFindError`.

  Best done in 0.2.0, which already breaks existing code, but do not hold up the release for it. Both
  examples and the public module can stay for 0.2.0 if needed, but deal with them before step 3. In that case,
  say in the changelog that `messages` will become private. Export the types and errors either way.
  *Done when* the module is private, all of the existing tests still run and pass,
  `watch-broadcasts` shows searches and beacons whether `caRepeater`, our repeater or neither was
  already running, without stopping other clients from getting beacons, and the
  `Provider` example in the documentation only uses exported types.
- [ ] **1C.3 Add a changelog**, starting from the notes in
  [Where things stand](#where-things-stand). Cover everything since 0.1.2, with what has to change in
  existing code, such as imports from `messages`. From then on, add to it with each change instead of to this document.
- [ ] **1C.4 Tag `0.2.0`** on `main`, without a `v`, like the earlier tags. First check that CI passes,
  look at the open Dependabot alerts, and run `cargo publish --dry-run`. Publishing to crates.io
  cannot be undone, so that is a separate decision.
  *Done when* the tag is on a commit of `main` where CI passes. Start step 2 after this.

## Step 2: merge the PVA work so far

- [ ] **2.1 Integrate after tagging 0.2.0 (1C.4).** The [trial merge](roadmap-review.md#integration-findings)
  compared `78c0d1c` and `dd94601` from `0a1df1d`. Local and remote-tracking PVA refs
  matched then. Check the current tips before integrating. Preserve the client builder,
  repeater and CA feature gates in `src/lib.rs` and `src/utils.rs`. Recheck the automatic
  merges in the provider and server against 1A. The branch refuses to convert neutral metadata
  to `GR` and `CTRL`, because they were stubs; connect it to the types fixed in 1A.5 to 1A.7.
  Adapt `Refuser::monitor_value` in `tests/connection_tests.rs` to `(Value, Meta)`
  and gate the repeater binary on `ca`.
- [ ] **2.2 Reconcile documentation.** Verify the PVA plan and contributor guidance
  agree with this roadmap after integration. Document the monitor payload change for
  external providers and coordinate its release with the 3.7 migration if possible.
- [ ] **2.3 Extend CI before merging to main.** Keep the default suite, add tests and
  Clippy with `--features pva`, and check `cargo check --no-default-features`. PVA still
  implies CA. Add independent CA and PVA builds when 3.7 removes that dependency.
  *Done when* the combined tree passes these checks, including all the 1A tests in
  both test configurations. Merge that tree before starting 2A.
- [ ] **2.4 Keep `pva` private**, as part of the same merge. It is public on the branch, but like
  `messages` (1C.2) it is the raw protocol, which users should not depend on. `value` stays public.
  Nothing uses the module until step 4, so allow dead code and unused imports in it until then. Six
  documentation examples import from it, so turn those into unit tests. Clippy also checks the names
  of private methods more strictly, and objects to two that start with `from_`.
  *Done when* the module is private, and 2.3 still passes with none of those examples lost.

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
  Fill in CA's `GR` and `CTRL` types from `Meta`, for both reads and monitors.

  Make enums usable, as the choices are of little use without this. `PVBuilder` cannot create an
  enum PV at all yet.
  - Reading one as a string gives the name of the current choice, as an IOC does. Now it is an error.
  - Accept writes of a choice's name, or of its number, either as a number or as text. Refuse
    anything else. Now `convert_to` refuses every number, and `parse_into` reaches a `todo!()`.
  - Both need the choices, which `DbrValue` does not have, so convert where `Meta` is available.
  - Let an application use its own Rust enum as the type of a PV, with the choices coming from a
    trait that it implements, which 2B.4 can derive. `build_pv` must not need `Default` for this, as
    it does now without using it.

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
  things in CA and PVA, so store the cause in a neutral form and convert it for each. Only PVA can
  carry the message. An automatic `_RBV` PV has the same alarm.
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
  nothing can refuse a write. Devices will want both, but this belongs in `Intercom`, so that it also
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
  per subscriber, holding `Arc<Update>`. `send` is synchronous and never waits; when full it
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
      fn read(&self, name: &str) -> Result<Reading, ProviderError>;   // value + metadata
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

  Type conversion moves into the CA server. `Default`, `MonitorMask`, `SubscriberId` and the
  trigger channel all go. This breaks existing `Provider` implementations, so note it in the
  release notes with a migration example. Move `IntercomProvider` to the core; `store()` must
  stay callable from code that is not async, and the metadata and alarm methods from 2A must not
  change.
  *Done when* one `store()` reaches monitors from two servers sharing a provider, and
  clearing a channel or losing a client leaves no subscription behind, as now.

Settle 3.7c along with 3.7, as it affects the same interface. (3.7a and 3.7b are now 2A.1 and 2A.2.)

- [ ] **3.7c Say what changed in each update**: any of value, alarm and property (metadata). CA
  compares this with the subscriber's event mask, and PVA uses it to mark the changed fields
  (PVA plan 2.9 marks all of them). An IOC sends the following, which we should match:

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
  `Subscription` discard today. Subscribe to alarm changes as well as values, and fetch the
  metadata on connecting, as CA value updates do not include it. Make `put` take a neutral value
  in place of `PutValue`, including from references (`&i32`, `&Vec<f64>`) as it does now, and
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
