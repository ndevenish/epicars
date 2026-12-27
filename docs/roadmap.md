# Roadmap: connection state, embedded support, pvAccess

**Status:** in progress. Tick items here as they land, in the same commit.

Goals:

1. A `Watcher` user can tell whether the value they hold is live.
2. The crate runs on microcontrollers with Embassy. **The RP2040 (`thumbv6m-none-eabi`)
   must work.** Serving PVs is required; a client is wanted too.
3. pvAccess (PVA) works alongside Channel Access (CA), as a server and as a client.

The `claude_pva` branch has a detailed plan, `docs/pvaccess-implementation-plan.md`, called
"the PVA plan" here. It remains the reference for wire formats. **Where the two disagree,
this document wins**; the differences are listed in [Changes to the PVA plan](#changes-to-the-pva-plan).

Line numbers are for `main` at `0a1df1d`, before step 1, so search for the names instead.

## Where things stand

Steps 0 and 1 are done. **Step 2 is next**, and nothing in it has been started.

Not yet checked, for want of a suitable machine:

- **Linux.** Step 1 was only tested on macOS. CI runs on pushes to `main` and on pull requests.
- **Beacons over a real network, and launching the real `caRepeater`.** On a host with
  epics-base and no repeater running, run the `camonitor` example with `-v`, then restart an IOC.
  Expect `Launched caRepeater`, then `may have just appeared` when the IOC returns.
- **Any IOC.** Step 1 was only tested against our own server and scripted fakes.

The client example in `src/lib.rs` is also a doctest, which searches the real network. It fails
with `CouldNotFindIOC` where a firewall blocks incoming broadcasts, as on the development Mac.
It did so before step 1 too.

Known gaps in the client:

- If a server never answers a request to open a channel, but is otherwise responding, then a
  subscription to it stays `Connecting`.
- A dropped `Watcher` or `Subscription` for a PV that is never found carries on being searched for.
- Waiting for a write to complete has no time limit. This is deliberate, see 1.12.

For the release notes, as there is no changelog:

- `Client::new()` can take port 5065, or launch `caRepeater`. `ClientBuilder` can prevent this.
- Several `watch` or `subscribe` calls for a PV share one subscription on the server, and later
  ones start with the current value.
- `get` can fail with `GetError::TimedOut`, and `put` with `PutError::TimedOut`. These types are
  now exported, and an exhaustive `match` on them would need the new case.
- Messages over 64 KB now work, in both the client and the server.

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
| Three crates in one workspace: `epicars-core`, `epicars` (tokio, today's public API), `epicars-embassy` | Desktop users see no new dependencies or features |
| Connection state is a separate handle, not part of the watched value | `Watcher::changed()` keeps its meaning, and both can be awaited in one `select!` |
| Publish the new value first, then `Connected` | `Connected` then always means the value is fresh |
| Subscriptions use one `Monitor` type, written in the core | Replaces two tokio channels, `SubscriberId` and `cancel_monitor_value`, on every platform |
| The core logs through its own macros | `tracing-core` 0.1.37 needs compare-and-swap and `Arc`, which the RP2040 lacks, and has no option to substitute them |
| Atomics and `Arc` come from `portable-atomic` with `critical-section` on microcontrollers | Neither target has `AtomicU64`; `thumbv6m` has no `Arc`. **Never enable its single-core option: the RP2040 has two cores** |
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

## Step 2: merge the PVA work so far

- [ ] **2.1 Review and merge `claude_pva`.** Use the local branch: it has been rebased since it
  was last pushed, so differs from `origin/claude_pva`. It is based on `0a1df1d` and holds PVA plan
  items 0.1 to 1.7, with 129 library tests passing under `--features pva`. Rebase it over
  step 1; expect conflicts in `intercom.rs` and `server.rs`, not in `src/pva/`.
- [ ] **2.2 Correct its documents.** The PVA plan says nothing is implemented. Mark what is
  done and point to this file for ordering.
- [ ] **2.3 Test the `pva` feature in CI.**

## Step 3: the `no_std` core

Behaviour does not change on the desktop: the existing suite must pass throughout.

- [ ] **3.1 Create the workspace and `epicars-core`**, with these features: `std`, `ca`,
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
  incoming type registry, which today stores whatever a peer sends.
- [ ] **3.5 Move the CA codecs.** Replace `io::Write` with appending to a `Vec<u8>`, give
  `MessageError` its own I/O-free variants, and leave the async read and write helpers in the
  tokio crate. Add a configurable maximum message size.
- [ ] **3.6 Add `Monitor`** ([appendix](#appendix-the-monitor-prototype)): one bounded queue
  per subscriber, holding `Arc<Update>`. `send` is synchronous and never waits; when full it
  drops the oldest value and counts it. Dropping the `Monitor` unsubscribes.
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

  Type conversion moves into the CA server. `Default`, `MonitorMask`, `SubscriberId` and the
  trigger channel all go. This breaks existing `Provider` implementations, so note it in the
  release notes with a migration example. Move `IntercomProvider` to the core; `store()` must
  stay callable from code that is not async.
  *Done when* one `store()` reaches monitors from two servers sharing a provider, and
  clearing a channel or losing a client leaves no subscription behind. (`ClearChannel` never
  cancels them today.)
- [ ] **3.8 Extract the CA server circuit and search responder:**

  ```rust
  pub trait Circuit {
      fn receive(&mut self, bytes: &[u8], now: Instant, out: &mut Vec<u8>) -> Result<(), Close>;
      fn poll_updates(&mut self, cx: &mut Context<'_>, out: &mut Vec<u8>) -> Poll<()>;
      fn deadline(&self) -> Option<Instant>;
      fn timeout(&mut self, now: Instant, out: &mut Vec<u8>) -> Result<(), Close>;
  }
  ```

  `Circuit::handle_message` already returns `Vec<Message>`, so this is mostly removing
  tokio types. Replace the `unwrap()`s a remote client can reach, such as an unknown channel
  ID: on a microcontroller a panic takes down the whole device.
  *Done when* the tokio server runs on it with the existing suite unchanged, and a test
  drives a full session with no sockets, delivering its bytes one at a time.

## Step 4: PVA server

Follow PVA plan 1.8 to 2.14, with the changes listed below.

- [ ] **4.1 Messages and framing** (1.8, 1.9), as a plain framer in the core.
- [ ] **4.2 Normative types** (1.10), checked against the captures.
- [ ] **4.3 Server circuit** (2.5 to 2.11), implementing `Circuit` from 3.8.
- [ ] **4.4 tokio driver** (2.1 to 2.4, 2.12), sharing code with the CA one.
- [ ] **4.5 Interop.** Run `pvget`, `pvput`, `pvmonitor`, `pvinfo` and `pvlist`, and the
  pvxs equivalents, against the example server. **Neither toolset is on the `PATH` of the
  development machine, so arrange this before starting step 4.**
  *Done when* both toolsets pass, and one `store()` reaches `camonitor` and `pvmonitor`.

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
- [ ] **5.5 Measure and reduce memory.** Record flash, heap and stack use. Copying a basic PVA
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
  its metadata.
  *Done when* the desktop client runs on 6.1 to 6.3 and every step 1 test still passes.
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

| PVA plan item | Change | Step |
|---|---|---|
| Phase 3, `Provider` | Done **before** the server, not after | 3.7 |
| 0.3, timestamps | Not stored as `SystemTime` | 3.3 |
| 1.5, type registry | Incoming side gets a limit too | 3.4 |
| 1.9, framing | In the core, not built on `tokio-util` | 4.1 |
| 1.10, normative types | Checked against captures; `pvget` needs the server | 4.2 |
| 2.1, 2.6, server | On the core's `Circuit`, not a copy of the tokio loop | 4.3 |
| 2.6, two-channel pull model | Replaced by `Monitor`. The reason for it still holds: the server decides when to read | 3.6 |
| 3.5, richer provider trait | Not needed: `Provider` carries `Value` directly | 3.7 |
| "No new dependencies" | Holds for the desktop only | 3.2 |
| Client out of scope | Now in scope | 6.4 |

## Open questions

- Which RP2040 board and network interface (Wi-Fi or wired)? Needed by 5.4.
- Where will the EPICS and pvxs tools run for interop tests? Needed by 4.5.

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
