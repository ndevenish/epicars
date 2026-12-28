# EPICArs repository and roadmap review

28 December 2026 · [Roadmap](roadmap.md) · [PVA feasibility study](https://github.com/ndevenish/epicars/blob/dd946010906abaf37dc1fec80d8d79d6f4bf45d8/docs/pvaccess-feasibility.md) · [PVA implementation plan](https://github.com/ndevenish/epicars/blob/dd946010906abaf37dc1fec80d8d79d6f4bf45d8/docs/pvaccess-implementation-plan.md)

**Proceed with the roadmap, with a short Channel Access (CA) correctness pass before merging
`claude_pva`.** Four new regression tests failed on `main`. In one, a subscription still
reported `Connected` while a direct read returned a newer value that never reached the
subscriber. This affects the first roadmap goal, knowing whether a watched value is current.

Keep the pvAccess (PVA) branch. Its value model and wire codecs provide a useful foundation.
The largest remaining design decisions concern monitor delivery, stable PV schemas, and
memory limits in the shared protocol core. Settle those before building a second server.

This document records a point-in-time review. The [roadmap](roadmap.md) remains the
implementation plan. Source links below refer to the revisions reviewed.

## 1. Repository state and verification

| | [`main`](https://github.com/ndevenish/epicars/tree/78c0d1caa286e158a69717710f9a2f19e9d65a7c) | [`claude_pva`](https://github.com/ndevenish/epicars/tree/dd946010906abaf37dc1fec80d8d79d6f4bf45d8) |
|---|---|---|
| HEAD | `78c0d1c` | `dd94601` |
| Commits since common ancestor | 16 | 22 |
| CA client and server | Yes | Earlier implementation |
| Connection state and recovery | Yes | Predates Step 1 |
| CA repeater | Yes | No |
| Neutral value model | No | Yes |
| PVA wire primitives | No | Yes |
| PVA server or client | No | No |
| Embedded support in the repository | No | No |

The common ancestor is `0a1df1d`. Both local branches matched their local remote-tracking
refs at review time. Step 2.1's warning about a difference between the local and remote-tracking
PVA branches was out of date. The review did not fetch the remote.

Tests ran against the checkout and temporary copies, with locked dependencies, offline
Cargo and local socket access. The trial merge combined the two trees in a temporary
directory. Neither branch was rebased or merged in Git.

| Check | Result |
|---|---|
| `main` · `cargo test` | 59 passed, including doctests |
| `claude_pva` · `cargo test --features pva --lib` | 129 passed |
| Trial merge · `cargo test --features pva` after integration fixes | 174 passed, including doctests |
| Trial merge · `cargo fmt --check` and `cargo clippy --features pva -- -D warnings` | Passed |
| Trial merge · `cargo check --no-default-features` | Failed on the repeater binary |
| Additional regression tests against `main` | Four failures, detailed below |

The passing counts cover the existing suites. The [regression patch](#appendix-regression-patch)
was tested separately. The existing tests cover local servers, scripted peers and proxies.
EPICS and pvxs tools were unavailable on the review machine's `PATH`. Live IOC interoperability,
a real external `caRepeater`, and RP2040 hardware behaviour remain unverified here.

## 2. Channel Access

The separation between messages, DBR representation, provider, server and client is easy
to follow. The recent work preserves the meaning of value updates by giving connection
state its own handle. It publishes the value before announcing `Connected`, retains the last
reading through disconnection, and shares a server subscription across local subscribers.
Configurable repeater behaviour and failure tests with scripted peers are also worth preserving.

### Four confirmed failures on main

#### 2.1 A busy PV can prevent another PV's update from arriving

[Provider notification path](https://github.com/ndevenish/epicars/blob/78c0d1caa286e158a69717710f9a2f19e9d65a7c/src/providers/intercom.rs#L192-L207) ·
[Circuit queue](https://github.com/ndevenish/epicars/blob/78c0d1caa286e158a69717710f9a2f19e9d65a7c/src/server.rs#L491) ·
[Server update handling](https://github.com/ndevenish/epicars/blob/78c0d1caa286e158a69717710f9a2f19e9d65a7c/src/server.rs#L596-L625)

Each circuit shares a queue of 32 PV-name notifications. A full queue leaves the new
value in the PV's broadcast buffer. The server drains only those buffers whose names
it receives. A pending notification for A cannot wake the receiver for B.

1. Subscribe to A and B on one circuit and consume both initial readings.
2. Store 32 updates to A without yielding, then store one update to B.
3. Read B directly and check the subscription's connection state.
4. Wait for B's subscription update.

The read returned the new value and the subscription reported `Connected`. The update
timed out. Without another notification for B, its newest value can remain unseen indefinitely.

The [branch's full-queue test](https://github.com/ndevenish/epicars/blob/dd946010906abaf37dc1fec80d8d79d6f4bf45d8/src/providers/intercom.rs#L717-L750) drains one PV's
receiver directly. It proves the values were buffered, but cannot establish that a circuit
will wake up to consume them. Correct the corresponding assumption in PVA plan 0.4.

**Recommendation.** Preserve synchronous `store()`. Track pending subscriptions independently
of wakeups, or drain all pending receivers when notifications coalesce. Step 3.6's queue per
subscriber is a good longer-term solution. Keep the two-PV regression test through that change.

#### 2.2 Prefixed PVs receive the initial reading and miss later updates

[Name normalization](https://github.com/ndevenish/epicars/blob/78c0d1caa286e158a69717710f9a2f19e9d65a7c/src/providers/intercom.rs#L454-L462) ·
[Trigger generation](https://github.com/ndevenish/epicars/blob/78c0d1caa286e158a69717710f9a2f19e9d65a7c/src/providers/intercom.rs#L196-L204) ·
[Channel matching](https://github.com/ndevenish/epicars/blob/78c0d1caa286e158a69717710f9a2f19e9d65a7c/src/server.rs#L596-L604)

Set `provider.prefix` to `PRE:`, register `A`, subscribe to `PRE:A`, and store a new value.
The initial read succeeded. The next update timed out.

The provider queues its internal name `A`. The server compares it with the channel's
external name `PRE:A`. Preserve the subscribed name for each trigger, or route updates
directly by subscription identity. Verify updates and cancellation with and without a prefix.

#### 2.3 A newly created local watcher can start with a stale value

[Local store](https://github.com/ndevenish/epicars/blob/78c0d1caa286e158a69717710f9a2f19e9d65a7c/src/providers/intercom.rs#L192-L196) ·
[Local watch](https://github.com/ndevenish/epicars/blob/78c0d1caa286e158a69717710f9a2f19e9d65a7c/src/providers/intercom.rs#L278-L282) ·
[Network publication](https://github.com/ndevenish/epicars/blob/78c0d1caa286e158a69717710f9a2f19e9d65a7c/src/client/subscription.rs#L64-L75)

```rust
let mut provider = IntercomProvider::new();
let pv = provider.add_pv("A", 0i32).unwrap();
pv.store(1);
let watcher = pv.watch();
assert!(watcher.is_connected());
assert_eq!(watcher.borrow().unwrap(), 1); // Observed 0
```

The local provider uses `watch::Sender::send`, which discards an update when there are
no receivers. The initial value remains cached. Use `send_replace` as the network client
already does. The [PVA branch](https://github.com/ndevenish/epicars/blob/dd946010906abaf37dc1fec80d8d79d6f4bf45d8/src/providers/intercom.rs#L248-L252) retains the same
local publication pattern. Cover both the first watcher and a watcher created after all
previous receivers have been dropped.

#### 2.4 A monitor update can interrupt an incoming CA frame

[Server selection loop](https://github.com/ndevenish/epicars/blob/78c0d1caa286e158a69717710f9a2f19e9d65a7c/src/server.rs#L509-L530) ·
[Raw message reader](https://github.com/ndevenish/epicars/blob/78c0d1caa286e158a69717710f9a2f19e9d65a7c/src/messages.rs#L111-L131)

Split a 16-byte Echo header into two writes of eight bytes. Send the first half, allow
the server to begin reading, publish a PV update, receive the monitor responses, then
send the second half. The monitor responses arrived. The Echo response timed out.

The server selects between a monitor notification and a complete message read. If the
notification wins, the read future can be dropped after `read_exact` has consumed part of
the stream. Its local buffer disappears. The next read starts in the middle of a frame.

Retain the input buffer and decoder across event-loop iterations. Test both header and
payload splits with intervening monitor activity. The Step 3.8 byte-at-a-time test should
also interleave output with partial input.

### Other CA issues

These findings are from code inspection or the roadmap's known gaps. They were not
independently reproduced as part of the four tests above.

| Priority | Finding | Suggested action |
|---|---|---|
| High | [ClearChannel](https://github.com/ndevenish/epicars/blob/78c0d1caa286e158a69717710f9a2f19e9d65a7c/src/server.rs#L751-L758) removes the channel without cancelling its provider subscriptions | Verify cleanup on cancellation, channel clear and circuit loss |
| High | [Client and server framing](https://github.com/ndevenish/epicars/blob/78c0d1caa286e158a69717710f9a2f19e9d65a7c/src/messages.rs#L80-L122) allocate from declared message lengths | Check configurable limits and length arithmetic before allocation |
| High before embedded deployment | Server handlers and DBR conversions contain reachable `unwrap()` and `todo!()` paths | Return controlled errors and test failure paths |
| High before release | Step 1 has limited external interoperability evidence | Exercise IOC restarts, real beacons and external repeater lifetime |
| Medium | An unanswered channel open can leave a subscription `Connecting` indefinitely | Define a channel-open timeout and retry policy |
| Medium | Dropped subscriptions for undiscovered PVs can leave searches running | Stop searching when the last interested handle disappears |
| Medium | ENUM, graphics and control representations remain incomplete | Coordinate metadata work with the neutral model |

The unrestricted wait for write completion is deliberate in Step 1.12. Preserve the
distinction between opening a channel and waiting for a long-running operation to finish.

The [README server example](https://github.com/ndevenish/epicars/blob/78c0d1caa286e158a69717710f9a2f19e9d65a7c/README.md#L42-L59) passes a reference to `store()`.
The current method takes ownership. Use `value.store(value.load() + 1)` and check the
example as part of documentation testing.

## 3. Review of claude_pva

The branch adds approximately 12,000 lines across 28 files, including protocol references,
planning documents and tests. The implementation covers the neutral model and PVA wire
primitives through plan item 1.7. The subscriber ID fix in 0.6 was already on the common base.

| Component | Assessment |
|---|---|
| [Value and Field](https://github.com/ndevenish/epicars/blob/dd946010906abaf37dc1fec80d8d79d6f4bf45d8/src/value/mod.rs) | Useful separation of data from introspection |
| [CA conversions](https://github.com/ndevenish/epicars/blob/dd946010906abaf37dc1fec80d8d79d6f4bf45d8/src/value/ca.rs) | Substantial test coverage, with type-identity questions below |
| [Metadata and timestamps](https://github.com/ndevenish/epicars/blob/dd946010906abaf37dc1fec80d8d79d6f4bf45d8/src/value/meta.rs) | Good starting point for epoch conversion and unset clocks |
| [Provider storage](https://github.com/ndevenish/epicars/blob/dd946010906abaf37dc1fec80d8d79d6f4bf45d8/src/providers/intercom.rs) | Useful intermediate step, still depends on DBR conversions |
| [Byte-order-aware I/O](https://github.com/ndevenish/epicars/blob/dd946010906abaf37dc1fec80d8d79d6f4bf45d8/src/pva/io.rs) and [headers](https://github.com/ndevenish/epicars/blob/dd946010906abaf37dc1fec80d8d79d6f4bf45d8/src/pva/header.rs) | Implemented |
| [Size, String, BitSet and Status](https://github.com/ndevenish/epicars/blob/dd946010906abaf37dc1fec80d8d79d6f4bf45d8/src/pva/encoding.rs) | Implemented |
| [Introspection](https://github.com/ndevenish/epicars/blob/dd946010906abaf37dc1fec80d8d79d6f4bf45d8/src/pva/introspection.rs) | Implemented with documented limitations |
| [Type registry](https://github.com/ndevenish/epicars/blob/dd946010906abaf37dc1fec80d8d79d6f4bf45d8/src/pva/registry.rs) | Implemented, incoming limits outstanding |
| [Segmentation](https://github.com/ndevenish/epicars/blob/dd946010906abaf37dc1fec80d8d79d6f4bf45d8/src/pva/segments.rs) and [control messages](https://github.com/ndevenish/epicars/blob/dd946010906abaf37dc1fec80d8d79d6f4bf45d8/src/pva/control.rs) | Implemented |
| Application messages, framing and normative types | Outstanding |
| Discovery, server operations and client | Outstanding |

The separation of values from introspection, runtime byte order, and fixtures derived from
pvAccessCPP and pvxs captures are particularly valuable. Raw captures were present locally
under the ignored `tools/captures/` directory. Keep them private because they can contain
usernames and hostnames. Commit only sanitized fixtures.

### Integration findings

The trial merge found textual conflicts in `src/lib.rs` and `src/utils.rs`. Both involved
reconciling CA feature gates with the new client builder and repeater APIs. Git combined
`intercom.rs` and `server.rs` automatically. A commit-by-commit rebase may encounter
different intermediate conflicts.

Two additional integration issues need explicit work.

1. **Provider compatibility.** [The branch's monitor_value](https://github.com/ndevenish/epicars/blob/dd946010906abaf37dc1fec80d8d79d6f4bf45d8/src/providers/mod.rs#L92-L105)
   changes from `broadcast::Receiver<Dbr>` to `broadcast::Receiver<(Value, Meta)>`.
   The [Refuser test provider](https://github.com/ndevenish/epicars/blob/78c0d1caa286e158a69717710f9a2f19e9d65a7c/tests/connection_tests.rs#L295-L308) failed to compile
   with E0053 until its signature was updated. The full merged suite then passed.
   Document this change for downstream providers. Consider coordinating its release
   with the larger Step 3.7 migration to avoid making users migrate twice.
2. **Feature gating.** The new [repeater binary](https://github.com/ndevenish/epicars/blob/78c0d1caa286e158a69717710f9a2f19e9d65a7c/src/bin/epicars-repeater.rs#L7)
   imports a CA-only export. Disabling default features failed with E0432 in the trial
   merge. Add a binary target with `required-features = ["ca"]`, as the branch does for
   CA examples. The [branch manifest](https://github.com/ndevenish/epicars/blob/dd946010906abaf37dc1fec80d8d79d6f4bf45d8/Cargo.toml#L9-L15) currently enables CA
   whenever PVA is selected. True PVA-only testing must wait for provider decoupling.

Update the feasibility study, implementation plan, module documentation and contributor
guidance to distinguish completed work from future work. Point to the main roadmap for
ordering and scope, including embedded support and clients. Keep the detailed PVA plan
as a reference for wire formats.

### Neutral model decisions

**Scalar and array identity.** The [CA adapter](https://github.com/ndevenish/epicars/blob/dd946010906abaf37dc1fec80d8d79d6f4bf45d8/src/value/ca.rs#L10-L29) maps almost
every DBR value to a scalar array, including ordinary scalar PVs. A one-element waveform
and a scalar need distinct PVA schemas. Preserve the declared shape at registration and
test arrays as their length changes through zero, one and several elements.

**Enum identity.** A scalar `u16` currently represents a CA enum index. Preserve the
distinction between a numeric unsigned short and an enum with named choices. Test both
the CA projection and the PVA normative type.

**Conversion cost.** [load_neutral](https://github.com/ndevenish/epicars/blob/dd946010906abaf37dc1fec80d8d79d6f4bf45d8/src/providers/intercom.rs#L166-L192) converts
stored values through DBR for padding, then converts back. Local watchers also receive
a separate CA projection. Move padding into the neutral layer and measure copies and
allocations for scalars and waveforms before relying on embedded resource estimates.

## 4. Roadmap and architecture

The main roadmap improves on the original PVA sequencing. Extracting the provider and
I/O-independent protocol logic first lets both servers share the same monitor lifecycle
and gives desktop tests direct coverage of code intended for the RP2040.

```text
                     Application
                          │
             ┌────────────┴────────────┐
             │                         │
          epicars              epicars-embassy
       Tokio drivers           Embassy drivers
             │                         │
             └────────────┬────────────┘
                          │
                    epicars-core
                    no_std + alloc
                          │
          ┌───────────────┼───────────────┐
          │               │               │
      CA protocol    Shared values    PVA protocol
                     and providers
```

| Roadmap step | Assessment |
|---|---|
| 0 · Housekeeping | Complete |
| 1 · Connection state | Substantial progress. Reopen for correctness and external verification |
| 2 · Merge PVA | Ready with the integration work above |
| 3 · Shared core | Right architecture and the largest engineering risk |
| 4 · PVA server | Start interoperability testing incrementally |
| 5 · Embassy server | Validate resource assumptions earlier |
| 6 · Core clients | Extract CA first and reuse its connection tests for PVA |
| 7 · Embassy client | Reasonable longer-term objective after server measurements |

### Monitor lifecycle and initial readings

The bounded queue per subscriber in Step 3.6 addresses both the shared wakeup problem
and the dependence on PV-name routing. Specify the following before finalizing its API.

- Define how registration and the initial reading are ordered. A concurrent store between
  separate `read()` and `monitor()` calls can cause a gap or a duplicate.
- Distinguish a latest-value watcher from an ordered, bounded subscription.
- Specify overflow counts, their meaning for each protocol and handling of a zero capacity.
- Define publisher shutdown, wakeup of waiting readers and reclamation of inactive queues.
  Test monitor churn on a quiet PV where no later send can prune weak references.
- Poll many monitors fairly. A busy subscription must leave time for network reads,
  other subscribers and deadlines.
- Preserve synchronous stores from non-async application code. Keep wakeups and expensive
  drops outside critical sections.

### Provider contract

Consider adding a stable PV description to the proposed trait.

```rust
fn describe(&self, name: &str) -> Result<PvDescriptor, ProviderError>;
```

This is a design suggestion. The descriptor could hold the native type, scalar or array
identity, maximum length, enum choices and record metadata needed to derive PVA
introspection. Specify which properties remain stable while a channel is open.

When removing `MonitorMask`, decide where to distinguish value, alarm and property
changes. The shared update model should carry enough information for each protocol to
apply its own filters. Preserve the distinction between an unset timestamp and a valid
timestamp, and keep CA and PVA epoch conversions at their respective wire boundaries.

### Circuit API and memory limits

The proposed `Circuit` interface provides a good starting point for incremental input,
timers and socket-free tests. Define what happens when the driver cannot accept more
output. A single poll that appends every pending response to a growing `Vec<u8>` can
exceed a device's memory budget even when individual frames fit.

Set configurable limits for receive and transmit buffers, reassembled messages, channels,
outstanding operations, queued monitor data, introspection depth, registry entries and
total registry storage. Define how processing resumes when output capacity returns.
Test a slow reader alongside an active client.

### RP2040 feasibility

Move initial measurements from Step 5.5 into Step 3. Both `thumbv6m-none-eabi` and
`thumbv8m.main-none-eabihf` were installed locally, but neither reviewed branch contains
the proposed core crate or Embassy driver. The roadmap's prototype results still need
to be reproduced in the workspace.

Build an early example with a few scalar PVs, a waveform and multiple subscribers.
Record firmware size, stack and peak heap use, including network buffers, before
completing the PVA server. Repeat under monitor churn and reconnects. Retain the
overnight hardware run in Step 5.4. Choose the board and network interface early
enough to make the measurements representative.

### Incremental PVA interoperability

Add an explicit work item for encoding and decoding structured values against their
`Field` descriptions, including partial updates and changed-field bitsets. This is
separate from encoding introspection.

1. Replay sanitized captured messages through the wire codecs.
2. Establish connection validation with real clients from both reference implementations.
3. Serve one read-only `NTScalar` and verify introspection, value, alarm and timestamp.
4. Add PUT and MONITOR, including read-only rejection, start, stop and cancellation.
5. Expand to arrays, enums, field selection, partial updates and pipeline flow control.
6. Run the full EPICS and pvxs tool matrix. Check that one store reaches both
   `camonitor` and `pvmonitor` through a shared provider.

Arrange the interop environment before Step 4. A successful header or handshake fixture
does not establish end-to-end server compatibility.

## 5. Recommended sequence

| Order | Work |
|---|---|
| 1A | Fix the four reproduced CA failures and retain regression tests |
| 1B | Verify client recovery, real beacons and repeater behaviour against an IOC |
| 2 | Integrate `claude_pva`, correct its documentation, record API changes and extend CI |
| 3A | Create the workspace, platform abstractions, timestamps and embedded CI |
| 3B | Establish bounded codecs and an early embedded memory baseline |
| 3C | Finalize PV schema, provider and monitor contracts |
| 3D | Extract the CA server circuit and verify desktop behaviour |
| 4 | Implement the PVA server with incremental interoperability tests |
| 5 | Complete the Embassy server and hardware testing |
| 6–7 | Extract desktop clients, add the PVA client and implement Embassy client support |

Retain small, independently tested commits. Add default and combined CA/PVA builds to
CI at integration, then independent protocol configurations when supported. Check both
embedded targets from the first core commit onward.

The original PVA plan's **7–10 week estimate** covered a narrower server-focused scope.
Re-estimate after the provider contract, embedded baseline and first live PVA operation
are established. The current roadmap also includes the shared core, embedded drivers and
clients.

The most consequential decisions are reliable monitor delivery, cancellation-safe
framing, stable PV schemas and bounded memory. The existing CA suite and PVA fixtures
provide a useful base for making those changes incrementally.

## Appendix. Regression patch

This patch targets `main` at `78c0d1c`. It adds three tests and temporarily adapts the
existing multiple-subscription test to split an Echo frame. The helper visibility change
is confined to test code. For permanent coverage, keep the original whole-frame test
and add the split-frame case separately.

In a disposable checkout, save the diff below as `review.patch` and run

```sh
git apply --check review.patch
git apply review.patch
cargo test --locked --test review
cargo test --locked --lib test_multiple_subscriptions_on_one_circuit
```

The original revision failed all four checks. The network cases require loopback socket
access. The split-frame test uses a short delay to let the server start its read. A
deterministic core test can feed partial input directly.

```diff
--- a/src/server.rs
+++ b/src/server.rs
@@ -1104,7 +1104,10 @@
             assert_eq!(updated(&mut client).await, subscription_id);
         }

-        // Everybody gets exactly one update, and the circuit still answers afterwards
+        use tokio::io::AsyncWriteExt;
+        let echo = [0u8,23,0,0,0,0,0,0,0,0,0,0,0,0,0,0];
+        client.write.get_mut().write_all(&echo[..8]).await.unwrap();
+        tokio::time::sleep(Duration::from_millis(100)).await;
         pv.store(1);
         let mut ids = Vec::new();
         for _ in 0..3 {
@@ -1112,7 +1115,7 @@
         }
         ids.sort();
         assert_eq!(ids, [0, 1, 2]);
-        client.send(Message::Echo).await.unwrap();
+        client.write.get_mut().write_all(&echo[8..]).await.unwrap();
         assert!(matches!(next(&mut client).await, ClientMessage::Echo));

         // Cancelling one leaves the others subscribed
--- a/src/utils.rs
+++ b/src/utils.rs
@@ -182,7 +182,7 @@
     where
         T: AsyncRead + AsyncWrite,
     {
-        write: FramedWrite<tokio::io::WriteHalf<T>, E>,
+        pub(crate) write: FramedWrite<tokio::io::WriteHalf<T>, E>,
         read: FramedRead<tokio::io::ReadHalf<T>, D>,
     }
     impl<T, D, E> SplitFramed<T, D, E>
--- /dev/null
+++ b/tests/review.rs
@@ -0,0 +1,59 @@
+use epicars::{providers::IntercomProvider, utils::connected_client_server};
+use tokio::time::{Duration, timeout};
+#[tokio::test]
+async fn two_pvs() {
+    let mut p = IntercomProvider::new();
+    let a = p.add_pv("A", 0i32).unwrap();
+    let b = p.add_pv("B", 0i32).unwrap();
+    let (c, _s) = connected_client_server(p).await;
+    let mut sa = c.subscribe::<i32>("A");
+    assert_eq!(sa.recv().await.unwrap(), 0);
+    let mut sb = c.subscribe::<i32>("B");
+    assert_eq!(sb.recv().await.unwrap(), 0);
+    for i in 1..=32 {
+        a.store(i);
+    }
+    b.store(1);
+    tokio::time::sleep(Duration::from_millis(200)).await;
+    assert_eq!(c.get::<i32>("B").await.unwrap(), 1);
+    assert!(sb.is_connected());
+    assert_eq!(
+        timeout(Duration::from_secs(1), sb.recv())
+            .await
+            .unwrap()
+            .unwrap(),
+        1
+    );
+}
+#[tokio::test]
+async fn prefix() {
+    let mut p = IntercomProvider::new();
+    p.prefix = "PRE:".into();
+    let a = p.add_pv("A", 0i32).unwrap();
+    let (c, _s) = connected_client_server(p).await;
+    let mut sa = c.subscribe::<i32>("PRE:A");
+    assert_eq!(
+        timeout(Duration::from_secs(2), sa.recv())
+            .await
+            .unwrap()
+            .unwrap(),
+        0
+    );
+    a.store(1);
+    assert_eq!(
+        timeout(Duration::from_secs(1), sa.recv())
+            .await
+            .unwrap()
+            .unwrap(),
+        1
+    );
+}
+#[test]
+fn late_local() {
+    let mut p = IntercomProvider::new();
+    let a = p.add_pv("A", 0i32).unwrap();
+    a.store(1);
+    let w = a.watch();
+    assert!(w.is_connected());
+    assert_eq!(w.borrow().unwrap(), a.load());
+}

```
