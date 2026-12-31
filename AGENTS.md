# Agent instructions

`epicars` is a pure Rust implementation of the EPICS Channel Access (CA) protocol, on tokio: a
server, a client and a CA repeater. It does not use the C library from epics-base.

[docs/roadmap.md](docs/roadmap.md) has the plan, the status of each numbered item, the working
rules and the design decisions. Read the relevant step before starting on one, and tick items off
there.

Add anything that users would notice to [CHANGELOG.md](CHANGELOG.md), in the same PR.

## Commands

```bash
cargo test                                    # Everything
cargo test --lib client::                     # Unit tests in one module
cargo test --test put_tests                   # One file from tests/
cargo test --test put_tests numbers_are_not   # Tests matching a name
cargo fmt --check
cargo clippy -- -D warnings
```

CI runs `cargo build`, `cargo test` and the last two. The pre-commit hooks run fmt, clippy and
`cargo check`.

To try things by hand, there are `caget`, `camonitor` and `simple-intercom` in `examples/`, such as
`cargo run --example camonitor -- --help`.

## Architecture

- `messages.rs` parses and writes the raw CA messages, for both the client and the server. It is
  private, and the few types that users need are exported from `providers`.
- `dbr.rs` has the CA data types. `DbrValue` is an array of one basic type, and `Dbr` is a value
  with the metadata of its category (`STS`, `TIME`, `GR`, `CTRL`). Conversions between types, and to
  and from Rust types, are here.
- `server.rs` answers UDP searches, sends beacons, and runs one `Circuit` task per TCP connection.
  It is generic over `Provider`.
- `providers/` is how a server gets values. `Provider` is a synchronous trait, which is cloned for
  each circuit, so clones must share their state. `IntercomProvider` is the built-in one, giving the
  application a cloneable `Intercom<T>` for each PV.
- `client/` is made of tasks that talk over channels:
  - `Client` is a handle that sends requests to `ClientInternal`, which owns the state: pending
    requests, subscriptions, and one circuit per server.
  - `Searcher` finds which server has a PV, over UDP.
  - `Circuit` is the handle to a `CircuitInternal` task, which owns one TCP connection. It reports
    lost subscriptions to `ClientInternal`, which searches for them again.
  - `SubscriptionKeeper` holds the channels that `Subscription` and `Watcher` receive from. They
    outlive circuits, which is how subscriptions survive reconnecting.
  - `RepeaterKeeper` makes sure that there is a CA repeater to get beacons from. A beacon from a
    server that has just appeared makes the client search again.
- `repeater.rs` is the repeater itself, used by the client and by the `epicars-repeater` program.

Things that are easy to get wrong:

- **Strings:** a Rust `String` becomes a `Char` array (a CA long string), but a `Vec<String>`
  becomes a `String` array, whose items are limited to 39 bytes. `Client::put` sends text as bytes
  to a `Char` PV and as a string to anything else, see `client/put.rs`.
- **Provider updates:** a `Provider` must send the update first and then to `trigger`, because the
  server only reads updates once triggered.
- **Connection state:** publish the new value before `Connected`, so that `Connected` always means
  that the value is fresh.

## Tests

- Write a failing test before fixing a bug.
- Never use the real CA ports or repeater, as other programs on the host may be using them. Use
  `utils::connected_client_server`, which binds ephemeral ports and turns beacons off. Otherwise,
  set `RepeaterMode::RegisterOnly` or a different repeater port.
- `messages` is private, so tests that need raw messages go in `src/`. `connection_tests.rs` and
  `unresponsive_tests.rs` in `src/client/` use them for scripted servers, to test what a
  well-behaved server would not do.

## Git commit messages

- Separate subject from body with a blank line
- Limit the subject line to 50 characters
- Capitalize the subject line
- Do not end the subject line with a period
- Use the imperative mood in the subject line
- Wrap the body at 72 characters
- Use the body to explain what and why vs. how
