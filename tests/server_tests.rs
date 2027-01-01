//! Channel Access server integration tests.
#![cfg(feature = "ca")]

use core::panic;
use std::time::Duration;

use epicars::Provider;
use epicars::dbr::Dbr;
use epicars::providers::IntercomProvider;
use epicars::providers::intercom::Intercom;
use epicars::utils::connected_client_server;
use tokio::select;
use tracing::level_filters::LevelFilter;
use tracing_subscriber::fmt::TestWriter;

#[test]
fn local_watcher_starts_with_latest_store_without_receivers() {
    let mut provider = IntercomProvider::new();
    let pv = provider.add_pv("A", 0i32).unwrap();
    for value in [1, 2] {
        // No receivers before the first store or after the previous watcher drops.
        pv.store(value);
        let watcher = pv.watch();
        assert!(watcher.is_connected());
        assert_eq!(pv.load(), value);
        assert_eq!(watcher.borrow().unwrap(), value);
    }
}

#[tokio::test]
async fn test_events() {
    let _ = tracing_subscriber::fmt()
        .with_max_level(LevelFilter::TRACE)
        .with_writer(TestWriter::new())
        .try_init();
    // Start up a simple server
    let mut provider = IntercomProvider::new();
    let pv = provider.add_pv("TEST", 42i16).unwrap();
    let (client, server) = connected_client_server(provider).await;

    // Validate this works
    assert_eq!(client.get::<i16>("TEST").await.unwrap(), 42i16);
    let mut sub = client.subscribe::<i16>("TEST");
    // Validate we get an initial message without changing
    assert_eq!(sub.recv().await.unwrap(), 42i16);
    pv.store(413i16);
    select! {
        _ = tokio::time::sleep(Duration::from_secs(4)) => panic!("Did not get subscription event"),
        v = sub.recv() => {
            assert_eq!(v.unwrap(), 413i16);
        }
    }

    // Used to test unsubscribe flow here... this is not possible now as
    // by reconnection design it is impossible to hold a broadcast
    // receiver that will never receive anything
    //
    // The following just ensures log messages mentioning this are printed
    drop(sub);
    pv.store(100i16);
    tokio::time::sleep(Duration::from_millis(100)).await;
    server.stop().await.unwrap();
}

#[tokio::test]
async fn busy_pv_does_not_strand_another_monitor() {
    let mut provider = IntercomProvider::new();
    let a = provider.add_pv("A", 0i32).unwrap();
    let b = provider.add_pv("B", 0i32).unwrap();
    let (client, _server) = connected_client_server(provider).await;
    let limit = Duration::from_secs(2);

    let mut busy = client.subscribe::<i32>("A");
    let mut quiet = client.subscribe::<i32>("B");
    tokio::time::timeout(limit, async {
        assert_eq!(busy.recv().await.unwrap(), 0);
        assert_eq!(quiet.recv().await.unwrap(), 0);
    })
    .await
    .expect("initial monitor readings timed out");

    // Fill the circuit's 32 trigger slots without yielding to the server.
    // B gets exactly one store, so a later wakeup for B cannot hide a loss.
    for value in 1..=32 {
        a.store(value);
    }
    b.store(1);

    let current = tokio::time::timeout(limit, client.get::<i32>("B"))
        .await
        .expect("direct read of B timed out")
        .unwrap();
    assert_eq!(current, 1);
    assert!(quiet.is_connected());
    let update = tokio::time::timeout(limit, quiet.recv())
        .await
        .expect("B's only update was stranded behind notifications for A")
        .unwrap();
    assert_eq!(update, current);
}

/// Two servers sharing one provider must not steal each other's subscriptions.
#[tokio::test]
async fn two_servers_over_one_provider_each_get_their_own_monitors() {
    let mut provider = IntercomProvider::new();
    let pv = provider.add_pv("SHARED", 0i32).unwrap();
    let (first_client, _first) = connected_client_server(provider.clone()).await;
    let (second_client, _second) = connected_client_server(provider).await;

    // Each subscription opens with the current value
    let mut first_sub = first_client.subscribe::<i32>("SHARED");
    assert_eq!(first_sub.recv().await.unwrap(), 0);
    let mut second_sub = second_client.subscribe::<i32>("SHARED");
    assert_eq!(second_sub.recv().await.unwrap(), 0);

    pv.store(413i32);

    for (name, sub) in [("first", &mut first_sub), ("second", &mut second_sub)] {
        select! {
            _ = tokio::time::sleep(Duration::from_secs(4)) => {
                panic!("{name} server's subscriber never got the update")
            }
            value = sub.recv() => assert_eq!(value.unwrap(), 413),
        }
    }
}

/// A readback follows its PV, whether that was changed by the application or a client
#[tokio::test]
async fn automatic_rbv_sends_updates() {
    let limit = Duration::from_secs(2);
    for prefix in ["", "PRE:"] {
        let mut provider = IntercomProvider::new();
        provider.prefix = prefix.to_string();
        let pv = provider
            .build_pv("X", vec![0i32])
            .rbv(true)
            .minimum_length(1)
            .build()
            .unwrap();
        let (client, _server) = connected_client_server(provider).await;
        let mut readback = client.subscribe::<Vec<i32>>(&format!("{prefix}X_RBV"));
        let mut next = async || {
            tokio::time::timeout(limit, readback.recv())
                .await
                .expect("no update for the readback")
                .unwrap()
        };
        assert_eq!(next().await, [0]);

        pv.store(vec![1, 2, 3]);
        assert_eq!(next().await, [1, 2, 3]);
        // The minimum length grows to the longest value so far
        pv.store(vec![4]);
        assert_eq!(next().await, [4, 0, 0]);

        let name = format!("{prefix}X");
        let put = client.put(&name, vec![5i32]);
        tokio::time::timeout(limit, put).await.unwrap().unwrap();
        assert_eq!(next().await, [5, 0, 0]);
    }
}

#[tokio::test]
async fn automatic_rbv_has_the_same_timestamp() {
    let mut provider = IntercomProvider::new();
    let pv = provider.build_pv("X", 0i32).rbv(true).build().unwrap();
    let read = |name| match provider.read_value(name, None).unwrap() {
        Dbr::Time { timestamp, .. } => timestamp,
        dbr => panic!("no timestamp: {dbr:?}"),
    };
    assert_eq!(read("X"), read("X_RBV"));
    let created = read("X");
    tokio::time::sleep(Duration::from_millis(10)).await;
    pv.store(1);
    assert!(read("X") > created);
    assert_eq!(read("X"), read("X_RBV"));
}

#[tokio::test]
async fn test_read_written_strings() {
    // Note: Have seen cases where see to get rogue null bytes in the PV?
    // This was to track this down, but seems to have failed. Keep here so that
    // we can look again later.
    // let _ = tracing_subscriber::fmt()
    //     .with_max_level(LevelFilter::TRACE)
    //     .with_writer(TestWriter::new())
    //     .try_init();
    let mut provider = IntercomProvider::new();
    let pv: Intercom<String> = provider.add_pv("TEST", "".to_string()).unwrap();
    let (client, _server) = connected_client_server(provider).await;
    client.put("TEST", "Atest").await.unwrap();
    assert_eq!(pv.load(), "Atest");
}

#[tokio::test]
async fn class_name_of_every_type() {
    use epicars::dbr::{Dbr, DbrCategory, DbrValue};

    let mut provider = IntercomProvider::new();
    provider.add_pv("NUMBER", 0i32).unwrap();
    provider.add_pv("STRINGS", vec!["a".to_string()]).unwrap();
    provider
        .build_pv("NAMED", 0.0)
        .class_name("motor")
        .build()
        .unwrap();
    let (client, _server) = connected_client_server(provider).await;
    for (name, expected) in [
        ("NUMBER", "longout"),
        ("STRINGS", "waveform"),
        ("NAMED", "motor"),
    ] {
        let get = client.get_kind(name, DbrCategory::ClassName);
        let dbr = tokio::time::timeout(Duration::from_secs(2), get)
            .await
            .expect("no answer")
            .unwrap();
        let expected = DbrValue::String(vec![expected.to_string()]);
        assert_eq!(dbr, Dbr::ClassName(expected), "{name}");
    }
}

/// Anything over 64 kB needs a different message header
/// The same as reading a string record from an IOC
#[tokio::test]
async fn string_pv_can_be_read_as_string() {
    let mut provider = IntercomProvider::new();
    provider.add_pv("S", vec!["first".to_string()]).unwrap();
    let (client, _server) = connected_client_server(provider).await;
    let limit = Duration::from_secs(2);

    let got = tokio::time::timeout(limit, client.get::<String>("S"))
        .await
        .expect("get timed out");
    assert_eq!(got.unwrap(), "first");

    let mut sub = client.subscribe::<String>("S");
    let update = tokio::time::timeout(limit, sub.recv())
        .await
        .expect("monitor timed out");
    assert_eq!(update.unwrap(), "first");
}

#[tokio::test]
async fn test_large_array() {
    let values: Vec<i32> = (0..100_000).collect();
    let mut provider = IntercomProvider::new();
    let pv = provider.add_pv("LARGE", values.clone()).unwrap();
    let (client, _server) = connected_client_server(provider).await;
    let timeout = Duration::from_secs(5);

    let get = client.get::<Vec<i32>>("LARGE");
    let got = tokio::time::timeout(timeout, get).await.unwrap().unwrap();
    assert!(got == values, "read back a different array");

    let reversed: Vec<i32> = values.into_iter().rev().collect();
    let put = client.put("LARGE", reversed.clone());
    tokio::time::timeout(timeout, put).await.unwrap().unwrap();
    assert!(pv.load() == reversed, "wrote a different array");
}

#[tokio::test]
async fn prefixed_monitor_receives_updates_after_initial_read() {
    let mut provider = IntercomProvider::new();
    provider.prefix = "PRE:".into();
    let pv = provider.add_pv("A", 0i32).unwrap();
    let (client, _server) = connected_client_server(provider).await;
    let mut sub = client.subscribe::<i32>("PRE:A");
    let limit = Duration::from_secs(2);
    let initial = tokio::time::timeout(limit, sub.recv())
        .await
        .expect("initial reading for PRE:A timed out")
        .unwrap();
    assert_eq!(initial, 0);

    pv.store(1);
    let update = tokio::time::timeout(limit, sub.recv())
        .await
        .expect("PRE:A missed an update stored under A")
        .unwrap();
    assert_eq!(update, 1);
}
