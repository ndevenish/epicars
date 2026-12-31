//! What a client's subscriptions do as servers come, go and misbehave
use std::{
    net::SocketAddr,
    sync::{
        Arc,
        atomic::{AtomicBool, AtomicU16, AtomicUsize, Ordering::SeqCst},
    },
    time::Duration,
};

use crate::{
    Client, ClientBuilder, Provider, ServerBuilder, ServerEvent, ServerHandle,
    client::{
        ConnectionState::{self, *},
        ConnectionWatcher, RepeaterMode,
    },
    dbr::{Dbr, DbrCategory, DbrType, DbrValue},
    messages::{self, AsBytes, ErrorCondition, Message, parse_search_packet},
    providers::IntercomProvider,
    utils::{connected_client_server, test::SubscriptionTracker},
};
use tokio::{
    io::AsyncWriteExt,
    net::{TcpListener, TcpStream, UdpSocket},
    sync::{Notify, broadcast},
    time::{sleep, timeout},
};

const LIMIT: Duration = Duration::from_secs(10);

async fn wait_for(connection: &mut ConnectionWatcher, state: ConnectionState) {
    timeout(LIMIT, connection.wait_for(|s| s == state))
        .await
        .unwrap_or_else(|_| panic!("never {state:?}, still {:?}", connection.current()))
        .unwrap();
}

async fn start_server(provider: impl Provider, search_port: u16) -> ServerHandle {
    ServerBuilder::new(provider)
        .beacons(false)
        .connection_port(0)
        .search_port(search_port)
        .start()
        .await
        .unwrap()
}

fn count(events: &mut broadcast::Receiver<ServerEvent>, f: fn(&ServerEvent) -> bool) -> usize {
    std::iter::from_fn(|| events.try_recv().ok())
        .filter(f)
        .count()
}

/// A client whose searches are all answered with whatever TCP port `port` holds
async fn directed_client(port: Arc<AtomicU16>) -> Client {
    let socket = UdpSocket::bind("127.0.0.1:0").await.unwrap();
    let address = socket.local_addr().unwrap();
    tokio::spawn(async move {
        let mut buf = vec![0; 0xFFFF];
        loop {
            let (size, from) = socket.recv_from(&mut buf).await.unwrap();
            for search in parse_search_packet(&buf[..size]).unwrap() {
                let mut reply = messages::Version::default().as_bytes();
                reply.extend(search.respond(None, port.load(SeqCst), true).as_bytes());
                let _ = socket.send_to(&reply, from).await;
            }
        }
    });
    ClientBuilder::new()
        .broadcast_to(vec![address])
        .repeater_mode(RepeaterMode::RegisterOnly)
        .start()
        .await
        .unwrap()
}

#[tokio::test]
async fn state_follows_server_restart() {
    let mut provider = IntercomProvider::new();
    let _pv = provider.add_pv("TEST", 1i32).unwrap();
    let (client, server) = connected_client_server(provider).await;
    let search_port = server.search_port();

    let watcher = client.watch::<i32>("TEST");
    let mut connection = watcher.connection();
    assert_eq!(connection.current(), Connecting);
    wait_for(&mut connection, Connected).await;
    assert!(watcher.is_connected());
    assert_eq!(watcher.borrow().unwrap(), 1);

    server.stop().await.unwrap();
    wait_for(&mut connection, Disconnected).await;
    assert!(!watcher.is_connected());
    assert_eq!(watcher.borrow().unwrap(), 1, "last value should remain");

    let mut provider = IntercomProvider::new();
    let _pv = provider.add_pv("TEST", 2i32).unwrap();
    let _server = start_server(provider, search_port).await;
    wait_for(&mut connection, Connected).await;
    assert_eq!(watcher.borrow().unwrap(), 2, "connected with an old value");

    drop(client);
    let closed = timeout(LIMIT, connection.wait_for(|_| false)).await;
    assert!(closed.unwrap().is_err());
    assert_eq!(connection.current(), Disconnected);
}

/// The value and connection can be waited for together, and a value alone is not a change
#[tokio::test]
async fn updates_do_not_change_the_state() {
    let mut provider = IntercomProvider::new();
    let pv = provider.add_pv("TEST", 0i32).unwrap();
    let (client, _server) = connected_client_server(provider).await;
    let mut subscription = client.subscribe::<i32>("TEST");
    let mut connection = subscription.connection();
    wait_for(&mut connection, Connected).await;
    for i in 1..5 {
        pv.store(i);
    }
    loop {
        tokio::select! {
            state = connection.changed() => panic!("changed to {state:?}"),
            value = subscription.recv() => if value.unwrap() == 4 { break },
        }
    }
}

#[tokio::test]
async fn local_watcher_is_always_connected() {
    let pv = IntercomProvider::new().add_pv("TEST", 0i32).unwrap();
    let watcher = pv.watch();
    let mut connection = watcher.connection();
    pv.store(1);
    assert!(watcher.is_connected());
    let change = timeout(Duration::from_millis(100), connection.changed()).await;
    assert!(change.is_err(), "got {change:?}");
}

#[tokio::test]
async fn one_server_subscription_per_pv() {
    let mut provider = IntercomProvider::new();
    let pv = provider.add_pv("TEST", 0i32).unwrap();
    let (client, server) = connected_client_server(provider).await;
    let mut events = server.listen_to_events();

    let mut first = client.subscribe::<i32>("TEST");
    assert_eq!(timeout(LIMIT, first.recv()).await.unwrap().unwrap(), 0);
    pv.store(1);
    assert_eq!(timeout(LIMIT, first.recv()).await.unwrap().unwrap(), 1);

    // Anything joining later still starts with the current value
    let mut second = client.subscribe::<i32>("TEST");
    let mut watcher = client.watch::<i32>("TEST");
    assert_eq!((second.len(), second.is_empty()), (1, false));
    assert_eq!(second.try_recv().unwrap(), 1);
    assert!(watcher.has_changed().unwrap());
    assert_eq!(watcher.borrow_and_update().unwrap(), 1);

    pv.store(2);
    sleep(Duration::from_millis(300)).await;
    for subscription in [&mut first, &mut second] {
        assert_eq!(subscription.try_recv().unwrap(), 2);
        assert!(subscription.is_empty(), "got the same update twice");
    }
    assert_eq!(watcher.borrow_and_update().unwrap(), 2);
    let subscribed = count(&mut events, |e| matches!(e, ServerEvent::Subscribe { .. }));
    assert_eq!(subscribed, 1);
}

/// Nobody is listening, so neither should we be - including after a reconnection
#[tokio::test]
async fn unused_subscription_is_forgotten() {
    let mut provider = IntercomProvider::new();
    let pv = provider.add_pv("TEST", 0i32).unwrap();
    let _other = provider.add_pv("OTHER", 0i32).unwrap();
    let (client, server) = connected_client_server(provider).await;
    let search_port = server.search_port();
    let mut events = server.listen_to_events();
    let other = client.watch::<i32>("OTHER");
    wait_for(&mut other.connection(), Connected).await;

    let mut subscription = client.subscribe::<i32>("TEST");
    timeout(LIMIT, subscription.recv()).await.unwrap().unwrap();
    drop(subscription);
    pv.store(1);
    sleep(Duration::from_millis(200)).await;
    let cancelled = count(&mut events, |e| {
        matches!(e, ServerEvent::Unsubscribe { .. })
    });
    assert_eq!(cancelled, 1);
    // This went by after the last value that we were sent
    pv.store(2);
    let mut subscription = client.subscribe::<i32>("TEST");
    assert!(subscription.is_empty(), "offered an outdated value");
    let value = timeout(LIMIT, subscription.recv()).await.unwrap();
    assert_eq!(value.unwrap(), 2);
    drop(subscription);

    server.stop().await.unwrap();
    wait_for(&mut other.connection(), Disconnected).await;
    let mut provider = IntercomProvider::new();
    let _pv = provider.add_pv("TEST", 0i32).unwrap();
    let _other = provider.add_pv("OTHER", 0i32).unwrap();
    let server = start_server(provider, search_port).await;
    let mut events = server.listen_to_events();
    wait_for(&mut other.connection(), Connected).await;
    sleep(Duration::from_millis(300)).await;
    let subscribed = count(&mut events, |e| matches!(e, ServerEvent::Subscribe { .. }));
    assert_eq!(subscribed, 1);
}

/// Found a server, but it had gone by the time that we tried to connect
#[tokio::test]
async fn recovers_from_failed_connection() {
    let mut provider = IntercomProvider::new();
    let _pv = provider.add_pv("TEST", 7i32).unwrap();
    let server = start_server(provider, 0).await;
    let unused = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = Arc::new(AtomicU16::new(unused.local_addr().unwrap().port()));
    drop(unused);

    let client = directed_client(port.clone()).await;
    let watcher = client.watch::<i32>("TEST");
    sleep(Duration::from_millis(300)).await;
    port.store(server.connection_port(), SeqCst);
    wait_for(&mut watcher.connection(), Connected).await;
    assert_eq!(watcher.borrow().unwrap(), 7);
}

/// Do not hammer a server that hangs up on us
#[tokio::test]
async fn backs_off_from_broken_server() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    let attempts = Arc::new(AtomicUsize::new(0));
    let counter = attempts.clone();
    tokio::spawn(async move {
        loop {
            drop(listener.accept().await.unwrap());
            counter.fetch_add(1, SeqCst);
        }
    });
    let client = directed_client(Arc::new(AtomicU16::new(port))).await;
    let watcher = client.watch::<i32>("TEST");
    sleep(Duration::from_millis(3500)).await;
    // At 0, 1 and 3 seconds
    let attempts = attempts.load(SeqCst);
    assert!((2..=3).contains(&attempts), "{attempts} attempts");
    assert_eq!(watcher.connection().current(), Connecting);
}

/// A `get` gives up and a subscription does not, even if they share a search
#[tokio::test]
async fn failed_get_and_subscription_do_not_affect_each_other() {
    let (client, server) = connected_client_server(IntercomProvider::new()).await;
    let search_port = server.search_port();
    server.stop().await.unwrap();

    // In both orders, as whichever comes first starts the search
    let (first, get_first) = {
        let watch = async {
            sleep(Duration::from_millis(100)).await;
            client.watch::<i32>("GET_FIRST")
        };
        tokio::join!(watch, timeout(LIMIT, client.get::<i32>("GET_FIRST")))
    };
    let second = client.watch::<i32>("WATCH_FIRST");
    sleep(Duration::from_millis(100)).await;
    let watch_first = timeout(LIMIT, client.get::<i32>("WATCH_FIRST")).await;
    get_first.expect("get never finished").unwrap_err();
    watch_first.expect("get never finished").unwrap_err();

    let mut provider = IntercomProvider::new();
    let _first = provider.add_pv("GET_FIRST", 7i32).unwrap();
    let _second = provider.add_pv("WATCH_FIRST", 7i32).unwrap();
    let _server = start_server(provider, search_port).await;
    wait_for(&mut first.connection(), Connected).await;
    wait_for(&mut second.connection(), Connected).await;
}

/// Claims to provide everything, but then refuses channels to "TEST" until told to
#[derive(Clone, Default)]
struct Refuser(Arc<AtomicBool>);

impl Provider for Refuser {
    fn provides(&self, _: &str) -> bool {
        true
    }
    fn read_value(&self, name: &str, _: Option<DbrType>) -> Result<Dbr, ErrorCondition> {
        if name == "TEST" && !self.0.load(SeqCst) {
            return Err(ErrorCondition::UnavailInServ);
        }
        Ok(Dbr::Basic(3i32.into()))
    }
    fn monitor_value(
        &mut self,
        _: &str,
        _: DbrType,
        _: usize,
        _: messages::MonitorMask,
        _: tokio::sync::mpsc::Sender<String>,
    ) -> Result<(crate::providers::SubscriberId, broadcast::Receiver<Dbr>), ErrorCondition> {
        Ok((
            crate::providers::SubscriberId::new(),
            broadcast::channel(1).1,
        ))
    }
}

#[tokio::test]
async fn refused_channel_does_not_affect_others() {
    let provider = Refuser::default();
    let (client, server) = connected_client_server(provider.clone()).await;
    let mut events = server.listen_to_events();
    let get = |name| timeout(LIMIT, client.get::<i32>(name));

    let refused = client.watch::<i32>("TEST");
    for _ in 0..3 {
        get("TEST").await.unwrap().expect_err("should be refused");
        assert_eq!(get("OTHER").await.unwrap().unwrap(), 3);
    }
    assert_eq!(refused.connection().current(), Connecting);

    provider.0.store(true, SeqCst);
    wait_for(&mut refused.connection(), Connected).await;
    assert_eq!(get("TEST").await.unwrap().unwrap(), 3);
    let circuits = count(&mut events, |e| {
        matches!(e, ServerEvent::CircuitOpened { .. })
    });
    assert_eq!(circuits, 1);
}

/// How [`scripted_server`] ends each subscription
#[derive(Clone, Copy)]
enum End {
    /// Say that the channel is gone
    Channel,
    /// Say that the subscription is gone
    Subscription,
    /// Say that there was an error, then carry on
    Error,
}

/// Serves one circuit. Sends each subscription a single value, counting up from 1, then
/// ends all but the third. After an error, that is an update to the same subscription.
async fn scripted_server(end: End) -> SocketAddr {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    tokio::spawn(async move {
        let (mut stream, _) = listener.accept().await.unwrap();
        let mut client_id = 0;
        let mut value = 0i32;
        while let Ok(message) = Message::read_server_message(&mut stream).await {
            let replies: Vec<Vec<u8>> = match message {
                Message::Version(v) => vec![v.as_bytes()],
                Message::CreateChannel(m) => {
                    client_id = m.client_id;
                    vec![
                        messages::CreateChannelResponse {
                            data_count: 1,
                            data_type: crate::dbr::DbrBasicType::Long,
                            client_id,
                            server_id: client_id + 100,
                        }
                        .as_bytes(),
                    ]
                }
                Message::EventAdd(m) => {
                    value += 1;
                    let mut replies = vec![m.respond(&Dbr::Basic(value.into())).unwrap()];
                    if let (End::Subscription, 1..3) = (end, value) {
                        let mut last = m.respond(&Dbr::Basic(value.into())).unwrap();
                        last.data.clear();
                        // Without this it would look like the reply to a cancellation
                        last.data_count = 1;
                        replies.push(last);
                    }
                    if let End::Error = end {
                        let mut error = m.respond(&Dbr::Basic(0i32.into())).unwrap();
                        error.status_code = ErrorCondition::NoRdAccess;
                        replies.push(error);
                        replies.push(m.respond(&Dbr::Basic(3i32.into())).unwrap());
                    }
                    let mut replies: Vec<_> = replies.iter().map(|r| r.as_bytes()).collect();
                    if let (End::Channel, 1..3) = (end, value) {
                        replies.push(messages::ServerDisconnect { client_id }.as_bytes());
                    }
                    replies
                }
                _ => vec![],
            };
            stream.write_all(&replies.concat()).await.unwrap();
        }
    });
    address
}

#[tokio::test]
async fn resubscribes_when_server_ends_subscription() {
    for end in [End::Channel, End::Subscription] {
        let server = scripted_server(end).await;
        let client = directed_client(Arc::new(AtomicU16::new(server.port()))).await;
        let mut subscription = client.subscribe::<i32>("TEST");
        let mut connection = subscription.connection();
        // The server ends this straight after sending a value, so we would not always see it
        // being connected. It then stays disconnected until trying again.
        for expected in [1, 2] {
            let value = timeout(LIMIT, subscription.recv()).await.unwrap();
            assert_eq!(value.unwrap(), expected);
            wait_for(&mut connection, Disconnected).await;
        }
        let value = timeout(LIMIT, subscription.recv()).await.unwrap();
        assert_eq!(value.unwrap(), 3);
        wait_for(&mut connection, Connected).await;
    }
}

/// What comes with an error is not a value, whatever it looks like
#[tokio::test]
async fn error_is_not_a_value() {
    let server = scripted_server(End::Error).await;
    let client = directed_client(Arc::new(AtomicU16::new(server.port()))).await;
    let mut subscription = client.subscribe::<i32>("TEST");
    for expected in [1, 3] {
        let value = timeout(LIMIT, subscription.recv()).await.unwrap();
        assert_eq!(value.unwrap(), expected);
    }
}

/// Losing a server that has a lot of PVs means having to search for them all at once
#[tokio::test]
async fn many_subscriptions_survive_server_restart() {
    let names: Vec<_> = (0..500).map(|i| format!("SOME:LONGER:NAME:{i}")).collect();
    let provider = || {
        let mut provider = IntercomProvider::new();
        for name in &names {
            provider.add_pv(name, 1i32).unwrap();
        }
        provider
    };
    let (client, server) = connected_client_server(provider()).await;
    let search_port = server.search_port();
    let watchers: Vec<_> = names.iter().map(|n| client.watch::<i32>(n)).collect();
    for watcher in &watchers {
        wait_for(&mut watcher.connection(), Connected).await;
    }
    server.stop().await.unwrap();
    for watcher in &watchers {
        wait_for(&mut watcher.connection(), Disconnected).await;
    }
    // Long enough to have to repeat the searches
    sleep(Duration::from_millis(1500)).await;
    let _server = start_server(provider(), search_port).await;
    for watcher in &watchers {
        wait_for(&mut watcher.connection(), Connected).await;
    }
}

/// A request can be answered with a separate error message, instead of a reply to it
#[tokio::test]
async fn error_messages_fail_the_request() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    let subscriptions = Arc::new(AtomicUsize::new(0));
    let subscribed = subscriptions.clone();
    tokio::spawn(async move {
        let (mut stream, _) = listener.accept().await.unwrap();
        while let Ok(message) = Message::read_server_message(&mut stream).await {
            let error =
                |request| messages::ECAError::new(ErrorCondition::GetFail, 0, request).as_bytes();
            let reply = match message {
                Message::Version(v) => v.as_bytes(),
                Message::CreateChannel(m) => messages::CreateChannelResponse {
                    data_count: 1,
                    data_type: crate::dbr::DbrBasicType::Long,
                    client_id: m.client_id,
                    server_id: 5,
                }
                .as_bytes(),
                // Works the second time
                Message::EventAdd(m) => match subscribed.fetch_add(1, SeqCst) {
                    0 => error(m.into()),
                    _ => m.respond(&Dbr::Basic(3i32.into())).unwrap().as_bytes(),
                },
                m @ (Message::ReadNotify(_) | Message::WriteNotify(_)) => error(m),
                _ => continue,
            };
            stream.write_all(&reply).await.unwrap();
        }
    });
    let client = directed_client(Arc::new(AtomicU16::new(port))).await;
    let get = timeout(LIMIT, client.get::<i32>("TEST")).await;
    get.expect("get never finished").unwrap_err();
    let put = timeout(LIMIT, client.put("TEST", 1i32)).await;
    put.expect("put never finished").unwrap_err();
    let watcher = client.watch::<i32>("TEST");
    wait_for(&mut watcher.connection(), Connected).await;
    assert_eq!(subscriptions.load(SeqCst), 2);
}

/// Text from an IOC is often not UTF-8. This must not break everything else on the circuit.
#[tokio::test]
async fn undecodable_values_do_not_break_the_circuit() {
    use crate::dbr::DbrBasicType;
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    let circuits = Arc::new(AtomicUsize::new(0));
    let opened = circuits.clone();
    tokio::spawn(async move {
        loop {
            let (mut stream, _) = listener.accept().await.unwrap();
            opened.fetch_add(1, SeqCst);
            tokio::spawn(async move {
                let mut types = Vec::new();
                while let Ok(message) = Message::read_server_message(&mut stream).await {
                    let reply = match message {
                        Message::Version(v) => v.as_bytes(),
                        Message::CreateChannel(m) => {
                            types.push(match m.channel_name.as_str() {
                                "TEXT" | "FULL" => DbrBasicType::String,
                                "ENUMS" => DbrBasicType::Enum,
                                _ => DbrBasicType::Long,
                            });
                            let server_id = match m.channel_name.as_str() {
                                "TEXT" => 1,
                                "FULL" => 2,
                                "ENUMS" => 3,
                                _ => 4,
                            };
                            messages::CreateChannelResponse {
                                data_count: 1,
                                data_type: *types.last().unwrap(),
                                client_id: m.client_id,
                                server_id,
                            }
                            .as_bytes()
                        }
                        Message::EventAdd(m) => {
                            let id = m.server_id;
                            let (kind, count, data) = match id {
                                1 => (DbrBasicType::String, 1, b"21 \xb0C\0\0\0".to_vec()),
                                2 => (DbrBasicType::String, 1, vec![b'x'; 40]),
                                3 => (DbrBasicType::Enum, 2, vec![0, 1, 0, 2, 0, 0, 0, 0]),
                                _ => (DbrBasicType::Long, 1, vec![0, 0, 0, 5, 0, 0, 0, 0]),
                            };
                            messages::EventAddResponse {
                                data_type: DbrType {
                                    basic_type: kind,
                                    category: DbrCategory::Basic,
                                },
                                data_count: count,
                                subscription_id: m.subscription_id,
                                status_code: ErrorCondition::Normal,
                                data,
                            }
                            .as_bytes()
                        }
                        _ => continue,
                    };
                    if stream.write_all(&reply).await.is_err() {
                        break;
                    }
                }
            });
        }
    });
    let client = directed_client(Arc::new(AtomicU16::new(port))).await;
    let number = client.watch::<i32>("NUMBER");
    wait_for(&mut number.connection(), Connected).await;
    let _enums = client.watch::<DbrValue>("ENUMS");
    let mut full = client.subscribe::<DbrValue>("FULL");
    let mut text = client.subscribe::<DbrValue>("TEXT");
    let value = timeout(LIMIT, text.recv()).await.expect("no text").unwrap();
    assert_eq!(value, DbrValue::String(vec!["21 \u{fffd}C".to_string()]));
    let value = timeout(LIMIT, full.recv()).await.expect("no text").unwrap();
    assert_eq!(value, DbrValue::String(vec!["x".repeat(40)]));
    assert!(number.is_connected());
    assert_eq!(circuits.load(SeqCst), 1);
}

/// Requests on a channel that the server closes will never be answered
#[tokio::test]
async fn closing_a_channel_fails_its_requests() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    tokio::spawn(async move {
        let (mut stream, _) = listener.accept().await.unwrap();
        let mut client_id = 0;
        while let Ok(message) = Message::read_server_message(&mut stream).await {
            let reply = match message {
                Message::Version(v) => v.as_bytes(),
                Message::CreateChannel(m) => {
                    client_id = m.client_id;
                    messages::CreateChannelResponse {
                        data_count: 1,
                        data_type: crate::dbr::DbrBasicType::Long,
                        client_id,
                        server_id: 5,
                    }
                    .as_bytes()
                }
                Message::ReadNotify(_) | Message::WriteNotify(_) => {
                    messages::ServerDisconnect { client_id }.as_bytes()
                }
                _ => continue,
            };
            stream.write_all(&reply).await.unwrap();
        }
    });
    let client = directed_client(Arc::new(AtomicU16::new(port))).await;
    let get = timeout(LIMIT, client.get::<i32>("TEST")).await;
    get.expect("get never finished").unwrap_err();
    let put = timeout(LIMIT, client.put("TEST", 1i32)).await;
    put.expect("put never finished").unwrap_err();
}

/// Losing only the connection, with the client and server both still running
#[tokio::test]
async fn resubscribes_after_losing_the_connection() {
    let mut provider = SubscriptionTracker::default();
    let pv = provider.inner.add_pv("TEST", 1i32).unwrap();
    let server = start_server(provider.clone(), 0).await;

    // Pass everything on to the server, until told to break the connection
    let proxy = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = proxy.local_addr().unwrap().port();
    let server_port = server.connection_port();
    let disconnect = Arc::new(Notify::new());
    let disconnected = disconnect.clone();
    tokio::spawn(async move {
        loop {
            let (mut client, _) = proxy.accept().await.unwrap();
            let mut server = TcpStream::connect(("127.0.0.1", server_port))
                .await
                .unwrap();
            tokio::select! {
                _ = tokio::io::copy_bidirectional(&mut client, &mut server) => (),
                _ = disconnected.notified() => (),
            }
        }
    });

    let client = directed_client(Arc::new(AtomicU16::new(port))).await;
    let watcher = client.watch::<i32>("TEST");
    let mut connection = watcher.connection();
    wait_for(&mut connection, Connected).await;
    let before = provider.open();
    assert_eq!(before.len(), 1);

    disconnect.notify_one();
    wait_for(&mut connection, Disconnected).await;
    assert_eq!(watcher.borrow().unwrap(), 1, "last value should remain");
    pv.store(2);
    wait_for(&mut connection, Connected).await;
    assert_eq!(watcher.borrow().unwrap(), 2, "connected with an old value");

    // Only the new subscription is left, and it still gets updates
    let after = provider.open();
    assert_eq!(after.len(), 1, "the old subscription was not cancelled");
    assert!(after.is_disjoint(&before));
    pv.store(3);
    let mut updated = watcher.clone();
    timeout(LIMIT, updated.wait_for(|v| *v == 3))
        .await
        .expect("no updates after reconnecting")
        .unwrap();
    server.stop().await.unwrap();
}
