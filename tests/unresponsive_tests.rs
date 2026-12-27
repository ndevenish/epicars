//! Servers that stop answering, without closing the connection
//!
//! Separate from the other tests because this has to change the timeout for the whole
//! process, and for the same reason there must only be one test here.
use std::{sync::Arc, time::Duration};

use epicars::{
    ClientBuilder, ServerBuilder,
    client::{
        ConnectionState::{self, *},
        GetError, RepeaterMode,
    },
    dbr::DbrBasicType,
    messages::{self, AsBytes, Message, parse_search_packet},
    providers::IntercomProvider,
};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::{TcpListener, TcpStream, UdpSocket},
    sync::watch,
    time::{Instant, sleep, timeout},
};

/// An Echo gets sent after half of this, and has a quarter of it to be answered
const CONNECTION_TIMEOUT: Duration = Duration::from_secs(4);

/// Pass data on for as long as `open` is set, and hold on to it otherwise
async fn forward(
    mut from: impl AsyncReadExt + Unpin,
    mut to: impl AsyncWriteExt + Unpin,
    mut open: watch::Receiver<bool>,
) {
    let mut buf = vec![0; 4096];
    while let Ok(size @ 1..) = from.read(&mut buf).await {
        open.wait_for(|open| *open).await.unwrap();
        to.write_all(&buf[..size]).await.unwrap();
    }
}

/// Collect every state for a while, from a server that is cut off as given by `outage`
async fn states(outage: Option<(Duration, Duration)>) -> Vec<(ConnectionState, Duration)> {
    let mut provider = IntercomProvider::new();
    let _pv = provider.add_pv("TEST", 1i32).unwrap();
    let server = ServerBuilder::new(provider)
        .beacons(false)
        .connection_port(0)
        .search_port(0)
        .start()
        .await
        .unwrap();
    let (gate, open) = watch::channel(true);

    // Go via a proxy, which only takes a single connection
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let search = UdpSocket::bind("127.0.0.1:0").await.unwrap();
    let search_address = search.local_addr().unwrap();
    let proxy_port = listener.local_addr().unwrap().port();
    let server_address = ("127.0.0.1", server.connection_port());
    tokio::spawn(async move {
        let (client, _) = listener.accept().await.unwrap();
        drop(listener);
        let server = TcpStream::connect(server_address).await.unwrap();
        let (client_rx, client_tx) = client.into_split();
        let (server_rx, server_tx) = server.into_split();
        tokio::join!(
            forward(client_rx, server_tx, open.clone()),
            forward(server_rx, client_tx, open)
        )
    });
    tokio::spawn(async move {
        let mut buf = vec![0; 0xFFFF];
        loop {
            let (size, from) = search.recv_from(&mut buf).await.unwrap();
            for request in parse_search_packet(&buf[..size]).unwrap() {
                let mut reply = messages::Version::default().as_bytes();
                reply.extend(request.respond(None, proxy_port, true).as_bytes());
                search.send_to(&reply, from).await.unwrap();
            }
        }
    });

    let client = ClientBuilder::new()
        .broadcast_to(vec![search_address])
        .repeater_mode(RepeaterMode::RegisterOnly)
        .start()
        .await
        .unwrap();
    let watcher = client.watch::<i32>("TEST");
    let mut connection = watcher.connection();
    let start = Instant::now();
    let gate = Arc::new(gate);
    if let Some((from, until)) = outage {
        let gate = gate.clone();
        tokio::spawn(async move {
            sleep(from).await;
            gate.send(false).unwrap();
            sleep(until - from).await;
            gate.send(true).unwrap();
        });
    }
    let mut states = Vec::new();
    let _ = timeout(CONNECTION_TIMEOUT * 5 / 2, async {
        while let Ok(state) = connection.changed().await {
            states.push((state, start.elapsed()));
        }
    })
    .await;
    states
}

/// Answer to say that we are here, but never answer requests. Returns how long it took a
/// read to fail, for a server that does or does not open the channel for it.
async fn time_to_fail(open_channel: bool) -> Duration {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    let search = UdpSocket::bind("127.0.0.1:0").await.unwrap();
    let search_address = search.local_addr().unwrap();
    tokio::spawn(async move {
        let mut buf = vec![0; 0xFFFF];
        let (size, from) = search.recv_from(&mut buf).await.unwrap();
        for request in parse_search_packet(&buf[..size]).unwrap() {
            let mut reply = messages::Version::default().as_bytes();
            reply.extend(request.respond(None, port, true).as_bytes());
            search.send_to(&reply, from).await.unwrap();
        }
    });
    tokio::spawn(async move {
        let (mut stream, _) = listener.accept().await.unwrap();
        while let Ok(message) = Message::read_server_message(&mut stream).await {
            let reply = match message {
                Message::Version(v) => v.as_bytes(),
                Message::Echo => Message::Echo.as_bytes(),
                Message::CreateChannel(m) if open_channel => messages::CreateChannelResponse {
                    data_count: 1,
                    data_type: DbrBasicType::Long,
                    client_id: m.client_id,
                    server_id: 5,
                }
                .as_bytes(),
                _ => continue,
            };
            stream.write_all(&reply).await.unwrap();
        }
    });
    let client = ClientBuilder::new()
        .broadcast_to(vec![search_address])
        .repeater_mode(RepeaterMode::RegisterOnly)
        .start()
        .await
        .unwrap();
    let start = Instant::now();
    let result = if open_channel {
        client.get::<i32>("TEST").await.map_err(|e| e.to_string())
    } else {
        let put = client.put("TEST", 1i32).await;
        put.map(|_| 0).map_err(|e| e.to_string())
    };
    assert_eq!(result, Err(GetError::TimedOut.to_string()));
    start.elapsed()
}

#[test]
fn notices_unresponsive_servers() {
    // Safety: There is only one test in this file, and it has not started any threads yet
    unsafe {
        std::env::set_var(
            "EPICS_CA_CONN_TMO",
            CONNECTION_TIMEOUT.as_secs().to_string(),
        )
    };
    let runtime = tokio::runtime::Runtime::new().unwrap();
    runtime.block_on(async {
        let cut = CONNECTION_TIMEOUT / 8;
        let (idle, recovered, lost, read, open) = tokio::join!(
            tokio::spawn(states(None)),
            // Back whilst unresponsive, so between 3/4 and all of the timeout
            tokio::spawn(states(Some((cut, CONNECTION_TIMEOUT * 7 / 8)))),
            tokio::spawn(states(Some((cut, CONNECTION_TIMEOUT * 10)))),
            tokio::spawn(timeout(CONNECTION_TIMEOUT * 2, time_to_fail(true))),
            tokio::spawn(timeout(CONNECTION_TIMEOUT * 2, time_to_fail(false))),
        );
        for taken in [read, open] {
            let taken = taken.unwrap().expect("request never finished");
            assert!(
                taken.abs_diff(CONNECTION_TIMEOUT) < Duration::from_millis(500),
                "request failed after {taken:?}"
            );
        }
        let names = |s: &[(ConnectionState, Duration)]| s.iter().map(|s| s.0).collect::<Vec<_>>();

        let idle = idle.unwrap();
        assert_eq!(names(&idle), [Connected], "{idle:?}");
        let recovered = recovered.unwrap();
        assert_eq!(
            names(&recovered),
            [Connected, Unresponsive, Connected],
            "{recovered:?}"
        );
        let lost = lost.unwrap();
        assert_eq!(
            names(&lost),
            [Connected, Unresponsive, Disconnected],
            "{lost:?}"
        );
        let given_up_after = lost[2].1 - lost[0].1;
        assert!(
            given_up_after.abs_diff(CONNECTION_TIMEOUT) < Duration::from_millis(500),
            "gave up after {given_up_after:?}"
        );
    });
}
