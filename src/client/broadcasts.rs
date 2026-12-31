//! Seeing what is broadcast on the network, to find problems with it
use std::{
    collections::BTreeSet,
    io::{self, ErrorKind},
    net::{IpAddr, Ipv4Addr, SocketAddr},
};

use pnet::datalink;
use tokio::{net::UdpSocket, select, sync::mpsc, time::Instant};
use tokio_util::sync::{CancellationToken, DropGuard};
use tracing::{debug, warn};

use crate::{
    client::{RepeaterMode, repeater::RepeaterKeeper},
    messages::parse_search_packet,
    utils::{get_default_beacon_port, get_default_server_port, new_reusable_udp_socket},
};

/// Something that was broadcast, from a [`BroadcastWatcher`]
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub enum BroadcastEvent {
    /// A client is looking for PVs
    #[non_exhaustive]
    Search {
        /// Where any answers will be sent
        from: SocketAddr,
        /// The PVs that it is looking for
        names: Vec<String>,
    },
    /// A server announced itself, which they do regularly, and more often after starting
    #[non_exhaustive]
    Beacon {
        /// Where to connect to the server
        server: SocketAddr,
    },
}

/// Settings for a [`BroadcastWatcher`], for when the defaults are not suitable
#[derive(Debug, Clone)]
pub struct BroadcastWatcherBuilder {
    search_port: u16,
    repeater_mode: RepeaterMode,
    repeater_port: u16,
}

impl Default for BroadcastWatcherBuilder {
    fn default() -> Self {
        BroadcastWatcherBuilder {
            search_port: get_default_server_port(),
            repeater_mode: RepeaterMode::default(),
            repeater_port: get_default_beacon_port(),
        }
    }
}

impl BroadcastWatcherBuilder {
    /// Start from the default settings
    pub fn new() -> Self {
        Self::default()
    }
    /// The port that searches are sent to, instead of `EPICS_CA_SERVER_PORT` or 5064
    pub fn search_port(mut self, port: u16) -> Self {
        self.search_port = port;
        self
    }
    /// What to do about receiving beacons, which can include launching a program
    pub fn repeater_mode(mut self, mode: RepeaterMode) -> Self {
        self.repeater_mode = mode;
        self
    }
    /// The port of the CA repeater, instead of `EPICS_CA_REPEATER_PORT` or 5065
    pub fn repeater_port(mut self, port: u16) -> Self {
        self.repeater_port = port;
        self
    }
    /// Start watching
    pub async fn start(self) -> io::Result<BroadcastWatcher> {
        let mut searches = Vec::new();
        for address in broadcast_addresses() {
            match new_reusable_udp_socket((address, self.search_port)) {
                Ok(socket) => searches.push(socket),
                // Such as an interface that has just gone
                Err(e) if e.kind() == ErrorKind::AddrNotAvailable => {
                    debug!("Not watching for searches to {address}: {e}")
                }
                Err(e) => return Err(e),
            }
        }
        let beacons = UdpSocket::bind((Ipv4Addr::LOCALHOST, 0)).await?;
        Ok(self.watch(searches, beacons))
    }

    fn watch(self, searches: Vec<UdpSocket>, beacons: UdpSocket) -> BroadcastWatcher {
        let stop = CancellationToken::new();
        let (events_tx, events) = mpsc::channel(100);
        for socket in searches {
            spawn_watching(watch_searches(socket, events_tx.clone()), &stop);
        }
        let repeater = RepeaterKeeper::new(self.repeater_mode, self.repeater_port, stop.clone());
        spawn_watching(watch_beacons(beacons, repeater, events_tx), &stop);
        BroadcastWatcher {
            events,
            _stop: stop.drop_guard(),
        }
    }
}

/// Sees who is searching for which PVs, and which servers are announcing themselves
///
/// This is for finding problems with a network. It does not affect anything else on this host:
///
/// - Searches are only seen if they were broadcast, on an interface that was there when this
///   started. One sent directly to this host is not seen, because only one program can receive
///   it, and that has to be the server.
/// - Beacons come from the CA repeater, which this will provide if there is not one, in the
///   same way as a [`Client`](crate::Client). See [`RepeaterMode`], and
///   [`BroadcastWatcherBuilder`] to change this.
///
/// Watching stops when this is dropped.
///
/// ```no_run
/// use epicars::client::{BroadcastEvent, BroadcastWatcher};
///
/// # async fn example() -> std::io::Result<()> {
/// let mut watcher = BroadcastWatcher::start().await?;
/// while let Some(event) = watcher.recv().await {
///     match event {
///         BroadcastEvent::Search { from, names, .. } => println!("{from} wants {names:?}"),
///         BroadcastEvent::Beacon { server, .. } => println!("{server} is running"),
///         _ => (),
///     }
/// }
/// # Ok(())
/// # }
/// ```
#[derive(Debug)]
pub struct BroadcastWatcher {
    events: mpsc::Receiver<BroadcastEvent>,
    _stop: DropGuard,
}

impl BroadcastWatcher {
    /// Start watching, with the default settings
    pub async fn start() -> io::Result<BroadcastWatcher> {
        BroadcastWatcherBuilder::new().start().await
    }

    /// Wait for the next search or beacon
    ///
    /// Returns `None` if any part of watching has failed, and there will not be any more. All of
    /// it stops, as otherwise a failure would look the same as nothing being broadcast.
    pub async fn recv(&mut self) -> Option<BroadcastEvent> {
        self.events.recv().await
    }
}

/// Every address that a broadcast to this host could have been sent to
///
/// Searches share a port with any server here. Listening only on these, and not on every
/// address, means that we never receive something that was sent only to the server.
fn broadcast_addresses() -> BTreeSet<Ipv4Addr> {
    datalink::interfaces()
        .into_iter()
        .flat_map(|i| i.ips)
        .filter_map(|network| match (network.ip(), network.broadcast()) {
            // An interface without broadcast can have only its own address
            (IpAddr::V4(ip), IpAddr::V4(broadcast)) if ip != broadcast => Some(broadcast),
            _ => None,
        })
        .chain([Ipv4Addr::BROADCAST])
        .collect()
}

/// Run part of watching until `stop`, which it also triggers if it ends by itself
fn spawn_watching(task: impl Future<Output = ()> + Send + 'static, stop: &CancellationToken) {
    let stop = stop.clone();
    tokio::spawn(async move {
        let _stop_others = stop.clone().drop_guard();
        stop.run_until_cancelled(task).await;
    });
}

/// Can we carry on after this? Some platforms report that an earlier send did not arrive
fn is_transient(error: &io::Error) -> bool {
    matches!(
        error.kind(),
        ErrorKind::Interrupted | ErrorKind::ConnectionReset | ErrorKind::ConnectionRefused
    )
}

async fn watch_searches(socket: UdpSocket, events: mpsc::Sender<BroadcastEvent>) {
    let mut buf = vec![0; 0xFFFF];
    loop {
        let (size, from) = match socket.recv_from(&mut buf).await {
            Ok(received) => received,
            Err(e) if is_transient(&e) => continue,
            Err(e) => {
                warn!("Can no longer watch for searches: {e}");
                return;
            }
        };
        let names: Vec<_> = match parse_search_packet(&buf[..size]) {
            Ok(searches) => searches.into_iter().map(|s| s.channel_name).collect(),
            Err(e) => {
                debug!("Ignoring something from {from} that is not a search: {e}");
                continue;
            }
        };
        if !names.is_empty()
            && events
                .send(BroadcastEvent::Search { from, names })
                .await
                .is_err()
        {
            return;
        }
    }
}

async fn watch_beacons(
    socket: UdpSocket,
    mut repeater: RepeaterKeeper,
    events: mpsc::Sender<BroadcastEvent>,
) {
    let mut buf = vec![0; 0xFFFF];
    let mut register_at = Instant::now();
    loop {
        let (size, from) = select! {
            _ = tokio::time::sleep_until(register_at) => {
                register_at = Instant::now() + repeater.register(&socket).await;
                continue;
            }
            received = socket.recv_from(&mut buf) => match received {
                Ok(received) => received,
                Err(e) if is_transient(&e) => continue,
                Err(e) => {
                    warn!("Can no longer watch for beacons: {e}");
                    return;
                }
            }
        };
        for (server, _) in repeater.receive(&buf[..size], from) {
            if events
                .send(BroadcastEvent::Beacon { server })
                .await
                .is_err()
            {
                return;
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::{BroadcastEvent, BroadcastWatcher, BroadcastWatcherBuilder};
    use crate::{
        Repeater, ServerBuilder,
        client::RepeaterMode,
        messages::{AsBytes, RsrvIsUp, Search, Version},
        providers::IntercomProvider,
    };
    use std::{
        net::{Ipv4Addr, SocketAddr},
        time::Duration,
    };
    use tokio::{net::UdpSocket, time::timeout};

    const LIMIT: Duration = Duration::from_secs(5);
    /// Broadcasts to this do not leave the host
    const LOCAL_BROADCAST: Ipv4Addr = Ipv4Addr::new(127, 255, 255, 255);

    async fn local_socket() -> UdpSocket {
        UdpSocket::bind((Ipv4Addr::LOCALHOST, 0)).await.unwrap()
    }

    async fn unused_port() -> u16 {
        let socket = UdpSocket::bind((Ipv4Addr::UNSPECIFIED, 0)).await.unwrap();
        socket.local_addr().unwrap().port()
    }

    async fn watcher(search_port: u16, repeater_port: u16) -> BroadcastWatcher {
        BroadcastWatcherBuilder::new()
            .search_port(search_port)
            .repeater_mode(RepeaterMode::NoLaunch)
            .repeater_port(repeater_port)
            .start()
            .await
            .unwrap()
    }

    async fn next(watcher: &mut BroadcastWatcher) -> BroadcastEvent {
        timeout(LIMIT, watcher.recv())
            .await
            .expect("nothing was seen")
            .unwrap()
    }

    fn search(name: &str) -> Vec<u8> {
        let mut packet = Version::default().as_bytes();
        let search = Search {
            channel_name: name.to_string(),
            ..Default::default()
        };
        packet.extend(search.as_bytes());
        packet
    }

    #[tokio::test]
    async fn shares_searches_with_a_server() {
        for watcher_first in [false, true] {
            let port = unused_port().await;
            let start_server = async || {
                let mut provider = IntercomProvider::new();
                let _pv = provider.add_pv("TEST", 1i32).unwrap();
                ServerBuilder::new(provider)
                    .beacons(false)
                    .connection_port(0)
                    .search_port(port)
                    .start()
                    .await
                    .unwrap()
            };
            let (mut watcher, _server) = if watcher_first {
                let watcher = watcher(port, unused_port().await).await;
                (watcher, start_server().await)
            } else {
                let server = start_server().await;
                (watcher(port, unused_port().await).await, server)
            };
            let mut buf = [0; 1000];
            // Which of the sockets sharing a port gets something depends on who sent it
            for _ in 0..16 {
                let client = local_socket().await;
                client.set_broadcast(true).unwrap();
                for address in [Ipv4Addr::LOCALHOST, LOCAL_BROADCAST] {
                    client
                        .send_to(&search("TEST"), (address, port))
                        .await
                        .unwrap();
                    timeout(LIMIT, client.recv(&mut buf))
                        .await
                        .unwrap_or_else(|_| panic!("server did not get search to {address}"))
                        .unwrap();
                    // The server ignores repeated searches
                    tokio::time::sleep(Duration::from_millis(5)).await;
                }
                let expected = BroadcastEvent::Search {
                    from: client.local_addr().unwrap(),
                    names: vec!["TEST".to_string()],
                };
                assert_eq!(next(&mut watcher).await, expected);
            }
            let more = timeout(Duration::from_millis(100), watcher.recv()).await;
            assert!(more.is_err(), "took a search that was for the server");
        }
    }

    #[tokio::test]
    async fn sees_beacons_with_or_without_a_repeater() {
        for existing in [true, false] {
            let port = unused_port().await;
            if existing {
                tokio::spawn(Repeater::bind(port).await.unwrap().run());
            }
            // The second has to share whatever repeater the first one uses
            let search_ports = [unused_port().await, unused_port().await];
            let mut watchers = [
                watcher(search_ports[0], port).await,
                watcher(search_ports[1], port).await,
            ];
            // They might have to try registering again
            tokio::time::sleep(Duration::from_millis(1500)).await;
            let server = local_socket().await;
            // Another test can be given the same port, so this has to ignore any searches
            server.set_broadcast(true).unwrap();
            for search_port in search_ports {
                server
                    .send_to(&search("STRAY"), (LOCAL_BROADCAST, search_port))
                    .await
                    .unwrap();
            }
            let beacon = RsrvIsUp {
                server_port: 1234,
                ..Default::default()
            };
            let mut packet = beacon.as_bytes();
            packet.extend([0xFF; 7]);
            for bad in [&[][..], &[0xFF; 20], &packet] {
                server
                    .send_to(bad, (Ipv4Addr::LOCALHOST, port))
                    .await
                    .unwrap();
            }
            let expected = BroadcastEvent::Beacon {
                server: SocketAddr::from((Ipv4Addr::LOCALHOST, 1234)),
            };
            for watcher in &mut watchers {
                let mut event = next(watcher).await;
                while matches!(event, BroadcastEvent::Search { .. }) {
                    event = next(watcher).await;
                }
                assert_eq!(event, expected);
            }
        }
    }

    /// A socket that fails to receive, because what it gets is not from an IP address
    #[cfg(unix)]
    fn broken_socket() -> UdpSocket {
        use std::os::{fd::OwnedFd, unix::net::UnixDatagram};

        let (socket, other) = UnixDatagram::pair().unwrap();
        socket.set_nonblocking(true).unwrap();
        other.send(b"x").unwrap();
        UdpSocket::from_std(OwnedFd::from(socket).into()).unwrap()
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn ends_if_any_part_fails() {
        for beacons_fail in [true, false] {
            let (search, beacons) = if beacons_fail {
                (local_socket().await, broken_socket())
            } else {
                (broken_socket(), local_socket().await)
            };
            let mut watcher = BroadcastWatcherBuilder::new()
                .repeater_mode(RepeaterMode::RegisterOnly)
                .repeater_port(unused_port().await)
                .watch(vec![search, local_socket().await], beacons);
            let event = timeout(LIMIT, watcher.recv())
                .await
                .unwrap_or_else(|_| panic!("did not end, with beacons_fail = {beacons_fail}"));
            assert_eq!(event, None);
        }
    }

    #[tokio::test]
    async fn ignores_things_that_are_not_searches() {
        let port = unused_port().await;
        let mut watcher = watcher(port, unused_port().await).await;
        let client = local_socket().await;
        client.set_broadcast(true).unwrap();
        for packet in [vec![], vec![0xFF; 20], vec![0; 3], search("TEST")] {
            client
                .send_to(&packet, (LOCAL_BROADCAST, port))
                .await
                .unwrap();
        }
        let BroadcastEvent::Search { names, .. } = next(&mut watcher).await else {
            panic!("not a search");
        };
        assert_eq!(names, ["TEST"]);
    }
}
