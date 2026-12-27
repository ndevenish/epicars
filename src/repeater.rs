//! Passing beacons on to every CA client on a host
use std::{
    collections::HashSet,
    io::{self, ErrorKind},
    net::{IpAddr, Ipv4Addr, SocketAddr},
    time::Duration,
};
use tokio::{net::UdpSocket, select};
use tracing::{debug, trace, warn};

use crate::messages::{AsBytes, RepeaterConfirm};

/// How often to check whether clients are still there
const CLIENT_CHECK_PERIOD: Duration = Duration::from_secs(30);

const HEADER_SIZE: usize = 16;
const RSRV_IS_UP: u16 = 13;
const REPEATER_REGISTER: u16 = 24;

/// A CA repeater
///
/// Servers announce themselves with beacons, that are sent to a single UDP port (5065, unless
/// `EPICS_CA_REPEATER_PORT` is set). Only one program on each host can listen to that, so
/// it is expected to pass them on to all of the CA clients there, no matter what those are
/// written with. This does the same job as `caRepeater` from epics-base.
///
/// A [`Client`](crate::Client) uses this by itself if it needs to, see
/// [`RepeaterMode`](crate::client::RepeaterMode). To always have one running, use the
/// `epicars-repeater` program.
#[derive(Debug)]
pub struct Repeater {
    socket: UdpSocket,
    clients: HashSet<SocketAddr>,
}

impl Repeater {
    /// Take the port, without yet doing anything with it
    ///
    /// Fails with [`ErrorKind::AddrInUse`] if there is already a repeater.
    pub async fn bind(port: u16) -> io::Result<Repeater> {
        // This must never share the port: only one of the sockets doing so would get each
        // registration, so some clients could not use either of them.
        Ok(Repeater {
            socket: UdpSocket::bind((Ipv4Addr::UNSPECIFIED, port)).await?,
            clients: HashSet::new(),
        })
    }

    /// Pass on beacons, until something goes wrong that we cannot recover from
    pub async fn run(mut self) -> io::Result<()> {
        let mut check = tokio::time::interval(CLIENT_CHECK_PERIOD);
        let mut buf = vec![0; 0xFFFF];
        loop {
            select! {
                _ = check.tick() => self.forget_missing_clients(),
                received = self.socket.recv_from(&mut buf) => match received {
                    Ok((size, from)) => self.handle_packet(&mut buf[..size], from).await,
                    // Some platforms report here that an earlier send did not arrive
                    Err(e) if matches!(
                        e.kind(),
                        ErrorKind::Interrupted
                            | ErrorKind::ConnectionReset
                            | ErrorKind::ConnectionRefused
                    ) => (),
                    Err(e) => return Err(e),
                },
            }
        }
    }

    async fn handle_packet(&mut self, packet: &mut [u8], from: SocketAddr) {
        if packet.is_empty() {
            // How very old clients register
            self.register(from).await;
            return;
        }
        let mut to_forward = Vec::with_capacity(packet.len());
        let mut rest = packet;
        while rest.len() >= HEADER_SIZE {
            let payload_size = u16::from_be_bytes([rest[2], rest[3]]) as usize;
            let size = (HEADER_SIZE + payload_size).min(rest.len());
            let (message, after) = rest.split_at_mut(size);
            rest = after;
            match u16::from_be_bytes([message[0], message[1]]) {
                REPEATER_REGISTER => {
                    self.register(from).await;
                    continue;
                }
                // The server usually leaves out its address, for us to fill in, as clients
                // will only see that this came from us
                RSRV_IS_UP if message[12..16] == [0; 4] => {
                    if let IpAddr::V4(ip) = from.ip() {
                        message[12..16].copy_from_slice(&ip.octets());
                    }
                }
                _ => (),
            }
            to_forward.extend_from_slice(message);
        }
        if !to_forward.is_empty() {
            self.forward(&to_forward, from).await;
        }
    }

    async fn register(&mut self, client: SocketAddr) {
        // We can only have an address if it belongs to this host
        if std::net::UdpSocket::bind((client.ip(), 0)).is_err() {
            debug!("Ignoring registration from {client}, which is a different host");
            return;
        }
        if self.clients.insert(client) {
            debug!("Registered client {client}");
        }
        let confirm = RepeaterConfirm {
            repeater_ip: Ipv4Addr::LOCALHOST,
        };
        if let Err(e) = self.socket.send_to(&confirm.as_bytes(), client).await {
            debug!("Could not confirm registration of {client}: {e}");
        }
    }

    async fn forward(&mut self, packet: &[u8], from: SocketAddr) {
        trace!("Forwarding {} bytes from {from}", packet.len());
        let mut failed = false;
        for client in self.clients.iter().filter(|c| **c != from) {
            if let Err(e) = self.socket.send_to(packet, client).await {
                debug!("Could not forward to {client}: {e}");
                failed = true;
            }
        }
        if failed {
            self.forget_missing_clients();
        }
    }

    /// Sending to a client that has gone does not reliably fail, so see if its port is free
    fn forget_missing_clients(&mut self) {
        self.clients.retain(|client| {
            match std::net::UdpSocket::bind((Ipv4Addr::UNSPECIFIED, client.port())) {
                Ok(_) => {
                    debug!("Client {client} has gone");
                    false
                }
                Err(e) if e.kind() == ErrorKind::AddrInUse => true,
                Err(e) => {
                    warn!("Could not check whether {client} is still there: {e}");
                    true
                }
            }
        });
    }
}

#[cfg(test)]
mod tests {
    use super::Repeater;
    use crate::messages::{AsBytes, CAMessage, RepeaterConfirm, RepeaterRegister, RsrvIsUp};
    use std::{
        net::{Ipv4Addr, SocketAddr},
        time::Duration,
    };
    use tokio::{net::UdpSocket, time::timeout};

    async fn receive(socket: &UdpSocket) -> Option<Vec<u8>> {
        let mut buf = vec![0; 1000];
        let received = timeout(Duration::from_millis(500), socket.recv_from(&mut buf)).await;
        received.ok().map(|r| buf[..r.unwrap().0].to_vec())
    }

    async fn local_socket() -> UdpSocket {
        UdpSocket::bind((Ipv4Addr::LOCALHOST, 0)).await.unwrap()
    }

    async fn repeater() -> (Repeater, SocketAddr) {
        let repeater = Repeater::bind(0).await.unwrap();
        let port = repeater.socket.local_addr().unwrap().port();
        (repeater, (Ipv4Addr::LOCALHOST, port).into())
    }

    fn register() -> Vec<u8> {
        let client_ip = Ipv4Addr::LOCALHOST;
        RepeaterRegister { client_ip }.as_bytes()
    }

    #[tokio::test]
    async fn test_beacons_reach_every_client() {
        let (repeater, address) = repeater().await;
        // Nothing else can take the port
        assert!(Repeater::bind(address.port()).await.is_err());
        tokio::spawn(repeater.run());

        let clients = [local_socket().await, local_socket().await];
        for (client, message) in clients.iter().zip([register(), Vec::new()]) {
            client.send_to(&message, address).await.unwrap();
            let reply = receive(client).await.expect("no confirmation");
            RepeaterConfirm::parse(&reply).unwrap();
        }

        let server = local_socket().await;
        let given = Ipv4Addr::new(192, 168, 1, 5);
        let mut packet = Vec::new();
        for server_ip in [None, Some(given)] {
            let beacon = RsrvIsUp {
                server_port: 5064,
                beacon_id: 7,
                server_ip,
                ..Default::default()
            };
            packet.extend(beacon.as_bytes());
        }
        server.send_to(&packet, address).await.unwrap();
        for client in &clients {
            let packet = receive(client).await.expect("no beacon");
            let (rest, first) = RsrvIsUp::parse(&packet).unwrap();
            let (rest, second) = RsrvIsUp::parse(rest).unwrap();
            assert!(rest.is_empty());
            assert_eq!((first.server_port, first.beacon_id), (5064, 7));
            assert_eq!(first.server_ip, Some(Ipv4Addr::LOCALHOST));
            assert_eq!(second.server_ip, Some(given));
        }
        assert!(receive(&server).await.is_none(), "it never registered");
    }

    #[tokio::test]
    async fn test_nonsense_is_survived() {
        let (repeater, address) = repeater().await;
        tokio::spawn(repeater.run());
        let client = local_socket().await;
        let mut overlong = vec![0xFF; 20];
        overlong[..2].copy_from_slice(&[0, 13]);
        for packet in [vec![1], vec![0xFF; 15], overlong, vec![0; 40]] {
            client.send_to(&packet, address).await.unwrap();
        }
        client.send_to(&register(), address).await.unwrap();
        receive(&client).await.expect("no confirmation");
    }

    #[tokio::test]
    async fn test_missing_clients_are_forgotten() {
        let (mut repeater, _) = repeater().await;
        let (stays, goes) = (local_socket().await, local_socket().await);
        for client in [&stays, &goes] {
            repeater.register(client.local_addr().unwrap()).await;
        }
        repeater.register("192.0.2.1:5000".parse().unwrap()).await;
        assert_eq!(repeater.clients.len(), 2, "one is not on this host");
        drop(goes);
        repeater.forget_missing_clients();
        assert!(
            repeater
                .clients
                .into_iter()
                .eq([stays.local_addr().unwrap()])
        );
    }
}
