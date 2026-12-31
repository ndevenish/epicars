//! Settings from the EPICS environment variables

use num::{FromPrimitive, traits::WrappingAdd};
use pnet::datalink;
use socket2::{Domain, Protocol, Type};
use std::{
    env,
    io::{self},
    net::{Ipv4Addr, SocketAddr, ToSocketAddrs},
};
use tokio::net::UdpSocket;
use tracing::{debug, warn};

#[cfg(feature = "ca")]
use crate::{Client, ClientBuilder, Provider, ServerBuilder, ServerHandle, client::RepeaterMode};
#[cfg(feature = "ca")]
use tracing::info;

pub(crate) fn new_reusable_udp_socket<T: ToSocketAddrs>(address: T) -> io::Result<UdpSocket> {
    let socket = socket2::Socket::new(Domain::IPV4, Type::DGRAM, Some(Protocol::UDP))?;
    socket.set_reuse_port(true)?;
    socket.set_reuse_address(true)?;
    socket.set_nonblocking(true)?;
    let addr = address.to_socket_addrs()?.next().unwrap();
    socket.bind(&addr.into())?;
    UdpSocket::from_std(std::net::UdpSocket::from(socket))
}

/// Increments a mutable reference in place, and returns the original value
pub(crate) fn wrapping_inplace_add<T: WrappingAdd + FromPrimitive + Copy>(value: &mut T) -> T {
    let id = *value;
    *value = value.wrapping_add(&T::from_u8(1).unwrap());
    id
}

/// Get the server listen port, either from environment or default 5064
pub fn get_default_server_port() -> u16 {
    env::var("EPICS_CA_SERVER_PORT")
        .ok()
        .and_then(|v| v.parse::<u16>().ok())
        .unwrap_or(5064u16)
        .max(5000u16)
}

/// Get the beacon broadcast port, either from environment or default 5065
pub fn get_default_beacon_port() -> u16 {
    env::var("EPICS_CA_REPEATER_PORT")
        .ok()
        .and_then(|v| v.parse::<u16>().ok())
        .unwrap_or(5065u16)
        .max(5000u16)
}

/// Get the target list of broadcast IPs, by reading the environment and interfaces
///
/// Hostnames are resolved if in the environment setting, so this will re-resolve
pub fn get_target_broadcast_ips(default_search_port: u16) -> Vec<SocketAddr> {
    // let interfaces = ;
    let mut ips = Vec::new();
    // Work out if we want to automatically include all local broadcast
    let use_auto_address = env::var("EPICS_CA_AUTO_ADDR_LIST")
        .map(|v| !v.eq_ignore_ascii_case("no"))
        .unwrap_or(true);
    if use_auto_address {
        ips.extend(
            datalink::interfaces()
                .into_iter()
                .filter(|i| !i.is_loopback())
                .flat_map(|i| i.ips.into_iter())
                .filter(|i| i.is_ipv4())
                .flat_map(|f| (f.broadcast(), default_search_port).to_socket_addrs())
                .flatten(),
        );
    }
    if let Ok(addr_list) = env::var("EPICS_CA_ADDR_LIST") {
        for add in addr_list.split_ascii_whitespace() {
            if add.contains(":") {
                match add.to_socket_addrs() {
                    Ok(addr) => {
                        debug!("Adding search IP: {add} => {addr:?}");
                        ips.extend(addr);
                    }
                    Err(e) => {
                        warn!("Failed to convert '{add}' to address: {e}");
                        continue;
                    }
                }
            } else {
                match (add, default_search_port).to_socket_addrs() {
                    Ok(addr) => {
                        debug!("Adding search IP: {add} => {addr:?}");
                        ips.extend(addr);
                    }
                    Err(e) => {
                        warn!("Failed to convert '{add}' to address: {e}");
                        continue;
                    }
                }
            }
        }
    }
    // The user might have explicitly requested some
    ips
}

/// Get how many seconds to wait for a server to answer, from `EPICS_CA_CONN_TMO` or 30
pub fn get_default_connection_timeout() -> f32 {
    env::var("EPICS_CA_CONN_TMO")
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(30.0f32)
        .max(0.1f32)
}

/// Get the seconds between beacons, from `EPICS_CA_BEACON_PERIOD` or 15
pub fn get_default_beacon_period() -> f32 {
    env::var("EPICS_CA_BEACON_PERIOD")
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(15.0f32)
        .max(0.1f32)
}

/// Get the most seconds between searches, from `EPICS_CA_MAX_SEARCH_PERIOD` or 300
///
/// The client does not use this yet.
pub fn get_default_max_search_interval() -> f32 {
    env::var("EPICS_CA_MAX_SEARCH_PERIOD")
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(300.0f32)
        .max(60f32)
}

/// Create a client and server instance, connected to each other via random port
///
/// Useful for testing
#[doc(hidden)]
#[cfg(feature = "ca")]
pub async fn connected_client_server<T>(provider: T) -> (Client, ServerHandle)
where
    T: Provider,
{
    let server = ServerBuilder::new(provider)
        .connection_port(0)
        .search_port(0)
        .beacons(false)
        .start()
        .await
        .unwrap();
    info!(
        "Server ports: {} {}",
        server.connection_port(),
        server.search_port()
    );
    let client = ClientBuilder::new()
        .search_port(server.search_port())
        .broadcast_to(vec![(Ipv4Addr::LOCALHOST, server.search_port()).into()])
        // This server has no beacons, so leave the rest of the host alone
        .repeater_mode(RepeaterMode::RegisterOnly)
        .start()
        .await
        .unwrap();
    (client, server)
}

/// Test utilities
#[cfg(all(test, feature = "ca"))]
#[allow(missing_docs)]
pub mod test {
    use core::panic;
    use std::{
        collections::HashSet,
        net::SocketAddr,
        pin::Pin,
        sync::{Arc, Mutex},
        task::{Context, Poll},
        time::Duration,
    };

    use crate::{
        Provider, ServerBuilder, ServerHandle,
        dbr::{Dbr, DbrType},
        messages::{
            AsBytes, ClientMessage, ClientName, CreateChannel, HostName, Message, Version,
            parse_search_packet,
        },
        providers::{ErrorCondition, IntercomProvider, MonitorMask, SubscriberId},
        value::{Value, meta::Meta},
    };
    use futures::{sink::SinkExt, stream};
    use futures_sink::Sink;
    use tokio::{
        io::{AsyncRead, AsyncWrite, ReadHalf, WriteHalf, split},
        net::{TcpStream, UdpSocket},
        sync::{broadcast, mpsc},
    };
    use tokio_stream::{Stream, StreamExt};
    use tokio_util::codec::{Decoder, Encoder, FramedRead, FramedWrite};

    /// Convenience class to hold separate write/read frame decoders
    pub struct SplitFramed<T, D, E>
    where
        T: AsyncRead + AsyncWrite,
    {
        write: FramedWrite<tokio::io::WriteHalf<T>, E>,
        read: FramedRead<tokio::io::ReadHalf<T>, D>,
    }
    impl<T, D, E> SplitFramed<T, D, E>
    where
        T: AsyncRead + AsyncWrite,
        D: Decoder,
        E: Encoder<E>,
    {
        fn new(stream: T, decoder: D, encoder: E) -> SplitFramed<T, D, E> {
            let (tcp_rx, tcp_tx) = split(stream);
            SplitFramed {
                write: FramedWrite::new(tcp_tx, encoder),
                read: FramedRead::new(tcp_rx, decoder),
            }
        }
    }
    impl<T, D, E> Stream for SplitFramed<T, D, E>
    where
        T: AsyncRead + AsyncWrite,
        FramedRead<ReadHalf<T>, D>: Stream,
    {
        type Item = <FramedRead<ReadHalf<T>, D> as Stream>::Item;

        fn poll_next(
            mut self: std::pin::Pin<&mut Self>,
            cx: &mut std::task::Context<'_>,
        ) -> std::task::Poll<Option<Self::Item>> {
            Pin::new(&mut self.read).poll_next(cx)
        }
    }

    impl<T, D, E, Message> Sink<Message> for SplitFramed<T, D, E>
    where
        T: AsyncRead + AsyncWrite,
        FramedWrite<WriteHalf<T>, E>: Sink<Message>,
    {
        type Error = <FramedWrite<WriteHalf<T>, E> as Sink<Message>>::Error;

        fn poll_ready(
            mut self: Pin<&mut Self>,
            cx: &mut Context<'_>,
        ) -> Poll<Result<(), Self::Error>> {
            Pin::new(&mut self.write).poll_ready(cx)
        }

        fn start_send(mut self: Pin<&mut Self>, item: Message) -> Result<(), Self::Error> {
            Pin::new(&mut self.write).start_send(item)
        }

        fn poll_flush(
            mut self: Pin<&mut Self>,
            cx: &mut Context<'_>,
        ) -> Poll<Result<(), Self::Error>> {
            Pin::new(&mut self.write).poll_flush(cx)
        }

        fn poll_close(
            mut self: Pin<&mut Self>,
            cx: &mut Context<'_>,
        ) -> Poll<Result<(), Self::Error>> {
            Pin::new(&mut self.write).poll_close(cx)
        }
    }

    pub async fn bare_test_client(port: u16) -> SplitFramed<TcpStream, ClientMessage, Message> {
        // let (tcp_rx, tcp_tx) = split(TcpStream::connect(server).await.unwrap());

        let addr: SocketAddr = ([127, 0, 0, 1], port).into();
        // let mut reader = tokio_util::codec::FramedRead::new(tcp_rx, ClientMessage::default());
        SplitFramed::new(
            TcpStream::connect(addr).await.unwrap(),
            ClientMessage::default(),
            Message::default(),
        )
    }

    /// Wait for a search, and answer that the PVs are on a TCP port of this host
    ///
    /// This ignores anything else. Tests run at the same time, so this port could have belonged
    /// to another one that something is still sending to.
    pub async fn answer_search(socket: &UdpSocket, port: impl Fn() -> u16) {
        let mut buf = vec![0; 0xFFFF];
        let (searches, from) = loop {
            let (size, from) = socket.recv_from(&mut buf).await.unwrap();
            if let Ok(searches) = parse_search_packet(&buf[..size]) {
                break (searches, from);
            }
        };
        for search in searches {
            let mut reply = Version::default().as_bytes();
            reply.extend(search.respond(None, port(), true).as_bytes());
            // The client could have gone by now
            let _ = socket.send_to(&reply, from).await;
        }
    }

    pub async fn test_server<T>(provider: T) -> ServerHandle
    where
        T: Provider,
    {
        ServerBuilder::new(provider)
            .connection_port(0)
            .search_port(0)
            .beacons(false)
            .start()
            .await
            .unwrap()
    }

    /// Keeps track of which subscriptions have not been cancelled
    #[derive(Clone, Default)]
    pub struct SubscriptionTracker {
        pub inner: IntercomProvider,
        open: Arc<Mutex<HashSet<SubscriberId>>>,
    }
    impl SubscriptionTracker {
        pub fn open(&self) -> HashSet<SubscriberId> {
            self.open.lock().unwrap().clone()
        }
        pub async fn wait_until_none_open(&self) {
            let none_open = async {
                while !self.open().is_empty() {
                    tokio::time::sleep(Duration::from_millis(10)).await;
                }
            };
            tokio::time::timeout(Duration::from_secs(2), none_open)
                .await
                .expect("a subscription was not cancelled");
        }
    }
    impl Provider for SubscriptionTracker {
        fn provides(&self, pv_name: &str) -> bool {
            self.inner.provides(pv_name)
        }
        fn read_value(&self, pv_name: &str, kind: Option<DbrType>) -> Result<Dbr, ErrorCondition> {
            self.inner.read_value(pv_name, kind)
        }
        fn monitor_value(
            &mut self,
            pv_name: &str,
            data_type: DbrType,
            data_count: usize,
            mask: MonitorMask,
            trigger: mpsc::Sender<String>,
        ) -> Result<(SubscriberId, broadcast::Receiver<(Value, Meta)>), ErrorCondition> {
            let result = self
                .inner
                .monitor_value(pv_name, data_type, data_count, mask, trigger)?;
            self.open.lock().unwrap().insert(result.0);
            Ok(result)
        }
        fn cancel_monitor_value(
            &mut self,
            pv_name: &str,
            subscriber: SubscriberId,
            data_type: DbrType,
            data_count: usize,
        ) {
            let known = self.open.lock().unwrap().remove(&subscriber);
            assert!(known, "cancelled a subscription that was not open");
            self.inner
                .cancel_monitor_value(pv_name, subscriber, data_type, data_count);
        }
    }

    impl<T, D> SplitFramed<T, ClientMessage, D>
    where
        T: AsyncRead + AsyncWrite,
        D: Encoder<Message>,
        <D as Encoder<Message>>::Error: std::error::Error + Send + Sync + 'static,
    {
        /// Send less than a complete message to exercise incremental reads.
        pub async fn write_fragment(&mut self, bytes: &[u8]) {
            use tokio::io::AsyncWriteExt;
            self.write.get_mut().write_all(bytes).await.unwrap();
        }

        pub async fn send_messages<I>(&mut self, messages: I) -> anyhow::Result<()>
        where
            I: IntoIterator<Item = Message>,
        {
            let mut stream = stream::iter(messages.into_iter().map(Ok));
            self.send_all(&mut stream).await?;
            Ok(())
        }

        pub async fn do_handshake(&mut self) -> anyhow::Result<()> {
            self.send_messages([
                Version::default().into(),
                ClientName::new("testclient").into(),
                HostName::new("test-hostname").into(),
            ])
            .await
            .unwrap();

            let ClientMessage::Version(_) = self.next().await.unwrap().unwrap() else {
                panic!("Didn't get expected version packet");
            };
            Ok(())
        }
        pub async fn create_channel(&mut self, name: &str, client_id: u32) -> u32 {
            self.send(
                CreateChannel {
                    client_id,
                    channel_name: name.to_string(),
                    ..Default::default()
                }
                .into(),
            )
            .await
            .unwrap();
            // Skip the access rights
            self.next().await.unwrap().unwrap();
            let ClientMessage::CreateChannelResponse(chan) = self.next().await.unwrap().unwrap()
            else {
                panic!("Failed to connect to channel");
            };
            chan.server_id
        }
    }
}
