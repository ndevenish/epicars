#![allow(dead_code)]

use core::panic;
use pnet::datalink;
use std::{
    collections::HashMap,
    io::{self, Cursor},
    net::{IpAddr, Ipv4Addr, SocketAddr},
    num::NonZeroUsize,
    time::{Duration, Instant},
};
use tokio::{
    io::AsyncWriteExt,
    net::{TcpListener, TcpStream, UdpSocket},
    select,
    sync::{
        broadcast::{self, error::TryRecvError},
        mpsc, oneshot,
    },
    task::{JoinHandle, JoinSet},
};
use tokio_stream::StreamExt;
use tokio_util::{codec::FramedRead, sync::CancellationToken};
use tracing::{debug, error, trace, warn};

use crate::{
    dbr::{Dbr, DbrCategory, DbrType},
    messages::{
        self, AccessRights, AsBytes, CAMessage, CreateChannel, CreateChannelResponse, ECAError,
        ErrorCondition, EventAddResponse, Message, MessageError, MonitorMask, RawMessageDecoder,
        ReadNotify, ReadNotifyResponse, WriteNotify, parse_search_packet,
    },
    providers::{Provider, SubscriberId},
    utils::{
        get_default_beacon_period, get_default_beacon_port, get_default_server_port,
        new_reusable_udp_socket,
    },
    value::{Value, meta::Meta},
};

/// Serve data to CA clients by managing the Circuit/Channel lifecycles and interfacing with [`Provider`].
pub struct Server<L: Provider> {
    /// Broadcast port to sent beacons
    beacon_port: u16,
    /// Port to receive search queries on
    search_port: u16,
    /// Port to receive connections on, if specified
    connection_port: Option<u16>,
    /// The beacon ID of the last beacon broadcast
    beacon_id: u32,
    next_circuit_id: u64,
    circuits: Vec<Circuit<L>>,
    shutdown: CancellationToken,
    library_provider: L,
    tasks: JoinSet<Result<(), io::Error>>,
    lifecycle_events: broadcast::Sender<ServerEvent>,
}

impl<L: Provider> Default for Server<L> {
    fn default() -> Self {
        Self {
            beacon_port: Default::default(),
            search_port: Default::default(),
            connection_port: Default::default(),
            beacon_id: Default::default(),
            next_circuit_id: Default::default(),
            circuits: Default::default(),
            shutdown: Default::default(),
            library_provider: Default::default(),
            tasks: Default::default(),
            lifecycle_events: broadcast::Sender::new(1024),
        }
    }
}
/// Control a running [`Server`]
///
/// The server stops when this is dropped, so keep it for as long as you want to serve PVs.
pub struct ServerHandle {
    cancel: CancellationToken,
    handle: JoinHandle<Result<(), io::Error>>,
    events: broadcast::Receiver<ServerEvent>,
    /// Connection and Search ports this server has launched with
    ports: (u16, u16),
}

impl ServerHandle {
    /// Wait for the server to stop, which it only does if told to or after an error
    pub async fn join(&mut self) -> Result<(), io::Error> {
        (&mut self.handle).await.unwrap()
    }

    /// Stop the server, and wait for it to finish
    pub async fn stop(mut self) -> Result<(), io::Error> {
        self.cancel.cancel();
        self.join().await
    }

    /// Get a subscriber to server events
    pub fn listen_to_events(&self) -> broadcast::Receiver<ServerEvent> {
        self.events.resubscribe()
    }
    /// Get the actual port this server accepts connections on
    pub fn connection_port(&self) -> u16 {
        self.ports.0
    }
    /// Get the actual port this server accepts UDP searches on
    pub fn search_port(&self) -> u16 {
        self.ports.1
    }
}

impl Drop for ServerHandle {
    fn drop(&mut self) {
        self.cancel.cancel();
    }
}

/// Lifecycle events for things that happen on the server
///
/// Get these from [`ServerHandle::listen_to_events`]. A circuit is the connection to a single
/// client, and has a channel for each PV that the client is using.
#[derive(Clone)]
pub enum ServerEvent {
    /// A client has connected
    CircuitOpened {
        /// Identifies the circuit in later events, and is not used again by this server
        id: u64,
        /// The address of the client
        peer: SocketAddr,
    },
    /// A client has disconnected, or been disconnected
    CircuitClose {
        /// The circuit of the client
        id: u64,
    },
    /// The client has fully identified themselves
    ClientIdentified {
        /// The circuit of the client
        circuit_id: u64,
        /// What the client says is the name of its host
        client_hostname: String,
        /// What the client says is the name of its user
        client_username: String,
    },
    /// Client has opened a channel to a specific PV
    CreateChannel {
        /// The circuit of the client
        circuit_id: u64,
        /// Identifies the channel, but only within this circuit
        channel_id: u32,
        /// The name of the PV
        channel_name: String,
    },
    /// A client has closed a channel. There is no event for this if it disconnects instead
    ClearChannel {
        /// The circuit of the client
        circuit_id: u64,
        /// Identifies the channel, but only within this circuit
        channel_id: u32,
    },
    /// A Client has attempted to read a PV
    Read {
        /// The circuit of the client
        circuit_id: u64,
        /// Identifies the channel, but only within this circuit
        channel_id: u32,
        /// Whether this worked
        success: bool,
    },
    /// A client has attempted to write to a PV
    Write {
        /// The circuit of the client
        circuit_id: u64,
        /// Identifies the channel, but only within this circuit
        channel_id: u32,
        /// Whether this worked
        success: bool,
    },
    /// A client has subscribed to events
    Subscribe {
        /// The circuit of the client
        circuit_id: u64,
        /// Identifies the channel, but only within this circuit
        channel_id: u32,
    },
    /// A client has unsubscribed from events
    Unsubscribe {
        /// The circuit of the client
        circuit_id: u64,
        /// Identifies the channel, but only within this circuit
        channel_id: u32,
    },
}

fn get_broadcast_ips() -> Vec<Ipv4Addr> {
    datalink::interfaces()
        .into_iter()
        .filter(|i| !i.is_loopback())
        .flat_map(|i| i.ips.into_iter())
        .filter_map(|i| match i.broadcast() {
            IpAddr::V4(broadcast_ip) => Some(broadcast_ip),
            _ => None,
        })
        .collect()
}

/// Try to bind a specific port, or if not supplied the default, or a random port if that fails.
async fn try_bind_ports(
    request_port: Option<u16>,
) -> Result<tokio::net::TcpListener, std::io::Error> {
    match request_port {
        None => {
            // Try binding the default port on TCP (usually 5064)
            if let Ok(socket) =
                tokio::net::TcpListener::bind(("0.0.0.0", get_default_server_port())).await
            {
                return Ok(socket);
            }
            tokio::net::TcpListener::bind("0.0.0.0:0").await
        }
        Some(port) => tokio::net::TcpListener::bind(format!("0.0.0.0:{port}")).await,
    }
}

impl<L: Provider> Server<L> {
    async fn listen(
        mut self,
        conn_info: oneshot::Sender<(u16, u16)>,
        broadcast_beacons: bool,
    ) -> Result<(), std::io::Error> {
        // Create the TCP listener first so we know what port to advertise
        let request_port = self.connection_port;
        let connection_socket = try_bind_ports(request_port).await?;

        // Whatever we ended up with, we want to advertise
        let listen_port = connection_socket.local_addr().unwrap().port();

        let search_port = self
            .listen_for_searches(listen_port)
            .await
            .map_err(|_| std::io::Error::other("Error: Search startup failed to get port"))?;
        let _ = conn_info.send((listen_port, search_port));
        self.handle_tcp_connections(connection_socket);

        if broadcast_beacons {
            self.broadcast_beacons(listen_port).await?;
        }

        // Join all tasks, and take the first io::Error as the error to return
        let results: Vec<_> = self
            .tasks
            .join_all()
            .await
            .into_iter()
            .filter_map(Result::err)
            .collect();
        if let Some(e) = results.into_iter().next() {
            Err(e)
        } else {
            Ok(())
        }
    }

    async fn broadcast_beacons(&mut self, connection_port: u16) -> io::Result<()> {
        let beacon_port = self.beacon_port;
        let broadcast = UdpSocket::bind("0.0.0.0:0").await?;
        let cancel = self.shutdown.clone();
        let beacon_period = Duration::from_secs_f32(get_default_beacon_period());
        self.tasks.spawn(async move {
            broadcast.set_broadcast(true).unwrap();
            let mut message = messages::RsrvIsUp {
                server_port: connection_port,
                beacon_id: 0,
                ..Default::default()
            };
            loop {
                let mut writer = Cursor::new(Vec::new());
                message.write(&mut writer).unwrap();
                let message_bytes = writer.into_inner();
                let broadcast_ips = get_broadcast_ips();
                for i in broadcast_ips.iter() {
                    // Keep going, as this could just be the network going away for a while
                    if let Err(e) = broadcast
                        .send_to(message_bytes.as_slice(), (*i, beacon_port))
                        .await
                    {
                        warn!("Could not send beacon to {i}: {e}");
                    }
                }
                trace!(
                    "Broadcasting beacon {} to {} interfaces: {:?}",
                    message.beacon_id,
                    broadcast_ips.len(),
                    broadcast_ips,
                );
                message.beacon_id = message.beacon_id.wrapping_add(1);
                select! {
                    _ = tokio::time::sleep(beacon_period) => (),
                    _ = cancel.cancelled() => break,
                };
            }
            Ok(())
        });
        Ok(())
    }

    /// Start listening for searches, and return the bound port.
    ///
    /// If a search is successful, the searcher will be sent a message
    /// indicating that they should connect to `connection_port` on this
    /// server.
    ///
    /// If the search port is successfully bound, returns the actual
    /// port that was bound to. Unless the [`Server`] was configured
    /// with a search port of `0`, this will always either fail or
    /// return the same search port. If a search port of `0` _was_
    /// configured, then a random port will be bound and returned by
    /// this Result.
    async fn listen_for_searches(
        &mut self,
        connection_port: u16,
    ) -> Result<u16, oneshot::error::RecvError> {
        let search_port = self.search_port;
        let library_provider = self.library_provider.clone();
        let cancel = self.shutdown.clone();

        let (tx, rx) = oneshot::channel();

        self.tasks.spawn(async move {
            let mut buf: Vec<u8> = vec![0; 0xFFFF];
            let listener = match new_reusable_udp_socket(format!("0.0.0.0:{search_port}")) {
                Ok(x) => x,
                Err(e) => {
                    panic!("Failed to create reusable UDP socket 0.0.0.0:{search_port}: {e}");
                }
            };
            let _ = tx.send(listener.local_addr().unwrap().port());
            debug!(
                "Listening for searches on {:?}",
                listener.local_addr().unwrap()
            );
            // Keep track of recent searches and source ports, to help reject duplicate
            // messages coming in on multiple network ports.
            let mut recent_searches: Vec<(Instant, u16, Vec<messages::Search>)> = Vec::new();

            loop {
                // Receieve a message, or cancel
                let (size, origin) = select! {
                    r = listener.recv_from(&mut buf) => r,
                    _ = cancel.cancelled() => break,
                }
                .unwrap();
                let msg_buf = &buf[..size];
                if let Ok(searches) = parse_search_packet(msg_buf) {
                    trace!("Gotten searches: {searches:?}");
                    // Handle rejection window:
                    // Drop all requests for identical PVs from the same source port
                    let rejection_window_start = Instant::now()
                        .checked_sub(Duration::from_micros(500))
                        .unwrap();
                    let mut is_duplicate = false;
                    recent_searches.retain(|(i, port, msgs)| {
                        let keep = i > &rejection_window_start;
                        if *port == origin.port() && msgs == &searches && keep {
                            is_duplicate = true;
                        }
                        keep
                    });
                    if is_duplicate {
                        continue;
                    }
                    // This isn't a duplicate search, record it in case it comes in again
                    recent_searches.push((Instant::now(), origin.port(), searches.to_vec()));

                    let mut replies = Vec::new();
                    {
                        for search in searches {
                            if library_provider.provides(&search.channel_name) {
                                replies.push(search.respond(None, connection_port, true));
                            }
                        }
                    }
                    if !replies.is_empty() {
                        let mut reply_buf = Cursor::new(Vec::new());
                        messages::Version::default().write(&mut reply_buf).unwrap();
                        for reply in &replies {
                            reply.write(&mut reply_buf).unwrap();
                        }
                        match listener.send_to(&reply_buf.into_inner(), origin).await {
                            Ok(_) => (),
                            Err(e) => {
                                warn!("Failed to send UDP socket to {origin:?}: {e}");
                            }
                        }
                        debug!("Sending {} search results", replies.len());
                    }
                } else {
                    error!("Got unparseable search message from {origin}");
                }
            }
            Ok(())
        });
        rx.await
    }

    fn handle_tcp_connections(&mut self, listener: TcpListener) {
        let library = self.library_provider.clone();
        let cancel_inner = self.shutdown.clone();
        let lifecycle = self.lifecycle_events.clone();
        self.tasks.spawn(async move {
            let mut id = 0;
            let mut tasks = JoinSet::new();
            loop {
                debug!(
                    "Waiting to accept TCP connections on {}",
                    listener.local_addr().unwrap()
                );
                let (connection, client) = match select! {
                    _ = cancel_inner.cancelled() => break,
                    x = listener.accept() => x,
                } {
                    Ok(x) => x,
                    Err(e) => {
                        warn!("Failed to accept incoming connection: {e}");
                        continue;
                    }
                };
                debug!("  Got new stream from {client}");
                let circuit_library = library.clone();
                let cancel = cancel_inner.clone();
                let inner_lifecycle = lifecycle.clone();
                tasks.spawn(async move {
                    Circuit::start(id, connection, circuit_library, cancel, inner_lifecycle).await;
                });
                id += 1;
            }
            while let Some(result) = tasks.join_next().await {
                if let Err(e) = result
                    && e.is_panic()
                {
                    debug!("Circuit Panicked! Resuming unwind");
                    std::panic::resume_unwind(e.into_panic());
                }
            }
            tasks.join_all().await;
            Ok(())
        });
    }
}

struct Circuit<L: Provider> {
    id: u64,
    last_message: Instant,
    client_version: u16,
    client_host_name: Option<String>,
    client_user_name: Option<String>,
    client_events_on: bool,
    client_addr: SocketAddr,
    library: L,
    channels: HashMap<u32, Channel>,
    next_channel_id: u32,
    monitor_value_available: mpsc::Sender<String>,
    /// For broadcasting lifecycle events
    lifecycle_events: broadcast::Sender<ServerEvent>,
}

#[derive(Debug)]
struct Channel {
    name: String,
    client_id: u32,
    server_id: u32,
    subscriptions: Vec<PVSubscription>,
}

#[derive(Debug)]
struct PVSubscription {
    data_type: DbrType,
    data_count: usize,
    subscription_id: u32,
    mask: MonitorMask,
    /// The provider's handle on this subscription, to hand back when cancelling
    subscriber: SubscriberId,
    receiver: broadcast::Receiver<(Value, Meta)>,
}

impl<L: Provider> Circuit<L> {
    async fn do_version_exchange(stream: &mut TcpStream) -> Result<u16, MessageError> {
        // Send our Version
        stream
            .write_all(messages::Version::default().as_bytes().as_ref())
            .await?;
        // Immediately receive a Version message back from the client
        Ok(match Message::read_server_message(stream).await? {
            Message::Version(v) => v.protocol_version,
            err => {
                // This is an error, we cannot receive anything until we get this
                return Err(MessageError::UnexpectedMessage(err));
            }
        })
    }
    async fn start(
        id: u64,
        mut stream: TcpStream,
        library: L,
        cancel: CancellationToken,
        lifecycle: broadcast::Sender<ServerEvent>,
    ) {
        let Ok(peer_addr) = stream.peer_addr() else {
            debug!("Peer disconnected before circuit could be started!");
            return;
        };
        debug!("{id}: Starting circuit with {:?}", stream.peer_addr());
        let client_version = match Circuit::<L>::do_version_exchange(&mut stream).await {
            Ok(version) => version,
            Err(e) => {
                debug!("{id}: Closing circuit, as did not get a client version: {e:?}");
                return;
            }
        };
        // Client version is the bare minimum we need to establish a valid circuit
        debug!("{id}: Got client version: {client_version}");
        let _ = lifecycle.send(ServerEvent::CircuitOpened {
            id,
            peer: peer_addr,
        });

        let (monitor_value_available, mut monitor_updates) = mpsc::channel::<String>(32);
        let mut circuit = Circuit {
            id,
            last_message: Instant::now(),
            client_version,
            client_host_name: None,
            client_user_name: None,
            client_events_on: true,
            client_addr: peer_addr,
            library,
            channels: HashMap::new(),
            next_channel_id: 0,
            monitor_value_available,
            lifecycle_events: lifecycle,
        };

        // Anything else being ready interrupts reading a message, which could have only partly
        // arrived. The decoder outlives the loop, so holds on to that part until next time.
        let (incoming, mut stream) = stream.into_split();
        let mut incoming = FramedRead::new(incoming, RawMessageDecoder);

        // Now, everything else is based on responding to events. Always leave this by breaking,
        // even if the connection has failed, so that the subscriptions get cancelled.
        'circuit: loop {
            tokio::select! {
                _ = cancel.cancelled() => break,
                pv_name = monitor_updates.recv() => match pv_name {
                    Some(_) => {
                        // All of the subscriptions are about to be checked, so that covers
                        // everything else already in the queue
                        for _ in 0..monitor_updates.len() {
                            let _ = monitor_updates.try_recv();
                        }
                        for msg in circuit.take_monitor_updates() {
                            debug!("{id}: Writing subscription update: {msg:?}");
                            if let Err(e) = stream.write_all(&msg.as_bytes()).await {
                                debug!("{id}: Lost connection whilst sending an update: {e}");
                                break 'circuit;
                            }
                        }
                    }
                    None => {
                        panic!("Update monitor got all endpoints closed");
                    }
                },
                message = incoming.next() => {
                    let message = match message {
                        Some(Ok(raw)) => Message::from_raw_server_message(raw),
                        Some(Err(io)) => {
                            error!("{id}: IO Error reading server message: {io}");
                            break;
                        }
                        // The client closed the connection
                        None => break,
                    };
                    let message = match message {
                        Ok(message) => message,
                        Err(MessageError::IO(io)) => {
                            error!("{id}: IO Error reading server message: {io}");
                            break;
                        }
                        Err(MessageError::UnknownCommandId(command_id)) => {
                            error!("{id}: Error: Receieved unknown command id: {command_id}");
                            continue;
                        }
                        Err(MessageError::ParsingError(msg)) => {
                            error!("{id}: Error: Incoming message parse error: {msg}");
                            continue;
                        }
                        Err(MessageError::UnexpectedMessage(msg)) => {
                            error!("{id}: Error: Got message from client that is invalid to receive on a server: {msg:?}");
                            continue;
                        }
                        Err(MessageError::IncorrectCommandId(msg, expect)) => {
                            panic!("{id}: Fatal error: Got {msg} instead of {expect}")
                        }
                        Err(MessageError::InvalidField(message)) => {
                            error!("{id}: Got invalid message field: {message}");
                            continue;
                        }
                        Err(MessageError::ErrorResponse(message)) => {
                            error!("{id}: Got reading server messages generated error response: {message}");
                            continue;
                        },
                        Err(MessageError::Unknown(x)) => {
                            error!("{id}: Message error: {x}");
                            continue;
                        }
                    };
                    match circuit.handle_message(message).await {
                        Ok(messages) => {
                            for msg in messages {
                                trace!("Writing response message: {msg:?}");
                                if let Err(e) = stream.write_all(&msg.as_bytes()).await {
                                    debug!("{id}: Lost connection whilst responding: {e}");
                                    break 'circuit;
                                }
                            }
                        }
                        Err(MessageError::UnexpectedMessage(msg)) => {
                            error!("{id}: Error: Unexpected message: {msg:?}");
                            continue;
                        }
                        Err(msg) => {
                            error!("{id} Error: Unexpected Error message {msg:?}");
                            continue;
                        }
                    };
                }
            }
        }

        // If out here, we are closing the channel
        debug!("{id}: Closing circuit");
        for (_, channel) in std::mem::take(&mut circuit.channels) {
            circuit.cancel_subscriptions(channel);
        }
        let _ = stream.shutdown().await;
        let _ = circuit
            .lifecycle_events
            .send(ServerEvent::CircuitClose { id });
    }

    /// Tell the provider that nobody is listening to a channel that has closed
    fn cancel_subscriptions(&mut self, channel: Channel) {
        for subscription in channel.subscriptions {
            self.library.cancel_monitor_value(
                &channel.name,
                subscription.subscriber,
                subscription.data_type,
                subscription.data_count,
            );
        }
    }

    /// Collect everything that is waiting to be sent, for every subscription.
    ///
    /// This does not only look at the PV named in the notification, because all of the PVs
    /// on this circuit share one queue. If a busy PV fills it, then notifications for the
    /// others are lost, and this is the only way to find out that they have changed.
    fn take_monitor_updates(&mut self) -> Vec<Message> {
        let mut response = Vec::new();
        for c in self.channels.values_mut() {
            for subscription in c.subscriptions.iter_mut() {
                // Most of these will be empty. Only take what is queued: waiting here would
                // stop the circuit from servicing anything else.
                for _ in 0..subscription.receiver.len() {
                    let (value, meta) = match subscription.receiver.try_recv() {
                        Ok(v) => v,
                        Err(TryRecvError::Empty | TryRecvError::Closed) => break,
                        Err(TryRecvError::Lagged(n)) => {
                            warn!("Dropped {n} update messages on monitor channel {}", c.name);
                            continue;
                        }
                    };
                    debug!("Circuit got update notification: {value:?} {meta:?}");
                    // Only these can carry all of the metadata
                    let category = match subscription.data_type.category {
                        c @ (DbrCategory::Graphics | DbrCategory::Control) => c,
                        _ => DbrCategory::Time,
                    };
                    let dbr = match Dbr::from_value_and_meta(category, &value, &meta)
                        .map_err(|e| {
                            error!("Cannot represent an update as a CA value: {e}");
                            ErrorCondition::NoConvert
                        })
                        .and_then(|dbr| dbr.convert_to(subscription.data_type))
                    {
                        Ok(dbr) => dbr,
                        Err(e) => {
                            response.push(Message::EventAddResponse(EventAddResponse::failure(
                                subscription.data_type,
                                subscription.subscription_id,
                                e,
                            )));
                            continue;
                        }
                    };
                    let (item_count, data) =
                        dbr.to_bytes(NonZeroUsize::new(subscription.data_count));
                    response.push(Message::EventAddResponse(EventAddResponse {
                        data_type: subscription.data_type,
                        data_count: item_count as u32,
                        subscription_id: subscription.subscription_id,
                        status_code: ErrorCondition::Normal,
                        data,
                    }));
                }
            }
        }
        response
    }

    async fn handle_message(&mut self, message: Message) -> Result<Vec<Message>, MessageError> {
        let id = self.id;
        // Everything after this can rely on the channel existing
        let uses_channel = match &message {
            Message::EventAdd(msg) => Some(msg.server_id),
            Message::EventCancel(msg) => Some(msg.server_id),
            Message::ReadNotify(msg) => Some(msg.server_id),
            Message::Write(msg) => Some(msg.server_id),
            Message::WriteNotify(msg) => Some(msg.server_id),
            _ => None,
        };
        if let Some(server_id) = uses_channel
            && !self.channels.contains_key(&server_id)
        {
            error!("{id}: Client used channel {server_id}, which does not exist: {message:?}");
            // This normally has the client's ID for the channel, but there is not one
            let error = ECAError::new(ErrorCondition::BadChId, u32::MAX, message);
            return Ok(vec![Message::ECAError(error)]);
        }
        match message {
            Message::Echo => Ok(vec![Message::Echo]),
            Message::EventAdd(msg) => {
                debug!("{id}: {}: Got {:?}", msg.server_id, msg);
                let channel = &mut self.channels.get_mut(&msg.server_id).unwrap();

                let (subscriber, receiver) = self
                    .library
                    .monitor_value(
                        &channel.name,
                        msg.data_type,
                        msg.data_count as usize,
                        msg.mask,
                        self.monitor_value_available.clone(),
                    )
                    .map_err(MessageError::ErrorResponse)?;

                let _ = self.lifecycle_events.send(ServerEvent::Subscribe {
                    circuit_id: self.id,
                    channel_id: msg.server_id,
                });
                channel.subscriptions.push(PVSubscription {
                    data_type: msg.data_type,
                    data_count: msg.data_count as usize,
                    mask: msg.mask,
                    subscription_id: msg.subscription_id,
                    subscriber,
                    receiver,
                });
                // Send back an initial value\
                let name = channel.name.clone();
                // If this fails then the subscription is still open, so can recover
                let response = self
                    .library
                    .read_value(&name, Some(msg.data_type))
                    .and_then(|value| msg.respond(&value))
                    .unwrap_or_else(|e| {
                        EventAddResponse::failure(msg.data_type, msg.subscription_id, e)
                    });
                Ok(vec![response.into()])
            }
            Message::EventCancel(msg) => {
                debug!("{id}: {}: Got {:?}", msg.server_id, msg);
                let channel = &mut self.channels.get_mut(&msg.server_id).unwrap();
                let _ = self.lifecycle_events.send(ServerEvent::Unsubscribe {
                    circuit_id: self.id,
                    channel_id: msg.server_id,
                });
                // Find the subscription and remove it
                match channel
                    .subscriptions
                    .iter()
                    .position(|s| s.subscription_id == msg.subscription_id)
                {
                    Some(po) => {
                        let subscription = channel.subscriptions.swap_remove(po);
                        self.library.cancel_monitor_value(
                            &channel.name,
                            subscription.subscriber,
                            msg.data_type,
                            msg.data_count as usize,
                        );
                    }
                    None => debug!(
                        "Could not find matching subscription to remove: {}",
                        msg.subscription_id
                    ),
                };
                Ok(vec![msg.response().into()])
            }
            Message::ClientName(name) if self.client_user_name.is_none() => {
                debug!("{id}: Got client username: {}", name.name);
                self.client_user_name = Some(name.name);
                if self.client_host_name.is_some() {
                    let _ = self.lifecycle_events.send(ServerEvent::ClientIdentified {
                        circuit_id: self.id,
                        client_hostname: self.client_host_name.clone().unwrap(),
                        client_username: self.client_user_name.clone().unwrap(),
                    });
                }
                Ok(Vec::default())
            }
            Message::HostName(name) if self.client_host_name.is_none() => {
                debug!("{id}: Got client hostname: {}", name.name);
                self.client_host_name = Some(name.name);
                if self.client_user_name.is_some() {
                    let _ = self.lifecycle_events.send(ServerEvent::ClientIdentified {
                        circuit_id: self.id,
                        client_hostname: self.client_host_name.clone().unwrap(),
                        client_username: self.client_user_name.clone().unwrap(),
                    });
                }
                Ok(Vec::default())
            }
            Message::CreateChannel(message) => {
                debug!(
                    "{id}: Got request to create channel to: {}",
                    message.channel_name
                );
                let (messages, channel) = self.create_channel(message);
                if let Ok(channel) = channel {
                    let _ = self.lifecycle_events.send(ServerEvent::CreateChannel {
                        circuit_id: self.id,
                        channel_id: channel.server_id,
                        channel_name: channel.name.clone(),
                    });
                    self.channels.insert(channel.server_id, channel);
                }
                Ok(messages)
            }
            Message::ClearChannel(message) => {
                debug!("{id}:{}: Request to clear channel", message.server_id);
                if let Some(channel) = self.channels.remove(&message.server_id) {
                    self.cancel_subscriptions(channel);
                }
                let _ = self.lifecycle_events.send(ServerEvent::ClearChannel {
                    circuit_id: self.id,
                    channel_id: message.server_id,
                });
                Ok(Vec::default())
            }
            Message::ReadNotify(msg) => {
                debug!("{id}:{}: ReadNotify request: {:?}", msg.server_id, msg);
                match self.do_read(&msg) {
                    Ok(r) => {
                        debug!("Sending response: {r:?}");
                        let _ = self.lifecycle_events.send(ServerEvent::Read {
                            circuit_id: self.id,
                            channel_id: msg.server_id,
                            success: true,
                        });
                        Ok(vec![Message::ReadNotifyResponse(r)])
                    }

                    Err(e) => {
                        let _ = self.lifecycle_events.send(ServerEvent::Read {
                            circuit_id: self.id,
                            channel_id: msg.server_id,
                            success: false,
                        });
                        // Send an error in response to the read
                        let err = ECAError::new(e, msg.client_ioid, Message::ReadNotify(msg));
                        error!("Returning error: {err:?}");
                        // self.stream.write_all(&err.as_bytes()).await?
                        Ok(vec![Message::ECAError(err)])
                    }
                }
            }
            Message::Write(msg) => {
                debug!("{id}:{}: Write request: {:?}", msg.server_id, msg);
                if !self.do_write(&msg.clone().into()) {
                    Ok(vec![Message::ECAError(ECAError::new(
                        ErrorCondition::PutFail,
                        msg.client_ioid,
                        Message::Write(msg),
                    ))])
                } else {
                    Ok(Vec::default())
                }
            }
            Message::WriteNotify(msg) => {
                debug!("{id}:{}: Write request: {:?}", msg.server_id, msg);
                if !self.do_write(&msg) {
                    Ok(vec![msg.respond(0).into()])
                } else {
                    Ok(vec![msg.respond(1).into()])
                }
            }
            msg => Err(MessageError::UnexpectedMessage(msg)),
        }
    }

    fn do_read(&self, request: &ReadNotify) -> Result<ReadNotifyResponse, ErrorCondition> {
        let channel = &self.channels[&request.server_id];
        let pv = self
            .library
            .read_value(&channel.name, Some(request.data_type))?;

        // Read the data into a Vec<u8>
        let (data_count, data) = pv
            .convert_to(request.data_type)?
            .to_bytes(NonZeroUsize::new(request.data_count as usize));
        Ok(request.respond(data_count, data))
    }

    fn do_write(&mut self, request: &WriteNotify) -> bool {
        let channel = self.channels.get(&request.server_id).unwrap();
        let Ok(dbr) = Dbr::from_bytes(
            request.data_type,
            request.data_count as usize,
            &request.data,
        ) else {
            let _ = self.lifecycle_events.send(ServerEvent::Write {
                circuit_id: self.id,
                channel_id: request.server_id,
                success: false,
            });
            return false;
        };
        debug!("Got write request: {dbr:?}");
        let success = self.library.write_value(&channel.name, dbr).is_ok();
        let _ = self.lifecycle_events.send(ServerEvent::Write {
            circuit_id: self.id,
            channel_id: request.server_id,
            success,
        });
        success
    }

    fn create_channel(&mut self, message: CreateChannel) -> (Vec<Message>, Result<Channel, ()>) {
        let Ok(pv) = self.library.read_value(&message.channel_name, None) else {
            warn!(
                "Got a request for channel to '{}', which we do not appear to have.",
                message.channel_name
            );
            return (
                vec![Message::CreateChannelFailure(message.respond_failure())],
                Err(()),
            );
        };
        let access_rights = AccessRights {
            client_id: message.client_id,
            access_rights: self.library.get_access_right(
                &message.channel_name,
                self.client_user_name.as_deref(),
                self.client_host_name.as_deref(),
            ),
        };
        let id = self.next_channel_id;
        self.next_channel_id += 1;
        let createchan = CreateChannelResponse {
            data_count: pv.value().get_count() as u32,
            data_type: pv.data_type().basic_type,
            client_id: message.client_id,
            server_id: id,
        };
        debug!(
            "{}:{}: Opening {:?} channel to {}",
            self.id, id, access_rights.access_rights, message.channel_name
        );
        // We have this channel, send the initial
        (
            vec![
                Message::AccessRights(access_rights),
                Message::CreateChannelResponse(createchan),
            ],
            Ok(Channel {
                name: message.channel_name,
                server_id: id,
                client_id: message.client_id,
                subscriptions: Vec::new(),
            }),
        )
    }
}

/// Construct a [Server] object by setting up multiple aspects before running
pub struct ServerBuilder<L: Provider> {
    beacon_port: u16,
    search_port: u16,
    connection_port: Option<u16>,
    provider: L,
    cancellation_token: CancellationToken,
    beacons: bool,
}

impl<L: Provider> ServerBuilder<L> {
    /// Start from the default settings, serving the PVs of this provider
    pub fn new(provider: L) -> ServerBuilder<L> {
        ServerBuilder {
            beacon_port: get_default_beacon_port(),
            search_port: get_default_server_port(),
            connection_port: None,
            provider,
            cancellation_token: CancellationToken::new(),
            beacons: true,
        }
    }
    /// The port to send beacons to, instead of `EPICS_CA_REPEATER_PORT` or 5065
    pub fn beacon_port(mut self, port: u16) -> ServerBuilder<L> {
        self.beacon_port = port;
        self
    }
    /// The port to receive searches on, instead of `EPICS_CA_SERVER_PORT` or 5064
    ///
    /// Several servers on a host can share this. Use 0 for any free port, and
    /// [`ServerHandle::search_port`] to find out which.
    pub fn search_port(mut self, port: u16) -> ServerBuilder<L> {
        self.search_port = port;
        self
    }
    /// Whether to broadcast beacons, which is on by default
    ///
    /// These are how clients quickly find out that a server has started.
    pub fn beacons(mut self, active: bool) -> ServerBuilder<L> {
        self.beacons = active;
        self
    }
    /// The port to accept connections on, which must be free
    ///
    /// Use 0 for any free port. The default is `EPICS_CA_SERVER_PORT` or 5064, or any free port
    /// if that is in use. Clients find out which from the answers to their searches.
    pub fn connection_port(mut self, port: u16) -> ServerBuilder<L> {
        self.connection_port = Some(port);
        self
    }
    /// Also stop the server when this is cancelled
    ///
    /// Stopping the server does not cancel this, so it can be shared with other things.
    pub fn cancellation_token(mut self, cancel: CancellationToken) -> ServerBuilder<L> {
        self.cancellation_token = cancel.child_token();
        self
    }

    /// Start the server, returning once it is ready for clients
    ///
    /// This fails if a port cannot be used.
    #[allow(clippy::result_unit_err)]
    pub async fn start(self) -> Result<ServerHandle, ()> {
        let shutdown = self.cancellation_token.clone();
        let server = Server {
            beacon_port: self.beacon_port,
            search_port: self.search_port,
            connection_port: self.connection_port,
            library_provider: self.provider,
            shutdown,
            ..Default::default()
        };
        let events = server.lifecycle_events.subscribe();
        let (tx, rx) = oneshot::channel();
        let handle = tokio::spawn(async move { server.listen(tx, self.beacons).await });
        let ports = rx.await.map_err(|_| ())?;

        Ok(ServerHandle {
            cancel: self.cancellation_token,
            events,
            handle,
            ports,
        })
    }
}

#[cfg(test)]
mod tests {
    use std::{
        sync::{
            Arc,
            atomic::{AtomicBool, Ordering},
        },
        time::Duration,
    };

    use futures::{SinkExt, StreamExt};
    use tokio::{
        select,
        sync::{broadcast, mpsc},
    };

    use crate::{
        Provider, ServerBuilder, ServerHandle,
        dbr::{Dbr, DbrType, DbrValue},
        messages::{
            ClearChannel, ClientMessage, ErrorCondition, EventAdd, EventCancel, Message,
            MessageError, MonitorMask, ReadNotify, Write, WriteNotify,
        },
        providers::{IntercomProvider, SubscriberId, intercom::Intercom},
        utils::test::{SubscriptionTracker, bare_test_client, test_server},
        value::{
            Value,
            meta::{Display, Meta},
        },
    };

    type ClientItem = Result<ClientMessage, MessageError>;

    #[derive(Default, Clone, Debug)]
    struct BlankProvider {}
    impl Provider for BlankProvider {
        fn provides(&self, _pv_name: &str) -> bool {
            false
        }

        fn read_value(
            &self,
            _pv_name: &str,
            _requested_type: Option<DbrType>,
        ) -> Result<Dbr, ErrorCondition> {
            Err(ErrorCondition::UnavailInServ)
        }
    }

    #[tokio::test]
    async fn test_random_bind() {
        // BlankProvider{}
        let handle = ServerBuilder::new(BlankProvider {})
            .connection_port(0)
            .search_port(0)
            .start()
            .await
            .unwrap();
        assert_ne!(handle.connection_port(), 0, "Connection port");
        assert_ne!(handle.search_port(), 0, "Search port");
    }

    #[tokio::test]
    async fn test_server_event_lifecycle() {
        let mut provider = IntercomProvider::new();
        let pv = provider.add_pv("TEST", 42i16).unwrap();
        let server = test_server(provider).await;

        let mut client = bare_test_client(server.connection_port()).await;
        client.do_handshake().await.unwrap();
        let server_id = client.create_channel("TEST", 0).await;
        // Request subscription
        client
            .send(
                EventAdd {
                    data_type: "DBR_TIME_INT".parse().unwrap(),
                    data_count: 1,
                    server_id,
                    subscription_id: 0,
                    mask: MonitorMask::default(),
                }
                .into(),
            )
            .await
            .unwrap();
        let evr = client.next().await.unwrap().unwrap();
        println!("Got EventAdd response: {evr:?}");
        pv.store(pv.load() + 1);
        let ClientMessage::EventAddResponse(_resp) = client.next().await.unwrap().unwrap() else {
            panic!("Failed to get stream update");
        };
        // Send a cancel
        client
            .send(
                EventCancel {
                    data_type: "DBR_TIME_INT".parse().unwrap(),
                    data_count: 1,
                    server_id,
                    subscription_id: 0,
                }
                .into(),
            )
            .await
            .unwrap();
        // Wait for the cancel response
        match client.next().await.unwrap().unwrap() {
            ClientMessage::EventCancelResponse(_) => (),
            m => panic!("Got unexpected response to cancel: {m:?}"),
        };

        // Change the PV and check we don't get a reply
        pv.store(22i16);
        select! {
            _ = tokio::time::sleep(Duration::from_millis(100)) => (),
            m = client.next() => panic!("Got response: {m:?} after cancelling sub"),
        }
    }

    #[tokio::test]
    async fn monitor_update_preserves_partial_echo() {
        use crate::messages::AsBytes;
        use tokio::time::timeout;

        async fn receive(
            client: &mut (impl StreamExt<Item = ClientItem> + Unpin),
            context: &str,
        ) -> ClientMessage {
            timeout(Duration::from_secs(2), client.next())
                .await
                .expect(context)
                .expect("circuit closed")
                .unwrap()
        }

        let mut provider = IntercomProvider::new();
        let pv = provider.add_pv("TEST", 0i16).unwrap();
        let server = test_server(provider).await;
        let mut client = bare_test_client(server.connection_port()).await;
        timeout(Duration::from_secs(2), async {
            client.do_handshake().await.unwrap();
            let server_id = client.create_channel("TEST", 0).await;
            let add = EventAdd {
                data_type: "DBR_INT".parse().unwrap(),
                data_count: 1,
                server_id,
                subscription_id: 0,
                mask: MonitorMask::default(),
            };
            client.send(add.into()).await.unwrap();
            assert!(matches!(
                client.next().await.unwrap().unwrap(),
                ClientMessage::EventAddResponse(_)
            ));
        })
        .await
        .expect("subscription setup timed out");

        // Send a complete Echo and half of the next header in one write. On this
        // single-threaded runtime the server reads up to the partial frame before
        // yielding. The first reply synchronizes us without a fixed sleep.
        let echo = Message::Echo.as_bytes();
        let (start, end) = echo.split_at(echo.len() / 2);
        client
            .write_fragment(&[echo.as_slice(), start].concat())
            .await;
        assert!(matches!(
            receive(&mut client, "first Echo timed out").await,
            ClientMessage::Echo
        ));

        pv.store(1);
        assert!(matches!(
            receive(&mut client, "monitor update timed out").await,
            ClientMessage::EventAddResponse(_)
        ));

        client.write_fragment(end).await;
        assert!(matches!(
            receive(&mut client, "lost partial Echo across monitor update").await,
            ClientMessage::Echo
        ));
    }

    /// Several subscriptions to one PV, over one or two channels of a single circuit
    #[tokio::test]
    async fn test_multiple_subscriptions_on_one_circuit() {
        let mut provider = IntercomProvider::new();
        let pv = provider.add_pv("TEST", 42i16).unwrap();
        let server = test_server(provider).await;
        let mut client = bare_test_client(server.connection_port()).await;
        client.do_handshake().await.unwrap();
        let first = client.create_channel("TEST", 0).await;
        let second = client.create_channel("TEST", 1).await;
        let data_type: DbrType = "DBR_INT".parse().unwrap();

        async fn next(client: &mut (impl StreamExt<Item = ClientItem> + Unpin)) -> ClientMessage {
            tokio::time::timeout(Duration::from_secs(2), client.next())
                .await
                .expect("Timed out waiting for the server")
                .unwrap()
                .unwrap()
        }
        async fn updated(client: &mut (impl StreamExt<Item = ClientItem> + Unpin)) -> u32 {
            match next(client).await {
                ClientMessage::EventAddResponse(r) => r.subscription_id,
                m => panic!("Expected a subscription update, got: {m:?}"),
            }
        }

        for (server_id, subscription_id) in [(first, 0), (first, 1), (second, 2)] {
            let add = EventAdd {
                data_type,
                data_count: 1,
                server_id,
                subscription_id,
                mask: MonitorMask::default(),
            };
            client.send(add.into()).await.unwrap();
            assert_eq!(updated(&mut client).await, subscription_id);
        }

        // Everybody gets exactly one update, and the circuit still answers afterwards
        pv.store(1);
        let mut ids = Vec::new();
        for _ in 0..3 {
            ids.push(updated(&mut client).await);
        }
        ids.sort();
        assert_eq!(ids, [0, 1, 2]);
        client.send(Message::Echo).await.unwrap();
        assert!(matches!(next(&mut client).await, ClientMessage::Echo));

        // Cancelling one leaves the others subscribed
        let cancel = EventCancel {
            data_type,
            data_count: 1,
            server_id: first,
            subscription_id: 0,
        };
        client.send(cancel.into()).await.unwrap();
        assert!(matches!(
            next(&mut client).await,
            ClientMessage::EventCancelResponse(_)
        ));
        pv.store(2);
        let mut ids = [updated(&mut client).await, updated(&mut client).await];
        ids.sort();
        assert_eq!(ids, [1, 2]);
    }

    /// Has one PV, which can stop being readable
    #[derive(Clone, Default)]
    struct Unreliable {
        inner: IntercomProvider,
        failing: Arc<AtomicBool>,
    }
    impl Provider for Unreliable {
        fn provides(&self, pv_name: &str) -> bool {
            self.inner.provides(pv_name)
        }
        fn read_value(&self, pv_name: &str, kind: Option<DbrType>) -> Result<Dbr, ErrorCondition> {
            if self.failing.load(Ordering::Relaxed) {
                return Err(ErrorCondition::GetFail);
            }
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
            self.inner
                .monitor_value(pv_name, data_type, data_count, mask, trigger)
        }
    }

    /// Set up a client that already has a channel to a PV, which then cannot be read
    async fn unreadable_pv() -> (
        Intercom<i16>,
        ServerHandle,
        impl StreamExt<Item = ClientItem> + SinkExt<Message, Error: std::fmt::Debug> + Unpin,
        u32,
    ) {
        let mut provider = Unreliable::default();
        let pv = provider.inner.add_pv("TEST", 42i16).unwrap();
        let failing = provider.failing.clone();
        let server = test_server(provider).await;
        let mut client = bare_test_client(server.connection_port()).await;
        client.do_handshake().await.unwrap();
        let server_id = client.create_channel("TEST", 0).await;
        failing.store(true, Ordering::Relaxed);
        (pv, server, client, server_id)
    }

    async fn next_message(
        client: &mut (impl StreamExt<Item = ClientItem> + Unpin),
    ) -> ClientMessage {
        tokio::time::timeout(Duration::from_secs(2), client.next())
            .await
            .expect("timed out waiting for the server")
            .expect("the server closed the circuit")
            .unwrap()
    }

    #[tokio::test]
    async fn failing_to_read_is_reported_to_the_client() {
        let (_pv, _server, mut client, server_id) = unreadable_pv().await;
        let read = ReadNotify {
            data_type: "DBR_INT".parse().unwrap(),
            data_count: 1,
            server_id,
            client_ioid: 7,
        };
        client.send(Message::ReadNotify(read)).await.unwrap();
        let ClientMessage::ECAError(error) = next_message(&mut client).await else {
            panic!("did not get an error");
        };
        assert_eq!(error.condition, ErrorCondition::GetFail);
        client.send(Message::Echo).await.unwrap();
        assert!(matches!(
            next_message(&mut client).await,
            ClientMessage::Echo
        ));
    }

    #[tokio::test]
    async fn subscribing_can_recover_from_failing_to_read() {
        let (pv, _server, mut client, server_id) = unreadable_pv().await;
        let add = EventAdd {
            data_type: "DBR_INT".parse().unwrap(),
            data_count: 1,
            server_id,
            subscription_id: 3,
            mask: MonitorMask::default(),
        };
        client.send(add.into()).await.unwrap();
        for expected in [ErrorCondition::GetFail, ErrorCondition::Normal] {
            let ClientMessage::EventAddResponse(update) = next_message(&mut client).await else {
                panic!("did not get a subscription response");
            };
            assert_eq!(update.subscription_id, 3);
            assert_eq!(update.status_code, expected);
            // Updates do not need to be read, so still work
            pv.store(1);
        }
    }

    /// Has one PV, with updates that are sent by the test
    #[derive(Clone)]
    struct Updates(
        broadcast::Sender<(Value, Meta)>,
        mpsc::Sender<mpsc::Sender<String>>,
    );
    impl Default for Updates {
        fn default() -> Self {
            Updates(broadcast::Sender::new(16), mpsc::channel(1).0)
        }
    }
    impl Provider for Updates {
        fn provides(&self, _: &str) -> bool {
            true
        }
        fn read_value(&self, _: &str, _: Option<DbrType>) -> Result<Dbr, ErrorCondition> {
            Ok(Dbr::Basic(0.0.into()))
        }
        fn monitor_value(
            &mut self,
            _: &str,
            _: DbrType,
            _: usize,
            _: MonitorMask,
            trigger: mpsc::Sender<String>,
        ) -> Result<(SubscriberId, broadcast::Receiver<(Value, Meta)>), ErrorCondition> {
            self.1.try_send(trigger).unwrap();
            Ok((SubscriberId::new(), self.0.subscribe()))
        }
    }

    /// Providers can send metadata, and values, that CA has more than one way to represent, or none
    #[tokio::test]
    async fn updates_are_converted_from_neutral_types() {
        let (triggers, mut trigger) = mpsc::channel(1);
        let updates = broadcast::Sender::new(16);
        let server = test_server(Updates(updates.clone(), triggers)).await;
        let mut client = bare_test_client(server.connection_port()).await;
        client.do_handshake().await.unwrap();
        let server_id = client.create_channel("TEST", 0).await;
        let add = EventAdd {
            data_type: "DBR_CTRL_DOUBLE".parse().unwrap(),
            data_count: 1,
            server_id,
            subscription_id: 3,
            mask: MonitorMask::default(),
        };
        client.send(add.into()).await.unwrap();
        // The initial value
        next_message(&mut client).await;
        let trigger = trigger.recv().await.unwrap();

        let meta = Meta::new().with_display(Display {
            units: "mm".to_string(),
            precision: 2,
            limit_low: -1.0,
            limit_high: 5.0,
            ..Default::default()
        });
        for value in [Value::from(1.5), Value::from(1i64), Value::from(2.5)] {
            let _ = updates.send((value.clone(), meta.clone()));
            trigger.send("TEST".to_string()).await.unwrap();
            let ClientMessage::EventAddResponse(update) = next_message(&mut client).await else {
                panic!("did not get a subscription response");
            };
            if value == Value::from(1i64) {
                // This is the only type here that CA does not have
                assert_eq!(update.status_code, ErrorCondition::NoConvert);
                continue;
            }
            assert_eq!(update.status_code, ErrorCondition::Normal);
            let dbr = Dbr::from_bytes(update.data_type, 1, &update.data).unwrap();
            assert_eq!(Value::from(f64::try_from(dbr.value()).unwrap()), value);
            assert_eq!(dbr.to_value_and_meta().1.display, meta.display);
        }
    }

    #[tokio::test]
    async fn numbers_can_be_read_as_strings() {
        let mut provider = IntercomProvider::new();
        let pv = provider.add_pv("TEST", 1.5).unwrap();
        let server = test_server(provider).await;
        let mut client = bare_test_client(server.connection_port()).await;
        client.do_handshake().await.unwrap();
        let server_id = client.create_channel("TEST", 0).await;
        let add = EventAdd {
            data_type: "DBR_TIME_STRING".parse().unwrap(),
            data_count: 1,
            server_id,
            subscription_id: 3,
            mask: MonitorMask::default(),
        };
        client.send(add.into()).await.unwrap();
        // The initial value is read separately from the updates
        for expected in ["1.5", "-20"] {
            let ClientMessage::EventAddResponse(update) = next_message(&mut client).await else {
                panic!("did not get a subscription response");
            };
            assert_eq!(update.status_code, ErrorCondition::Normal);
            let dbr = Dbr::from_bytes(update.data_type, 1, &update.data).unwrap();
            assert_eq!(*dbr.value(), DbrValue::String(vec![expected.to_string()]));
            pv.store(-20.0);
        }
    }

    /// Connect a client, and subscribe to a PV twice using one channel
    async fn subscribed_client(
        port: u16,
    ) -> (
        impl StreamExt<Item = ClientItem> + SinkExt<Message, Error: std::fmt::Debug> + Unpin,
        u32,
    ) {
        let mut client = bare_test_client(port).await;
        client.do_handshake().await.unwrap();
        let server_id = client.create_channel("TEST", 0).await;
        for subscription_id in 0..2 {
            let add = EventAdd {
                data_type: "DBR_INT".parse().unwrap(),
                data_count: 1,
                server_id,
                subscription_id,
                mask: MonitorMask::default(),
            };
            client.send(add.into()).await.unwrap();
            next_message(&mut client).await;
        }
        (client, server_id)
    }

    #[tokio::test]
    async fn closing_a_channel_cancels_its_subscriptions() {
        let mut provider = SubscriptionTracker::default();
        let _pv = provider.inner.add_pv("TEST", 0i16).unwrap();
        let server = test_server(provider.clone()).await;
        let (mut client, server_id) = subscribed_client(server.connection_port()).await;
        assert_eq!(provider.open().len(), 2);

        let clear = ClearChannel {
            server_id,
            client_id: 0,
        };
        client.send(Message::ClearChannel(clear)).await.unwrap();
        provider.wait_until_none_open().await;
        // The circuit is not affected
        client.send(Message::Echo).await.unwrap();
        while !matches!(next_message(&mut client).await, ClientMessage::Echo) {}
    }

    #[tokio::test]
    async fn disconnecting_cancels_subscriptions() {
        let mut provider = SubscriptionTracker::default();
        let _pv = provider.inner.add_pv("TEST", 0i16).unwrap();
        let server = test_server(provider.clone()).await;
        let (client, _) = subscribed_client(server.connection_port()).await;
        assert_eq!(provider.open().len(), 2);
        drop(client);
        provider.wait_until_none_open().await;
        server.stop().await.unwrap();
    }

    #[tokio::test]
    async fn stopping_the_server_cancels_subscriptions() {
        let mut provider = SubscriptionTracker::default();
        let _pv = provider.inner.add_pv("TEST", 0i16).unwrap();
        let server = test_server(provider.clone()).await;
        let (_client, _) = subscribed_client(server.connection_port()).await;
        server.stop().await.unwrap();
        assert!(provider.open().is_empty());
    }

    #[tokio::test]
    async fn failing_to_write_only_closes_the_circuit() {
        let mut provider = SubscriptionTracker::default();
        let pv = provider.inner.add_pv("TEST", 0i16).unwrap();
        let server = test_server(provider.clone()).await;
        // The server could notice that the client has gone by either reading or writing
        for i in 0..20 {
            let (client, _) = subscribed_client(server.connection_port()).await;
            pv.store(i);
            tokio::time::sleep(Duration::from_millis(5)).await;
            // It has not read that update, so this resets the connection
            drop(client);
            pv.store(i);
            provider.wait_until_none_open().await;
        }
        server.stop().await.unwrap();
    }

    #[tokio::test]
    async fn connecting_without_a_version_is_harmless() {
        let server = test_server(BlankProvider {}).await;
        let address = ("127.0.0.1", server.connection_port());
        drop(tokio::net::TcpStream::connect(address).await.unwrap());
        tokio::time::sleep(Duration::from_millis(50)).await;
        server.stop().await.unwrap();
    }

    #[tokio::test]
    async fn using_an_unknown_channel_is_an_error() {
        let mut provider = SubscriptionTracker::default();
        let _pv = provider.inner.add_pv("TEST", 0i16).unwrap();
        let server = test_server(provider.clone()).await;
        let data_type: DbrType = "DBR_INT".parse().unwrap();
        let (data_count, server_id, client_ioid, data) = (1, 99, 7, vec![0; 8]);
        let requests: [Message; 5] = [
            EventAdd {
                data_type,
                data_count,
                server_id,
                subscription_id: 5,
                mask: MonitorMask::default(),
            }
            .into(),
            EventCancel {
                data_type,
                data_count,
                server_id,
                subscription_id: 5,
            }
            .into(),
            Message::ReadNotify(ReadNotify {
                data_type,
                data_count,
                server_id,
                client_ioid,
            }),
            Message::Write(Write {
                data_type,
                data_count,
                server_id,
                client_ioid,
                data: data.clone(),
            }),
            Message::WriteNotify(WriteNotify {
                data_type,
                data_count,
                server_id,
                client_ioid,
                data,
            }),
        ];
        for request in requests {
            let name = format!("{request:?}");
            let (mut client, _) = subscribed_client(server.connection_port()).await;
            client.send(request).await.unwrap();
            let ClientMessage::ECAError(error) = next_message(&mut client).await else {
                panic!("did not get an error for {name}");
            };
            assert_eq!(error.condition, ErrorCondition::BadChId, "{name}");
            // Nothing else on the circuit is affected
            client.send(Message::Echo).await.unwrap();
            assert!(matches!(
                next_message(&mut client).await,
                ClientMessage::Echo
            ));
            assert_eq!(provider.open().len(), 2);
            drop(client);
            provider.wait_until_none_open().await;
        }
        server.stop().await.unwrap();
    }
}
