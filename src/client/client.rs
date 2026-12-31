#![allow(dead_code)]

use core::panic;
use std::{
    cmp::max,
    collections::HashMap,
    io::ErrorKind,
    net::{Ipv4Addr, SocketAddr},
    sync::{Arc, Mutex},
    time::{Duration, Instant},
};
use tokio::{
    io::{self, AsyncReadExt, AsyncWriteExt, split},
    net::{TcpStream, UdpSocket},
    select,
    sync::{
        broadcast,
        mpsc::{self, UnboundedSender},
        oneshot, watch,
    },
    task::{AbortHandle, JoinHandle, JoinSet},
    time::{timeout, timeout_at},
};
use tokio_stream::StreamExt;
use tokio_util::{codec::FramedRead, sync::CancellationToken};
use tracing::{debug, debug_span, error, trace, warn};

use crate::{
    client::{
        PutValue, RepeaterMode, Searcher, SearcherBuilder, Subscription, Watcher,
        repeater::RepeaterKeeper,
        searcher::CouldNotFindError,
        subscription::{PvSenders, SubscriptionKeeper},
    },
    dbr::{Dbr, DbrBasicType, DbrCategory, DbrType, DbrValue},
    messages::{self, Access, CAMessage, ClientMessage, ErrorCondition, Message, MonitorMask},
    utils::{
        get_default_beacon_port, get_default_connection_timeout, get_default_server_port,
        wrapping_inplace_add,
    },
};

#[derive(Debug)]
pub struct SubscriptionToken {
    circuit: SocketAddr,
    ioid: u32,
}

enum CircuitRequest {
    GetChannel(String, oneshot::Sender<Result<ChannelInfo, ClientError>>),
    /// Read a single value from the server
    Read {
        channel: u32,
        length: usize,
        category: DbrCategory,
        basic_type: Option<DbrBasicType>,
        reply: oneshot::Sender<Result<Dbr, ClientError>>,
    },
    Write {
        channel: u32,
        reply: oneshot::Sender<Result<(), ClientError>>,
        value: PutValue,
        notify: bool,
    },
    /// Start a subscription to a PV on the server
    Subscribe {
        channel: u32,
        length: usize,
        dbr_type: DbrType,
        mask: MonitorMask,
        name: String,
        attempt: u32,
        senders: PvSenders,
    },
    Unsubscribe(u32),
}

#[derive(Debug)]
struct Circuit {
    address: SocketAddr,
    connection_timeout: Duration,
    cancel: CancellationToken,
    requests_tx: mpsc::Sender<CircuitRequest>,
    task: AbortHandle,
    /// For telling the client about the outcome of subscription requests
    client_messages: UnboundedSender<ClientInternalRequest>,
}

/// Tells the client that a circuit has closed, when dropped.
///
/// This way the client gets told however the circuit's task ends, including by a panic.
struct CloseNotifier {
    address: SocketAddr,
    /// Did we lose the server, as opposed to closing the circuit ourselves?
    remote_exit: bool,
    cancel: CancellationToken,
    client_messages: UnboundedSender<ClientInternalRequest>,
}

impl Drop for CloseNotifier {
    fn drop(&mut self) {
        let _ = self
            .client_messages
            .send(ClientInternalRequest::CircuitClosed(
                self.address,
                self.remote_exit,
            ));
        self.cancel.cancel();
    }
}

impl Circuit {
    async fn connect(
        address: &SocketAddr,
        client_name: Option<&str>,
        host_name: Option<&str>,
        connection_timeout: Duration,
        client_messages: UnboundedSender<ClientInternalRequest>,
    ) -> Result<Self, ClientError> {
        debug!("Connecting new Circuit to {address}");
        let mut tcp = TcpStream::connect(address).await?;
        // Work out what to call ourselves
        let client_name = client_name
            .map(|u| u.to_string())
            .unwrap_or_else(whoami::username);
        let host_name = host_name
            .map(|h| h.to_string())
            .or_else(|| whoami::fallible::hostname().ok())
            .unwrap_or_else(|| client_name.clone());

        // Exchange version messages
        Message::write_all_messages(&[messages::Version::default().into()], &mut tcp).await?;
        Self::do_read_check_version(&mut tcp).await?;
        debug!("Done version exchange, sending identification messages");
        // Send the identification messages
        Message::write_all_messages(
            &[
                messages::ClientName { name: client_name }.into(),
                messages::HostName { name: host_name }.into(),
            ],
            &mut tcp,
        )
        .await?;

        let (requests_tx, requests_rx) = mpsc::channel(8);
        // Now we have a connected circuit, ready for lifecycle!
        let cancel = CancellationToken::new();

        // Make the internal object
        let inner_cancel = cancel.clone();
        let inner_address = *address;
        let inner_messages = client_messages.clone();
        let task = tokio::spawn(async move {
            CircuitInternal {
                address: inner_address,
                connection_timeout,
                requests_rx,
                cancel: inner_cancel,
                next_cid: 0,
                next_ioid: 4242,
                channel_lookup: Default::default(),
                channels: Default::default(),
                pending_reads: Default::default(),
                pending_writes: Default::default(),
                last_echo_sent_at: Instant::now(),
                last_received_message_at: Instant::now(),
                unresponsive: false,
                monitors: Default::default(),
                client_messages: inner_messages,
            }
            .circuit_lifecycle(tcp)
            .await;
        })
        .abort_handle();

        debug!("Circuit Ready.");

        Ok(Circuit {
            address: *address,
            connection_timeout,
            cancel,
            requests_tx,
            task,
            client_messages,
        })
    }

    // async fn circuit_lifecycle(&mut self)
    /// Handle reading the Version packet from the stream, and checking we can handle it
    async fn do_read_check_version(socket: &mut TcpStream) -> Result<(), ClientError> {
        // Read the
        let mut ver_buf = [0u8; 16];
        socket.read_exact(&mut ver_buf).await?;
        let (_, server_version) = messages::Version::parse(&ver_buf)
            .map_err(|_| ClientError::ServerSentInvalidMessage)?;
        if !server_version.is_compatible() {
            Err(ClientError::ServerVersionMismatch(
                server_version.protocol_version,
            ))
        } else {
            Ok(())
        }
    }
    // async fn get_channel(&mut self, name : &str) -> Result<u32, ClientError> {
    //     self.
    // }

    async fn get_channel(&self, name: String) -> Result<ChannelInfo, ClientError> {
        let (tx, rx) = oneshot::channel();
        self.requests_tx
            .send(CircuitRequest::GetChannel(name, tx))
            .await
            .map_err(|_| ClientError::ClientClosed)?;
        rx.await.map_err(|_| ClientError::ClientClosed)?
    }

    /// Request a PV from the circuit
    async fn read_pv(&self, name: &str, kind: DbrCategory) -> Result<Dbr, ClientError> {
        let channel = self.get_channel(name.to_owned()).await?;
        debug!("Circuit read_pv got channel: {channel:?}");
        let (tx, rx) = oneshot::channel();
        self.requests_tx
            .send(CircuitRequest::Read {
                channel: channel.cid,
                length: 0usize,
                category: kind,
                reply: tx,
                basic_type: None,
            })
            .await
            .map_err(|_| ClientError::ClientClosed)?;
        rx.await.map_err(|_| ClientError::ClientClosed)?
    }
    /// Do a Circuit read, by spawning a task and responding via channel
    fn read_spawn(
        &self,
        name: &str,
        kind: DbrCategory,
        length: Option<usize>,
    ) -> oneshot::Receiver<Result<Dbr, ClientError>> {
        let (read_tx, read_rx) = oneshot::channel();
        let name = name.to_string();
        let requests_tx = self.requests_tx.clone();
        // Note: Because spawning, we cannot do this whilst holding &self. So do it by
        // communicating via completely cloneable channels.
        let deadline = tokio::time::Instant::now() + self.connection_timeout;
        tokio::spawn(async move {
            let channel = timeout_at(deadline, Self::get_channel_from(&requests_tx, &name));
            let channel = match channel.await.unwrap_or(Err(ClientError::TimedOut)) {
                Ok(c) => c,
                Err(e) => {
                    let _ = read_tx.send(Err(e));
                    return;
                }
            };

            // We have a channel! Request the read...
            trace!("Circuit read_pv got channel: {channel:?}");
            let (tx, rx) = oneshot::channel();
            let _ = requests_tx
                .send(CircuitRequest::Read {
                    channel: channel.cid,
                    length: length.unwrap_or(0usize),
                    category: kind,
                    reply: tx,
                    basic_type: None,
                })
                .await;
            let res = match timeout_at(deadline, rx).await {
                Ok(res) => res.unwrap_or(Err(ClientError::ClientClosed)),
                Err(_) => Err(ClientError::TimedOut),
            };
            trace!("Circuit read got result: {res:?}");
            let _ = read_tx.send(res);
        });
        read_rx
    }

    async fn write_pv(&self, name: &str, value: impl Into<PutValue>) -> Result<(), ClientError> {
        let channel = self.get_channel(name.to_owned()).await?;
        if matches!(channel.permissions, Access::None | Access::Read) {
            return Err(ClientError::ChannelReadOnly);
        };
        let (tx, rx) = oneshot::channel();
        self.requests_tx
            .send(CircuitRequest::Write {
                channel: channel.cid,
                reply: tx,
                value: value.into(),
                notify: true,
            })
            .await
            .map_err(|_| ClientError::ClientClosed)?;
        rx.await.unwrap_or(Err(ClientError::ChannelClosed))
    }

    /// Async-handle fetching a channel, given only a handle to the circuit request queue
    ///
    /// This means that we can run channel-request flows without holding a mutable handle
    /// to self.
    async fn get_channel_from(
        requests: &mpsc::Sender<CircuitRequest>,
        name: &str,
    ) -> Result<ChannelInfo, ClientError> {
        // Get the channel first
        let (tx, rx) = oneshot::channel();
        // Send the GetChannel request, with a reply oneshot
        requests
            .send(CircuitRequest::GetChannel(name.to_string(), tx))
            .await
            .map_err(|_| ClientError::ClientClosed)?;

        // Wait for a response on this oneshot
        rx.await.map_err(|_| ClientError::ClientClosed)?
    }

    fn write_spawn(
        &self,
        name: &str,
        value: PutValue,
    ) -> oneshot::Receiver<Result<(), ClientError>> {
        let (write_tx, write_rx) = oneshot::channel();
        let name = name.to_string();
        let requests_tx = self.requests_tx.clone();
        // Note: Because spawning, we cannot do this whilst holding &self. So do it by
        // communicating via completely cloneable channels.
        let deadline = tokio::time::Instant::now() + self.connection_timeout;
        tokio::spawn(async move {
            let channel = timeout_at(deadline, Self::get_channel_from(&requests_tx, &name));
            // There is no limit after this, because the reply only comes once the write has
            // completed. That can take minutes, such as for moving a motor.
            let channel = match channel.await.unwrap_or(Err(ClientError::TimedOut)) {
                Ok(c) => c,
                Err(e) => {
                    let _ = write_tx.send(Err(e));
                    return;
                }
            };

            // We have a channel! Request the write...
            trace!("Circuit write_pv got channel: {channel:?}");
            let (tx, rx) = oneshot::channel();
            let _ = requests_tx
                .send(CircuitRequest::Write {
                    channel: channel.cid,
                    reply: tx,
                    value,
                    notify: true,
                })
                .await;
            let Ok(res) = rx.await else {
                let _ = write_tx.send(Err(ClientError::ClientClosed));
                return;
            };
            trace!("Circuit write got result: {res:?}");
            let _ = write_tx.send(res);
        });
        write_rx
    }

    async fn unsubscribe(&self, subscription_id: u32) {
        let _ = self
            .requests_tx
            .send(CircuitRequest::Unsubscribe(subscription_id))
            .await;
    }
    /// Do a circuit subscription, by spawning a task
    ///
    /// The client gets a [`ClientInternalRequest::SubscriptionEnded`] if this fails, or when
    /// the subscription ends, unless it is because the whole circuit has closed.
    fn subscribe_spawn(&self, request: SubscriptionRequest, attempt: u32, senders: PvSenders) {
        let requests_tx = self.requests_tx.clone();
        let client_messages = self.client_messages.clone();
        tokio::spawn(async move {
            let channel = match Self::get_channel_from(&requests_tx, &request.name).await {
                Ok(channel) => channel,
                Err(ClientError::ClientClosed) => return,
                Err(e) => {
                    debug!(
                        "Could not open channel to subscribe to {}: {e}",
                        request.name
                    );
                    let _ = client_messages.send(ClientInternalRequest::SubscriptionEnded {
                        name: request.name,
                        attempt,
                        reason: SubscriptionEnd::Refused,
                    });
                    return;
                }
            };
            trace!("Circuit subscription got channel: {channel:?}");
            let _ = requests_tx
                .send(CircuitRequest::Subscribe {
                    channel: channel.cid,
                    length: request.length,
                    dbr_type: DbrType {
                        basic_type: request.basic_type.unwrap_or(channel.native_type),
                        category: request.kind,
                    },
                    mask: request.monitor,
                    name: request.name,
                    attempt,
                    senders,
                })
                .await;
        });
    }
}

#[derive(Debug, Default, Copy, Clone)]
enum ChannelState {
    #[default]
    Closed,
    SentCreate,
    Ready,
}

/// Summary of channel information
#[derive(Debug, Clone, Copy)]
struct ChannelInfo {
    state: ChannelState,
    native_type: DbrBasicType,
    native_count: u32,
    cid: u32,
    permissions: Access,
}

#[derive(Debug, Default)]
struct Channel {
    name: String,
    state: ChannelState,
    native_type: Option<DbrBasicType>,
    native_count: u32,
    cid: u32,
    sid: u32,
    permissions: Access,
    /// Watchers waiting for this channel to be open
    pending_open: Vec<oneshot::Sender<Result<ChannelInfo, ClientError>>>,
    /// A list of all Ioid of open subscriptions
    subscribers: Vec<Ioid>,
}

impl Channel {
    fn info(&self) -> ChannelInfo {
        ChannelInfo {
            state: self.state,
            native_type: self.native_type.unwrap(),
            native_count: self.native_count,
            cid: self.cid,
            permissions: self.permissions,
        }
    }
}

type Ioid = u32;
type ChannelId = u32;

struct Monitor {
    channel_id: ChannelId,
    last_update: Instant,
    length: u32,
    dbr_type: DbrType,
    /// The PV name, and which of the client's attempts to subscribe to it this is
    name: String,
    attempt: u32,
    senders: PvSenders,
}
// Inner circuit state, used to hold async management data
struct CircuitInternal {
    /// A copy of the address we are connected to
    address: SocketAddr,
    connection_timeout: Duration,
    /// When the last message was received. Used to calculate Echo timing.
    last_received_message_at: Instant,
    last_echo_sent_at: Instant,
    /// Has the server taken too long to reply to an Echo?
    unresponsive: bool,
    // requests_tx: mpsc::Sender<CircuitRequest>,
    requests_rx: mpsc::Receiver<CircuitRequest>,
    cancel: CancellationToken,
    next_cid: ChannelId,
    /// Replies are matched to requests by Ioid alone, so it must be unique over
    /// the whole circuit, not only within a channel
    next_ioid: Ioid,
    channels: HashMap<ChannelId, Channel>,
    channel_lookup: HashMap<String, ChannelId>,
    /// Watchers waiting for specific reads
    pending_reads: HashMap<u32, (ChannelId, oneshot::Sender<Result<Dbr, ClientError>>)>,
    /// Watchers waiting for write notifications
    pending_writes: HashMap<u32, (ChannelId, oneshot::Sender<Result<(), ClientError>>)>,
    /// Active subscriptions to updates
    monitors: HashMap<Ioid, Monitor>,
    /// For sending messages back to the client
    client_messages: UnboundedSender<ClientInternalRequest>,
}

impl CircuitInternal {
    async fn circuit_lifecycle(&mut self, tcp: TcpStream) {
        debug!("Started circuit to {}", self.address);
        let mut notifier = CloseNotifier {
            address: self.address,
            remote_exit: true,
            cancel: self.cancel.clone(),
            client_messages: self.client_messages.clone(),
        };
        let (tcp_rx, mut tcp_tx) = split(tcp);
        let mut framed = FramedRead::with_capacity(tcp_rx, ClientMessage::default(), 16384usize);
        let connection_timeout = self.connection_timeout;
        let activity_period = connection_timeout / 2;
        // Leave time to notice this before giving up, however short the timeout
        let echo_period = MAX_ECHO_REPLY_TIME.min(activity_period / 2);
        let remote_exit = loop {
            let echo_pending = self.last_echo_sent_at > self.last_received_message_at;
            let next_timing_stop = if echo_pending && !self.unresponsive {
                self.last_echo_sent_at + echo_period
            } else {
                max(self.last_echo_sent_at, self.last_received_message_at) + activity_period
            };
            let messages_out = select! {
                _ = self.cancel.cancelled() => break false,
                incoming = framed.next() => match incoming {
                    Some(message) => match message {
                        Ok(message) => {
                            let replies = self.handle_message(message);
                            self.set_responsive(true);
                            Some(replies)
                        }
                        Err(e) => {
                            error!("Got error processing server message: {e}");
                            continue;
                        }
                    },
                    None => break true,
                },
                request = self.requests_rx.recv() => match request {
                    Some(req) => Some(self.handle_request(req).await),
                    // The channel letting the client control this circuit was closed
                    None => break false,
                },
                _ = tokio::time::sleep_until(next_timing_stop.into()) => {
                    if !echo_pending {
                        self.last_echo_sent_at = Instant::now();
                        Some(vec![Message::Echo])
                    } else if !self.unresponsive {
                        warn!("Server {} is not responding", self.address);
                        self.set_responsive(false);
                        None
                    } else {
                        // We sent an echo already, this is the termination time
                        error!("Received no reply from server, assuming connection dead");
                        break true;
                    }
                },
            };

            // Send any messages out
            if let Some(messages) = messages_out {
                for message in &messages {
                    trace!("Sending {message:?}");
                }
                // A server that has stopped reading would otherwise block us here for ever
                let write = Message::write_all_messages(&messages, &mut tcp_tx);
                if !matches!(timeout(connection_timeout, write).await, Ok(Ok(()))) {
                    error!("Failed to write messages to io stream, aborting");
                    break true;
                }
            }
        };
        trace!("Circuit closing");
        notifier.remote_exit = remote_exit;
        drop(notifier);
        let _ = tcp_tx.shutdown().await;
    }

    fn create_channel(&mut self, name: String) -> (&mut Channel, Vec<Message>) {
        // We need to open a new channel
        let cid = self.next_cid;
        self.next_cid = self.next_cid.wrapping_add(1);
        let channel = Channel {
            name: name.clone(),
            cid,
            state: ChannelState::SentCreate, // Or, about to, anyway
            ..Default::default()
        };
        let _span = debug_span!("create_channel", cid = cid).entered();
        debug!("Creating channel '{name}' cid: {cid}");
        self.channel_lookup.insert(name.clone(), cid);
        self.channels.insert(cid, channel);
        (
            self.channels.get_mut(&cid).unwrap(),
            vec![
                messages::CreateChannel {
                    client_id: cid,
                    channel_name: name,
                    ..Default::default()
                }
                .into(),
            ],
        )
    }

    async fn handle_request(&mut self, request: CircuitRequest) -> Vec<Message> {
        match request {
            CircuitRequest::GetChannel(name, sender) => {
                if let Some(id) = self.channel_lookup.get(&name) {
                    // We already have this channel.. let's check if it is open
                    let channel = self.channels.get_mut(id).unwrap();
                    match channel.state {
                        ChannelState::Closed => panic!("We should never see a closed channel?"),
                        ChannelState::SentCreate => channel.pending_open.push(sender),
                        ChannelState::Ready => {
                            // Already ready, just send it out
                            let _ = sender.send(Ok(channel.info()));
                        }
                    }
                    Vec::new()
                } else {
                    let (channel, messages) = self.create_channel(name);
                    channel.pending_open.push(sender);
                    // Pass the channel create messages back
                    messages
                }
            }
            CircuitRequest::Read {
                channel: cid,
                length,
                category,
                reply,
                basic_type,
            } => {
                let Some(channel) = self.channels.get_mut(&cid) else {
                    let _ = reply.send(Err(ClientError::ChannelClosed));
                    return Vec::new();
                };
                let _span = debug_span!("handle_request", cid = cid).entered();
                // Send the read request
                let ioid = wrapping_inplace_add(&mut self.next_ioid);
                debug!(
                    "Sending read request {ioid} for channel {cid} ({})",
                    channel.name
                );
                self.pending_reads.insert(ioid, (cid, reply));
                vec![
                    messages::ReadNotify {
                        data_type: DbrType {
                            basic_type: basic_type.unwrap_or(channel.native_type.unwrap()),
                            category,
                        },
                        data_count: length as u32,
                        server_id: channel.sid,
                        client_ioid: ioid,
                    }
                    .into(),
                ]
            }
            CircuitRequest::Write {
                channel: cid,
                reply,
                value,
                notify,
            } => {
                let Some(channel) = self.channels.get_mut(&cid) else {
                    let _ = reply.send(Err(ClientError::ChannelClosed));
                    return Vec::new();
                };
                let _span = debug_span!("handle_request", cid = cid).entered();
                let Some(value) = value.for_type(channel.native_type.unwrap()) else {
                    let _ = reply.send(Err(ClientError::StringTooLong));
                    return Vec::new();
                };
                let ioid = wrapping_inplace_add(&mut self.next_ioid);
                debug!(
                    "Sending write request {ioid} for channel {cid} ({})",
                    channel.name
                );
                let (_, data) = value.to_bytes(None);
                if notify {
                    self.pending_writes.insert(ioid, (cid, reply));
                    vec![
                        messages::WriteNotify {
                            data_type: DbrType {
                                basic_type: value.get_type(),
                                category: DbrCategory::Basic,
                            },
                            data_count: value.get_count() as u32,
                            server_id: channel.sid,
                            client_ioid: ioid,
                            data,
                        }
                        .into(),
                    ]
                } else {
                    vec![
                        messages::Write {
                            data_type: DbrType {
                                basic_type: value.get_type(),
                                category: DbrCategory::Basic,
                            },
                            data_count: value.get_count() as u32,
                            server_id: channel.sid,
                            client_ioid: ioid,
                            data,
                        }
                        .into(),
                    ]
                }
            }
            CircuitRequest::Subscribe {
                channel: cid,
                length,
                dbr_type,
                senders,
                mask,
                name,
                attempt,
            } => {
                // The caller has checked that the channel was open, but the server could
                // have closed it since.
                let Some(channel) = self.channels.get_mut(&cid) else {
                    self.report_subscription_end(name, attempt, SubscriptionEnd::Refused);
                    return Vec::new();
                };
                let _span = debug_span!("handle_request", cid = cid).entered();
                let ioid = wrapping_inplace_add(&mut self.next_ioid);
                self.monitors.insert(
                    ioid,
                    Monitor {
                        last_update: Instant::now(),
                        length: length as u32,
                        dbr_type,
                        name,
                        attempt,
                        senders,
                        channel_id: cid,
                    },
                );
                channel.subscribers.push(ioid);
                vec![
                    messages::EventAdd {
                        data_type: dbr_type,
                        data_count: length as u32,
                        server_id: channel.sid,
                        subscription_id: ioid,
                        mask,
                    }
                    .into(),
                ]
            }
            CircuitRequest::Unsubscribe(ioid) => {
                debug!("Got unsubscribe request for: {ioid}");
                self.create_unsubscribe_message(ioid).into_iter().collect()
            }
        }
    }
    fn create_unsubscribe_message(&mut self, ioid: Ioid) -> Option<Message> {
        // Remove entries for this subscription. If it isn't present
        // in all of the tracking tables, then assume we're in the middle
        // of shutdown and don't send an explicit EventCancel.
        if let Some(monitor) = self.discard_subscription(ioid)
            && let Some(channel) = self.channels.get(&monitor.channel_id)
        {
            Some(
                messages::EventCancel {
                    data_type: monitor.dbr_type,
                    data_count: monitor.length,
                    server_id: channel.sid,
                    subscription_id: ioid,
                }
                .into(),
            )
        } else {
            None
        }
    }
    fn handle_message(&mut self, message: ClientMessage) -> Vec<Message> {
        self.last_received_message_at = Instant::now();
        trace!("Received message: {message:?}");
        match message {
            ClientMessage::AccessRights(msg) => {
                let _span = debug_span!("handle_message", cid = &msg.client_id).entered();
                let Some(channel) = self.channels.get_mut(&msg.client_id) else {
                    debug!("Got message for closed/uncreated channel");
                    return Vec::new();
                };
                debug!("Got AccessRights update: {}", msg.access_rights);
                channel.permissions = msg.access_rights;
                Vec::new()
            }
            ClientMessage::CreateChannelResponse(msg) => {
                let _span = debug_span!("handle_message", cid = &msg.client_id).entered();
                let Some(channel) = self.channels.get_mut(&msg.client_id) else {
                    debug!("Got message for closed/uncreated channel: {msg:?}");
                    return Vec::new();
                };
                channel.native_count = msg.data_count;
                channel.native_type = Some(msg.data_type);
                channel.state = ChannelState::Ready;
                channel.sid = msg.server_id;
                let info = channel.info();

                for sender in channel.pending_open.drain(..) {
                    let _ = sender.send(Ok(info));
                }
                Vec::new()
            }
            ClientMessage::CreateChannelFailure(msg) => {
                let Some(channel) = self.remove_channel(msg.client_id) else {
                    warn!(
                        "Got channel failure message for a nonexistent channel {}",
                        msg.client_id
                    );
                    return Vec::new();
                };
                debug!("Server refused channel to {}", channel.name);
                for sender in channel.pending_open {
                    let _ = sender.send(Err(ClientError::ChannelCreateFailed));
                }
                Vec::new()
            }
            ClientMessage::ServerDisconnect(msg) => {
                let Some(channel) = self.remove_channel(msg.client_id) else {
                    debug!("Server disconnected unknown channel {}", msg.client_id);
                    return Vec::new();
                };
                debug!("Server disconnected channel to {}", channel.name);
                for sender in channel.pending_open {
                    let _ = sender.send(Err(ClientError::ChannelClosed));
                }
                for ioid in channel.subscribers {
                    self.end_subscription(ioid, SubscriptionEnd::Lost);
                }
                // Nothing is going to answer these any more
                for (_, (_, reply)) in self
                    .pending_reads
                    .extract_if(|_, (cid, _)| *cid == msg.client_id)
                {
                    let _ = reply.send(Err(ClientError::ChannelClosed));
                }
                for (_, (_, reply)) in self
                    .pending_writes
                    .extract_if(|_, (cid, _)| *cid == msg.client_id)
                {
                    let _ = reply.send(Err(ClientError::ChannelClosed));
                }
                Vec::new()
            }
            ClientMessage::ReadNotifyResponse(msg) => {
                let Some((_, reply_tx)) = self.pending_reads.remove(&msg.client_ioid) else {
                    warn!("Got ReadNotifyResponse for apparently unknown read request?! {msg:?}");
                    return Vec::new();
                };
                debug!("Processing message {msg:?}");
                match Dbr::from_bytes(msg.data_type, msg.data_count as usize, &msg.data) {
                    Ok(dbr) => {
                        let _ = reply_tx.send(Ok(dbr));
                    }
                    Err(_) => {
                        let _ = reply_tx.send(Err(ClientError::ServerSentInvalidMessage));
                    }
                };
                Vec::new()
            }
            ClientMessage::Echo => Vec::new(), // Echo just bumps our last_received message counter
            ClientMessage::Version(_msg) => {
                warn!("Got unexpected VERSION message in normal circuit lifecycle.");
                Vec::new()
            }
            ClientMessage::EventAddResponse(msg) => {
                let Some(monitor) = self.monitors.get(&msg.subscription_id) else {
                    warn!(
                        "Got subscription message without associated channel: {}",
                        msg.subscription_id
                    );
                    return Vec::new();
                };
                let _span = debug_span!("handle_message", cid = monitor.channel_id).entered();
                if msg.data.is_empty() {
                    // This is a special case: The server is ending the subscription. If
                    // we had asked it to, then there would not still be a monitor.
                    debug!(
                        "Got empty EventAddResponse: Purging subscription {}",
                        msg.subscription_id
                    );
                    self.end_subscription(msg.subscription_id, SubscriptionEnd::Lost);
                    return Vec::new();
                }
                if msg.status_code != ErrorCondition::Normal {
                    // For example, when we are no longer allowed to read this. The data is
                    // meaningless, but the subscription is still open and can recover.
                    warn!(
                        "Got error for subscription to {}: {}",
                        monitor.name, msg.status_code
                    );
                    monitor.senders.disconnected();
                    return Vec::new();
                }
                let Ok(dbr) = Dbr::from_bytes(msg.data_type, msg.data_count as usize, &msg.data)
                else {
                    error!("Got invalid subscription response from server: {msg:?}");
                    return Vec::new();
                };
                debug!(
                    "Got subscription {} response: {:?}",
                    msg.subscription_id, dbr
                );
                if !monitor.senders.publish(dbr) {
                    debug!(
                        "Got subscription message but all listeners have dropped. Unsubscribing."
                    );
                    let (name, attempt) = (monitor.name.clone(), monitor.attempt);
                    let message = self.create_unsubscribe_message(msg.subscription_id);
                    self.report_subscription_end(name, attempt, SubscriptionEnd::Unused);
                    return message.into_iter().collect();
                }
                Vec::new()
            }
            ClientMessage::WriteNotifyResponse(msg) => {
                let Some((_, tx)) = self.pending_writes.remove(&msg.client_ioid) else {
                    debug!("Got WriteNotifyResponse for unknown write ioid!");
                    return Vec::new();
                };
                if msg.status_code == 1 {
                    let _ = tx.send(Ok(()));
                } else {
                    let _ = tx.send(Err(ClientError::WriteFailed(msg.status_code)));
                }
                Vec::new()
            }
            ClientMessage::ECAError(msg) => {
                self.handle_error(msg);
                Vec::new()
            }
            ClientMessage::EventCancelResponse(_) => {
                trace!("Got confirmation of EventCancel from server");
                Vec::new()
            }
            msg => {
                debug!("Got unhandled message from server: {msg:?}");
                Vec::new()
            }
        }
    }

    /// The server sent an error message in place of the normal reply to a request
    fn handle_error(&mut self, error: messages::ECAError) {
        let request = &error.original_request;
        warn!(
            "Server {} sent an error in response to command {}: {} ({})",
            self.address, request.command, error.condition, error.error_message
        );
        let result = ClientError::ServerError(error.condition);
        match request.command {
            1 => self.end_subscription(request.field_4_parameter_2, SubscriptionEnd::Refused),
            15 => {
                if let Some((_, reply)) = self.pending_reads.remove(&request.field_4_parameter_2) {
                    let _ = reply.send(Err(result));
                }
            }
            18 => {
                if let Some(channel) = self.remove_channel(request.field_3_parameter_1) {
                    for sender in channel.pending_open {
                        let _ = sender.send(Err(ClientError::ChannelCreateFailed));
                    }
                }
            }
            19 => {
                if let Some((_, reply)) = self.pending_writes.remove(&request.field_4_parameter_2) {
                    let _ = reply.send(Err(result));
                }
            }
            _ => (),
        }
    }

    /// Discard any internal state tracking subscriptions
    ///
    /// Used when the event stream has already been closed (or you are about to close it)
    fn discard_subscription(&mut self, ioid: Ioid) -> Option<Monitor> {
        let monitor = self.monitors.remove(&ioid)?;
        // Remove this Ioid from the channel subscriptions
        if let Some(channel) = self.channels.get_mut(&monitor.channel_id) {
            channel.subscribers.retain(|v| *v != ioid);
        }
        Some(monitor)
    }

    /// Discard a subscription that the server has ended, and tell the client
    fn end_subscription(&mut self, ioid: Ioid, reason: SubscriptionEnd) {
        if let Some(monitor) = self.discard_subscription(ioid) {
            self.report_subscription_end(monitor.name, monitor.attempt, reason);
        }
    }

    fn set_responsive(&mut self, responsive: bool) {
        if self.unresponsive == responsive {
            self.unresponsive = !responsive;
            for monitor in self.monitors.values() {
                monitor.senders.set_responsive(responsive);
            }
        }
    }

    fn report_subscription_end(&self, name: String, attempt: u32, reason: SubscriptionEnd) {
        let _ = self
            .client_messages
            .send(ClientInternalRequest::SubscriptionEnded {
                name,
                attempt,
                reason,
            });
    }

    /// Forget a channel that the server has closed, or never opened
    fn remove_channel(&mut self, cid: ChannelId) -> Option<Channel> {
        let channel = self.channels.remove(&cid)?;
        self.channel_lookup.remove(&channel.name);
        Some(channel)
    }
}

#[derive(Debug)]
enum CircuitState {
    Pending,
    Open(Circuit),
}
/// Internal state for the Client async task
///
/// Because we want to manage state outside of a direct user async call
/// (e.g. managing reconnection), we need to have a separate task loop to
/// communicate with.
///
/// Anything related to managing reconnections should go in here.
struct ClientInternal {
    cancellation: CancellationToken,
    /// How long a server can go without answering, before giving up on it
    connection_timeout: Duration,
    /// Keep track of open subscriptions, independently of circuit, for reconnection
    subscriptions: Arc<Mutex<SubscriptionKeeper>>,
    /// The queue to handle notifications about discovered PV IOC
    pv_search_results: mpsc::UnboundedReceiver<(String, Option<SocketAddr>)>,
    /// Currently active connections
    circuits: HashMap<SocketAddr, CircuitState>,
    /// Known and trusted resolutions to specific PV requests
    known_ioc: HashMap<String, SocketAddr>,
    /// Servers we have seen broadcasting.
    /// Used to search again upon the appearance of a new server, or one
    /// restarting (at which point the beacon ID resets).
    observed_beacons: BeaconMap,
    /// The searcher object
    searcher: Searcher,
    /// Requests coming from the Client user
    requests: mpsc::UnboundedReceiver<ClientRequest>,
    /// Internal lifecycle messages
    internal_requests: mpsc::UnboundedSender<ClientInternalRequest>,
    /// Tasks we've launched
    subtasks: JoinSet<()>,

    pending_reads: Requests<ReadRequest>,
    pending_writes: Requests<WriteRequest>,
    /// Every PV that we are, or are trying to be, subscribed to
    active_subs: HashMap<String, ActiveSubscription>,
    next_internal_id: Ioid,
}

trait RequestInfo {
    type Error: Clone;
    fn name(&self) -> &str;
}

#[derive(Debug)]
struct ReadRequest {
    name: String,
    kind: DbrCategory,
    length: usize,
    response: oneshot::Sender<Result<Dbr, GetError>>,
    ioid: Option<Ioid>,
}
impl RequestInfo for ReadRequest {
    type Error = GetError;

    fn name(&self) -> &str {
        &self.name
    }
}

#[derive(Debug)]
struct WriteRequest {
    name: String,
    value: PutValue,
    response: oneshot::Sender<Result<(), PutError>>,
    ioid: Option<Ioid>,
}
impl RequestInfo for WriteRequest {
    type Error = PutError;
    fn name(&self) -> &str {
        &self.name
    }
}
#[derive(Debug, Clone)]
struct SubscriptionRequest {
    name: String,
    kind: DbrCategory,
    basic_type: Option<DbrBasicType>,
    length: usize,
    monitor: MonitorMask,
}

/// Why a subscription ended, whilst its circuit is still open
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum SubscriptionEnd {
    /// Nobody is listening to it any more
    Unused,
    /// The server would not open the channel
    Refused,
    /// The server closed the channel or the subscription
    Lost,
}

/// How far we have got with subscribing to a PV
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum SubscriptionProgress {
    /// Waiting for a while after a failure
    BackingOff,
    Searching,
    /// Know which server to use, but do not have a circuit to it yet
    Found(SocketAddr),
    /// Sent to the circuit, whether or not anything has come back
    Requested(SocketAddr),
}

#[derive(Debug)]
struct ActiveSubscription {
    request: SubscriptionRequest,
    progress: SubscriptionProgress,
    /// Changes with every request or delay, to recognise outdated messages about them
    attempt: u32,
    /// How many times in a row this has not worked
    failures: u32,
    requested_at: Instant,
}

impl ActiveSubscription {
    /// Work out how long to wait after a failure, having had a value from it or not
    fn next_delay(&mut self, was_live: bool) -> Duration {
        if was_live && self.requested_at.elapsed() >= SUBSCRIPTION_STABLE_AFTER {
            self.failures = 0;
            return Duration::ZERO;
        }
        let delay = MIN_SUBSCRIPTION_DELAY * 2u32.saturating_pow(self.failures.min(16));
        self.failures = self.failures.saturating_add(1);
        delay.min(MAX_SUBSCRIPTION_DELAY)
    }
}

/// How long to wait for the reply to an Echo before saying that something is wrong
const MAX_ECHO_REPLY_TIME: Duration = Duration::from_secs(5);

/// How long to wait before trying to subscribe again. Doubles with each failure in a row
const MIN_SUBSCRIPTION_DELAY: Duration = Duration::from_secs(1);
const MAX_SUBSCRIPTION_DELAY: Duration = Duration::from_secs(30);
/// Losing a subscription that lasted this long does not count as a failure
const SUBSCRIPTION_STABLE_AFTER: Duration = Duration::from_secs(5);

#[derive(Debug)]
struct Requests<T> {
    /// Requests that we don't even know the IOC for
    searching_for_pv: Vec<T>,
    /// Requests that we've determined IOC, and are waiting for connection
    waiting_for_circuit: HashMap<SocketAddr, Vec<T>>,
    /// Requests that have been sent to the IOC
    dispatched: HashMap<Ioid, T>,
}
impl<T> Default for Requests<T> {
    fn default() -> Self {
        Self {
            // pending: Vec::new(),
            searching_for_pv: Vec::new(),
            waiting_for_circuit: HashMap::new(),
            dispatched: HashMap::new(),
        }
    }
}
impl<T> Requests<T>
where
    T: RequestInfo,
{
    fn add(&mut self, request: T, known_ioc: Option<SocketAddr>) {
        if let Some(ioc) = known_ioc {
            self.waiting_for_circuit
                .entry(ioc)
                .or_default()
                .push(request);
        } else {
            self.searching_for_pv.push(request);
        }
    }
    fn get_waiting_for(&mut self, address: SocketAddr) -> Vec<T> {
        self.waiting_for_circuit
            .remove(&address)
            .unwrap_or_default()
    }
    fn dispatched(&mut self, ioid: Ioid, request: T) {
        self.dispatched.insert(ioid, request);
    }
    /// We have found an IOC serving a specific PV name
    fn found_pv(&mut self, name: &str, address: SocketAddr) {
        self.waiting_for_circuit
            .entry(address)
            .or_default()
            .extend(self.searching_for_pv.extract_if(.., |r| r.name() == name));
    }
}

impl Requests<ReadRequest> {
    fn mark_no_pv_found(&mut self, name: &str) {
        for req in self.searching_for_pv.extract_if(.., |k| k.name == name) {
            let _ = req.response.send(Err(GetError::CouldNotFindIOC));
        }
    }
    fn mark_circuit_failed(&mut self, ioc: SocketAddr, error: GetError) {
        if let Some(tasks) = self.waiting_for_circuit.remove(&ioc) {
            for task in tasks {
                let _ = task.response.send(Err(error.clone()));
            }
        }
    }
    fn fulfill(&mut self, ioid: Ioid, result: Result<Dbr, ClientError>) {
        if let Some(req) = self.dispatched.remove(&ioid) {
            let dbr = result.map_err(|e| match e {
                ClientError::TimedOut => GetError::TimedOut,
                _ => GetError::InternalClientError,
            });
            let _ = req.response.send(dbr);
        }
    }
}
impl Requests<WriteRequest> {
    fn mark_no_pv_found(&mut self, name: &str) {
        for req in self.searching_for_pv.extract_if(.., |k| k.name == name) {
            let _ = req.response.send(Err(PutError::CouldNotFindIOC));
        }
    }
    fn mark_circuit_failed(&mut self, ioc: SocketAddr, error: PutError) {
        if let Some(tasks) = self.waiting_for_circuit.remove(&ioc) {
            for task in tasks {
                let _ = task.response.send(Err(error.clone()));
            }
        }
    }
    fn fulfill(&mut self, ioid: Ioid, result: Result<(), ClientError>) {
        if let Some(req) = self.dispatched.remove(&ioid) {
            let dbr = result.map_err(|e| match e {
                ClientError::TimedOut => PutError::TimedOut,
                ClientError::StringTooLong => PutError::StringTooLong,
                _ => PutError::InternalClientError,
            });
            let _ = req.response.send(dbr);
        }
    }
}
/// The last beacon from each server: its ID, and when it arrived
type BeaconMap = Arc<Mutex<HashMap<SocketAddr, (u32, Instant)>>>;

/// The least time between reacting to beacons, however many servers are (re)starting
const BEACON_REACTION_PERIOD: Duration = Duration::from_secs(1);

/// The same beacon can arrive several times, by different routes, within this long
const DUPLICATE_BEACON_PERIOD: Duration = Duration::from_secs(1);

/// Does a beacon suggest that a server, or the network between us, has just come back?
///
/// Otherwise the ID always goes up by one.
fn is_beacon_anomaly(previous: Option<(u32, Instant)>, id: u32, now: Instant) -> bool {
    match previous {
        None => true,
        Some((previous, at)) if previous == id => {
            now.saturating_duration_since(at) > DUPLICATE_BEACON_PERIOD
        }
        Some((previous, _)) => previous.wrapping_add(1) != id,
    }
}

/// Record the beacons that the CA repeater on this host passes on to us, and send
/// [`ClientInternalRequest::ServersChanged`] if they show that a server could have appeared.
///
/// We do not listen on the repeater's port ourselves, even if we could share
/// it: only one of the sockets sharing a port gets each unicast packet, so we
/// would take the registrations of other clients away from the repeater.
///
/// Without a repeater we get no beacons, so `repeater` makes sure that there is one if it can.
async fn receive_beacons(
    socket: UdpSocket,
    mut repeater: RepeaterKeeper,
    beacons: BeaconMap,
    client: mpsc::UnboundedSender<ClientInternalRequest>,
) {
    // Every client on the network sees the same beacon, so do not all react at once. The port
    // number is as good as random for this.
    let spread = socket.local_addr().map_or(0, |a| a.port() % 128);
    let spread = Duration::from_millis(spread.into());
    let mut last_reaction: Option<tokio::time::Instant> = None;
    let mut react_at: Option<tokio::time::Instant> = None;
    let mut register_at = tokio::time::Instant::now();
    let mut buf: Vec<u8> = vec![0; 0xFFFF];
    loop {
        let (size, addr) = select! {
            _ = tokio::time::sleep_until(react_at.unwrap_or_else(tokio::time::Instant::now)),
                if react_at.is_some() =>
            {
                react_at = None;
                last_reaction = Some(tokio::time::Instant::now());
                let _ = client.send(ClientInternalRequest::ServersChanged);
                continue;
            },
            _ = tokio::time::sleep_until(register_at) => {
                register_at = tokio::time::Instant::now() + repeater.register(&socket).await;
                continue;
            },
            r = socket.recv_from(&mut buf) => match r {
                Ok(r) => r,
                // Some platforms report here that there was no repeater to send to
                Err(e) if matches!(
                    e.kind(),
                    ErrorKind::Interrupted | ErrorKind::ConnectionReset | ErrorKind::ConnectionRefused
                ) => continue,
                Err(e) => {
                    warn!("Got unresumable error whilst watching beacons: {e:?}");
                    return;
                }
            }
        };
        for (server, id) in repeater.receive(&buf[..size], addr) {
            let now = Instant::now();
            let previous = beacons.lock().unwrap().insert(server, (id, now));
            if react_at.is_none() && is_beacon_anomaly(previous, id, now) {
                debug!("Server {server} may have just appeared");
                let soon = tokio::time::Instant::now() + spread;
                react_at = Some(match last_reaction {
                    Some(last) => soon.max(last + BEACON_REACTION_PERIOD),
                    None => soon,
                });
            }
        }
    }
}

impl ClientInternal {
    async fn start(
        cancel_token: CancellationToken,
        search_port: u16,
        connection_timeout: Duration,
        repeater: RepeaterKeeper,
        broadcast_addresses: Option<Vec<SocketAddr>>,
        subscriptions: Arc<Mutex<SubscriptionKeeper>>,
        started: oneshot::Sender<Result<mpsc::UnboundedSender<ClientRequest>, io::Error>>,
    ) {
        // Make a channel for search results
        let (search_tx, search_rx) = mpsc::unbounded_channel();

        let searcher = match Self::start_searcher(
            search_port,
            broadcast_addresses,
            cancel_token.clone(),
            search_tx,
        )
        .await
        {
            Ok(x) => x,
            Err(e) => {
                let _ = started.send(Err(e));
                return;
            }
        };
        let (tx, rx) = mpsc::unbounded_channel();
        let (tx_i, mut rx_i) = mpsc::unbounded_channel();

        let mut internal = ClientInternal {
            cancellation: cancel_token,
            connection_timeout,
            subscriptions,
            pv_search_results: search_rx,
            circuits: HashMap::new(),
            observed_beacons: Default::default(),
            searcher,
            requests: rx,
            subtasks: Default::default(),
            known_ioc: Default::default(),
            internal_requests: tx_i,
            next_internal_id: 0,
            pending_reads: Default::default(),
            pending_writes: Default::default(),
            active_subs: Default::default(),
        };
        if let Err(err) = internal.watch_beacons(repeater).await {
            warn!("Failed to create beacon watcher, will run without: {err:?}");
        }

        let _ = started.send(Ok(tx));
        loop {
            select! {
                _ = internal.cancellation.cancelled() => break,
                request = internal.requests.recv() => match request {
                    Some(r) => internal.handle_request(r),
                    None => break,
                },
                request = rx_i.recv() => internal.handle_internal_request(request.unwrap()),
                Some((pv, addr)) = internal.pv_search_results.recv() => internal.handle_pv_result(&pv, addr),
                // Finished tasks are otherwise kept until the client closes
                Some(_) = internal.subtasks.join_next() => (),
            }
        }
        internal.subscriptions.lock().unwrap().close();
    }

    async fn start_searcher(
        search_port: u16,
        broadcast_addresses: Option<Vec<SocketAddr>>,
        cancel_token: CancellationToken,
        results_sender: mpsc::UnboundedSender<(String, Option<SocketAddr>)>,
    ) -> Result<Searcher, io::Error> {
        // let cancel = CancellationToken::new();
        let builder = SearcherBuilder::new()
            .search_port(search_port)
            .stop_token(cancel_token)
            .report_to(results_sender);
        let searcher = if let Some(addr) = broadcast_addresses {
            builder.broadcast_to(addr)
        } else {
            builder
        }
        .start()
        .await
        .unwrap();
        Ok(searcher)
    }

    /// Watch for beacons, and record their ID and timestamp into the client map
    async fn watch_beacons(&mut self, repeater: RepeaterKeeper) -> Result<(), io::Error> {
        // Bind the socket first, so that we know early if it fails
        let socket = UdpSocket::bind((Ipv4Addr::LOCALHOST, 0)).await?;
        let beacon_map = self.observed_beacons.clone();
        let stop = self.cancellation.clone();
        let client = self.internal_requests.clone();
        self.subtasks.spawn(async move {
            select! {
                _ = stop.cancelled() => (),
                _ = receive_beacons(socket, repeater, beacon_map, client) => (),
            }
        });
        Ok(())
    }

    fn handle_request(&mut self, request: ClientRequest) {
        match request {
            ClientRequest::Get {
                name,
                kind,
                length,
                result,
            } => {
                debug!("Got CA read request for {name}");
                let ioc: Option<SocketAddr> = self.queue_ioc_search(&name, false);
                self.pending_reads.add(
                    ReadRequest {
                        name: name.clone(),
                        kind,
                        length,
                        response: result,
                        ioid: None,
                    },
                    ioc,
                );
            }
            ClientRequest::Put {
                name,
                value,
                result,
            } => {
                debug!("Got CA write request for {name}");
                let ioc = self.queue_ioc_search(&name, false);
                self.pending_writes.add(
                    WriteRequest {
                        name,
                        value,
                        response: result,
                        ioid: None,
                    },
                    ioc,
                );
            }
            ClientRequest::Subscribe(request) => {
                let name = request.name.clone();
                if self.active_subs.contains_key(&name) {
                    // Everyone listening to a PV shares a single subscription
                    return;
                }
                self.active_subs.insert(
                    name.clone(),
                    ActiveSubscription {
                        request,
                        progress: SubscriptionProgress::Searching,
                        attempt: 0,
                        failures: 0,
                        requested_at: Instant::now(),
                    },
                );
                self.queue_ioc_search(&name, true);
            }
        }
    }

    /// Do logic for searching for IOC
    ///
    /// If the IOC is already known, then it is returned (although the internal
    /// message saying that it is available is also posted).
    ///
    /// If the IOC is not known, then a search will be started.
    fn queue_ioc_search(&mut self, name: &str, eternal: bool) -> Option<SocketAddr> {
        if let Some(addr) = self.known_ioc.get(name) {
            debug!("  Known IOC: {addr}");
            // We already have it, send ourselves a message to proceed
            let _ = self
                .internal_requests
                .send(ClientInternalRequest::DeterminedPV(
                    name.to_string(),
                    Some(*addr),
                ));
            Some(*addr)
        } else {
            debug!("Doing IOC search for unrecognised PV: {name}");
            // We don't know this IOC, we have to search for it.
            if eternal {
                self.searcher.queue_search_until_found(name.to_string());
            } else {
                self.searcher.queue_search(name);
            }
            None
        }
    }

    fn handle_pv_result(&mut self, name: &str, address: Option<SocketAddr>) {
        debug!("Got notification of PV {name} search conclusion: {address:?}");
        // If this search failed, notify reads and writes
        let Some(addr) = address else {
            self.pending_reads.mark_no_pv_found(name);
            self.pending_writes.mark_no_pv_found(name);
            return;
        };
        // Mark anything waiting for this as now waiting for the circuit
        self.pending_reads.found_pv(name, addr);
        self.pending_writes.found_pv(name, addr);
        if let Some(subscription) = self.active_subs.get_mut(name)
            && subscription.progress == SubscriptionProgress::Searching
        {
            subscription.progress = SubscriptionProgress::Found(addr);
        }
        self.known_ioc.insert(name.to_string(), addr);

        // Temporarily remove the circuit to avoid mutable borrow of self
        let circuit = self.circuits.remove(&addr);

        // Now we know what server a given PV is served by, check if we already have a connection
        match circuit {
            Some(CircuitState::Open(circuit)) => {
                // We already have this circuit open! Send any read requests to it
                self.send_outstanding_requests_for(&circuit);
                self.circuits.insert(addr, CircuitState::Open(circuit));
            }
            Some(CircuitState::Pending) => {
                // Nothing to do, this will open and handle requests when ready
                // So, put the circuit back.
                self.circuits.insert(addr, CircuitState::Pending);
            }
            None => {
                // We need to open this circuit
                self.circuits.insert(addr, CircuitState::Pending);
                let req = self.internal_requests.clone();
                let limit = self.connection_timeout;
                self.subtasks.spawn(async move {
                    // Includes waiting for the server to say something
                    let connect = Circuit::connect(&addr, None, None, limit, req.clone());
                    let result = timeout(limit, connect)
                        .await
                        .unwrap_or_else(|e| Err(ClientError::IO(e.into())));
                    match result {
                        Ok(circuit) => {
                            let _ = req.send(ClientInternalRequest::OpenedCircuit(circuit));
                        }
                        Err(e) => {
                            warn!("Failed to connect to Circuit {addr}: {e}");
                            let _ = req.send(ClientInternalRequest::CircuitOpenFailed(addr));
                        }
                    }
                });
            }
        }
    }

    /// Handle internal operations messages
    ///
    /// We need this because we don't want to block, especially while
    /// holding a mutable self-reference - in the main request handling
    /// function.
    fn handle_internal_request(&mut self, request: ClientInternalRequest) {
        trace!("Handling internal request: {request:?}");
        match request {
            ClientInternalRequest::DeterminedPV(name, address) => {
                self.handle_pv_result(&name, address)
            }
            ClientInternalRequest::ServersChanged => {
                self.searcher.search_again();
                for name in self
                    .subscriptions_where(|progress| progress == SubscriptionProgress::BackingOff)
                {
                    if !self.drop_unused_subscription(&name) {
                        self.search_for_subscription(&name);
                    }
                }
            }
            ClientInternalRequest::OpenedCircuit(circuit) => {
                debug!("Circuit to {} opened", circuit.address);
                self.send_outstanding_requests_for(&circuit);
                self.circuits
                    .insert(circuit.address, CircuitState::Open(circuit));
            }
            ClientInternalRequest::CircuitOpenFailed(socket_addr) => {
                warn!("Circuit {socket_addr} open failed, failing reads");
                self.circuits.remove(&socket_addr);
                self.known_ioc.retain(|_, v| *v != socket_addr);
                self.pending_reads
                    .mark_circuit_failed(socket_addr, GetError::InternalClientError);
                self.pending_writes
                    .mark_circuit_failed(socket_addr, PutError::InternalClientError);
                self.retry_subscriptions_to(socket_addr);
            }
            ClientInternalRequest::ReadAvailable(ioid, result) => {
                trace!("Got read {ioid} from circuit");
                self.pending_reads.fulfill(ioid, result);
            }
            ClientInternalRequest::WriteComplete(ioid, result) => {
                trace!("Got write {ioid} from circuit");
                self.pending_writes.fulfill(ioid, result);
            }
            ClientInternalRequest::CircuitClosed(socket_addr, remote_exit) => {
                // If we didn't initiate the closure, then drop any associated PV
                if remote_exit {
                    trace!(
                        "Remote {socket_addr} closed connection, dropping any known PV associations"
                    );
                    self.known_ioc.retain(|_, v| *v != socket_addr);
                }
                self.circuits.remove(&socket_addr);
                // Handle any outstanding interactions
                // Easy: mark any in-flight reads or writes as failed
                self.pending_reads
                    .mark_circuit_failed(socket_addr, GetError::Closed);
                self.pending_writes
                    .mark_circuit_failed(socket_addr, PutError::Closed);
                self.retry_subscriptions_to(socket_addr);
            }
            ClientInternalRequest::SubscriptionEnded {
                name,
                attempt,
                reason,
            } => {
                if !matches!(self.active_subs.get(&name), Some(s) if s.attempt == attempt) {
                    return;
                }
                debug!("Subscription to {name} ended: {reason:?}");
                match reason {
                    // Somebody could have started listening again since
                    SubscriptionEnd::Unused => {
                        if !self.drop_unused_subscription(&name) {
                            self.search_for_subscription(&name);
                        }
                    }
                    SubscriptionEnd::Refused | SubscriptionEnd::Lost => {
                        self.known_ioc.remove(&name);
                        self.retry_subscription(&name);
                    }
                }
            }
            ClientInternalRequest::RetrySubscription(name, attempt) => {
                if matches!(self.active_subs.get(&name), Some(s) if s.attempt == attempt)
                    && !self.drop_unused_subscription(&name)
                {
                    self.search_for_subscription(&name);
                }
            }
        }
    }

    /// Forget about a subscription if nobody is listening to it. Returns `true` if so.
    fn drop_unused_subscription(&mut self, name: &str) -> bool {
        // New listeners are added with this locked, before asking us to subscribe. So,
        // either we see them here, or will get their request after having forgotten this.
        let unused = self
            .subscriptions
            .lock()
            .unwrap()
            .get(name)
            .reset_if_unused();
        if unused {
            debug!("Nobody is listening to {name} any more");
            self.active_subs.remove(name);
        }
        unused
    }

    /// Start looking for the server of a subscription, or use one that we know about
    fn search_for_subscription(&mut self, name: &str) {
        if let Some(subscription) = self.active_subs.get_mut(name) {
            subscription.progress = SubscriptionProgress::Searching;
            // Ignore the end of any delay that we did not wait for
            subscription.attempt = subscription.attempt.wrapping_add(1);
            self.queue_ioc_search(name, true);
        }
    }

    /// A subscription stopped working. Tell its listeners, then try again after a while
    fn retry_subscription(&mut self, name: &str) {
        if self.drop_unused_subscription(name) {
            return;
        }
        let was_live = self.subscriptions.lock().unwrap().get(name).disconnected();
        let Some(subscription) = self.active_subs.get_mut(name) else {
            return;
        };
        let delay = subscription.next_delay(was_live);
        if delay.is_zero() {
            self.search_for_subscription(name);
            return;
        }
        debug!("Trying to subscribe to {name} again in {delay:?}");
        subscription.progress = SubscriptionProgress::BackingOff;
        subscription.attempt = subscription.attempt.wrapping_add(1);
        let retry =
            ClientInternalRequest::RetrySubscription(name.to_string(), subscription.attempt);
        let requests = self.internal_requests.clone();
        self.subtasks.spawn(async move {
            tokio::time::sleep(delay).await;
            let _ = requests.send(retry);
        });
    }

    /// Retry everything that was relying on a circuit
    fn retry_subscriptions_to(&mut self, address: SocketAddr) {
        for name in self.subscriptions_where(|progress| {
            progress == SubscriptionProgress::Found(address)
                || progress == SubscriptionProgress::Requested(address)
        }) {
            self.retry_subscription(&name);
        }
    }

    fn subscriptions_where(&self, f: impl Fn(SubscriptionProgress) -> bool) -> Vec<String> {
        self.active_subs
            .iter()
            .filter(|(_, subscription)| f(subscription.progress))
            .map(|(name, _)| name.clone())
            .collect()
    }

    fn send_outstanding_requests_for(&mut self, circuit: &Circuit) {
        let mut internal_ioid = self.next_internal_id;

        // Dispatch any read requests waiting for this
        for request in self.pending_reads.get_waiting_for(circuit.address) {
            let ioid = wrapping_inplace_add(&mut internal_ioid);

            let result = circuit.read_spawn(&request.name, request.kind, Some(request.length));
            let mq = self.internal_requests.clone();
            self.subtasks.spawn(async move {
                if let Ok(response) = result.await {
                    let _ = mq.send(ClientInternalRequest::ReadAvailable(ioid, response));
                }
            });
            self.pending_reads.dispatched(ioid, request);
        }

        // Go through all open write requests
        for request in self.pending_writes.get_waiting_for(circuit.address) {
            let result = circuit.write_spawn(&request.name, request.value.clone());
            let ioid = wrapping_inplace_add(&mut internal_ioid);
            // request.ioid = Some(ioid);
            let mq = self.internal_requests.clone();
            self.subtasks.spawn(async move {
                if let Ok(response) = result.await {
                    let _ = mq.send(ClientInternalRequest::WriteComplete(ioid, response));
                }
            });
            self.pending_writes.dispatched(ioid, request);
        }

        // Go through all subscriptions that were waiting for this
        let found = SubscriptionProgress::Found(circuit.address);
        for name in self.subscriptions_where(|progress| progress == found) {
            if self.drop_unused_subscription(&name) {
                continue;
            }
            let senders = self.subscriptions.lock().unwrap().get(&name).clone();
            let Some(subscription) = self.active_subs.get_mut(&name) else {
                continue;
            };
            trace!("Sending outstanding request {subscription:?}");
            subscription.progress = SubscriptionProgress::Requested(circuit.address);
            subscription.attempt = subscription.attempt.wrapping_add(1);
            subscription.requested_at = Instant::now();
            circuit.subscribe_spawn(subscription.request.clone(), subscription.attempt, senders);
        }
        self.next_internal_id = internal_ioid;
    }

    /// Get an internal IOID for matching responses
    fn get_next_id(&mut self) -> Ioid {
        let id = self.next_internal_id;
        self.next_internal_id = self.next_internal_id.wrapping_add(1);
        id
    }
}

/// Why a [`Client::get`] failed
#[derive(thiserror::Error, Debug, Clone)]
pub enum GetError {
    /// The client has stopped, or lost the connection before it could ask
    #[error("The internal client has closed")]
    Closed,
    /// The value cannot be converted to the type that was asked for
    #[error("Could not convert data type to requested")]
    NoConvert,
    /// No server answered a search for this PV
    #[error("Could not find a source IOC for this PV name")]
    CouldNotFindIOC,
    /// The server did not answer within the connection timeout
    #[error("The server did not answer in time")]
    TimedOut,
    /// Anything else, such as failing to connect, or the server refusing
    ///
    /// The details are only logged.
    #[error("Internal client error")]
    InternalClientError,
}
impl From<CouldNotFindError> for GetError {
    fn from(_: CouldNotFindError) -> Self {
        GetError::CouldNotFindIOC
    }
}

/// Why a [`Client::put`] failed
#[derive(thiserror::Error, Debug, Clone)]
#[non_exhaustive]
pub enum PutError {
    /// The client has stopped, or lost the connection before it could ask
    #[error("The internal client has closed")]
    Closed,
    /// No server answered a search for this PV
    #[error("Could not find a source IOC for this PV name")]
    CouldNotFindIOC,
    /// The server did not open a channel to the PV within the connection timeout
    ///
    /// Once the write has been sent, there is no limit.
    #[error("The server did not answer in time")]
    TimedOut,
    /// Anything else, such as failing to connect, or the server refusing the write
    ///
    /// The details are only logged.
    #[error("Internal client error")]
    InternalClientError,
    /// A string in the value is longer than 39 bytes
    ///
    /// Text written to a `Char` PV can be longer, as it is sent as an array, see [`PutValue`].
    #[error("The string is too long to write: the limit is 39 bytes")]
    StringTooLong,
}

#[derive(thiserror::Error, Debug)]
enum SubscribeError {}

type SubscriptionObjects = (broadcast::Receiver<Dbr>, watch::Receiver<Dbr>);

/// Requests to send to the client internal
#[derive(Debug)]
enum ClientRequest {
    /// Get a PV value, once
    Get {
        name: String,
        kind: DbrCategory,
        length: usize,
        result: oneshot::Sender<Result<Dbr, GetError>>,
    },
    /// Write a value to a PV, once
    Put {
        name: String,
        value: PutValue,
        result: oneshot::Sender<Result<(), PutError>>,
    },
    /// Request a subscription.
    ///
    /// This assumes you have already obtained the subscription Receiver.
    Subscribe(SubscriptionRequest),
}

/// Internal requests to manage state within the CircuitInternal
#[derive(Debug)]
enum ClientInternalRequest {
    /// A search for a PV has concluded, either positively or negatively
    DeterminedPV(String, Option<SocketAddr>),
    OpenedCircuit(Circuit),
    /// Sent to mark a circuit as closed
    CircuitClosed(SocketAddr, bool),
    CircuitOpenFailed(SocketAddr),
    ReadAvailable(Ioid, Result<Dbr, ClientError>),
    /// A write was completed, along with the result
    WriteComplete(Ioid, Result<(), ClientError>),
    /// A subscription is no longer active, but its circuit still is
    SubscriptionEnded {
        name: String,
        attempt: u32,
        reason: SubscriptionEnd,
    },
    /// Try again with a subscription, after waiting for a while
    RetrySubscription(String, u32),
    /// A server may have appeared, so anything we are waiting to try again might now work
    ServersChanged,
}

/// Read, write and subscribe to PVs on CA servers, by managing the searches and connections.
///
/// There is one connection to each server, shared by every PV that is on it. Methods take
/// `&self`, so use an [`Arc`] to share a client between tasks. Everything stops when the
/// client is dropped, so keep it for as long as you are using any subscriptions.
///
/// ## Choosing how to read
///
/// - [`Client::get`] reads the value once.
/// - [`Client::subscribe`] receives every update, in order. If you fall more than 32 updates
///   behind then the oldest are lost, and receiving returns [`SubscriberRecvError::Lagged`].
/// - [`Client::watch`] holds the latest value, for when you do not need the ones in between.
///
/// ```no_run
/// # async fn example() -> Result<(), Box<dyn std::error::Error>> {
/// use epicars::Client;
///
/// let client = Client::new().await?;
/// let mut temperature = client.watch::<f64>("TEMPERATURE");
/// // Wait for the first value
/// temperature.changed().await?;
/// println!("Temperature is {}", temperature.borrow()?);
/// # Ok(())
/// # }
/// ```
///
/// ## Losing the connection
///
/// Subscribing and watching never give up. If the PV cannot be found, or the connection is
/// lost, then the client carries on searching and subscribes again once it can. After that
/// the current value arrives as an update, but any changes in between are not seen.
///
/// Until then, a [`Watcher`] still has the last value, and a [`Subscription`] receives nothing.
/// Neither returns an error, so use [`Watcher::connection`] or [`Subscription::connection`]
/// to find out whether the value is still being kept up to date.
///
/// Reading and writing are not tried again: they return an error if the connection is lost.
///
/// ## Time limits
///
/// - Reading or writing fails with `CouldNotFindIOC` if no server answers a search for the PV
///   within a second.
/// - Connecting to a server, and then waiting for it to answer, are each limited to
///   `EPICS_CA_CONN_TMO`, or 30 seconds.
/// - There is no limit for a write to complete once it has been sent, see [`Client::put`].
///
/// [`SubscriberRecvError::Lagged`]: crate::client::SubscriberRecvError::Lagged
pub struct Client {
    /// The central cancellation token, to completely shut down the client
    cancellation: CancellationToken,
    /// Communication with the internal processing loop
    internal_requests: mpsc::UnboundedSender<ClientRequest>,
    /// Handle to know when the internal loop has finished
    handle: Option<JoinHandle<()>>,
    /// Access and modify the open subscriptions objects
    subscriptions: Arc<Mutex<SubscriptionKeeper>>,
}

#[derive(thiserror::Error, Debug)]
pub enum ClientError {
    #[error("{0}")]
    IO(#[from] io::Error),
    #[error("{0}")]
    PVNotFoundError(#[from] CouldNotFindError),
    #[error("Failed to parse message ƒrom server")]
    ServerSentInvalidMessage,
    #[error("The server version ({0}) was incompatible")]
    ServerVersionMismatch(u16),
    #[error("The Client is closing or has closed")]
    ClientClosed,
    #[error("The channel does not exist or is already closed")]
    ChannelClosed,
    #[error("Channel creation failed")]
    ChannelCreateFailed,
    #[error("PV is read-only")]
    ChannelReadOnly,
    #[error("The server did not answer in time")]
    TimedOut,
    #[error("The server responded with an error: {0}")]
    ServerError(ErrorCondition),
    #[error["Write to PV failed, code: {0}"]]
    WriteFailed(u32),
    #[error("The string is too long to write")]
    StringTooLong,
}

/// Settings for a [`Client`], for when the defaults are not suitable
#[derive(Debug, Clone)]
pub struct ClientBuilder {
    search_port: u16,
    broadcast_addresses: Option<Vec<SocketAddr>>,
    repeater_mode: RepeaterMode,
    repeater_port: u16,
    connection_timeout: Duration,
}

impl Default for ClientBuilder {
    fn default() -> Self {
        ClientBuilder {
            search_port: get_default_server_port(),
            broadcast_addresses: None,
            repeater_mode: RepeaterMode::default(),
            repeater_port: get_default_beacon_port(),
            connection_timeout: Duration::from_secs_f32(get_default_connection_timeout()),
        }
    }
}

impl ClientBuilder {
    /// Start from the default settings
    pub fn new() -> Self {
        Self::default()
    }
    /// The port to search on, instead of `EPICS_CA_SERVER_PORT` or 5064
    ///
    /// This does not affect any addresses given to [`ClientBuilder::broadcast_to`], or that
    /// have their own port in `EPICS_CA_ADDR_LIST`.
    pub fn search_port(mut self, port: u16) -> Self {
        self.search_port = port;
        self
    }
    /// Specify addresses to search, instead of the default ones
    pub fn broadcast_to(mut self, addresses: Vec<SocketAddr>) -> Self {
        self.broadcast_addresses = Some(addresses);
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
    /// Instead of `EPICS_CA_CONN_TMO`, which would affect every other test
    #[cfg(test)]
    pub(crate) fn connection_timeout(mut self, timeout: Duration) -> Self {
        self.connection_timeout = timeout;
        self
    }
    /// Start the client
    pub async fn start(self) -> Result<Client, io::Error> {
        Client::start(self).await
    }
}

impl Client {
    /// Start a client with the default settings
    ///
    /// If there is no CA repeater on this host then this will provide one, which can mean
    /// launching `caRepeater`. See [`RepeaterMode`], and [`ClientBuilder`] to change this.
    pub async fn new() -> Result<Client, io::Error> {
        ClientBuilder::new().start().await
    }
    /// Start a client that searches specific addresses, or the default ones if `None`
    ///
    /// The `search_port` is only for the default ones, see [`ClientBuilder::search_port`].
    /// Use [`ClientBuilder`] to change any other settings.
    pub async fn new_with(
        search_port: u16,
        broadcast_addresses: Option<Vec<SocketAddr>>,
    ) -> Result<Client, io::Error> {
        ClientBuilder {
            search_port,
            broadcast_addresses,
            ..Default::default()
        }
        .start()
        .await
    }

    async fn start(settings: ClientBuilder) -> Result<Client, io::Error> {
        let cancel = CancellationToken::new();
        let repeater = RepeaterKeeper::new(
            settings.repeater_mode,
            settings.repeater_port,
            cancel.clone(),
        );
        // A way to get the "Launched OK" message back
        let (result_tx, result_rx) = oneshot::channel();

        let subscriptions = Arc::new(Mutex::new(SubscriptionKeeper::new()));

        let internal_cancel = cancel.clone();
        let inner_subscriptions = subscriptions.clone();
        let handle = tokio::spawn(async move {
            ClientInternal::start(
                internal_cancel,
                settings.search_port,
                settings.connection_timeout,
                repeater,
                settings.broadcast_addresses,
                inner_subscriptions,
                result_tx,
            )
            .await;
            debug!("ClientInternal terminated");
        });
        // Wait for this to start
        let internal_tx = result_rx.await.unwrap()?;

        Ok(Client {
            cancellation: cancel,
            internal_requests: internal_tx,
            handle: Some(handle),
            subscriptions,
        })
    }

    /// Cleanly shut down
    pub async fn stop(&mut self) {
        self.cancellation.cancel();
        if let Some(handle) = self.handle.take() {
            let _ = handle.await;
        }
    }

    /// Read a PV directly from name into a specific data type
    ///
    /// Fails with [`GetError::CouldNotFindIOC`] if no server has this PV, and with
    /// [`GetError::TimedOut`] if the server does not answer within the connection
    /// timeout, which is `EPICS_CA_CONN_TMO` or 30 seconds.
    pub async fn get<T>(&self, name: &str) -> Result<T, GetError>
    where
        T: TryFrom<DbrValue>,
    {
        let result = self.get_kind(name, DbrCategory::Basic).await?;
        let Ok(v) = T::try_from(result.take_value()) else {
            return Err(GetError::NoConvert);
        };
        Ok(v)
    }

    /// Read a named PV, with a specific metadata payload
    pub async fn get_kind(&self, name: &str, kind: DbrCategory) -> Result<Dbr, GetError> {
        let (tx, rx) = oneshot::channel();
        self.internal_requests
            .send(ClientRequest::Get {
                name: name.to_string(),
                kind,
                length: 0,
                result: tx,
            })
            .map_err(|_| GetError::Closed)?;

        // Wait for some response
        let Ok(result) = rx.await else {
            // The other end of the oneshot was closed
            return Err(GetError::Closed);
        };
        result
    }

    /// Write to a PV, and wait for the server to say that this has completed
    ///
    /// There is no limit to how long this waits, because it can legitimately
    /// take a long time. For example, a motor might only complete once it has
    /// finished moving. Use [`tokio::time::timeout`] if you want a limit.
    /// Giving up waiting does not undo the write.
    ///
    /// What is sent for text depends on the type of the PV, see [`PutValue`].
    pub async fn put(&self, name: &str, value: impl Into<PutValue>) -> Result<(), PutError> {
        let (tx, rx) = oneshot::channel();
        self.internal_requests
            .send(ClientRequest::Put {
                name: name.to_string(),
                value: value.into(),
                result: tx,
            })
            .map_err(|_| PutError::Closed)?;
        rx.await.unwrap_or(Err(PutError::Closed))
    }

    /// Request subscription to a specific PV by name
    ///
    /// This will return immediately with the receiver that events will
    /// arrive on. This is because connection will be retried until a
    /// suitable connection has been found, and if connection is lost
    /// then reconnect will be attempted.
    ///
    /// Events will arrive once a connection is made.
    ///
    /// If the connection is lost then nothing more will arrive until
    /// reconnection. Use [`Subscription::connection`] to find out when
    /// this happens. If the client itself is closed, then receiving
    /// returns an error.
    ///
    /// Subscribing to the same PV several times uses a single
    /// subscription on the server.
    ///
    /// To unsubscribe, drop the receiver.
    ///
    pub fn subscribe<T>(&self, name: &str) -> Subscription<T>
    where
        T: for<'a> TryFrom<&'a DbrValue>,
    {
        let (initial, receiver, connection) =
            self.subscriptions.lock().unwrap().get(name).subscribe();
        let _ = self
            .internal_requests
            .send(ClientRequest::Subscribe(SubscriptionRequest {
                name: name.to_string(),
                kind: DbrCategory::Basic,
                basic_type: None,
                length: 0,
                monitor: MonitorMask::VALUE,
            }));
        Subscription::with_connection(initial, receiver, connection)
    }

    /// Request a Watcher for a specific PV, by name
    ///
    /// [`Watcher`] is a wrapper for [`tokio::sync::watch::Receiver`],
    /// that converts the returned DBR to a specific basic type.
    ///
    /// Although this returns immediately, the reading methods
    /// ([`Watcher::borrow`] and [`Watcher::borrow_and_update`]) will
    /// fail with [`Uninitialised`] until the first value
    /// arrives.
    ///
    /// If the connection is lost then the last value can still be read. Use
    /// [`Watcher::is_connected`] or [`Watcher::connection`] to tell whether
    /// it is live.
    ///
    /// [`Uninitialised`]: crate::client::WatcherError::Uninitialised
    pub fn watch<T>(&self, name: &str) -> Watcher<T>
    where
        T: Clone + for<'a> TryFrom<&'a DbrValue>,
    {
        let (receiver, connection) = self.subscriptions.lock().unwrap().get(name).watch();
        let _ = self
            .internal_requests
            .send(ClientRequest::Subscribe(SubscriptionRequest {
                name: name.to_string(),
                kind: DbrCategory::Basic,
                basic_type: None,
                length: 0,
                monitor: MonitorMask::VALUE,
            }));
        Watcher::with_connection(receiver, connection)
    }
}

impl Drop for Client {
    fn drop(&mut self) {
        self.cancellation.cancel();
    }
}

#[cfg(test)]
mod tests {
    use std::{
        net::{Ipv4Addr, SocketAddr},
        time::{Duration, Instant},
    };

    use super::{
        BeaconMap, Circuit, ClientBuilder, ClientInternalRequest, RepeaterKeeper,
        is_beacon_anomaly, receive_beacons,
    };
    use crate::client::RepeaterMode;
    use crate::dbr::DbrCategory;
    use crate::messages::{
        self, AsBytes, CAMessage, RepeaterConfirm, RepeaterRegister, RsrvIsUp, parse_search_packet,
    };
    use crate::providers::IntercomProvider;
    use crate::utils::connected_client_server;
    use crate::{Client, ServerBuilder};
    use tokio::{
        net::{TcpListener, UdpSocket},
        sync::mpsc,
        time::timeout,
    };
    use tracing::info;
    use tracing::level_filters::LevelFilter;
    use tracing_subscriber::fmt::TestWriter;

    #[tokio::test]
    async fn test_stop() {
        let _ = tracing_subscriber::fmt()
            .with_max_level(LevelFilter::DEBUG)
            .try_init();

        let mut client = ClientBuilder::new()
            .repeater_mode(RepeaterMode::RegisterOnly)
            .start()
            .await
            .unwrap();
        client.stop().await;
    }

    /// Register with a repeater, and record the beacons that it passes on
    #[tokio::test]
    async fn test_beacons_from_repeater() {
        let repeater = UdpSocket::bind("127.0.0.1:0").await.unwrap();
        let port = repeater.local_addr().unwrap().port();
        let socket = UdpSocket::bind("127.0.0.1:0").await.unwrap();
        let beacons = BeaconMap::default();
        let keeper = RepeaterKeeper::new(RepeaterMode::RegisterOnly, port, Default::default());
        let (tx, mut rx) = mpsc::unbounded_channel();
        let task = tokio::spawn(receive_beacons(socket, keeper, beacons.clone(), tx));

        let mut buf = [0; 100];
        let (size, client) = repeater.recv_from(&mut buf).await.unwrap();
        let (_, register) = RepeaterRegister::parse(&buf[..size]).unwrap();
        assert_eq!(size, 16);
        assert_eq!(register.client_ip, Ipv4Addr::LOCALHOST);

        let mut packet = RepeaterConfirm {
            repeater_ip: Ipv4Addr::LOCALHOST,
        }
        .as_bytes();
        packet.extend(
            RsrvIsUp {
                server_port: 5064,
                beacon_id: 7,
                server_ip: Some(Ipv4Addr::new(192, 168, 1, 5)),
                protocol_version: 13,
            }
            .as_bytes(),
        );
        repeater.send_to(&packet, client).await.unwrap();

        let server = "192.168.1.5:5064".parse().unwrap();
        tokio::time::timeout(Duration::from_secs(5), async {
            while beacons.lock().unwrap().get(&server).map(|b| b.0) != Some(7) {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("beacon was not recorded");
        // We had not seen this server before
        let message = timeout(Duration::from_secs(5), rx.recv()).await.unwrap();
        assert!(matches!(
            message,
            Some(ClientInternalRequest::ServersChanged)
        ));
        task.abort();
    }

    #[test]
    fn test_is_beacon_anomaly() {
        let now = Instant::now();
        let later = now + Duration::from_secs(15);
        assert!(is_beacon_anomaly(None, 7, now));
        // Normal, including wrapping around
        assert!(!is_beacon_anomaly(Some((7, now)), 8, later));
        assert!(!is_beacon_anomaly(Some((u32::MAX, now)), 0, later));
        // The same one again, or a server that only got to send one before restarting
        assert!(!is_beacon_anomaly(Some((0, now)), 0, now));
        assert!(is_beacon_anomaly(Some((0, now)), 0, later));
        // Restarted, or missed some
        assert!(is_beacon_anomaly(Some((7, now)), 0, later));
        assert!(is_beacon_anomaly(Some((7, now)), 20, later));
    }

    /// Get a client, the repeater that it uses, and the searches that it sends
    async fn client_with_repeater() -> (Client, UdpSocket, SocketAddr, UdpSocket) {
        let repeater = UdpSocket::bind("127.0.0.1:0").await.unwrap();
        let search = UdpSocket::bind("127.0.0.1:0").await.unwrap();
        let client = ClientBuilder::new()
            .repeater_mode(RepeaterMode::RegisterOnly)
            .repeater_port(repeater.local_addr().unwrap().port())
            .broadcast_to(vec![search.local_addr().unwrap()])
            .start()
            .await
            .unwrap();
        let (_, address) = repeater.recv_from(&mut [0; 100]).await.unwrap();
        (client, repeater, address, search)
    }

    fn beacon() -> Vec<u8> {
        RsrvIsUp {
            server_port: 5064,
            ..Default::default()
        }
        .as_bytes()
    }

    #[tokio::test]
    async fn test_beacon_repeats_search() {
        let (client, repeater, address, search) = client_with_repeater().await;
        let _watcher = client.watch::<i32>("TEST");
        // Get to where it waits for two seconds
        let mut buf = [0; 100];
        for _ in 0..7 {
            search.recv_from(&mut buf).await.unwrap();
        }
        repeater.send_to(&beacon(), address).await.unwrap();
        timeout(Duration::from_secs(1), search.recv_from(&mut buf))
            .await
            .expect("did not search again")
            .unwrap();
    }

    #[tokio::test]
    async fn test_beacon_ends_backoff() {
        let (client, repeater, address, search) = client_with_repeater().await;
        // Find a port that nothing is listening on
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();
        drop(listener);
        let _watcher = client.watch::<i32>("TEST");
        // Fail to connect until it waits for four seconds
        let mut buf = [0; 100];
        for _ in 0..3 {
            let (size, from) = search.recv_from(&mut buf).await.unwrap();
            for request in parse_search_packet(&buf[..size]).unwrap() {
                let mut reply = messages::Version::default().as_bytes();
                reply.extend(request.respond(None, port, true).as_bytes());
                search.send_to(&reply, from).await.unwrap();
            }
        }
        // Not until the last of those has failed
        tokio::time::sleep(Duration::from_millis(500)).await;
        repeater.send_to(&beacon(), address).await.unwrap();
        timeout(Duration::from_secs(1), search.recv_from(&mut buf))
            .await
            .expect("did not try again")
            .unwrap();
    }

    /// The client must hear about a circuit closing even if its task never gets to finish
    #[tokio::test]
    async fn test_killed_circuit_is_reported() {
        let mut provider = IntercomProvider::new();
        let _pv = provider.add_pv("TEST", 10i8).unwrap();
        let (_client, server) = connected_client_server(provider).await;
        let address = (Ipv4Addr::LOCALHOST, server.connection_port()).into();
        let (tx, mut rx) = mpsc::unbounded_channel();
        let circuit = Circuit::connect(&address, None, None, Duration::from_secs(30), tx)
            .await
            .unwrap();
        circuit
            .read_pv("TEST", DbrCategory::Basic)
            .await
            .expect("circuit should work to start with");

        circuit.task.abort();
        let message = timeout(Duration::from_secs(5), rx.recv()).await.unwrap();
        assert!(matches!(
            message,
            Some(ClientInternalRequest::CircuitClosed(a, true)) if a == address
        ));
    }

    #[tokio::test]
    async fn test_basic_get() {
        let mut provider = IntercomProvider::new();
        let _pv = provider.add_pv("TEST", 10i8).unwrap();
        let (client, _server) = connected_client_server(provider).await;
        assert_eq!(client.get::<i8>("TEST").await.unwrap(), 10i8);
    }
    #[tokio::test]
    async fn test_monitor() {
        let _ = tracing_subscriber::fmt()
            .with_max_level(LevelFilter::TRACE)
            .with_writer(TestWriter::new())
            .try_init();
        let mut provider = IntercomProvider::new();
        let pv = provider.add_pv("TEST", 10i8).unwrap();
        let (client, server) = connected_client_server(provider).await;
        let mut monitor = client.subscribe::<i16>("TEST");
        assert_eq!(monitor.recv().await.unwrap(), 10i16);
        pv.store(42);
        assert_eq!(monitor.recv().await.unwrap(), 42);
        // Make the server disconnect
        let search_port = server.search_port();
        server.stop().await.unwrap();
        info!("Starting new server");
        tokio::time::sleep(Duration::from_secs(2)).await;
        let mut provider = IntercomProvider::new();
        provider.add_pv("TEST", 99i8).unwrap();
        let server = ServerBuilder::new(provider)
            .beacons(false)
            .search_port(search_port)
            .start()
            .await
            .unwrap();
        assert_eq!(monitor.recv().await.unwrap(), 99);
        let _ = server.stop().await;
    }

    #[tokio::test]
    async fn test_monitor_drop_reconnect() {
        let _ = tracing_subscriber::fmt()
            .with_max_level(LevelFilter::TRACE)
            .with_writer(TestWriter::new())
            .try_init();
        let mut provider = IntercomProvider::new();
        let pv = provider.add_pv("TEST", 10i8).unwrap();
        let (client, _server) = connected_client_server(provider).await;
        let mut monitor = client.subscribe::<i16>("TEST");

        assert_eq!(monitor.recv().await.unwrap(), 10i16);
        info!("Dropping test monitor");
        drop(monitor);
        pv.store(42);
        info!("Written update, sleeping");
        tokio::time::sleep(Duration::from_millis(50)).await;
        // Now, get a new one
        let mut mon2 = client.subscribe::<i16>("TEST");
        // assert_eq!(monitor.recv().await.unwrap(), 42i16);
        assert_eq!(mon2.recv().await.unwrap(), 42);
    }

    /// Several PVs over one connection must not be mixed up with each other
    #[tokio::test]
    async fn test_simultaneous_pvs() {
        let mut provider = IntercomProvider::new();
        let pvs: Vec<_> = (0..5)
            .map(|i| provider.add_pv(&format!("PV{i}"), i).unwrap())
            .collect();
        let names: Vec<_> = (0..5).map(|i| format!("PV{i}")).collect();
        let (client, _server) = connected_client_server(provider).await;
        // Open every channel, so that what follows is sent all together
        for name in &names {
            client.get::<i32>(name).await.unwrap();
        }
        tokio::time::timeout(Duration::from_secs(5), async {
            for _ in 0..20 {
                let (a, b, c, d, e) = tokio::join!(
                    client.get::<i32>(&names[0]),
                    client.get::<i32>(&names[1]),
                    client.get::<i32>(&names[2]),
                    client.get::<i32>(&names[3]),
                    client.get::<i32>(&names[4]),
                );
                let values = [a, b, c, d, e].map(Result::unwrap);
                assert_eq!(values, [0, 1, 2, 3, 4]);
            }
        })
        .await
        .expect("a read was never answered");

        let mut watchers: Vec<_> = names.iter().map(|n| client.watch::<i32>(n)).collect();
        for round in 1..5 {
            for (i, pv) in pvs.iter().enumerate() {
                pv.store(round * 100 + i as i32);
            }
            for (i, watcher) in watchers.iter_mut().enumerate() {
                let want = round * 100 + i as i32;
                let got = watcher.wait_for(|v| *v == want);
                tokio::time::timeout(Duration::from_secs(5), got)
                    .await
                    .unwrap_or_else(|_| panic!("PV{i} never became {want}"))
                    .unwrap();
            }
        }
    }
}
