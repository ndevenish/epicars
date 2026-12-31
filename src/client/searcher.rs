use num::{FromPrimitive, traits::WrappingAdd};
use std::{
    cmp::min,
    collections::HashMap,
    fmt::Display,
    future,
    net::SocketAddr,
    pin::Pin,
    sync::{Arc, Mutex},
    time::{Duration, Instant},
};
use tokio::{
    io,
    net::UdpSocket,
    select,
    sync::{Notify, mpsc, oneshot},
};
use tokio_util::sync::CancellationToken;
use tracing::{debug, error, trace, warn};

use crate::{
    messages::{self, AsBytes, Message},
    utils::{get_default_server_port, get_target_broadcast_ips},
};

/// Increments a mutable reference in place, and returns the original value
fn wrapping_add<T: WrappingAdd + FromPrimitive + Copy>(value: &mut T) -> T {
    let id = *value;
    *value = value.wrapping_add(&T::from_u8(1).unwrap());
    id
}

/// The most data to put in one packet. This is what epics-base uses, and is small enough not
/// to get fragmented.
const MAX_PACKET_SIZE: usize = 1024;

/// How often to check whether the network interfaces have changed
const ADDRESS_REFRESH_PERIOD: Duration = Duration::from_secs(15);

/// How far to go back in the sequence of delays between searches, when something changes.
/// The next delay after that is about a second.
const HURRIED_ATTEMPT: u32 = 5;

/// Gets the addresses to search, given the port for any that do not have their own
type AddressSource = fn(u16) -> Vec<SocketAddr>;

/// Split messages up into packets, each starting with the version message that they need
fn into_packets(messages: impl IntoIterator<Item = Message>) -> Vec<Vec<u8>> {
    let version = messages::Version::default().as_bytes();
    let mut packets: Vec<Vec<u8>> = Vec::new();
    for message in messages {
        let message = message.as_bytes();
        match packets.last_mut() {
            Some(packet) if packet.len() + message.len() <= MAX_PACKET_SIZE => {
                packet.extend(message)
            }
            _ => packets.push([version.clone(), message].concat()),
        }
    }
    packets
}

/// Construct a [`Searcher`] by setting up multiple aspects before running
pub struct SearcherBuilder {
    search_port: u16,
    stop_token: CancellationToken,
    broadcast_addresses: Option<Vec<SocketAddr>>,
    /// Where to get addresses from, and how often, if they are not given explicitly
    address_source: (AddressSource, Duration),
    timeout: Option<Duration>,
    /// The socket that is UDP bound to receive replies
    bind_address: SocketAddr,
    /// Where results should be sent - positive or negative
    report_to: Option<mpsc::UnboundedSender<(String, Option<SocketAddr>)>>,
}

impl Default for SearcherBuilder {
    fn default() -> Self {
        SearcherBuilder {
            search_port: get_default_server_port(),
            stop_token: CancellationToken::new(),
            broadcast_addresses: None,
            address_source: (get_target_broadcast_ips, ADDRESS_REFRESH_PERIOD),
            timeout: Some(Duration::from_secs(1)),
            bind_address: "0.0.0.0:0".parse().unwrap(),
            report_to: None,
        }
    }
}
impl SearcherBuilder {
    /// Start from the default settings
    pub fn new() -> Self {
        SearcherBuilder::default()
    }
    /// Start the searcher
    pub async fn start(self) -> Result<Searcher, io::Error> {
        let (send, request_recv) = mpsc::unbounded_channel();
        let (source, refresh_period) = self.address_source;
        let port = self.search_port;
        let refresh = self.broadcast_addresses.is_none();
        let addresses = self.broadcast_addresses.unwrap_or_else(|| source(port));
        let broadcast_addresses = Arc::new(Mutex::new(addresses));
        if refresh {
            tokio::spawn(
                self.stop_token
                    .clone()
                    .run_until_cancelled_owned(refresh_addresses(
                        broadcast_addresses.clone(),
                        move || source(port),
                        refresh_period,
                    )),
            );
        }
        let mut searcher = Searcher {
            timeout: self.timeout,
            pending_requests: send,
            stop_token: self.stop_token,
            broadcast_addresses,
            bind_address: self.bind_address,
            hurry: Default::default(),
        };
        searcher
            .start_searching(request_recv, self.report_to)
            .await
            .and(Ok(searcher))
    }
    /// Also stop searching when this is cancelled
    pub fn stop_token(mut self, token: CancellationToken) -> Self {
        self.stop_token = token.child_token();
        self
    }
    /// The port to search on, instead of `EPICS_CA_SERVER_PORT` or 5064
    ///
    /// This does not affect any addresses given to [`SearcherBuilder::broadcast_to`], or that
    /// have their own port in `EPICS_CA_ADDR_LIST`.
    pub fn search_port(mut self, port: u16) -> Self {
        self.search_port = port;
        self
    }
    /// How long to search for each PV before giving up, or `None` to never give up
    ///
    /// The default is one second. This does not apply to [`Searcher::queue_search_until_found`].
    pub fn timeout(mut self, timeout: Option<Duration>) -> Self {
        self.timeout = timeout;
        self
    }
    /// Send the result of every search here, as the name of the PV and the address of its server
    ///
    /// The address is `None` if the search timed out.
    pub fn report_to(
        mut self,
        receiver: mpsc::UnboundedSender<(String, Option<SocketAddr>)>,
    ) -> Self {
        self.report_to = Some(receiver);
        self
    }
    /// Specify addresses to broadcast search packets to
    ///
    /// Will replace any default addresses
    pub fn broadcast_to(mut self, addresses: Vec<SocketAddr>) -> Self {
        self.broadcast_addresses = Some(addresses);
        self
    }
}

/// Keep up with changes to the network, including it not being there when we started
async fn refresh_addresses(
    addresses: Arc<Mutex<Vec<SocketAddr>>>,
    source: impl Fn() -> Vec<SocketAddr> + Copy + Send + 'static,
    period: Duration,
) {
    loop {
        tokio::time::sleep(period).await;
        // Can include looking up host names
        let Ok(new) = tokio::task::spawn_blocking(source).await else {
            continue;
        };
        let mut addresses = addresses.lock().unwrap();
        if *addresses != new {
            debug!("Search addresses changed to {new:?}");
            *addresses = new;
        }
    }
}

#[derive(Debug)]
struct SearchRequest {
    /// The PV being searched for
    name: String,
    /// If present, a oneshot channel to report results for this request
    single_report_to: Option<oneshot::Sender<Option<SocketAddr>>>,
    /// Should this search enquiry remain open until fulfilled?
    eternal: bool,
}

/// Find the servers of PVs, by broadcasting searches for them
///
/// A [`Client`](crate::Client) does this by itself, so this is only needed to find a server
/// without connecting to it. Searches are repeated until there is an answer, less often each
/// time. Searching stops when this is dropped.
#[derive(Debug)]
pub struct Searcher {
    timeout: Option<Duration>,
    /// Submit requests to search for new PVs
    pending_requests: mpsc::UnboundedSender<SearchRequest>,
    /// Interfaces to broadcast onto
    broadcast_addresses: Arc<Mutex<Vec<SocketAddr>>>,
    stop_token: CancellationToken,
    bind_address: SocketAddr,
    /// Tells the search task to repeat everything now
    hurry: Arc<Notify>,
}

impl Searcher {
    /// Start a searcher with the default settings
    ///
    /// Use [`SearcherBuilder`] to change these.
    pub async fn start() -> Result<Searcher, io::Error> {
        SearcherBuilder::new().start().await
    }
    /// Get how long each search lasts before giving up, or `None` if they never do
    pub fn timeout(&self) -> Option<Duration> {
        self.timeout
    }

    async fn start_searching(
        &mut self,
        mut incoming_requests: mpsc::UnboundedReceiver<SearchRequest>,
        report_to: Option<mpsc::UnboundedSender<(String, Option<SocketAddr>)>>,
    ) -> Result<(), io::Error> {
        let send_socket = UdpSocket::bind(self.bind_address).await?;
        send_socket.set_broadcast(true).unwrap();

        let mut state = SearcherInternal {
            broadcast_addresses: self.broadcast_addresses.clone(),
            stop_token: self.stop_token.clone(),
            timeout: self.timeout,
            report_to,
            ..Default::default()
        };

        let hurry = self.hurry.clone();
        tokio::spawn(async move {
            let mut buffer = vec![0u8; 0xFFFF];
            loop {
                let mut requests = Vec::new();
                // Work out when the next time-based check should occue

                select! {
                    _ = state.stop_token.cancelled() => break,
                    _ = incoming_requests.recv_many(&mut requests, 32) => if requests.is_empty() { break; } else {
                        state.handle_new_requests(&send_socket, requests).await
                    },
                    result = send_socket.recv_from(&mut buffer) => match result {
                        Ok((size, sender)) => state.handle_response(&buffer[..size], sender).await,
                        Err(e) => {
                            error!("Error waiting for search responses: {e}");
                        },
                    },
                    _ = hurry.notified() => {
                        let messages = state.hurry();
                        state.send(&send_socket, messages).await;
                    },
                    _ = state.next_attempt() => {
                        let messages = state.handle_retries_and_timeouts();
                        state.send(&send_socket, messages).await;
                    },
                };
            }
        });
        Ok(())
    }

    /// Search for the IOC address of a single PV
    pub async fn search_for(&self, name: &str) -> Option<SocketAddr> {
        self.queue_search(name).await.ok().flatten()
    }

    /// Queue a search for the IOC controlling a single PV
    ///
    /// This function will return immediately, with a oneshot receiver
    /// that will be called when the PV has either been found, or the
    /// search timed out.
    ///
    /// PV found through this request will also be sent through to the
    /// [`SearcherBuilder::report_to`] queue, in addition to the receiver.
    pub fn queue_search(&self, name: &str) -> oneshot::Receiver<Option<SocketAddr>> {
        let (ret_send, ret_recv) = oneshot::channel();
        // Send the request into our async search loop
        let _ = self.pending_requests.send(SearchRequest {
            name: name.to_string(),
            single_report_to: Some(ret_send),
            eternal: false,
        });
        ret_recv
    }

    /// Queue a search for a specific PV, never expiring until found
    ///
    /// Results will only be sent back through the [`SearcherBuilder::report_to`]
    /// channel. This never causes a negative result to be sent, but there
    /// can still be one from a [`Searcher::queue_search`] for the same PV.
    pub fn queue_search_until_found(&self, name: String) {
        let _ = self.pending_requests.send(SearchRequest {
            name,
            eternal: true,
            single_report_to: None,
        });
    }

    /// Repeat all unanswered searches now, because something suggests that they might work
    pub(crate) fn search_again(&self) {
        self.hurry.notify_one();
    }

    /// Stop searching. Anything still waiting for a result will not get one
    pub fn stop(&self) {
        self.stop_token.cancel();
    }
    /// Has this been stopped?
    pub fn is_cancelled(&self) -> bool {
        self.stop_token.is_cancelled()
    }
}

impl Drop for Searcher {
    fn drop(&mut self) {
        self.stop();
    }
}

/// No server answered a search for a PV
#[derive(Debug)]
pub struct CouldNotFindError;

impl Display for CouldNotFindError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "Could not find the requested PV")
    }
}

impl std::error::Error for CouldNotFindError {}

#[derive(Debug)]
struct SearchAttempt {
    name: String,
    /// When to give up on everyone waiting for a definite answer, if anyone is
    search_expires_at: Option<Instant>,
    /// Keep searching after that? Set if anyone wants this found however long it takes
    eternal: bool,
    active_searches: Vec<u32>,
    /// How many times to have doubled the delay before the next search
    attempts: u32,
    next_search_at: Instant,
    /// A list of explicit channels waiting for this result
    requesters: Vec<oneshot::Sender<Option<SocketAddr>>>,
}

impl SearchAttempt {
    /// Recalculate timings and return a new search message
    fn new_search(&mut self, search_id: u32) -> messages::Search {
        let backoff = Duration::from_millis(32 * 2u64.pow(min(self.attempts, 9)));
        self.attempts = self.attempts.saturating_add(1);
        self.active_searches.push(search_id);
        self.next_search_at = Instant::now() + backoff;
        messages::Search {
            search_id,
            channel_name: self.name.clone(),
            ..Default::default()
        }
    }
}
impl Default for SearchAttempt {
    fn default() -> Self {
        SearchAttempt {
            name: String::new(),
            search_expires_at: None,
            eternal: false,
            attempts: 0,
            active_searches: Vec::new(),
            next_search_at: Instant::now(),
            requesters: Vec::new(),
        }
    }
}

/// Handle searcher internal state, inside a single Async context
#[derive(Default)]
struct SearcherInternal {
    /// Interfaces to broadcast onto
    broadcast_addresses: Arc<Mutex<Vec<SocketAddr>>>,
    /// Search IDs of outstanding requests to the PV name
    in_flight: HashMap<u32, String>,
    /// Data about all the PVs we are searching for
    per_pv_info: HashMap<String, SearchAttempt>,
    stop_token: CancellationToken,
    /// The next search ID to send
    search_id: u32,
    timeout: Option<Duration>,
    /// Where results should be sent to (in addition to any per-search oneshot)
    report_to: Option<mpsc::UnboundedSender<(String, Option<SocketAddr>)>>,
}
impl SearcherInternal {
    /// Wait until it's time for the next tracked attempt
    fn next_attempt(&self) -> Pin<Box<dyn Future<Output = ()> + Send + 'static>> {
        let next_wake = self
            .per_pv_info
            .values()
            .flat_map(|v| [Some(v.next_search_at), v.search_expires_at])
            .flatten()
            .min();
        match next_wake {
            None => Box::pin(future::pending()),
            Some(instant) => {
                if instant < Instant::now() {
                    Box::pin(future::ready(()))
                } else {
                    Box::pin(tokio::time::sleep_until(tokio::time::Instant::from_std(
                        instant,
                    )))
                }
            }
        }
    }

    async fn handle_new_requests(&mut self, socket: &UdpSocket, requests: Vec<SearchRequest>) {
        // We have received messages on the buffer
        debug_assert!(!requests.is_empty());

        let mut messages = Vec::new();
        for request in requests {
            // Get or create an entry in our per-PV map to keep track of everything
            let info = self
                .per_pv_info
                .entry(request.name.clone())
                .or_insert_with(|| SearchAttempt {
                    name: request.name.clone(),
                    ..Default::default()
                });
            // Requests of both kinds can end up sharing a search
            if request.eternal {
                info.eternal = true;
            } else if info.search_expires_at.is_none() {
                info.search_expires_at = self.timeout.map(|t| Instant::now() + t);
            }
            // Give the requester a place to wait for replies
            if let Some(one) = request.single_report_to {
                info.requesters.push(one);
            }
            let search_id = wrapping_add(&mut self.search_id);
            // Register this search attempt
            self.in_flight.insert(search_id, request.name.clone());
            // Build the search message for this
            messages.push(Message::Search(info.new_search(search_id)));
            debug!("Sending search for {}", request.name);
        }

        self.send(socket, messages).await;
    }

    /// Send search messages to all of our broadcast IPs
    async fn send(&self, socket: &UdpSocket, messages: Vec<Message>) {
        let packets = into_packets(messages);
        let addresses = self.broadcast_addresses.lock().unwrap().clone();
        for addr in addresses {
            trace!("Sending {} search packets to: {addr}", packets.len());
            for packet in &packets {
                // Searches get repeated, so will still work if this is only temporary
                if let Err(e) = socket.send_to(packet, addr).await {
                    warn!("Could not send search to {addr}: {e}");
                    break;
                }
            }
        }
    }

    async fn handle_response(&mut self, response: &[u8], sender: SocketAddr) {
        let Ok(messages) = Message::parse_many_client_messages(response) else {
            warn!("Received unparseable search response");
            return;
        };
        for message in messages {
            let response = match message {
                Message::SearchResponse(search_response) => search_response,
                Message::Version(_) => continue,
                m => {
                    warn!("Received unexpected search response: {m:?}");
                    continue;
                }
            };
            // What was this a response to?
            let Some(pv_name) = self.in_flight.remove(&response.search_id) else {
                debug!(
                    "Received unrequested or duplicate search response from {sender}: {:?}",
                    response
                );
                continue;
            };
            // Now we know we have a response to an actual request - clear out any past
            // requests for this and send the notification up to the caller
            let mut info = self.per_pv_info.remove(&pv_name).unwrap();
            // Get rid of any other in-flight searches for this
            for search_id in info.active_searches {
                self.in_flight.remove(&search_id);
            }
            let server_origin = (
                response.server_ip.map(|i| i.into()).unwrap_or(sender.ip()),
                response.port_number,
            )
                .into();
            // Report this to all the listeners
            debug!("Found server for {pv_name}: {server_origin:?}");
            for requester in info.requesters.drain(..) {
                let _ = requester.send(Some(server_origin));
            }
            if let Some(ref sender) = self.report_to {
                let _ = sender.send((pv_name, Some(server_origin)));
            }
        }
    }

    /// Bring all searches forward to now, and return the messages for them
    fn hurry(&mut self) -> Vec<Message> {
        let now = Instant::now();
        for search in self.per_pv_info.values_mut() {
            search.attempts = min(search.attempts, HURRIED_ATTEMPT);
            search.next_search_at = now;
        }
        self.handle_retries_and_timeouts()
    }

    /// Give up on expired searches, and return messages for any due to be repeated
    fn handle_retries_and_timeouts(&mut self) -> Vec<Message> {
        let now = Instant::now();

        // discard any expired searches
        self.per_pv_info.retain(|_, v| match v.search_expires_at {
            None => true,
            Some(time) if time < now => {
                // We are discarding this. Send the termination signal,
                for r in v.requesters.drain(..) {
                    let _ = r.send(None);
                }
                if let Some(ref channel) = self.report_to {
                    let _ = channel.send((v.name.clone(), None));
                }
                if v.eternal {
                    v.search_expires_at = None;
                    return true;
                }
                // And then remove from the in-flight register
                for id in v.active_searches.iter() {
                    let _ = self.in_flight.remove(id);
                }
                debug!(
                    "Dropping search for {} as reached search timeout {:.2} ms ago",
                    v.name,
                    (now - time).as_secs_f32() * 1000.0
                );
                false
            }
            Some(_) => true,
        });

        self.per_pv_info
            .values_mut()
            .filter(|s| s.next_search_at <= now)
            .map(|s| {
                let search_id = wrapping_add(&mut self.search_id);
                self.in_flight.insert(search_id, s.name.clone());
                debug!("Sending retry search {} for: {}", search_id, s.name);
                Message::Search(s.new_search(search_id))
            })
            .collect()
    }
}

#[cfg(test)]
mod test {
    use std::{
        net::{SocketAddr, ToSocketAddrs},
        sync::Mutex,
        time::Duration,
    };

    use tokio::net::UdpSocket;

    use crate::{
        client::{
            SearcherBuilder,
            searcher::{MAX_PACKET_SIZE, into_packets, wrapping_add},
        },
        messages::{self, AsBytes, Message},
    };

    #[test]
    fn test_wrapping_add() {
        let mut i = 3u32;
        assert_eq!(wrapping_add(&mut i), 3);
        assert_eq!(i, 4);
    }

    #[tokio::test(flavor = "current_thread")]
    async fn test_search() {
        // Set up a receiver
        let incoming = UdpSocket::bind("127.0.0.1:0").await.unwrap();
        let port = incoming.local_addr().unwrap().port();

        let subtask = tokio::spawn(async move {
            let s = SearcherBuilder::new()
                .search_port(port)
                .broadcast_to(("127.0.0.1", port).to_socket_addrs().unwrap().collect())
                .start()
                .await
                .unwrap();
            assert_eq!(
                s.search_for("TEST").await.unwrap(),
                "127.0.0.1:6464".to_string().parse().unwrap()
            );
        });

        // Receive and validate this request
        let mut buffer = [0u8; 16384];
        let (size, source) = incoming.recv_from(&mut buffer).await.unwrap();
        let messages = Message::parse_many_server_messages(&buffer[..size]).unwrap();
        println!("{messages:?}");
        assert_eq!(messages.len(), 2);
        assert!(matches!(messages[0], Message::Version(_)));
        let Message::Search(search_msg) = &messages[1] else {
            panic!("Didn't get a search message");
        };
        assert_eq!(search_msg.channel_name, "TEST");

        // Send a message back
        incoming
            .send_to(&search_msg.respond(None, 6464, true).as_bytes(), source)
            .await
            .unwrap();

        subtask.await.unwrap();
    }

    #[test]
    fn test_into_packets() {
        let search = |i| {
            Message::Search(messages::Search {
                channel_name: format!("NAME:{i}"),
                search_id: i,
                ..Default::default()
            })
        };
        assert!(into_packets([]).is_empty());
        let mut ids = Vec::new();
        for packet in into_packets((0..200).map(search)) {
            assert!(packet.len() <= MAX_PACKET_SIZE);
            let messages = Message::parse_many_server_messages(&packet).unwrap();
            assert!(matches!(messages[0], Message::Version(_)));
            ids.extend(messages[1..].iter().map(|m| match m {
                Message::Search(search) => search.search_id,
                m => panic!("unexpected {m:?}"),
            }));
        }
        assert!(ids.into_iter().eq(0..200));
    }

    #[tokio::test]
    async fn test_search_port_is_used() {
        let incoming = UdpSocket::bind("127.0.0.1:0").await.unwrap();
        // Both the first addresses, and those after refreshing
        for period in [Duration::from_secs(60), Duration::from_millis(50)] {
            let mut builder =
                SearcherBuilder::new().search_port(incoming.local_addr().unwrap().port());
            builder.address_source = (|port| vec![([127, 0, 0, 1], port).into()], period);
            let searcher = builder.start().await.unwrap();
            tokio::time::sleep(Duration::from_millis(100)).await;
            searcher.queue_search("TEST");
            let mut buffer = [0u8; MAX_PACKET_SIZE];
            tokio::time::timeout(Duration::from_secs(2), incoming.recv_from(&mut buffer))
                .await
                .expect("did not search on the chosen port")
                .unwrap();
        }
    }

    /// Starting before the network does must not mean never finding anything
    #[tokio::test]
    async fn test_addresses_are_refreshed() {
        static ADDRESSES: Mutex<Vec<SocketAddr>> = Mutex::new(Vec::new());
        let mut builder = SearcherBuilder::new();
        builder.address_source = (
            |_| ADDRESSES.lock().unwrap().clone(),
            Duration::from_millis(50),
        );
        let searcher = builder.start().await.unwrap();
        searcher.queue_search_until_found("TEST".to_string());

        let incoming = UdpSocket::bind("127.0.0.1:0").await.unwrap();
        *ADDRESSES.lock().unwrap() = vec![incoming.local_addr().unwrap()];
        let mut buffer = [0u8; MAX_PACKET_SIZE];
        tokio::time::timeout(Duration::from_secs(5), incoming.recv_from(&mut buffer))
            .await
            .expect("never searched the new address")
            .unwrap();
    }
}
