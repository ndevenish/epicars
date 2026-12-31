//! Clients making sure that there is a CA repeater, by launching or becoming one
//!
//! Separate from the other tests because this has to change the `PATH` for the whole process,
//! and for the same reason there must only be one test here.
#![cfg(all(unix, feature = "ca"))]
use std::{
    fs,
    net::{Ipv4Addr, SocketAddr},
    os::unix::fs::PermissionsExt,
    path::{Path, PathBuf},
    process::Command,
    time::Duration,
};

use epicars::{Client, ClientBuilder, client::RepeaterMode};
use tokio::{
    net::UdpSocket,
    time::{Instant, sleep, timeout},
};

/// Clients can take 10 seconds to notice that a repeater has gone
const LIMIT: Duration = Duration::from_secs(14);

/// A message with no payload, as sent to or from a repeater
fn message(command: u16, count: u16, address: Ipv4Addr) -> [u8; 16] {
    let mut message = [0; 16];
    message[..2].copy_from_slice(&command.to_be_bytes());
    message[6..8].copy_from_slice(&count.to_be_bytes());
    message[12..].copy_from_slice(&address.octets());
    message
}
const BEACON: u16 = 13;
const REPEATER_CONFIRM: u16 = 17;
const REPEATER_REGISTER: u16 = 24;

async fn local_socket() -> UdpSocket {
    UdpSocket::bind((Ipv4Addr::LOCALHOST, 0)).await.unwrap()
}

async fn unused_port() -> u16 {
    let socket = UdpSocket::bind((Ipv4Addr::UNSPECIFIED, 0)).await.unwrap();
    socket.local_addr().unwrap().port()
}

/// A client, and the searches that it sends
async fn client(mode: RepeaterMode, repeater_port: u16) -> (Client, UdpSocket) {
    let search = local_socket().await;
    let client = ClientBuilder::new()
        .repeater_mode(mode)
        .repeater_port(repeater_port)
        .broadcast_to(vec![search.local_addr().unwrap()])
        .start()
        .await
        .unwrap();
    (client, search)
}

/// Is there a repeater that confirms registrations?
async fn has_repeater(port: u16) -> bool {
    let socket = local_socket().await;
    let client_ip = Ipv4Addr::LOCALHOST;
    let register = message(REPEATER_REGISTER, 0, client_ip);
    let _ = socket.send_to(&register, (client_ip, port)).await;
    let mut buf = [0; 100];
    match timeout(Duration::from_millis(100), socket.recv(&mut buf)).await {
        Ok(Ok(size)) => size == 16 && buf[..2] == REPEATER_CONFIRM.to_be_bytes(),
        _ => false,
    }
}

async fn wait_for_repeater(port: u16) -> Duration {
    let start = Instant::now();
    while !has_repeater(port).await {
        assert!(start.elapsed() < LIMIT, "no repeater on port {port}");
        sleep(Duration::from_millis(50)).await;
    }
    start.elapsed()
}

/// Send beacons, and check that they make a client search again
async fn assert_gets_beacons(search: &UdpSocket, repeater_port: u16) {
    let server = local_socket().await;
    let mut buf = [0; 1000];
    let mut searches = 0;
    // Each of these is for a different server, so should cause another search. After a few
    // seconds of not being answered, there are not otherwise this many.
    for server_port in 1..=4 {
        while search.try_recv(&mut buf).is_ok() {}
        let beacon = message(BEACON, server_port, Ipv4Addr::UNSPECIFIED);
        let repeater = SocketAddr::from((Ipv4Addr::LOCALHOST, repeater_port));
        server.send_to(&beacon, repeater).await.unwrap();
        // They react at most once a second, plus a random amount
        let wait = Duration::from_millis(1200);
        searches += u32::from(timeout(wait, search.recv(&mut buf)).await.is_ok());
        sleep(Duration::from_millis(100)).await;
    }
    assert_eq!(searches, 4, "did not react to every beacon");
}

/// The next client becomes the repeater when one stops
async fn clients_take_over() {
    let port = unused_port().await;
    let (mut first, first_search) = client(RepeaterMode::NoLaunch, port).await;
    wait_for_repeater(port).await;
    let (second, second_search) = client(RepeaterMode::NoLaunch, port).await;
    let _watchers = [first.watch::<i32>("A"), second.watch::<i32>("A")];
    sleep(Duration::from_secs(5)).await;
    tokio::join!(assert_gets_beacons(&first_search, port), async {
        // Sent by the other one
        let mut buf = [0; 1000];
        while second_search.try_recv(&mut buf).is_ok() {}
        let wait = Duration::from_millis(1200);
        timeout(wait, second_search.recv(&mut buf))
            .await
            .expect("second client did not get a beacon")
            .unwrap();
    });
    first.stop().await;
    wait_for_repeater(port).await;
    sleep(Duration::from_secs(1)).await;
    assert_gets_beacons(&second_search, port).await;
}

async fn register_only_provides_nothing() {
    let port = unused_port().await;
    let _client = client(RepeaterMode::RegisterOnly, port).await;
    sleep(Duration::from_secs(5)).await;
    UdpSocket::bind((Ipv4Addr::UNSPECIFIED, port))
        .await
        .expect("something took the port");
}

/// Stops the process that a file has the ID of
struct StopLaunched(PathBuf);
impl Drop for StopLaunched {
    fn drop(&mut self) {
        if let Ok(pid) = fs::read_to_string(&self.0) {
            let _ = Command::new("/bin/kill").arg(pid.trim()).status();
        }
    }
}

/// A repeater that we launched is for everyone, so has to outlive us
async fn launched_repeater_outlives_client(directory: &Path) {
    let port = unused_port().await;
    let pid_file = directory.join(format!("pid-{port}"));
    let _stop = StopLaunched(pid_file.clone());
    let (mut client, _search) = client(RepeaterMode::Automatic, port).await;
    wait_for_repeater(port).await;
    assert!(pid_file.exists(), "it did not come from caRepeater");
    client.stop().await;
    drop(client);
    sleep(Duration::from_millis(500)).await;
    assert!(has_repeater(port).await, "it stopped along with the client");
}

async fn replaces_broken_launched_repeater(directory: &Path) {
    let port = unused_port().await;
    let marker = directory.join(format!("broken-{port}"));
    fs::write(&marker, "").unwrap();
    let _client = client(RepeaterMode::Automatic, port).await;
    let taken = wait_for_repeater(port).await;
    assert!(
        taken < Duration::from_secs(6),
        "took {taken:?} to replace it"
    );
    assert!(directory.join(format!("tried-{port}")).exists());
}

#[test]
fn provides_a_repeater() {
    // Stands in for the real one, which might not be installed
    let directory =
        Path::new(env!("CARGO_TARGET_TMPDIR")).join(format!("repeater-{}", std::process::id()));
    fs::create_dir_all(&directory).unwrap();
    let program = directory.join("caRepeater");
    let script = format!(
        r#"#!/bin/sh
if [ -e "{0}/broken-$EPICS_CA_REPEATER_PORT" ]; then
    echo > "{0}/tried-$EPICS_CA_REPEATER_PORT"
    exit 1
fi
echo $$ > "{0}/pid-$EPICS_CA_REPEATER_PORT"
exec "{1}"
"#,
        directory.display(),
        env!("CARGO_BIN_EXE_epicars-repeater")
    );
    fs::write(&program, script).unwrap();
    fs::set_permissions(&program, fs::Permissions::from_mode(0o755)).unwrap();

    // Safety: There is only one test in this file, and it has not started any threads yet
    unsafe { std::env::set_var("PATH", &directory) };
    let runtime = tokio::runtime::Runtime::new().unwrap();
    runtime.block_on(async {
        tokio::join!(
            clients_take_over(),
            register_only_provides_nothing(),
            launched_repeater_outlives_client(&directory),
            replaces_broken_launched_repeater(&directory),
        )
    });
    fs::remove_dir_all(&directory).unwrap();
}
