//! Making sure that there is a CA repeater to get beacons from
use std::{
    io::{self, ErrorKind},
    net::{IpAddr, Ipv4Addr, SocketAddr},
    process::{Child, Command, Stdio},
    time::{Duration, Instant},
};
use tokio::{net::UdpSocket, task::JoinHandle};
use tokio_util::sync::CancellationToken;
use tracing::{debug, info, trace, warn};

use crate::{
    Repeater,
    messages::{AsBytes, CAMessage, RepeaterConfirm, RepeaterRegister, RsrvIsUp},
};

/// How often to register, in case the repeater has been replaced
const REGISTER_PERIOD: Duration = Duration::from_secs(10);
/// How often to try when there has been no answer
const RETRY_PERIOD: Duration = Duration::from_secs(1);
/// How many times to retry that quickly, before saying that something is wrong
const MAX_QUICK_RETRIES: u32 = 5;
/// How long a repeater that we launched has to take the port
const LAUNCH_LIMIT: Duration = Duration::from_secs(3);

/// What a [`Client`](crate::Client) does to receive beacons
///
/// These are how it quickly finds out about servers (re)starting. All of the CA clients on a
/// host get them from a single [`Repeater`], because only one program can listen for them.
///
/// Without beacons everything still works, but it can take longer to reconnect.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
#[non_exhaustive]
pub enum RepeaterMode {
    /// If there is no repeater then start `caRepeater`, if it is on the `PATH`. Otherwise,
    /// become the repeater for as long as this client is running.
    ///
    /// `caRepeater` is left running, as other clients will be using it. This is the same as
    /// what clients that use epics-base do.
    #[default]
    Automatic,
    /// If there is no repeater then become it, but never start another program
    NoLaunch,
    /// Only use a repeater that is already there, or that something else starts later
    RegisterOnly,
}

/// Keeps a client registered with a repeater, providing one if necessary
pub(super) struct RepeaterKeeper {
    mode: RepeaterMode,
    port: u16,
    stop: CancellationToken,
    /// If we launched one, then when, and the process if it is still running
    launched: Option<(Instant, Option<Child>)>,
    /// If we became one
    ours: Option<JoinHandle<()>>,
    /// Has it answered since we last registered?
    answered: bool,
    /// How many times in a row there has been no answer, including before the first time
    unanswered: u32,
}

impl RepeaterKeeper {
    pub fn new(mode: RepeaterMode, port: u16, stop: CancellationToken) -> Self {
        RepeaterKeeper {
            mode,
            port,
            stop,
            launched: None,
            ours: None,
            answered: false,
            unanswered: 0,
        }
    }

    /// Handle a packet from the repeater, and return the address and beacon ID of each server
    /// that it has a beacon from
    pub fn receive(&mut self, packet: &[u8], from: SocketAddr) -> Vec<(SocketAddr, u32)> {
        let mut beacons = Vec::new();
        // There can be several messages in one packet
        let mut input = packet;
        while !input.is_empty() {
            if let Ok((rest, beacon)) = RsrvIsUp::parse(input) {
                trace!("Observed beacon: {beacon:?}");
                let ip = beacon.server_ip.map_or(from.ip(), IpAddr::V4);
                beacons.push(((ip, beacon.server_port).into(), beacon.beacon_id));
                input = rest;
            } else if let Ok((rest, _)) = RepeaterConfirm::parse(input) {
                self.confirm();
                input = rest;
            } else {
                break; // e.g. the repeater checking whether we are still here
            }
        }
        beacons
    }

    /// The repeater answered us
    fn confirm(&mut self) {
        if !self.answered && self.unanswered > 0 {
            debug!("Registered with CA repeater on port {}", self.port);
        }
        self.answered = true;
    }

    /// Register, and return how long to wait before calling this again
    pub async fn register(&mut self, socket: &UdpSocket) -> Duration {
        self.provide_repeater().await;
        if std::mem::take(&mut self.answered) {
            self.unanswered = 0;
        } else {
            self.unanswered = self.unanswered.saturating_add(1);
        }
        if self.unanswered == MAX_QUICK_RETRIES + 1 && self.mode != RepeaterMode::RegisterOnly {
            warn!(
                "Something is using port {}, but it is not answering as a CA repeater should",
                self.port
            );
        }
        let register = RepeaterRegister {
            client_ip: Ipv4Addr::LOCALHOST,
        };
        let repeater = (Ipv4Addr::LOCALHOST, self.port);
        if let Err(e) = socket.send_to(&register.as_bytes(), repeater).await {
            debug!("Could not register with CA repeater: {e}");
        }
        match self.unanswered {
            1..=MAX_QUICK_RETRIES if self.mode != RepeaterMode::RegisterOnly => RETRY_PERIOD,
            _ => REGISTER_PERIOD,
        }
    }

    /// If nothing has the port then launch a repeater, or become one
    async fn provide_repeater(&mut self) {
        // Always do this, because otherwise it stays around as a zombie after exiting
        if let Some((_, child)) = &mut self.launched
            && let Some(process) = child
            && let Ok(Some(status)) = process.try_wait()
        {
            debug!("The CA repeater that we launched has exited: {status}");
            *child = None;
        }
        if self.mode == RepeaterMode::RegisterOnly
            || matches!(&self.ours, Some(task) if !task.is_finished())
        {
            return;
        }
        let Some(mut repeater) = self.try_bind().await else {
            return;
        };
        match &self.launched {
            None if self.mode == RepeaterMode::Automatic => {
                // It needs the port that we just took
                drop(repeater);
                match launch(self.port) {
                    Ok(process) => {
                        info!("Launched caRepeater, as there was no CA repeater");
                        self.launched = Some((Instant::now(), Some(process)));
                        return;
                    }
                    Err(e) if e.kind() == ErrorKind::NotFound => {
                        debug!("There is no caRepeater to launch")
                    }
                    Err(e) => warn!("Could not launch caRepeater: {e}"),
                }
                self.launched = Some((Instant::now(), None));
                match self.try_bind().await {
                    Some(again) => repeater = again,
                    None => return,
                }
            }
            Some((at, Some(_))) if at.elapsed() < LAUNCH_LIMIT => return, // still starting
            _ => (),
        }
        info!("Acting as the CA repeater, as there was not one");
        let run = self.stop.clone().run_until_cancelled_owned(repeater.run());
        self.ours = Some(tokio::spawn(async move {
            if let Some(Err(e)) = run.await {
                warn!("CA repeater failed: {e}");
            }
        }));
    }

    async fn try_bind(&self) -> Option<Repeater> {
        match Repeater::bind(self.port).await {
            Ok(repeater) => Some(repeater),
            Err(e) => {
                if e.kind() != ErrorKind::AddrInUse {
                    debug!("Could not check for a CA repeater: {e}");
                }
                None
            }
        }
    }
}

/// Start `caRepeater`, so that it carries on running after we exit
fn launch(port: u16) -> io::Result<Child> {
    let mut command = Command::new("caRepeater");
    command
        .env("EPICS_CA_REPEATER_PORT", port.to_string())
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::null());
    #[cfg(unix)]
    {
        use std::os::unix::process::CommandExt;
        // Do not stop it with Ctrl-C, or prevent our directory from being unmounted
        command.process_group(0).current_dir("/");
    }
    #[cfg(windows)]
    {
        use std::os::windows::process::CommandExt;
        const DETACHED_PROCESS: u32 = 0x8;
        const CREATE_NEW_PROCESS_GROUP: u32 = 0x200;
        command.creation_flags(DETACHED_PROCESS | CREATE_NEW_PROCESS_GROUP);
    }
    command.spawn()
}
