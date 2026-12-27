//! A CA repeater, that passes beacons on to every CA client on this host
//!
//! This can be used instead of `caRepeater` from epics-base. The only setting is the port,
//! from the `EPICS_CA_REPEATER_PORT` environment variable.
use std::process::ExitCode;

use epicars::{Repeater, utils::get_default_beacon_port};

#[tokio::main(flavor = "current_thread")]
async fn main() -> ExitCode {
    let port = get_default_beacon_port();
    let result = match Repeater::bind(port).await {
        Ok(repeater) => repeater.run().await,
        Err(e) => Err(e),
    };
    match result {
        Ok(()) => ExitCode::SUCCESS,
        Err(e) if e.kind() == std::io::ErrorKind::AddrInUse => {
            eprintln!("Port {port} is in use. There is probably already a CA repeater running.");
            ExitCode::FAILURE
        }
        Err(e) => {
            eprintln!("CA repeater failed: {e}");
            ExitCode::FAILURE
        }
    }
}
