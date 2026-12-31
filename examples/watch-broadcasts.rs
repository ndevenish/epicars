//! Show every search and beacon that is broadcast on the network, to find problems with it
use epicars::client::{BroadcastEvent, BroadcastWatcher};
use tracing::info;

#[tokio::main(flavor = "current_thread")]
async fn main() -> std::io::Result<()> {
    tracing_subscriber::fmt::init();

    let mut watcher = BroadcastWatcher::start().await?;
    info!("Waiting for searches and beacons");
    while let Some(event) = watcher.recv().await {
        match event {
            BroadcastEvent::Search { from, names, .. } => info!(
                "Received SEARCH for {} names from {from}: {}",
                names.len(),
                names.join(" ")
            ),
            BroadcastEvent::Beacon { server, .. } => info!("Received BEACON for {server}"),
            _ => (),
        }
    }
    Ok(())
}
