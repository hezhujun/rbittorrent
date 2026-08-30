mod app;
mod cli;
mod dht_options;
mod peer_network;
mod port_mapping;
mod source;
mod v1_cli;
mod v2_cli;

use cli::parse_arguments;

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let arguments = parse_arguments(std::env::args().skip(1))?;
    app::run(arguments).await
}
