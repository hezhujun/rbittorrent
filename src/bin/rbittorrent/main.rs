mod app;
mod cli;
mod dht_options;
mod peer_network;
mod port_mapping;
mod source;
mod v1_cli;
mod v2_cli;

use cli::parse_arguments;

fn main() -> Result<(), Box<dyn std::error::Error>> {
    if rbittorrent::build_info::print_version_if_requested("rbittorrent") {
        return Ok(());
    }
    run()
}

#[tokio::main]
async fn run() -> Result<(), Box<dyn std::error::Error>> {
    let arguments = parse_arguments(std::env::args().skip(1))?;
    rbittorrent::transfer_limits::global_limiter()
        .set_limits(arguments.upload_limit_bytes, arguments.download_limit_bytes)?;
    app::run(arguments).await
}
