//! Remote Arrow Flight gRPC worker for `vepyr-distributed`.

use clap::Parser;
use std::net::SocketAddr;
use tonic::transport::Server;
use vepyr_distributed::build_worker;

#[global_allocator]
static GLOBAL: mimalloc::MiMalloc = mimalloc::MiMalloc;

#[derive(Parser, Debug)]
#[command(
    name = "vepyr-worker",
    about = "DataFusion Distributed worker for VEPYR"
)]
struct Args {
    /// Listen address (host:port) for Arrow Flight gRPC.
    #[arg(long, default_value = "0.0.0.0:9001")]
    listen: SocketAddr,
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    env_logger::Builder::from_env(env_logger::Env::default().default_filter_or("info")).init();
    let args = Args::parse();
    log::info!(
        "Starting vepyr-worker (Arrow Flight gRPC) on {}",
        args.listen
    );

    let worker = build_worker();
    Server::builder()
        .add_service(worker.into_worker_server())
        .serve(args.listen)
        .await?;

    Ok(())
}
