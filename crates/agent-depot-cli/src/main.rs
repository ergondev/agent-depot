use std::net::SocketAddr;
use std::path::PathBuf;
use std::process::ExitCode;

use agent_depot::{
    Config, DepotGrpcClient, DepotHttpClient, LogFormat, ObservabilityConfig, SyncMode, VERSION,
};
use agent_depot_server::DepotServer;
use clap::{Parser, Subcommand};
use tracing_subscriber::EnvFilter;

#[derive(Debug, Parser)]
#[command(
    name = "agent-depot",
    version = VERSION,
    about = "Event-driven mirror, cache, backup, and icon hub for git repos, packages, and OCI images"
)]
struct Cli {
    #[command(subcommand)]
    command: Commands,
}

#[derive(Debug, Subcommand)]
enum Commands {
    /// Start the agent-depot HTTP and gRPC daemon.
    Serve {
        /// Optional path to a TOML configuration file.
        #[arg(short, long, env = "AGENT_DEPOT_CONFIG")]
        config: Option<PathBuf>,

        /// Override the HTTP listen address.
        #[arg(long)]
        http_bind: Option<SocketAddr>,

        /// Override the gRPC listen address.
        #[arg(long)]
        grpc_bind: Option<SocketAddr>,

        /// Override the node identifier.
        #[arg(long)]
        node_id: Option<String>,

        /// Override the sync topology mode (standalone, central_hub, central_node, peer_to_peer).
        #[arg(long)]
        sync_mode: Option<SyncMode>,
    },

    /// Query the runtime status of a running agent-depot node.
    Status {
        /// Target HTTP or gRPC endpoint URL.
        #[arg(long, default_value = "http://127.0.0.1:8080")]
        endpoint: String,

        /// Query via gRPC (`DepotService::GetStatus`) instead of HTTP (`GET /v1/status`).
        #[arg(long)]
        grpc: bool,

        /// Print output as JSON.
        #[arg(long)]
        json: bool,
    },

    /// Print version information.
    Version {
        /// Print output as JSON.
        #[arg(long)]
        json: bool,
    },
}

fn init_tracing(obs: &ObservabilityConfig) {
    let filter =
        EnvFilter::try_from_default_env().unwrap_or_else(|_| EnvFilter::new(obs.log_level.clone()));

    match obs.log_format {
        LogFormat::Json => {
            let _ = tracing_subscriber::fmt()
                .with_env_filter(filter)
                .json()
                .try_init();
        }
        LogFormat::Pretty => {
            let _ = tracing_subscriber::fmt().with_env_filter(filter).try_init();
        }
    }
}

#[tokio::main]
async fn main() -> ExitCode {
    let cli = Cli::parse();
    match run(cli).await {
        Ok(()) => ExitCode::SUCCESS,
        Err(err) => {
            eprintln!("error: {err}");
            ExitCode::FAILURE
        }
    }
}

async fn run(cli: Cli) -> agent_depot::Result<()> {
    match cli.command {
        Commands::Serve {
            config,
            http_bind,
            grpc_bind,
            node_id,
            sync_mode,
        } => {
            let mut cfg = Config::load(config.as_deref())?;
            if let Some(addr) = http_bind {
                cfg.server.http_bind = addr;
            }
            if let Some(addr) = grpc_bind {
                cfg.server.grpc_bind = addr;
            }
            if let Some(id) = node_id {
                cfg.node.id = id;
            }
            if let Some(mode) = sync_mode {
                cfg.sync.mode = mode;
            }
            cfg.validate()?;

            init_tracing(&cfg.observability);

            let server = DepotServer::bind(cfg).await?;
            server.serve().await?;
        }
        Commands::Status {
            endpoint,
            grpc,
            json,
        } => {
            let status = if grpc {
                let mut client = DepotGrpcClient::connect(endpoint).await?;
                client.get_status().await?
            } else {
                let client = DepotHttpClient::new(endpoint);
                client.status().await?
            };

            if json {
                println!("{}", serde_json::to_string_pretty(&status)?);
            } else {
                println!("node_id:        {}", status.node_id);
                println!("version:        {}", status.version);
                println!("sync_mode:      {}", status.sync_mode);
                println!("ready:          {}", status.ready);
                println!("uptime_seconds: {}", status.uptime_seconds);
                println!("http_addr:      {}", status.http_addr);
                println!("grpc_addr:      {}", status.grpc_addr);
            }
        }
        Commands::Version { json } => {
            if json {
                let payload = serde_json::json!({
                    "name": "agent-depot",
                    "version": VERSION,
                });
                println!("{}", serde_json::to_string_pretty(&payload)?);
            } else {
                println!("agent-depot {VERSION}");
            }
        }
    }

    Ok(())
}
