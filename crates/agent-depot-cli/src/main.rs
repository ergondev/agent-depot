use std::net::SocketAddr;
use std::path::PathBuf;
use std::process::ExitCode;

use agent_depot::{
    Config, CreateSnapshotRequest, CreateWorktreeParams, CrossNodeTransferManifest, DepotClient,
    DepotGrpcClient, DepotHttpClient, ExternalMountSpec, LogFormat, MirrorSyncParams,
    ObservabilityConfig, ProjectAccessCaller, ProjectAccessOperation, ResolveArtefactMountRequest,
    ResolveScratchRequest, STORAGE_CATALOGUE_SCHEMA_VERSION, SyncMode, VERSION,
    canonical_file_classes, canonical_storage_catalogue, resolve_scratch_contract,
    validate_mounts_against_protected, validate_transfer_manifest, verify_scratch_marker,
    write_scratch_marker,
};
use agent_depot_server::DepotServer;
use clap::{Args, Parser, Subcommand};
use serde::Serialize;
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

#[derive(Debug, Clone, Args)]
struct TargetArgs {
    /// Target HTTP endpoint URL.
    #[arg(long, default_value = "http://127.0.0.1:8080")]
    endpoint: String,

    /// Optional gRPC endpoint URL; when provided, routes the command over gRPC.
    #[arg(long)]
    grpc_endpoint: Option<String>,

    /// Print output as JSON.
    #[arg(long)]
    json: bool,

    /// Optional bearer token for authenticated HTTP endpoints.
    #[arg(long, env = "AGENT_DEPOT_BEARER_TOKEN", hide_env_values = true)]
    bearer_token: Option<String>,
}

#[derive(Debug, Subcommand)]
enum Commands {
    /// Start the agent-depot HTTP, gRPC, and stateless MCP daemon.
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

        /// Optional gRPC endpoint URL.
        #[arg(long)]
        grpc_endpoint: Option<String>,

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

    /// Manage bare git repository mirrors.
    Mirror {
        #[command(subcommand)]
        action: MirrorCommands,
    },

    /// Manage isolated task worktrees.
    Worktree {
        #[command(subcommand)]
        action: WorktreeCommands,
    },

    /// Inspect and synchronize canonical repository/org icons.
    Icon {
        #[command(subcommand)]
        action: IconCommands,
    },

    /// Inspect and evict pull-through package and OCI caches.
    Cache {
        #[command(subcommand)]
        action: CacheCommands,
    },

    /// Verify Git LFS objects stored in the bucket-backed LFS server.
    Lfs {
        #[command(subcommand)]
        action: LfsCommands,
    },

    /// Create and list S3-compatible git archive backups.
    Backup {
        #[command(subcommand)]
        action: BackupCommands,
    },

    /// Manage Git bundle-uri chains for hub-to-node replication.
    Bundle {
        #[command(subcommand)]
        action: BundleCommands,
    },

    /// Manage bucket-backed stateful artefacts, snapshots, and mount plans.
    Artefacts {
        #[command(subcommand)]
        action: ArtefactCommands,
    },

    /// Inspect canonical storage catalogue contracts and validate mount paths.
    Contracts {
        #[command(subcommand)]
        action: ContractsCommands,
    },

    /// Initialize and verify ephemeral scratch marker files.
    Scratch {
        #[command(subcommand)]
        action: ScratchCommands,
    },

    /// Manage external partition and drive mounts (`external-mounts-v1`).
    ExternalMounts {
        #[command(subcommand)]
        action: ExternalMountsCommands,
    },

    /// Manage content-addressed turn-end commit handoffs and torn-commit quarantine.
    TurnCommit {
        #[command(subcommand)]
        action: TurnCommitCommands,
    },
}

#[derive(Debug, Subcommand)]
enum TurnCommitCommands {
    /// Store an immutable content-addressed blob from a file.
    PutBlob {
        #[command(flatten)]
        target: TargetArgs,

        /// Path to the blob file to upload.
        #[arg(long)]
        file: PathBuf,

        /// Optional expected SHA-256 digest (`sha256:<hex>`).
        #[arg(long)]
        digest: Option<String>,
    },

    /// Retrieve and verify an immutable content-addressed blob by digest.
    GetBlob {
        #[command(flatten)]
        target: TargetArgs,

        /// Content digest (`sha256:<hex>`).
        digest: String,

        /// Output file path.
        #[arg(long)]
        out: PathBuf,
    },

    /// Atomically commit a turn-end bundle from a JSON request file.
    Commit {
        #[command(flatten)]
        target: TargetArgs,

        /// Logical scope identifier.
        scope_id: String,

        /// Path to a JSON CommitTurnRequest file.
        #[arg(long)]
        file: PathBuf,
    },

    /// Fetch the current committed head pointer and manifest for a scope.
    Head {
        #[command(flatten)]
        target: TargetArgs,

        /// Logical scope identifier.
        scope_id: String,
    },

    /// Fetch a specific sealed commit manifest by digest.
    Get {
        #[command(flatten)]
        target: TargetArgs,

        /// Logical scope identifier.
        scope_id: String,

        /// Sealed manifest digest (`sha256:<hex>`).
        commit_digest: String,
    },

    /// Trigger recovery scan to quarantine incomplete/torn staged commits.
    Recover {
        #[command(flatten)]
        target: TargetArgs,
    },

    /// List quarantined torn/incomplete staging entries.
    Quarantine {
        #[command(flatten)]
        target: TargetArgs,
    },
}

#[derive(Debug, Subcommand)]
enum ExternalMountsCommands {
    /// List registered external mounts from an agent-depot node.
    List {
        #[command(flatten)]
        target: TargetArgs,
    },

    /// Register or replace an external mount from a JSON specification file.
    Register {
        #[command(flatten)]
        target: TargetArgs,

        /// Path to an external-mounts-v1 JSON spec file.
        #[arg(long)]
        file: PathBuf,
    },

    /// Resolve a container mount plan and evaluate project-access-v1.
    Plan {
        #[command(flatten)]
        target: TargetArgs,

        /// Registered external mount identifier.
        mount_id: String,

        /// Caller principal identifier.
        #[arg(long)]
        principal: String,

        /// Caller project identifier (optional).
        #[arg(long)]
        project_id: Option<String>,

        /// Mark caller as verified.
        #[arg(long, default_value_t = false)]
        verified: bool,

        /// Optional requested operation override (read, edit, delete_resource, admin).
        #[arg(long)]
        operation: Option<String>,
    },

    /// List directory entries inside a registered external mount.
    Ls {
        #[command(flatten)]
        target: TargetArgs,

        /// Registered external mount identifier.
        mount_id: String,

        /// Optional relative or confined subpath.
        #[arg(long, default_value = "")]
        path: String,
    },
}

#[derive(Debug, Subcommand)]
enum ContractsCommands {
    /// Print the canonical storage-catalogue-v1 contract as JSON.
    Show {
        /// Optional path to a TOML configuration file.
        #[arg(short, long, env = "AGENT_DEPOT_CONFIG")]
        config: Option<PathBuf>,
    },

    /// Validate mount paths for pairwise and protected-mount overlaps.
    ValidateMounts {
        /// Absolute mount paths to validate.
        #[arg(required = true)]
        paths: Vec<String>,
    },

    /// Print the canonical 14-class storage file lifecycle registry as JSON.
    FileClasses,

    /// Validate a cross-node transfer manifest JSON file.
    ValidateTransferManifest {
        /// Path to a transfer-manifest-v1 JSON file.
        #[arg(long)]
        file: PathBuf,
    },
}

#[derive(Debug, Subcommand)]
enum ScratchCommands {
    /// Atomically write an ephemeral scratch marker file (.EPHEMERAL_SCRATCH).
    InitMarker {
        /// Directory in which to write the marker file.
        #[arg(long)]
        dir: PathBuf,

        /// Optional session identifier.
        #[arg(long)]
        session_id: Option<String>,

        /// Optional mount path override recorded in the contract.
        #[arg(long)]
        mount_path: Option<String>,

        /// Optional hard quota in bytes.
        #[arg(long)]
        quota_bytes: Option<u64>,

        /// Optional TTL in seconds.
        #[arg(long)]
        ttl_seconds: Option<u64>,
    },

    /// Verify an existing ephemeral scratch marker file (.EPHEMERAL_SCRATCH).
    Verify {
        /// Directory containing the marker file.
        #[arg(long)]
        dir: PathBuf,
    },
}

#[derive(Debug, Subcommand)]
enum MirrorCommands {
    /// List managed mirrors.
    List {
        #[command(flatten)]
        target: TargetArgs,

        /// Optional forge filter.
        #[arg(long)]
        forge: Option<String>,

        /// Optional owner/org filter.
        #[arg(long)]
        org: Option<String>,
    },

    /// Create or synchronize a bare git mirror.
    Sync {
        #[command(flatten)]
        target: TargetArgs,

        /// Repository organization or owner.
        #[arg(long)]
        org: String,

        /// Repository name.
        #[arg(long)]
        repo: String,

        /// Logical forge name.
        #[arg(long)]
        forge: Option<String>,

        /// Upstream git URL (required on initial mirror creation).
        #[arg(long)]
        upstream_url: Option<String>,

        /// Force synchronization even if recently updated.
        #[arg(long)]
        force: bool,
    },
}

#[derive(Debug, Subcommand)]
enum WorktreeCommands {
    /// Create a managed task worktree.
    Create {
        #[command(flatten)]
        target: TargetArgs,

        #[arg(long)]
        org: String,

        #[arg(long)]
        repo: String,

        #[arg(long)]
        task: String,

        #[arg(long, default_value = "")]
        branch: String,

        #[arg(long, default_value = "")]
        base_ref: String,
    },

    /// Remove a managed task worktree.
    Finish {
        #[command(flatten)]
        target: TargetArgs,

        #[arg(long)]
        org: String,

        #[arg(long)]
        repo: String,

        #[arg(long)]
        task: String,

        #[arg(long)]
        force: bool,
    },

    /// List managed task worktrees.
    List {
        #[command(flatten)]
        target: TargetArgs,

        #[arg(long)]
        org: Option<String>,

        #[arg(long)]
        repo: Option<String>,
    },

    /// Sweep stale clean task worktrees.
    Sweep {
        #[command(flatten)]
        target: TargetArgs,

        #[arg(long)]
        max_age_secs: u64,

        #[arg(long)]
        dry_run: bool,
    },
}

#[derive(Debug, Subcommand)]
enum IconCommands {
    /// List canonical icons stored on the node.
    List {
        #[command(flatten)]
        target: TargetArgs,

        #[arg(long)]
        prefix: Option<String>,
    },

    /// Trigger cross-node icon synchronization.
    Sync {
        #[command(flatten)]
        target: TargetArgs,

        /// Optional peer node IDs to synchronize with.
        #[arg(long)]
        peer: Vec<String>,

        /// Force a full resync instead of incremental delta sync.
        #[arg(long)]
        full_resync: bool,
    },
}

#[derive(Debug, Subcommand)]
enum CacheCommands {
    /// Return combined pull-through cache statistics.
    Stats {
        #[command(flatten)]
        target: TargetArgs,
    },

    /// Evict least-recently-used pull-through cache entries.
    Evict {
        #[command(flatten)]
        target: TargetArgs,

        #[arg(long)]
        max_bytes: Option<u64>,
    },
}

#[derive(Debug, Subcommand)]
enum LfsCommands {
    /// Verify that a stored Git LFS object exists and matches the expected size.
    Verify {
        /// Target HTTP endpoint URL.
        #[arg(long, default_value = "http://127.0.0.1:8080")]
        endpoint: String,

        #[arg(long)]
        org: String,

        #[arg(long)]
        repo: String,

        #[arg(long)]
        oid: String,

        #[arg(long)]
        size: u64,

        #[arg(long)]
        json: bool,
    },
}

#[derive(Debug, Subcommand)]
enum BackupCommands {
    /// Create and upload an archive backup for a mirrored repository.
    Create {
        #[command(flatten)]
        target: TargetArgs,

        #[arg(long)]
        org: String,

        #[arg(long)]
        repo: String,

        #[arg(long)]
        forge: Option<String>,

        #[arg(long = "ref")]
        git_ref: Option<String>,
    },

    /// List stored archive backup manifests.
    List {
        #[command(flatten)]
        target: TargetArgs,

        #[arg(long)]
        org: Option<String>,

        #[arg(long)]
        repo: Option<String>,
    },
}

#[derive(Debug, Subcommand)]
enum BundleCommands {
    /// Generate a base or incremental Git bundle for a mirrored repository.
    Generate {
        #[command(flatten)]
        target: TargetArgs,

        #[arg(long)]
        org: String,

        #[arg(long)]
        repo: String,

        /// Force creation of a fresh base bundle, resetting the chain.
        #[arg(long)]
        force_base: bool,
    },

    /// Fetch the Git bundle-uri manifest for a mirrored repository.
    Manifest {
        #[command(flatten)]
        target: TargetArgs,

        #[arg(long)]
        org: String,

        #[arg(long)]
        repo: String,
    },
}

#[derive(Debug, Subcommand)]
enum ArtefactCommands {
    /// List artefact objects in a namespace.
    List {
        #[command(flatten)]
        target: TargetArgs,

        #[arg(long)]
        namespace: String,

        #[arg(long)]
        prefix: Option<String>,
    },

    /// Upload a local file as a namespaced artefact object.
    Put {
        #[command(flatten)]
        target: TargetArgs,

        #[arg(long)]
        namespace: String,

        #[arg(long)]
        key: String,

        #[arg(long)]
        file: PathBuf,

        #[arg(long, default_value = "application/octet-stream")]
        content_type: String,
    },

    /// Download a namespaced artefact object to a local file.
    Get {
        #[command(flatten)]
        target: TargetArgs,

        #[arg(long)]
        namespace: String,

        #[arg(long)]
        key: String,

        #[arg(long)]
        out: PathBuf,
    },

    /// Create a content-addressed directory snapshot manifest.
    Snapshot {
        #[command(flatten)]
        target: TargetArgs,

        #[arg(long)]
        namespace: String,

        #[arg(long)]
        source_dir: PathBuf,

        #[arg(long)]
        snapshot_id: Option<String>,

        #[arg(long)]
        parent_snapshot_id: Option<String>,

        #[arg(long)]
        volume: Option<String>,

        #[arg(long)]
        git_repo: Option<String>,

        #[arg(long)]
        git_ref: Option<String>,

        #[arg(long)]
        git_bundle_uri: Option<String>,
    },

    /// Restore a snapshot manifest into a target directory.
    Restore {
        #[command(flatten)]
        target: TargetArgs,

        #[arg(long)]
        namespace: String,

        #[arg(long)]
        snapshot_id: String,

        #[arg(long)]
        target_dir: PathBuf,
    },

    /// Resolve a mounted parent access plan for a namespace.
    MountPlan {
        #[command(flatten)]
        target: TargetArgs,

        #[arg(long)]
        namespace: String,

        #[arg(long)]
        mount_root: Option<PathBuf>,

        #[arg(long)]
        snapshot_id: Option<String>,

        #[arg(long)]
        read_only: bool,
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

async fn connect_client(target: &TargetArgs) -> agent_depot::Result<Box<dyn DepotClient>> {
    if let Some(grpc_url) = target.grpc_endpoint.as_deref() {
        let client = DepotGrpcClient::connect(grpc_url).await?;
        Ok(Box::new(client))
    } else {
        Ok(Box::new(DepotHttpClient::new(&target.endpoint)))
    }
}

fn print_json<T: Serialize>(value: &T) -> agent_depot::Result<()> {
    println!("{}", serde_json::to_string_pretty(value)?);
    Ok(())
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
            grpc_endpoint,
            grpc,
            json,
        } => {
            let status = if let Some(grpc_url) = grpc_endpoint {
                let mut client = DepotGrpcClient::connect(grpc_url).await?;
                client.get_status().await?
            } else if grpc {
                let mut client = DepotGrpcClient::connect(endpoint).await?;
                client.get_status().await?
            } else {
                let client = DepotHttpClient::new(endpoint);
                client.status().await?
            };

            if json {
                print_json(&status)?;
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
                print_json(&serde_json::json!({
                    "name": "agent-depot",
                    "version": VERSION,
                }))?;
            } else {
                println!("agent-depot {VERSION}");
            }
        }
        Commands::Mirror { action } => match action {
            MirrorCommands::List { target, forge, org } => {
                let client = connect_client(&target).await?;
                let mirrors = client
                    .list_mirrors(forge.as_deref(), org.as_deref())
                    .await?;
                if target.json {
                    print_json(&serde_json::json!({ "mirrors": mirrors }))?;
                } else {
                    for m in mirrors {
                        println!("{}  {}  {} bytes", m.repo, m.state, m.size_bytes);
                    }
                }
            }
            MirrorCommands::Sync {
                target,
                org,
                repo,
                forge,
                upstream_url,
                force,
            } => {
                let client = connect_client(&target).await?;
                let res = client
                    .sync_mirror(&MirrorSyncParams {
                        forge,
                        org,
                        repo,
                        upstream_url,
                        force,
                    })
                    .await?;
                if target.json {
                    print_json(&res)?;
                } else {
                    println!("{}", res.message);
                }
            }
        },
        Commands::Worktree { action } => match action {
            WorktreeCommands::Create {
                target,
                org,
                repo,
                task,
                branch,
                base_ref,
            } => {
                let client = connect_client(&target).await?;
                let wt = client
                    .create_worktree(&CreateWorktreeParams {
                        org,
                        repo,
                        task,
                        branch,
                        base_ref,
                    })
                    .await?;
                if target.json {
                    print_json(&wt)?;
                } else {
                    println!(
                        "{}/{}/{}  {}  {}",
                        wt.org,
                        wt.repo,
                        wt.task,
                        wt.branch,
                        wt.path.display()
                    );
                }
            }
            WorktreeCommands::Finish {
                target,
                org,
                repo,
                task,
                force,
            } => {
                let client = connect_client(&target).await?;
                let res = client.finish_worktree(&org, &repo, &task, force).await?;
                if target.json {
                    print_json(&res)?;
                } else {
                    println!("{}", res.message);
                }
            }
            WorktreeCommands::List { target, org, repo } => {
                let client = connect_client(&target).await?;
                let worktrees = client
                    .list_worktrees(org.as_deref(), repo.as_deref())
                    .await?;
                if target.json {
                    print_json(&serde_json::json!({ "worktrees": worktrees }))?;
                } else {
                    for wt in worktrees {
                        println!(
                            "{}/{}/{}  {}  dirty={}  {}",
                            wt.org,
                            wt.repo,
                            wt.task,
                            wt.branch,
                            wt.dirty,
                            wt.path.display()
                        );
                    }
                }
            }
            WorktreeCommands::Sweep {
                target,
                max_age_secs,
                dry_run,
            } => {
                let client = connect_client(&target).await?;
                let report = client.sweep_worktrees(max_age_secs, dry_run).await?;
                if target.json {
                    print_json(&report)?;
                } else {
                    println!(
                        "dry_run={} swept={} skipped={}",
                        report.dry_run,
                        report.swept.len(),
                        report.skipped.len()
                    );
                }
            }
        },
        Commands::Icon { action } => match action {
            IconCommands::List { target, prefix } => {
                let client = connect_client(&target).await?;
                let icons = client.list_icons(prefix.as_deref()).await?;
                if target.json {
                    print_json(&serde_json::json!({ "icons": icons }))?;
                } else {
                    for icon in icons {
                        println!(
                            "{}  {}  {} bytes",
                            icon.id, icon.content_type, icon.size_bytes
                        );
                    }
                }
            }
            IconCommands::Sync {
                target,
                peer,
                full_resync,
            } => {
                if let Some(grpc_url) = target.grpc_endpoint.as_deref() {
                    let mut client = DepotGrpcClient::connect(grpc_url).await?;
                    let resp = client.sync_peers(peer, full_resync).await?;
                    if target.json {
                        print_json(&serde_json::json!({
                            "accepted": resp.accepted,
                            "peers": resp.peers.len(),
                        }))?;
                    } else {
                        println!("accepted={} peers={}", resp.accepted, resp.peers.len());
                    }
                } else {
                    let client = DepotHttpClient::new(&target.endpoint);
                    let resp = client.sync_icons(&peer, full_resync).await?;
                    if target.json {
                        print_json(&resp)?;
                    } else {
                        println!("{resp}");
                    }
                }
            }
        },
        Commands::Cache { action } => match action {
            CacheCommands::Stats { target } => {
                let client = connect_client(&target).await?;
                let stats = client.cache_stats().await?;
                if target.json {
                    print_json(&stats)?;
                } else {
                    println!(
                        "entries={} stored_bytes={} hits={} misses={} revalidated={} stale={} errors={}",
                        stats.entries,
                        stats.stored_bytes,
                        stats.hits,
                        stats.misses,
                        stats.revalidated,
                        stats.stale,
                        stats.errors
                    );
                }
            }
            CacheCommands::Evict { target, max_bytes } => {
                let client = connect_client(&target).await?;
                let report = client.cache_evict(max_bytes).await?;
                if target.json {
                    print_json(&report)?;
                } else {
                    println!(
                        "evicted_entries={} freed_bytes={} remaining_entries={} remaining_bytes={}",
                        report.evicted_entries,
                        report.freed_bytes,
                        report.remaining_entries,
                        report.remaining_bytes
                    );
                }
            }
        },
        Commands::Lfs { action } => match action {
            LfsCommands::Verify {
                endpoint,
                org,
                repo,
                oid,
                size,
                json,
            } => {
                let client = DepotHttpClient::new(endpoint);
                client.lfs_verify(&org, &repo, &oid, size).await?;
                if json {
                    print_json(&serde_json::json!({
                        "verified": true,
                        "org": org,
                        "repo": repo,
                        "oid": oid,
                        "size": size,
                    }))?;
                } else {
                    println!("verified {org}/{repo} {oid} ({size} bytes)");
                }
            }
        },
        Commands::Backup { action } => match action {
            BackupCommands::Create {
                target,
                org,
                repo,
                forge,
                git_ref,
            } => {
                let client = connect_client(&target).await?;
                let manifest = client
                    .trigger_backup(forge.as_deref(), &org, &repo, git_ref.as_deref())
                    .await?;
                if target.json {
                    print_json(&manifest)?;
                } else {
                    println!(
                        "{}/{}  {}  {} bytes  {}",
                        manifest.org,
                        manifest.repo,
                        manifest.git_ref,
                        manifest.size_bytes,
                        manifest.archive_key
                    );
                }
            }
            BackupCommands::List { target, org, repo } => {
                let client = connect_client(&target).await?;
                let backups = client.list_backups(org.as_deref(), repo.as_deref()).await?;
                if target.json {
                    print_json(&serde_json::json!({ "backups": backups }))?;
                } else {
                    for b in backups {
                        println!(
                            "{}/{}  {}  {} bytes  {}",
                            b.org, b.repo, b.timestamp, b.size_bytes, b.archive_key
                        );
                    }
                }
            }
        },
        Commands::Bundle { action } => match action {
            BundleCommands::Generate {
                target,
                org,
                repo,
                force_base,
            } => {
                let client = connect_client(&target).await?;
                let manifest = client.generate_bundle(&org, &repo, force_base).await?;
                if target.json {
                    print_json(&manifest)?;
                } else {
                    println!(
                        "{}/{}  version={}  heuristic={}  bundles={}",
                        manifest.org,
                        manifest.repo,
                        manifest.version,
                        manifest.heuristic,
                        manifest.bundles.len()
                    );
                }
            }
            BundleCommands::Manifest { target, org, repo } => {
                if target.grpc_endpoint.is_some() || target.json {
                    let client = connect_client(&target).await?;
                    let manifest = client.get_bundle_manifest(&org, &repo).await?;
                    if target.json {
                        print_json(&manifest)?;
                    } else {
                        print!("{}", manifest.render_git_bundle_list(&target.endpoint));
                    }
                } else {
                    let client = DepotHttpClient::new(&target.endpoint);
                    let ini = client.get_bundle_list_ini(&org, &repo).await?;
                    print!("{ini}");
                }
            }
        },
        Commands::Artefacts { action } => match action {
            ArtefactCommands::List {
                target,
                namespace,
                prefix,
            } => {
                let client = connect_client(&target).await?;
                let objects = client.list_artefacts(&namespace, prefix.as_deref()).await?;
                if target.json {
                    print_json(&serde_json::json!({ "objects": objects }))?;
                } else {
                    for obj in objects {
                        println!(
                            "{}/{}  {} bytes  {}",
                            obj.namespace, obj.key, obj.size_bytes, obj.sha256
                        );
                    }
                }
            }
            ArtefactCommands::Put {
                target,
                namespace,
                key,
                file,
                content_type,
            } => {
                let bytes = std::fs::read(&file)?;
                let client = connect_client(&target).await?;
                let meta = client
                    .put_artefact(&namespace, &key, bytes, &content_type)
                    .await?;
                if target.json {
                    print_json(&meta)?;
                } else {
                    println!(
                        "{}/{}  {} bytes  {}",
                        meta.namespace, meta.key, meta.size_bytes, meta.sha256
                    );
                }
            }
            ArtefactCommands::Get {
                target,
                namespace,
                key,
                out,
            } => {
                let client = connect_client(&target).await?;
                let (bytes, meta) = client.get_artefact(&namespace, &key).await?;
                if let Some(parent) = out.parent()
                    && !parent.as_os_str().is_empty()
                {
                    std::fs::create_dir_all(parent)?;
                }
                std::fs::write(&out, &bytes)?;
                if target.json {
                    print_json(&meta)?;
                } else {
                    println!(
                        "wrote {} ({} bytes, sha256={})",
                        out.display(),
                        meta.size_bytes,
                        meta.sha256
                    );
                }
            }
            ArtefactCommands::Snapshot {
                target,
                namespace,
                source_dir,
                snapshot_id,
                parent_snapshot_id,
                volume,
                git_repo,
                git_ref,
                git_bundle_uri,
            } => {
                let client = connect_client(&target).await?;
                let manifest = client
                    .create_artefact_snapshot(&CreateSnapshotRequest {
                        namespace,
                        source_dir,
                        snapshot_id,
                        parent_snapshot_id,
                        volume,
                        git_repo,
                        git_ref,
                        git_bundle_uri,
                        labels: Default::default(),
                    })
                    .await?;
                if target.json {
                    print_json(&manifest)?;
                } else {
                    println!(
                        "{}  namespace={}  files={}  bytes={}",
                        manifest.snapshot_id,
                        manifest.namespace,
                        manifest.total_files,
                        manifest.total_bytes
                    );
                }
            }
            ArtefactCommands::Restore {
                target,
                namespace,
                snapshot_id,
                target_dir,
            } => {
                let client = connect_client(&target).await?;
                let report = client
                    .restore_artefact_snapshot(&namespace, &snapshot_id, &target_dir)
                    .await?;
                if target.json {
                    print_json(&report)?;
                } else {
                    println!(
                        "restored {}/{} -> {} ({} files, {} bytes)",
                        report.namespace,
                        report.snapshot_id,
                        report.target_dir.display(),
                        report.files_restored,
                        report.bytes_restored
                    );
                }
            }
            ArtefactCommands::MountPlan {
                target,
                namespace,
                mount_root,
                snapshot_id,
                read_only,
            } => {
                let client = connect_client(&target).await?;
                let plan = client
                    .resolve_artefact_mount(&ResolveArtefactMountRequest {
                        namespace,
                        mount_root,
                        snapshot_id,
                        read_only,
                    })
                    .await?;
                if target.json {
                    print_json(&plan)?;
                } else {
                    println!(
                        "namespace={} mount_path={} mode={} read_only={}",
                        plan.namespace,
                        plan.mount_path.display(),
                        plan.hydration_mode,
                        plan.read_only
                    );
                }
            }
        },
        Commands::Contracts { action } => match action {
            ContractsCommands::Show { config } => {
                let cfg = Config::load(config.as_deref())?;
                let catalogue = canonical_storage_catalogue(&cfg);
                print_json(&catalogue)?;
            }
            ContractsCommands::ValidateMounts { paths } => {
                let result = validate_mounts_against_protected(&paths);
                print_json(&result)?;
                if !result.valid {
                    return Err(agent_depot::DepotError::Scratch(
                        "mount overlap validation failed".to_string(),
                    ));
                }
            }
            ContractsCommands::FileClasses => {
                print_json(&serde_json::json!({
                    "schema_version": STORAGE_CATALOGUE_SCHEMA_VERSION,
                    "file_classes": canonical_file_classes(),
                }))?;
            }
            ContractsCommands::ValidateTransferManifest { file } => {
                let raw = std::fs::read_to_string(&file)?;
                let manifest: CrossNodeTransferManifest = serde_json::from_str(&raw)?;
                validate_transfer_manifest(&manifest)?;
                print_json(&serde_json::json!({
                    "valid": true,
                    "transfer_id": manifest.transfer_id,
                }))?;
            }
        },
        Commands::Scratch { action } => match action {
            ScratchCommands::InitMarker {
                dir,
                session_id,
                mount_path,
                quota_bytes,
                ttl_seconds,
            } => {
                let cfg = Config::load(None)?;
                let contract = resolve_scratch_contract(
                    &cfg.scratch,
                    ResolveScratchRequest {
                        session_id,
                        mount_path,
                        quota_bytes,
                        ttl_seconds,
                        durable_artefacts_dir: None,
                        durable_workspace_dir: None,
                    },
                )?;
                let marker_path = write_scratch_marker(&dir, &contract)?;
                print_json(&serde_json::json!({
                    "markerPath": marker_path,
                    "contract": contract,
                }))?;
            }
            ScratchCommands::Verify { dir } => {
                let contract = verify_scratch_marker(&dir)?;
                print_json(&contract)?;
            }
        },
        Commands::ExternalMounts { action } => {
            let http = reqwest::Client::new();
            match action {
                ExternalMountsCommands::List { target } => {
                    let base = target.endpoint.trim_end_matches('/');
                    let resp = http
                        .get(format!("{base}/v1/external-mounts"))
                        .send()
                        .await
                        .map_err(|e| agent_depot::DepotError::Internal(e.to_string()))?;
                    let body: serde_json::Value = resp
                        .json()
                        .await
                        .map_err(|e| agent_depot::DepotError::Internal(e.to_string()))?;
                    print_json(&body)?;
                }
                ExternalMountsCommands::Register { target, file } => {
                    let raw = std::fs::read_to_string(&file)?;
                    let spec: ExternalMountSpec = serde_json::from_str(&raw)?;
                    let base = target.endpoint.trim_end_matches('/');
                    let resp = http
                        .post(format!("{base}/v1/external-mounts"))
                        .json(&spec)
                        .send()
                        .await
                        .map_err(|e| agent_depot::DepotError::Internal(e.to_string()))?;
                    let status = resp.status();
                    let body: serde_json::Value = resp
                        .json()
                        .await
                        .map_err(|e| agent_depot::DepotError::Internal(e.to_string()))?;
                    if !status.is_success() {
                        return Err(agent_depot::DepotError::Config(format!(
                            "HTTP {status}: {body}"
                        )));
                    }
                    print_json(&body)?;
                }
                ExternalMountsCommands::Plan {
                    target,
                    mount_id,
                    principal,
                    project_id,
                    verified,
                    operation,
                } => {
                    let op = match operation.as_deref() {
                        None => None,
                        Some("read") => Some(ProjectAccessOperation::Read),
                        Some("edit") => Some(ProjectAccessOperation::Edit),
                        Some("delete_resource") => Some(ProjectAccessOperation::DeleteResource),
                        Some("admin") => Some(ProjectAccessOperation::Admin),
                        Some(other) => {
                            return Err(agent_depot::DepotError::Config(format!(
                                "invalid operation '{other}': expected read, edit, delete_resource, or admin"
                            )));
                        }
                    };
                    let base = target.endpoint.trim_end_matches('/');
                    let payload = serde_json::json!({
                        "caller": ProjectAccessCaller {
                            principal_id: principal,
                            project_id,
                            verified,
                        },
                        "operation": op,
                    });
                    let resp = http
                        .post(format!("{base}/v1/external-mounts/{mount_id}/plan"))
                        .json(&payload)
                        .send()
                        .await
                        .map_err(|e| agent_depot::DepotError::Internal(e.to_string()))?;
                    let status = resp.status();
                    let body: serde_json::Value = resp
                        .json()
                        .await
                        .map_err(|e| agent_depot::DepotError::Internal(e.to_string()))?;
                    if !status.is_success() {
                        return Err(agent_depot::DepotError::Config(format!(
                            "HTTP {status}: {body}"
                        )));
                    }
                    print_json(&body)?;
                }
                ExternalMountsCommands::Ls {
                    target,
                    mount_id,
                    path,
                } => {
                    let base = target.endpoint.trim_end_matches('/');
                    let resp = http
                        .get(format!("{base}/v1/external-mounts/{mount_id}/ls"))
                        .query(&[("path", path.as_str())])
                        .send()
                        .await
                        .map_err(|e| agent_depot::DepotError::Internal(e.to_string()))?;
                    let status = resp.status();
                    let body: serde_json::Value = resp
                        .json()
                        .await
                        .map_err(|e| agent_depot::DepotError::Internal(e.to_string()))?;
                    if !status.is_success() {
                        return Err(agent_depot::DepotError::Config(format!(
                            "HTTP {status}: {body}"
                        )));
                    }
                    print_json(&body)?;
                }
            }
        }
        Commands::TurnCommit { action } => {
            let http = reqwest::Client::new();
            let with_auth = |req: reqwest::RequestBuilder, target: &TargetArgs| {
                if let Some(ref token) = target.bearer_token {
                    req.bearer_auth(token)
                } else {
                    req
                }
            };
            match action {
                TurnCommitCommands::PutBlob {
                    target,
                    file,
                    digest,
                } => {
                    let bytes = tokio::fs::read(&file).await.map_err(|e| {
                        agent_depot::DepotError::Config(format!(
                            "failed to read {}: {e}",
                            file.display()
                        ))
                    })?;
                    let base = target.endpoint.trim_end_matches('/');
                    let mut req = with_auth(
                        http.put(format!("{base}/v1/turn-commits/blobs"))
                            .body(bytes),
                        &target,
                    );
                    if let Some(d) = digest {
                        req = req.header("x-content-digest", d);
                    }
                    let resp = req
                        .send()
                        .await
                        .map_err(|e| agent_depot::DepotError::Internal(e.to_string()))?;
                    let status = resp.status();
                    let body: serde_json::Value = resp
                        .json()
                        .await
                        .map_err(|e| agent_depot::DepotError::Internal(e.to_string()))?;
                    if !status.is_success() {
                        return Err(agent_depot::DepotError::Config(format!(
                            "HTTP {status}: {body}"
                        )));
                    }
                    print_json(&body)?;
                }
                TurnCommitCommands::GetBlob {
                    target,
                    digest,
                    out,
                } => {
                    let base = target.endpoint.trim_end_matches('/');
                    let resp = with_auth(
                        http.get(format!("{base}/v1/turn-commits/blobs/{digest}")),
                        &target,
                    )
                    .send()
                    .await
                    .map_err(|e| agent_depot::DepotError::Internal(e.to_string()))?;
                    let status = resp.status();
                    if !status.is_success() {
                        let body = resp.text().await.unwrap_or_default();
                        return Err(agent_depot::DepotError::Config(format!(
                            "HTTP {status}: {body}"
                        )));
                    }
                    let bytes = resp
                        .bytes()
                        .await
                        .map_err(|e| agent_depot::DepotError::Internal(e.to_string()))?;
                    tokio::fs::write(&out, &bytes).await.map_err(|e| {
                        agent_depot::DepotError::Config(format!(
                            "failed to write {}: {e}",
                            out.display()
                        ))
                    })?;
                    if target.json {
                        print_json(&serde_json::json!({
                            "digest": digest,
                            "out": out,
                            "size_bytes": bytes.len(),
                        }))?;
                    } else {
                        println!("wrote {} bytes to {}", bytes.len(), out.display());
                    }
                }
                TurnCommitCommands::Commit {
                    target,
                    scope_id,
                    file,
                } => {
                    let raw = tokio::fs::read_to_string(&file).await.map_err(|e| {
                        agent_depot::DepotError::Config(format!(
                            "failed to read {}: {e}",
                            file.display()
                        ))
                    })?;
                    let payload: serde_json::Value = serde_json::from_str(&raw).map_err(|e| {
                        agent_depot::DepotError::Config(format!(
                            "invalid JSON in {}: {e}",
                            file.display()
                        ))
                    })?;
                    let base = target.endpoint.trim_end_matches('/');
                    let resp = with_auth(
                        http.post(format!("{base}/v1/turn-commits/scopes/{scope_id}"))
                            .json(&payload),
                        &target,
                    )
                    .send()
                    .await
                    .map_err(|e| agent_depot::DepotError::Internal(e.to_string()))?;
                    let status = resp.status();
                    let body: serde_json::Value = resp
                        .json()
                        .await
                        .map_err(|e| agent_depot::DepotError::Internal(e.to_string()))?;
                    if !status.is_success() {
                        return Err(agent_depot::DepotError::Config(format!(
                            "HTTP {status}: {body}"
                        )));
                    }
                    print_json(&body)?;
                }
                TurnCommitCommands::Head { target, scope_id } => {
                    let base = target.endpoint.trim_end_matches('/');
                    let resp = with_auth(
                        http.get(format!("{base}/v1/turn-commits/scopes/{scope_id}/head")),
                        &target,
                    )
                    .send()
                    .await
                    .map_err(|e| agent_depot::DepotError::Internal(e.to_string()))?;
                    let status = resp.status();
                    let body: serde_json::Value = resp
                        .json()
                        .await
                        .map_err(|e| agent_depot::DepotError::Internal(e.to_string()))?;
                    if !status.is_success() {
                        return Err(agent_depot::DepotError::Config(format!(
                            "HTTP {status}: {body}"
                        )));
                    }
                    print_json(&body)?;
                }
                TurnCommitCommands::Get {
                    target,
                    scope_id,
                    commit_digest,
                } => {
                    let base = target.endpoint.trim_end_matches('/');
                    let resp = with_auth(
                        http.get(format!(
                            "{base}/v1/turn-commits/scopes/{scope_id}/commits/{commit_digest}"
                        )),
                        &target,
                    )
                    .send()
                    .await
                    .map_err(|e| agent_depot::DepotError::Internal(e.to_string()))?;
                    let status = resp.status();
                    let body: serde_json::Value = resp
                        .json()
                        .await
                        .map_err(|e| agent_depot::DepotError::Internal(e.to_string()))?;
                    if !status.is_success() {
                        return Err(agent_depot::DepotError::Config(format!(
                            "HTTP {status}: {body}"
                        )));
                    }
                    print_json(&body)?;
                }
                TurnCommitCommands::Recover { target } => {
                    let base = target.endpoint.trim_end_matches('/');
                    let resp = with_auth(
                        http.post(format!("{base}/v1/turn-commits/recover")),
                        &target,
                    )
                    .send()
                    .await
                    .map_err(|e| agent_depot::DepotError::Internal(e.to_string()))?;
                    let status = resp.status();
                    let body: serde_json::Value = resp
                        .json()
                        .await
                        .map_err(|e| agent_depot::DepotError::Internal(e.to_string()))?;
                    if !status.is_success() {
                        return Err(agent_depot::DepotError::Config(format!(
                            "HTTP {status}: {body}"
                        )));
                    }
                    print_json(&body)?;
                }
                TurnCommitCommands::Quarantine { target } => {
                    let base = target.endpoint.trim_end_matches('/');
                    let resp = with_auth(
                        http.get(format!("{base}/v1/turn-commits/quarantine")),
                        &target,
                    )
                    .send()
                    .await
                    .map_err(|e| agent_depot::DepotError::Internal(e.to_string()))?;
                    let status = resp.status();
                    let body: serde_json::Value = resp
                        .json()
                        .await
                        .map_err(|e| agent_depot::DepotError::Internal(e.to_string()))?;
                    if !status.is_success() {
                        return Err(agent_depot::DepotError::Config(format!(
                            "HTTP {status}: {body}"
                        )));
                    }
                    print_json(&body)?;
                }
            }
        }
    }

    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use clap::CommandFactory;

    #[test]
    fn h6_bearer_token_flag_hides_env_values_in_help() {
        let cmd = Cli::command();
        let tc = cmd
            .find_subcommand("turn-commit")
            .expect("turn-commit subcommand");
        let head = tc.find_subcommand("head").expect("head subcommand");
        let bearer_arg = head
            .get_arguments()
            .find(|a| a.get_id() == "bearer_token")
            .expect("--bearer-token argument");
        assert!(
            bearer_arg.is_hide_env_values_set(),
            "--bearer-token must set hide_env_values = true so --help never prints AGENT_DEPOT_BEARER_TOKEN"
        );
    }
}
