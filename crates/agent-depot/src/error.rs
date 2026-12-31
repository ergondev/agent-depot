use thiserror::Error;

/// Unified error type for `agent-depot`.
#[derive(Debug, Error)]
pub enum DepotError {
    /// Configuration loading or validation failure.
    #[error("configuration error: {0}")]
    Config(String),

    /// Invalid repository identifier string.
    #[error("invalid repository identifier '{0}': expected '<forge>/<owner>/<name>'")]
    InvalidRepoId(String),

    /// Requested resource does not exist.
    #[error("not found: {0}")]
    NotFound(String),

    /// Mirror management or git execution error.
    #[error("mirror error: {0}")]
    Mirror(String),

    /// Worktree lifecycle or safety validation error.
    #[error("worktree error: {0}")]
    Worktree(String),

    /// Resource conflict (for example, dirty worktree or already exists).
    #[error("conflict: {0}")]
    Conflict(String),

    /// Stale fencing epoch rejected during atomic turn-end commit handoff.
    #[error(
        "stale epoch {attempted_epoch} for scope '{scope_id}': current head is epoch {current_epoch} ({current_commit_digest})"
    )]
    EpochConflict {
        scope_id: String,
        attempted_epoch: u64,
        current_epoch: u64,
        current_commit_digest: String,
    },

    /// Content-addressed digest verification or manifest integrity failure.
    #[error("integrity error: {0}")]
    Integrity(String),

    /// Turn-end commit or bundle handoff validation error.
    #[error("turn commit error: {0}")]
    TurnCommit(String),

    /// Forge integration error (webhook verification, parsing, or API call).
    #[error("forge error: {0}")]
    Forge(String),

    /// Cache backend error.
    #[error("cache error: {0}")]
    Cache(String),

    /// Icon storage, validation, or synchronization error.
    #[error("icon error: {0}")]
    Icon(String),

    /// Object store (S3 or local filesystem) error.
    #[error("object store error: {0}")]
    ObjectStore(String),

    /// Conditional object-store precondition failed (HTTP 412 / 409 CAS mismatch).
    #[error("precondition failed: {0}")]
    PreconditionFailed(String),

    /// Archive backup or restore error.
    #[error("backup error: {0}")]
    Backup(String),

    /// Git LFS protocol or validation error.
    #[error("lfs error: {0}")]
    Lfs(String),

    /// Stateful artefact storage, snapshot, or mount planning error.
    #[error("artefact error: {0}")]
    Artefact(String),

    /// Ephemeral scratch contract, marker, or mount-overlap validation error.
    #[error("scratch error: {0}")]
    Scratch(String),

    /// MCP protocol or ACL denial error.
    #[error("mcp error: {0}")]
    Mcp(String),

    /// Authorization denied by policy.
    #[error("forbidden: {0}")]
    Forbidden(String),

    /// Authentication required or invalid credentials.
    #[error("unauthorized: {0}")]
    Unauthorized(String),

    /// Underlying I/O error.
    #[error("io error: {0}")]
    Io(#[from] std::io::Error),

    /// TOML deserialization error.
    #[error("toml parse error: {0}")]
    Toml(#[from] toml::de::Error),

    /// JSON serialization or deserialization error.
    #[error("json error: {0}")]
    Json(#[from] serde_json::Error),

    /// gRPC transport error.
    #[error("grpc transport error: {0}")]
    Transport(#[from] tonic::transport::Error),

    /// gRPC RPC status error.
    #[error("grpc status error: {0}")]
    GrpcStatus(Box<tonic::Status>),

    /// HTTP client error.
    #[error("http client error: {0}")]
    Http(#[from] reqwest::Error),

    /// Unexpected HTTP response status.
    #[error("unexpected http status {status}: {body}")]
    HttpStatus { status: u16, body: String },

    /// Internal error.
    #[error("internal error: {0}")]
    Internal(String),
}

impl From<tonic::Status> for DepotError {
    fn from(status: tonic::Status) -> Self {
        Self::GrpcStatus(Box::new(status))
    }
}

/// Convenience result alias using [`DepotError`].
pub type Result<T> = std::result::Result<T, DepotError>;
